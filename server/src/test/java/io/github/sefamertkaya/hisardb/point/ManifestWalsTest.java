package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteOptions;

/**
 * ADR 0010 decision 4 and acceptance test 1 on RocksDB 9.10.0: with the store's options, the MANIFEST records the synced
 * size of a closed WAL file, which a flush syncs first because the store has more than one column family, and never the
 * size of the active WAL file. The check refuses damage below that size and accepts damage after it. Writes go without a
 * sync, as the store's do, and the files are copied while the database is open, as a crash leaves them.
 */
class ManifestWalsTest {
    private static final List<String> FAMILIES = List.of("default", "values", "outcomes", "expiry");

    @TempDir
    Path directory;

    @Test
    void theManifestRecordsTheSyncedSizeOfAClosedWalAndNotOfTheActiveOne() throws Exception {
        Path crashed = crashAfterAFlushOfOneFamily();
        var wals = WalFraming.walFiles(crashed);
        assertEquals(2, wals.size(), "the flush switched to a new WAL and the old one is still live: " + wals);
        Path closed = wals.getFirst();
        Path active = wals.getLast();
        var sizes = ManifestWals.syncedSizes(crashed);
        System.out.println("MANIFEST synced WAL sizes: " + sizes + "; files " + closed.getFileName() + " "
                + Files.size(closed) + " B, " + active.getFileName() + " " + Files.size(active) + " B");
        assertEquals(Map.of(number(closed), Files.size(closed)), sizes,
                "the closed WAL's whole size is recorded, the active WAL has none");
        assertInstanceOf(WalFraming.Verdict.Intact.class, WalFraming.check(crashed));
    }

    @Test
    void damageInASyncedClosedWalRefusesAndDamageInTheActiveOneIsAPrefix() throws Exception {
        Path crashed = crashAfterAFlushOfOneFamily();
        var wals = WalFraming.walFiles(crashed);
        Path closed = wals.getFirst();
        Path active = wals.getLast();

        flip(active, Files.size(active) / 2);
        var prefix = assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(crashed));
        assertEquals(active, prefix.file());

        flip(closed, Files.size(closed) / 2);
        var damaged = assertInstanceOf(WalFraming.Verdict.Damaged.class, WalFraming.check(crashed));
        assertTrue(damaged.reason().contains("below its synced size"), damaged::toString);
    }

    @Test
    void aClosedWalThatNoSyncCoveredIsPartOfTheUnsyncedTail() throws Exception {
        // A memtable switch without a flush yet: the closed file is not synced, and the MANIFEST holds no size for it.
        Path crashed = crashAfterAFlushOfOneFamily();
        var wals = WalFraming.walFiles(crashed);
        Path closed = wals.getFirst();
        flip(closed, Files.size(closed) / 2);
        var prefix = assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(crashed, Map.of()));
        assertEquals(closed, prefix.file(), "the prefix ends in the older file, before the newer one");
    }

    @Test
    void aWalDeletionDropsTheSizesOfOlderFiles() throws IOException {
        // A WalAddition2 (tag 8199) of WAL 5 synced at 300 bytes, then a WalDeletion2 (tag 8200) before 6.
        byte[] addition = edit(new byte[] {(byte) 0x87, (byte) 0x40, 5, 5, 2, (byte) 0xac, 2, 1});
        byte[] deletion = edit(new byte[] {(byte) 0x88, (byte) 0x40, 1, 6});
        assertEquals(Map.of(5L, 300L), ManifestWals.syncedSizes(addition));
        byte[] both = new byte[addition.length + deletion.length];
        System.arraycopy(addition, 0, both, 0, addition.length);
        System.arraycopy(deletion, 0, both, addition.length, deletion.length);
        assertEquals(Map.of(), ManifestWals.syncedSizes(both));
    }

    /** Review finding N1: RocksDB's WalSet ignores an addition below the deletion watermark, and so does the parser. */
    @Test
    void anAdditionBelowTheDeletionWatermarkIsIgnored() throws IOException {
        byte[] deletion = edit(new byte[] {(byte) 0x88, (byte) 0x40, 1, 6});
        byte[] addition = edit(new byte[] {(byte) 0x87, (byte) 0x40, 5, 5, 2, (byte) 0xac, 2, 1});
        assertEquals(Map.of(), ManifestWals.syncedSizes(concat(deletion, addition)));
    }

    /** Review finding S3: the parser's edge cases fail closed or lower the sizes, never raise them. */
    @Test
    void theParserFailsClosedOnUnknownTagsAndStopsAtATornTail() throws IOException {
        byte[] addition = edit(new byte[] {(byte) 0x87, (byte) 0x40, 5, 5, 2, (byte) 0xac, 2, 1});
        byte[] later = edit(new byte[] {(byte) 0x87, (byte) 0x40, 5, 7, 2, (byte) 0xac, 2, 1});

        // A tag without the safe-ignore bit that the parser does not know refuses; one with the bit is skipped.
        var unknown = assertThrows(IOException.class, () -> ManifestWals.syncedSizes(edit(new byte[] {99})));
        assertTrue(unknown.getMessage().contains("unknown edit tag"), unknown::toString);
        byte[] ignorable = edit(new byte[] {(byte) 0x8a, (byte) 0x40, 2, 9, 9}); // tag 8202, two bytes
        assertEquals(Map.of(5L, 300L), ManifestWals.syncedSizes(concat(ignorable, addition)));
        // An unknown tag inside a WAL addition refuses as well.
        assertThrows(IOException.class, () -> ManifestWals.syncedSizes(
                edit(new byte[] {(byte) 0x87, (byte) 0x40, 3, 5, 3, 1})));

        // A torn last edit, cut short or with a damaged checksum, ends the parse with the edits before it.
        byte[] both = concat(addition, later);
        assertEquals(Map.of(5L, 300L, 7L, 300L), ManifestWals.syncedSizes(both));
        assertEquals(Map.of(5L, 300L), ManifestWals.syncedSizes(java.util.Arrays.copyOf(both, both.length - 2)));
        byte[] damaged = both.clone();
        damaged[damaged.length - 2] ^= 1;
        assertEquals(Map.of(5L, 300L), ManifestWals.syncedSizes(damaged));
    }

    /** Review finding S3: an edit that crosses a block boundary is reassembled from its fragments. */
    @Test
    void anEditAcrossABlockBoundaryIsReassembled() throws IOException {
        byte[] payload = {(byte) 0x87, (byte) 0x40, 5, 5, 2, (byte) 0xac, 2, 1};
        // A padding edit of ignorable bytes fills the first block up to 12 bytes before its end.
        int fill = WalFraming.BLOCK_BYTES - 12 - 7;
        byte[] padding = new byte[fill];
        padding[0] = (byte) 0x8a;
        padding[1] = (byte) 0x40;
        int prefixed = fill - 2 - 3;
        padding[2] = (byte) (0x80 | (prefixed & 0x7f));
        padding[3] = (byte) (0x80 | ((prefixed >>> 7) & 0x7f));
        padding[4] = (byte) (prefixed >>> 14);
        byte[] first = record(2, java.util.Arrays.copyOfRange(payload, 0, 5));
        byte[] last = record(4, java.util.Arrays.copyOfRange(payload, 5, payload.length));
        byte[] manifest = concat(edit(padding), first, last);
        assertEquals(WalFraming.BLOCK_BYTES, edit(padding).length + first.length, "the first fragment ends the block");
        assertEquals(Map.of(5L, 300L), ManifestWals.syncedSizes(manifest));
        // A last fragment without its first one ends the parse.
        assertEquals(Map.of(), ManifestWals.syncedSizes(concat(edit(padding), new byte[first.length], last)));
    }

    private static byte[] concat(byte[]... parts) {
        var out = new java.io.ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    /** Writes to two families, flushes one, writes again, and copies the open database. */
    private Path crashAfterAFlushOfOneFamily() throws IOException, RocksDBException {
        Path live = directory.resolve("live");
        Files.createDirectory(live);
        RocksDB.loadLibrary();
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var options = RocksPointStore.writableOptions().setCreateIfMissing(true)
                .setCreateMissingColumnFamilies(true); var family = RocksPointStore.familyOptions();
                var writes = new WriteOptions().setSync(false)) {
            var descriptors = FAMILIES.stream()
                    .map(name -> new ColumnFamilyDescriptor(name.getBytes(StandardCharsets.US_ASCII), family)).toList();
            try (var db = RocksDB.open(options, live.toString(), descriptors, handles)) {
                for (int i = 0; i < 200; i++) {
                    db.put(handles.get(0), writes, key(i), new byte[100]);
                    db.put(handles.get(1), writes, key(i), new byte[100]);
                }
                try (var flush = new FlushOptions().setWaitForFlush(true)) {
                    db.flush(flush, handles.get(1));
                }
                for (int i = 200; i < 400; i++) {
                    db.put(handles.get(0), writes, key(i), new byte[100]);
                }
                Path crashed = directory.resolve("crashed");
                Files.createDirectory(crashed);
                try (var files = Files.list(live)) {
                    for (Path file : files.toList()) {
                        Files.copy(file, crashed.resolve(file.getFileName().toString()));
                    }
                }
                return crashed;
            } finally {
                handles.forEach(ColumnFamilyHandle::close);
            }
        }
    }

    /** One MANIFEST record of the full type holding {@code payload}. */
    private static byte[] edit(byte[] payload) {
        return record(1, payload);
    }

    private static byte[] record(int type, byte[] payload) {
        byte[] record = new byte[7 + payload.length];
        record[4] = (byte) payload.length;
        record[5] = (byte) (payload.length >>> 8);
        record[6] = (byte) type;
        System.arraycopy(payload, 0, record, 7, payload.length);
        var crc = new java.util.zip.CRC32C();
        crc.update(record, 6, 1 + payload.length);
        int value = (int) crc.getValue();
        int masked = ((value >>> 15) | (value << 17)) + 0xa282ead8;
        for (int i = 0; i < 4; i++) {
            record[i] = (byte) (masked >>> (8 * i));
        }
        return record;
    }

    private static byte[] key(int i) {
        return ("key-" + i).getBytes(StandardCharsets.US_ASCII);
    }

    private static long number(Path wal) {
        return Long.parseLong(wal.getFileName().toString().replace(".log", ""));
    }

    private static void flip(Path file, long offset) throws IOException {
        try (var access = new RandomAccessFile(file.toFile(), "rw")) {
            access.seek(offset);
            int value = access.read();
            access.seek(offset);
            access.write(value ^ 0x40);
        }
        assertFalse(Files.size(file) == 0);
    }
}
