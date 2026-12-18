package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR 0006 decisions 1 and 3, as ADR 0010 decision 4 amends decision 3, through {@link PointRecoveryWitness}, one test
 * per damage shape of the torn WAL probe (docs/research/2026-12-08-storage-failure-restart.md). A store writes batches
 * without a sync and its files are copied while it is still open, as a crash leaves them; each test damages the copy's
 * active WAL, which no MANIFEST size covers, and reads it as a witness. Damage below a recorded synced size is in
 * {@link ManifestWalsTest}.
 */
class PointRecoveryWitnessTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[] {
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});
    private static final long TERM = 3;
    /** Enough positions for a WAL of more than one 32 KiB block. */
    private static final int LAST = 599;

    @TempDir
    static Path shared;

    private static Path crashed;

    @TempDir
    Path directory;

    @BeforeAll
    static void writeAndCrash() throws IOException {
        crashed = shared.resolve("crashed");
        try (var store = RocksPointStore.create(shared.resolve("live"), INCARNATION)) {
            for (long index = 0; index <= LAST; index++) {
                store.advance(TERM, index);
            }
            copy(shared.resolve("live"), crashed);
        }
        assertTrue(Files.size(newestWal(crashed)) > WalFraming.BLOCK_BYTES + 5_000,
                "the WAL spans more than one block: " + Files.size(newestWal(crashed)));
    }

    @Test
    void anIntactGenerationGivesItsLastPosition() throws IOException {
        Path voter = voterWithGenesis();
        assertEquals(List.of(position(LAST)), PointRecoveryWitness.load(voter, INCARNATION));
        assertInstanceOf(WalFraming.Verdict.Intact.class, WalFraming.check(voter.resolve("points")));
    }

    @Test
    void aLastRecordCutShortGivesTheLastIntactPosition() throws IOException {
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        truncate(wal, Files.size(wal) - 20);
        assertEquals(List.of(position(LAST - 1)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void aHeaderCutShortGivesTheLastIntactPosition() throws IOException {
        // Review finding: a power loss may keep only the page before the boundary that the last header crosses.
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        int last = lastRecordStart(Files.readAllBytes(wal));
        for (int kept = 1; kept < 7; kept++) {
            Path copy = Files.createDirectory(directory.resolve("cut-" + kept));
            copy(voter.resolve("points"), copy.resolve("points"));
            truncate(newestWal(copy.resolve("points")), last + kept);
            assertEquals(List.of(position(LAST - 1)), PointRecoveryWitness.load(copy, INCARNATION), kept + " bytes");
        }
    }

    @Test
    void aFirstFragmentLostBeforeItsIntactLastFragmentIsATornTail() throws IOException {
        // Review finding: the pages of a last batch that spans blocks may survive out of order.
        var wal = new java.io.ByteArrayOutputStream();
        while (wal.size() + 1007 <= WalFraming.BLOCK_BYTES - 100) {
            wal.write(record(1, 1000));
        }
        int first = wal.size();
        wal.write(record(2, WalFraming.BLOCK_BYTES - first - 7));
        int lastFragment = wal.size();
        assertEquals(WalFraming.BLOCK_BYTES, lastFragment);
        wal.write(record(4, 500));
        byte[] data = wal.toByteArray();
        Path generation = Files.createDirectory(directory.resolve("fragments"));
        Files.write(generation.resolve("000007.log"), data);
        assertInstanceOf(WalFraming.Verdict.Intact.class, WalFraming.check(generation, Map.of()));

        java.util.Arrays.fill(data, first, lastFragment, (byte) 0);
        Files.write(generation.resolve("000007.log"), data);
        var tail = assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(generation, Map.of()));
        assertEquals(first, tail.offset());

        var withLaterBatch = new java.io.ByteArrayOutputStream();
        withLaterBatch.write(data);
        withLaterBatch.write(record(1, 100));
        Files.write(generation.resolve("000007.log"), withLaterBatch.toByteArray());
        // ADR 0010 decision 4: an intact later batch after the damage is part of the unsynced tail, unless the
        // MANIFEST records the file as synced past the damage.
        assertEquals(first, assertInstanceOf(WalFraming.Verdict.Prefix.class,
                WalFraming.check(generation, Map.of())).offset());
        assertInstanceOf(WalFraming.Verdict.Damaged.class,
                WalFraming.check(generation, Map.of(7L, (long) withLaterBatch.size())));
    }

    @Test
    void aFragmentedBatchWithoutItsLastFragmentIsATornTail() throws IOException {
        // M1-04f finding: a large batch whose write failed with ENOSPC kept intact first and middle fragments only.
        var wal = new java.io.ByteArrayOutputStream();
        wal.write(record(1, 1000));
        int first = wal.size();
        wal.write(record(2, WalFraming.BLOCK_BYTES - first - 7));
        wal.write(record(3, WalFraming.BLOCK_BYTES - 7));
        Path generation = Files.createDirectory(directory.resolve("unfinished"));
        Files.write(generation.resolve("000007.log"), wal.toByteArray());
        assertEquals(first, WalFraming.firstNotIntact(wal.toByteArray()));
        var tail = assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(generation, Map.of()));
        assertEquals(first, tail.offset());

        // The same batch in an older file that a newer one follows is the start of the unsynced tail (ADR 0010
        // decision 4), and damage once the MANIFEST records the older file as synced.
        Files.write(generation.resolve("000009.log"), record(1, 100));
        assertEquals(first, assertInstanceOf(WalFraming.Verdict.Prefix.class,
                WalFraming.check(generation, Map.of())).offset());
        assertInstanceOf(WalFraming.Verdict.Damaged.class,
                WalFraming.check(generation, Map.of(7L, (long) wal.size())));
        Files.delete(generation.resolve("000009.log"));

        // A fragment out of sequence is not intact: below a synced size it is damage.
        var outOfSequence = new java.io.ByteArrayOutputStream();
        outOfSequence.write(record(1, 1000));
        int stray = outOfSequence.size();
        outOfSequence.write(record(3, 100));
        outOfSequence.write(record(1, 100));
        Files.write(generation.resolve("000007.log"), outOfSequence.toByteArray());
        assertEquals(stray, assertInstanceOf(WalFraming.Verdict.Prefix.class,
                WalFraming.check(generation, Map.of())).offset());
        assertInstanceOf(WalFraming.Verdict.Damaged.class,
                WalFraming.check(generation, Map.of(7L, (long) outOfSequence.size())));

        // A full record or a metadata record inside the unfinished batch ends it unfinished.
        for (int type : new int[] {1, 9}) {
            var restarted = new java.io.ByteArrayOutputStream();
            restarted.write(wal.toByteArray());
            restarted.write(record(type, 100));
            Files.write(generation.resolve("000007.log"), restarted.toByteArray());
            assertEquals(first, assertInstanceOf(WalFraming.Verdict.Prefix.class,
                    WalFraming.check(generation, Map.of()), "type " + type).offset());
            assertInstanceOf(WalFraming.Verdict.Damaged.class,
                    WalFraming.check(generation, Map.of(7L, (long) restarted.size())), "type " + type);
        }

        // A cut inside the middle fragment, off any block boundary, is a torn tail from the first fragment.
        Files.write(generation.resolve("000007.log"), java.util.Arrays.copyOf(wal.toByteArray(),
                WalFraming.BLOCK_BYTES + 5_000));
        assertEquals(first, assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(generation, Map.of()))
                .offset());
    }

    @Test
    void aRecordInsideTheValueOfAnUnfinishedBatchIsNotALaterBatch() throws IOException {
        // M1-04f review: an intact fragment's payload is a client's value and may hold bytes that frame a record.
        var wal = new java.io.ByteArrayOutputStream();
        wal.write(record(1, 1000));
        int first = wal.size();
        byte[] planted = record(1, 50);
        byte[] fragment = record(2, WalFraming.BLOCK_BYTES - first - 7);
        System.arraycopy(planted, 0, fragment, 100, planted.length);
        reseal(fragment, 0, fragment.length);
        wal.write(fragment);
        Path generation = Files.createDirectory(directory.resolve("planted"));
        Files.write(generation.resolve("000007.log"), wal.toByteArray());
        assertEquals(first, assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(generation, Map.of()))
                .offset());
    }

    @Test
    void aLargeBatchCutBeforeItsLastFragmentGivesTheLastIntactPosition() throws IOException {
        Path live = directory.resolve("large-live");
        Path voter = Files.createDirectory(directory.resolve("large"));
        try (var store = RocksPointStore.create(live, INCARNATION)) {
            store.apply(TERM, 0, new PointCommand.Bootstrap(INCARNATION, PointFaultCluster.NOW));
            store.apply(TERM, 1, new PointCommand.Put(ByteString.copyFromUtf8("small"), ByteString.copyFromUtf8("v"),
                    INCARNATION, PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1), PointFaultCluster.NOW));
            store.apply(TERM, 2, new PointCommand.Put(ByteString.copyFromUtf8("large"),
                    ByteString.copyFrom(new byte[3 * WalFraming.BLOCK_BYTES]), INCARNATION,
                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, 2), PointFaultCluster.NOW));
            copy(live, voter.resolve("points"));
        }
        Path wal = newestWal(voter.resolve("points"));
        byte[] data = Files.readAllBytes(wal);
        int last = lastRecordStart(data);
        assertEquals(4, data[last + 6], "the large batch ends with a last fragment");
        truncate(wal, last);
        assertEquals(List.of(position(1)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void aZeroedTailWithItsSizeKeptGivesTheLastIntactPosition() throws IOException {
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        overwrite(wal, Files.size(wal) - 30, new byte[30]);
        assertEquals(List.of(position(LAST - 1)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void aFlipInTheLastRecordGivesTheLastIntactPosition() throws IOException {
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        flip(wal, Files.size(wal) - 10);
        assertEquals(List.of(position(LAST - 1)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void randomBytesAppendedAfterTheLastRecordKeepTheLastPosition() throws IOException {
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        var bytes = new byte[4096];
        new java.util.Random(2).nextBytes(bytes);
        overwrite(wal, Files.size(wal), bytes);
        assertEquals(List.of(position(LAST)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void damageInTheMiddleOfTheActiveWalGivesThePrefixBeforeIt() throws IOException {
        // ADR 0010 decision 4: the store writes without a sync, so its pages may persist out of order; the intact
        // records after the damage are part of the unsynced tail.
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        flip(wal, Files.size(wal) / 2);
        assertPrefix(voter);
    }

    @Test
    void damageInTheLastBlockBeforeAnIntactRecordGivesThePrefixBeforeIt() throws IOException {
        // RocksDB's reader skips the rest of a block after a bad record (review finding D1).
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        assertTrue(Files.size(wal) - 5_000 > WalFraming.BLOCK_BYTES, "the flip lies in the last block");
        flip(wal, Files.size(wal) - 5_000);
        assertPrefix(voter);
    }

    @Test
    void damageInTheMiddleWithTheLastRecordCutShortGivesThePrefixBeforeIt() throws IOException {
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        flip(wal, Files.size(wal) / 2);
        truncate(wal, Files.size(wal) - 20);
        assertPrefix(voter);
    }

    @Test
    void damageBelowARecordedSyncedSizeRefuses() throws IOException {
        Path voter = voterWithGenesis();
        Path generation = voter.resolve("points");
        Path wal = newestWal(generation);
        long number = Long.parseLong(wal.getFileName().toString().replace(".log", ""));
        long size = Files.size(wal);
        flip(wal, size / 2);
        var verdict = assertInstanceOf(WalFraming.Verdict.Damaged.class,
                WalFraming.check(generation, Map.of(number, size)));
        assertTrue(verdict.reason().contains("below its synced size"), verdict::toString);
        flip(wal, size / 2); // intact again, but shorter than its synced size
        truncate(wal, size - 20);
        verdict = assertInstanceOf(WalFraming.Verdict.Damaged.class, WalFraming.check(generation, Map.of(number, size)));
        assertTrue(verdict.reason().contains("less than its synced size"), verdict::toString);
    }

    @Test
    void anUnknownRecordTypeCountsAsDamage() throws IOException {
        Path wal = Files.copy(newestWal(crashed), directory.resolve("000001.log"));
        byte[] data = Files.readAllBytes(wal);
        int middle = recordStartNear(data, data.length / 2);
        int length = (data[middle + 4] & 0xff) | (data[middle + 5] & 0xff) << 8;
        data[middle + 6] = 0x7f;
        reseal(data, middle, 7 + length);
        Files.write(wal, data);
        assertEquals(middle, WalFraming.firstNotIntact(data), "an otherwise valid record of unknown type stops the walk");
        assertEquals(middle, assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(directory, Map.of()))
                .offset());
        assertInstanceOf(WalFraming.Verdict.Damaged.class, WalFraming.check(directory, Map.of(1L, (long) data.length)),
                "below a synced size an unknown type is damage");
    }

    @Test
    void aDamagedManifestRefuses() throws IOException {
        Path voter = voterWithGenesis();
        Path generation = voter.resolve("points");
        Path manifest;
        try (Stream<Path> files = Files.list(generation)) {
            manifest = files.filter(path -> path.getFileName().toString().startsWith("MANIFEST-")).findFirst()
                    .orElseThrow();
        }
        flip(manifest, Files.size(manifest) / 2);
        Path wal = newestWal(generation);
        truncate(wal, Files.size(wal) - 20);
        assertThrows(IOException.class, () -> PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void anUnreadableWalRefuses() throws IOException {
        Path voter = voterWithGenesis();
        Path wal = newestWal(voter.resolve("points"));
        truncate(wal, Files.size(wal) - 20);
        Files.setPosixFilePermissions(wal, PosixFilePermissions.fromString("---------"));
        try {
            assertThrows(IOException.class, () -> PointRecoveryWitness.load(voter, INCARNATION));
        } finally {
            Files.setPosixFilePermissions(wal, PosixFilePermissions.fromString("rw-------"));
        }
    }

    @Test
    void theLedgerReplacesTheGenesisAndMustNotBeLost() throws IOException {
        Path voter = Files.createDirectory(directory.resolve("voter"));
        var refused = assertThrows(IOException.class, () -> PointRecoveryWitness.read(voter, INCARNATION));
        assertTrue(refused.getMessage().contains("neither a witness ledger nor its genesis"), refused::toString);
        WitnessLedger.write(voter, INCARNATION, List.of(position(9), position(4), position(9)));
        assertEquals(List.of(position(4), position(9)), PointRecoveryWitness.load(voter, INCARNATION));
        copy(crashed, voter.resolve(StoreGenerations.REPLAY_PREFIX + "a"));
        var loaded = PointRecoveryWitness.read(voter, INCARNATION);
        assertEquals(List.of(position(4), position(9), position(LAST)), loaded.positions());
        assertEquals(1, loaded.generations().size());
    }

    @Test
    void aDamagedLedgerRefuses() throws IOException {
        Path voter = Files.createDirectory(directory.resolve("voter"));
        WitnessLedger.write(voter, INCARNATION, List.of(position(4)));
        Path ledger = voter.resolve(WitnessLedger.FILE);
        byte[] original = Files.readAllBytes(ledger);
        for (int at : new int[] {0, 9, original.length - 20, original.length - 1}) {
            byte[] damaged = original.clone();
            damaged[at] ^= 0x01;
            Files.write(ledger, damaged);
            assertThrows(IOException.class, () -> PointRecoveryWitness.read(voter, INCARNATION), "flip at " + at);
        }
        Files.write(ledger, java.util.Arrays.copyOf(original, original.length - 1));
        assertThrows(IOException.class, () -> PointRecoveryWitness.read(voter, INCARNATION));
        Files.write(ledger, original);
        var other = ByteString.copyFrom(new byte[16]);
        assertThrows(IOException.class, () -> WitnessLedger.read(voter, other));
        assertEquals(List.of(position(4)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    @Test
    void aLedgerRejectsTwoTermsAtOneIndexAndKeepsTheHighestPositions() throws IOException {
        Path voter = Files.createDirectory(directory.resolve("voter"));
        assertThrows(IOException.class, () -> WitnessLedger.write(voter, INCARNATION,
                List.of(new PointRecoveryWitness.Position(1, 5), new PointRecoveryWitness.Position(2, 5))));
        var many = new java.util.ArrayList<PointRecoveryWitness.Position>();
        for (long index = 0; index < WitnessLedger.MAX_POSITIONS + 10; index++) {
            many.add(position(index));
        }
        WitnessLedger.write(voter, INCARNATION, many);
        var kept = WitnessLedger.read(voter, INCARNATION).orElseThrow();
        assertEquals(WitnessLedger.MAX_POSITIONS, kept.size());
        assertEquals(position(10), kept.getFirst());
        assertEquals(position(WitnessLedger.MAX_POSITIONS + 9), kept.getLast());
    }

    @Test
    void retirementRenamesFirstAndLeftoversAreRemoved() throws IOException {
        Path voter = Files.createDirectory(directory.resolve("voter"));
        Path generation = voter.resolve(StoreGenerations.REPLAY_PREFIX + "a");
        copy(crashed, generation);
        StoreGenerations.retire(voter, generation);
        assertFalse(Files.exists(generation));
        // A stop during a retirement's deletion, and during a ledger write.
        copy(crashed, voter.resolve(StoreGenerations.RETIRED_PREFIX + "b"));
        Files.delete(newestWal(voter.resolve(StoreGenerations.RETIRED_PREFIX + "b")));
        Files.write(voter.resolve(WitnessLedger.TEMP), new byte[] {1, 2, 3});
        StoreGenerations.removeLeftovers(voter);
        try (Stream<Path> entries = Files.list(voter)) {
            assertEquals(List.of(), entries.toList());
        }
    }

    private Path voterWithGenesis() throws IOException {
        Path voter = Files.createDirectory(directory.resolve("voter"));
        copy(crashed, voter.resolve("points"));
        return voter;
    }

    /**
     * The witness of a generation whose active WAL is damaged is the position of the last intact record before the
     * damage: each batch of the shared store applies one index, batch {@code i} index {@code i}, and a batch that crosses a
     * block boundary is split into a first and a last fragment.
     */
    /**
     * ADR 0010 decision 4 on RocksDB itself (review finding S2): a memtable switch closes a WAL file that no sync
     * covered, because the flush that would sync it has not run, and a newer WAL file follows. Damage in the closed file
     * ends the unsynced tail there: the check accepts the prefix before it, and PointInTimeRecovery returns that
     * prefix, without "SST file is ahead of WALs" and without the newer file's batches.
     */
    @Test
    void damageInAClosedUnsyncedWalGivesThePrefixBeforeItDespiteANewerFile() throws Exception {
        Path live = directory.resolve("switch-live");
        Path voter = Files.createDirectory(directory.resolve("switch"));
        int first = 200;
        try (var store = RocksPointStore.create(live, INCARNATION)) {
            for (long index = 0; index < first; index++) {
                store.advance(TERM, index);
            }
            var db = (org.rocksdb.RocksDB) field(store, "db");
            db.pauseBackgroundWork();
            try (var flush = new org.rocksdb.FlushOptions().setWaitForFlush(false).setAllowWriteStall(true)) {
                db.flush(flush, (org.rocksdb.ColumnFamilyHandle) field(store, "metadata"));
            }
            for (long index = first; index < 2L * first; index++) {
                store.advance(TERM, index);
            }
            copy(live, voter.resolve("points"));
            db.continueBackgroundWork();
        }
        Path generation = voter.resolve("points");
        List<Path> wals = WalFraming.walFiles(generation);
        assertEquals(2, wals.size(), wals::toString);
        assertEquals(Map.of(), ManifestWals.syncedSizes(generation), "no sync covered the closed file");
        Path closed = wals.getFirst();
        byte[] data = Files.readAllBytes(closed);
        flip(closed, data.length / 2);
        var verdict = assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(generation));
        assertEquals(closed, verdict.file());
        int batches = completeBatchesBefore(data, verdict.offset());
        assertTrue(batches > 0 && batches < first, "the damage lies inside the closed file: " + batches);
        assertEquals(List.of(position(batches - 1)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    private static Object field(Object owner, String name) throws ReflectiveOperationException {
        var field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    /** The batches that full records and last fragments complete before {@code offset}, all intact. */
    private static int completeBatchesBefore(byte[] data, long offset) {
        int batches = 0;
        for (int at = 0; at < offset; ) {
            int blockEnd = (int) Math.min((long) (at / WalFraming.BLOCK_BYTES + 1) * WalFraming.BLOCK_BYTES,
                    data.length);
            if (blockEnd - at < 7) {
                at = blockEnd;
                continue;
            }
            int type = data[at + 6];
            at += WalFraming.intactRecord(data, at, blockEnd);
            if (type == 1 || type == 4) {
                batches++;
            }
        }
        return batches;
    }

    private static void assertPrefix(Path voter) throws IOException {
        Path wal = newestWal(voter.resolve("points"));
        var verdict = assertInstanceOf(WalFraming.Verdict.Prefix.class, WalFraming.check(voter.resolve("points")));
        int intact = completeBatchesBefore(Files.readAllBytes(wal), verdict.offset());
        assertTrue(intact > 0 && intact <= LAST, "the damage lies inside the WAL: " + intact);
        assertEquals(List.of(position(intact - 1)), PointRecoveryWitness.load(voter, INCARNATION));
    }

    private static PointRecoveryWitness.Position position(long index) {
        return new PointRecoveryWitness.Position(TERM, index);
    }

    /** The start of an intact record at or after {@code from}. */
    private static int recordStartNear(byte[] data, int from) {
        int offset = 0;
        while (true) {
            int blockEnd = (int) Math.min((long) (offset / WalFraming.BLOCK_BYTES + 1) * WalFraming.BLOCK_BYTES,
                    data.length);
            if (blockEnd - offset < 7) {
                offset = blockEnd;
                continue;
            }
            int length = WalFraming.intactRecord(data, offset, blockEnd);
            assertTrue(length > 0, "an intact record at " + offset);
            if (offset >= from) {
                return offset;
            }
            offset += length;
        }
    }

    /** A legacy WAL record of {@code type} with a payload of {@code length} bytes and a valid checksum. */
    private static byte[] record(int type, int length) {
        byte[] bytes = new byte[7 + length];
        java.util.Arrays.fill(bytes, 7, bytes.length, (byte) 0x5a);
        bytes[4] = (byte) length;
        bytes[5] = (byte) (length >>> 8);
        bytes[6] = (byte) type;
        reseal(bytes, 0, bytes.length);
        return bytes;
    }

    /** The start of the last intact record. */
    private static int lastRecordStart(byte[] data) {
        int offset = 0;
        int last = -1;
        while (offset < data.length) {
            int blockEnd = (int) Math.min((long) (offset / WalFraming.BLOCK_BYTES + 1) * WalFraming.BLOCK_BYTES,
                    data.length);
            if (blockEnd - offset < 7) {
                offset = blockEnd;
                continue;
            }
            int length = WalFraming.intactRecord(data, offset, blockEnd);
            assertTrue(length > 0, "an intact record at " + offset);
            last = offset;
            offset += length;
        }
        return last;
    }

    /** Recomputes the masked CRC32C of the legacy record at {@code at}. */
    private static void reseal(byte[] data, int at, int size) {
        var crc = new java.util.zip.CRC32C();
        crc.update(data, at + 6, size - 6);
        int value = (int) crc.getValue();
        int masked = ((value >>> 15) | (value << 17)) + 0xa282ead8;
        for (int i = 0; i < 4; i++) {
            data[at + i] = (byte) (masked >>> (8 * i));
        }
    }

    private static Path newestWal(Path generation) throws IOException {
        return WalFraming.walFiles(generation).getLast();
    }

    private static void copy(Path from, Path to) throws IOException {
        Files.createDirectories(to);
        try (Stream<Path> files = Files.list(from)) {
            for (Path file : files.toList()) {
                if (!file.getFileName().toString().equals("LOCK")) {
                    Files.copy(file, to.resolve(file.getFileName()), StandardCopyOption.COPY_ATTRIBUTES);
                }
            }
        }
    }

    private static void truncate(Path file, long length) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.setLength(length);
        }
    }

    private static void overwrite(Path file, long offset, byte[] bytes) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(offset);
            raf.write(bytes);
        }
    }

    private static void flip(Path file, long offset) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(offset);
            int value = raf.read();
            raf.seek(offset);
            raf.write(value ^ 0xff);
        }
    }
}
