package io.github.sefamertkaya.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;

/**
 * Reads the record framing of a store generation's RocksDB WAL files without RocksDB (ADR 0006 decision 3, amended by
 * ADR 0010 decision 4). A WAL file is a sequence of 32 KiB blocks of records. Each record has a masked CRC32C over its
 * type and payload, a length and a type ({@code db/log_format.h} of RocksDB 9.10.0); the last bytes of a block that
 * cannot hold a header are padding.
 *
 * <p>The store writes its batches without a sync and syncs its WAL only at defined points (ADR 0010 decision 2), so a
 * power loss can leave any number of unsynced batches, in any WAL file that was not synced, with their pages persisted
 * in any order. The MANIFEST records the synced size of each closed WAL file ({@link ManifestWals}). The check
 * therefore requires every WAL file to hold complete, intact batches up to its recorded synced size, and accepts the
 * prefix of complete batches before the first record that is not intact, in WAL order; what follows it, intact or not,
 * is the unsynced tail that RocksDB's point-in-time recovery drops. A header cut short at the end of the file is not
 * intact, and neither is a fragmented batch whose last fragment the file does not hold. A record type this class does
 * not know counts as not intact, so a format change fails closed below a synced size. The check is tied to the pinned
 * RocksDB release; an upgrade must re-run {@code scripts/research/torn_wal/TornWalProbe.java}.
 */
final class WalFraming {
    static final int BLOCK_BYTES = 32 * 1024;
    private static final int LEGACY_HEADER = 7;
    private static final int RECYCLABLE_HEADER = 11;
    private static final int MASK_DELTA = 0xa282ead8;
    private static final Pattern WAL = Pattern.compile("[0-9]+\\.log");

    /** What the framing of a generation's WAL files shows. */
    sealed interface Verdict {
        /** Every WAL file is intact. The damage RocksDB reported lies elsewhere. */
        record Intact() implements Verdict {}

        /**
         * The first record that is not intact lies in {@code file} at {@code offset}, at or after the file's synced
         * size, and every file holds intact batches up to its synced size. The witness is the prefix before it.
         */
        record Prefix(Path file, long offset, long length) implements Verdict {}

        /** Damage below a recorded synced size, or a WAL file that is not a regular file. */
        record Damaged(String reason) implements Verdict {}
    }

    private WalFraming() {}

    /** Checks {@code generation} against the synced sizes its MANIFEST records. */
    static Verdict check(Path generation) throws IOException {
        return check(generation, ManifestWals.syncedSizes(generation));
    }

    /** Checks {@code generation} against {@code synced}, the synced size of each WAL file by number. */
    static Verdict check(Path generation, Map<Long, Long> synced) throws IOException {
        Verdict.Prefix first = null;
        for (Path file : walFiles(generation)) {
            if (!Files.isRegularFile(file, NOFOLLOW_LINKS)) {
                return new Verdict.Damaged("WAL " + file.getFileName() + " is not a regular file");
            }
            byte[] data = Files.readAllBytes(file);
            long size = synced.getOrDefault(number(file), 0L);
            if (data.length < size) {
                return new Verdict.Damaged("WAL " + file.getFileName() + " holds " + data.length
                        + " bytes, less than its synced size " + size);
            }
            var walk = walk(data);
            if (walk == null) {
                continue;
            }
            if (walk.damage() < size) {
                return new Verdict.Damaged("WAL " + file.getFileName() + " is damaged at " + walk.damage()
                        + ", below its synced size " + size);
            }
            if (first == null) {
                first = new Verdict.Prefix(file, walk.damage(), data.length);
            }
        }
        return first == null ? new Verdict.Intact() : first;
    }

    static long number(Path wal) {
        return Long.parseLong(wal.getFileName().toString().replace(".log", ""));
    }

    /**
     * Where the walk from the start of a WAL file stopped. {@code damage} is the first offset that is not intact: the
     * first fragment of an unfinished batch, or else the record that is not intact. {@code stop} is where the walk
     * ended, the end of the file for a batch it ends inside.
     */
    record Walk(int damage, int stop) {}

    /** The offset of the first record that is not intact, or -1 if every record is (see {@link #walk}). */
    static int firstNotIntact(byte[] data) {
        var walk = walk(data);
        return walk == null ? -1 : walk.damage();
    }

    /**
     * Walks the records from the start; null if every record and every batch is intact. A batch split into fragments
     * is intact only as a whole: a file that ends before its last fragment, as when a write of a large batch fails
     * part way (M1-04f finding), or a record out of sequence leaves it unfinished.
     */
    static Walk walk(byte[] data) {
        int offset = 0;
        int batch = -1; // the first fragment of an unfinished batch
        while (offset < data.length) {
            int blockEnd = blockEnd(offset, data.length);
            if (blockEnd - offset < LEGACY_HEADER) {
                if (blockEnd == data.length && blockEnd % BLOCK_BYTES != 0) {
                    // a header cut short at the end of the file, not a block trailer
                    return new Walk(batch >= 0 ? batch : offset, offset);
                }
                offset = blockEnd; // the block's trailer
                continue;
            }
            int length = intactRecord(data, offset, blockEnd);
            if (length < 0) {
                return new Walk(batch >= 0 ? batch : offset, offset);
            }
            switch (data[offset + 6] & 0xff) {
                case 3, 7 -> { // a middle fragment
                    if (batch < 0) {
                        return new Walk(offset, offset);
                    }
                }
                case 4, 8 -> { // a last fragment
                    if (batch < 0) {
                        return new Walk(offset, offset);
                    }
                    batch = -1;
                }
                default -> {
                    // A full record, a first fragment or a metadata record starts something new, which RocksDB never
                    // does inside a batch.
                    if (batch >= 0) {
                        return new Walk(batch, offset);
                    }
                    if ((data[offset + 6] & 0xff) == 2 || (data[offset + 6] & 0xff) == 6) {
                        batch = offset;
                    }
                }
            }
            offset += length;
        }
        return batch >= 0 ? new Walk(batch, data.length) : null;
    }

    private static int blockEnd(int offset, int length) {
        return (int) Math.min((long) (offset / BLOCK_BYTES + 1) * BLOCK_BYTES, length);
    }

    /** The size of the intact record at {@code at}, header included, or -1. */
    static int intactRecord(byte[] data, int at, int blockEnd) {
        if (at + LEGACY_HEADER > blockEnd) {
            return -1;
        }
        int type = data[at + 6] & 0xff;
        int header;
        if (type >= 1 && type <= 4 || type == 9 || type == 10) {
            header = LEGACY_HEADER;
        } else if (type >= 5 && type <= 8 || type == 11) {
            header = RECYCLABLE_HEADER; // the checksum also covers the log number
        } else {
            return -1;
        }
        int length = (data[at + 4] & 0xff) | (data[at + 5] & 0xff) << 8;
        if (at + header + length > blockEnd) {
            return -1;
        }
        var crc = new CRC32C();
        crc.update(data, at + 6, header - 6 + length);
        int value = (int) crc.getValue();
        int masked = ((value >>> 15) | (value << 17)) + MASK_DELTA;
        int stored = (data[at] & 0xff) | (data[at + 1] & 0xff) << 8 | (data[at + 2] & 0xff) << 16
                | (data[at + 3] & 0xff) << 24;
        return masked == stored ? header + length : -1;
    }

    /** The WAL files of a generation, oldest first. */
    static List<Path> walFiles(Path generation) throws IOException {
        var files = new ArrayList<Path>();
        try (var entries = Files.newDirectoryStream(generation)) {
            for (Path file : entries) {
                if (WAL.matcher(file.getFileName().toString()).matches()) {
                    files.add(file);
                }
            }
        }
        files.sort(Comparator.comparingLong(file -> Long.parseLong(file.getFileName().toString().replace(".log", ""))));
        return files;
    }
}
