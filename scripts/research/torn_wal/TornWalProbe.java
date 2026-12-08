import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;
import org.rocksdb.DBOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WALRecoveryMode;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * M1-04d feasibility probe (research only): what does a read-only open of a RocksDB generation, as the restart's
 * position witness does it, make of a damaged WAL tail?
 *
 * <p>A store writes 50 synchronous batches, each with a position marker and a 1 KiB value, and its files are copied
 * while it is still open, as a crash leaves them: the batches are in the WAL only. Each case damages the newest WAL
 * of a fresh copy, and each WAL recovery mode opens it read-only with paranoid checks. The probe prints whether the
 * open succeeded and which position marker it read. A WAL framing check (ADR 0006 rule 3) then reads each damaged file
 * without RocksDB and says whether the damage is confined to the tail.
 *
 * <p>Run: {@code java --enable-native-access=ALL-UNNAMED -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar
 * scripts/research/torn_wal/TornWalProbe.java <empty work directory>}
 */
public final class TornWalProbe {
    private static final int BATCHES = 50;
    private static final byte[] MARKER = "point-state".getBytes();

    interface Damage {
        void apply(Path wal) throws IOException;
    }

    record Case(String name, Damage damage) {}

    public static void main(String[] args) throws Exception {
        Path work = Path.of(args[0]).toAbsolutePath();
        Files.createDirectories(work);
        RocksDB.loadLibrary();
        Path live = work.resolve("live");
        Path crashed = work.resolve("crashed");
        try (var options = new Options().setCreateIfMissing(true);
                var db = RocksDB.open(options, live.toString());
                var writes = new WriteOptions().setSync(true)) {
            var value = new byte[1024];
            new Random(1).nextBytes(value);
            for (long index = 1; index <= BATCHES; index++) {
                try (var batch = new WriteBatch()) {
                    batch.put(MARKER, ByteBuffer.allocate(Long.BYTES).putLong(index).array());
                    batch.put(("value-" + index).getBytes(), value);
                    db.write(writes, batch);
                }
            }
            copy(live, crashed);
        }
        Path wal = newestWal(crashed);
        long length = Files.size(wal);
        System.out.printf("RocksDB %s, %d synchronous batches, crashed copy WAL %s of %d bytes%n",
                RocksDB.rocksdbVersion(), BATCHES, wal.getFileName(), length);

        var cases = List.of(
                new Case("intact", file -> {}),
                new Case("last record cut short (100 bytes removed)", file -> truncate(file, length - 100)),
                new Case("4 KiB of zeros appended", file -> append(file, new byte[4096])),
                new Case("4 KiB of random bytes appended", file -> {
                    var bytes = new byte[4096];
                    new Random(2).nextBytes(bytes);
                    append(file, bytes);
                }),
                new Case("last 300 bytes zeroed, size kept", file -> overwrite(file, length - 300, new byte[300])),
                new Case("one byte flipped in the middle", file -> flip(file, length / 2)),
                new Case("one byte flipped in the middle, last record cut short", file -> {
                    flip(file, length / 2);
                    truncate(file, length - 100);
                }),
                new Case("one byte flipped in the last record", file -> flip(file, length - 50)),
                // Found by the ADR 0006 review: damage inside the last 32 KiB block, before its last record.
                new Case("one byte flipped at offset 33000, in the last block", file -> flip(file, 33_000)),
                new Case("one byte flipped 5000 bytes before the end", file -> flip(file, length - 5000)),
                new Case("one byte flipped at offset 20000, in the first block", file -> flip(file, 20_000)));
        var modes = List.of(WALRecoveryMode.AbsoluteConsistency, WALRecoveryMode.TolerateCorruptedTailRecords,
                WALRecoveryMode.PointInTimeRecovery, WALRecoveryMode.SkipAnyCorruptedRecords);
        int run = 0;
        for (var damage : cases) {
            System.out.println("\n" + damage.name());
            for (var mode : modes) {
                Path copy = work.resolve("case-" + run++);
                copy(crashed, copy);
                damage.damage().apply(newestWal(copy));
                System.out.printf("  %-28s %s%n", mode, open(copy, mode));
            }
            Path framed = work.resolve("case-" + run++);
            copy(crashed, framed);
            damage.damage().apply(newestWal(framed));
            System.out.printf("  %-28s %s%n", "WAL framing check", framing(newestWal(framed)));
        }
    }

    private static String open(Path directory, WALRecoveryMode mode) {
        try (var options = new DBOptions().setParanoidChecks(true).setWalRecoveryMode(mode);
                var familyOptions = new org.rocksdb.ColumnFamilyOptions()) {
            var handles = new java.util.ArrayList<org.rocksdb.ColumnFamilyHandle>();
            var descriptors = List.of(new org.rocksdb.ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY,
                    familyOptions));
            try (var db = RocksDB.openReadOnly(options, directory.toString(), descriptors, handles)) {
                try {
                    byte[] marker = db.get(MARKER);
                    return (marker == null ? "opened, no marker" : "opened, marker at position "
                            + ByteBuffer.wrap(marker).getLong()) + ", last sequence " + db.getLatestSequenceNumber();
                } finally {
                    handles.forEach(org.rocksdb.ColumnFamilyHandle::close);
                }
            }
        } catch (RocksDBException failure) {
            String message = String.valueOf(failure.getMessage());
            return "refused: " + (message.length() > 110 ? message.substring(0, 110) + "..." : message);
        }
    }

    private static final int BLOCK = 32 * 1024;

    /**
     * Reads the WAL's own framing (32 KiB blocks of records with a masked CRC32C over type and payload, RocksDB
     * db/log_format.h) without RocksDB. Walks the records to the first one that is not intact, then looks at every
     * later offset for an intact record. Damage is confined to the tail only if there is none.
     */
    private static String framing(Path wal) throws IOException {
        byte[] data = Files.readAllBytes(wal);
        int firstBad = -1;
        int offset = 0;
        while (offset < data.length) {
            int blockEnd = Math.min((offset / BLOCK + 1) * BLOCK, data.length);
            if (blockEnd - offset < 7) {
                offset = blockEnd; // the block's zero trailer
                continue;
            }
            int length = intactRecord(data, offset, blockEnd);
            if (length < 0) {
                firstBad = offset;
                break;
            }
            offset += length;
        }
        if (firstBad < 0) {
            return "no damage";
        }
        for (int at = firstBad + 1; at + 7 <= data.length; at++) {
            if (intactRecord(data, at, Math.min((at / BLOCK + 1) * BLOCK, data.length)) > 0) {
                return "refuse: damage at " + firstBad + " before an intact record at " + at;
            }
        }
        return "tail only: damage from " + firstBad + " of " + data.length;
    }

    /** The size of the intact record at {@code at}, header included, or -1. */
    private static int intactRecord(byte[] data, int at, int blockEnd) {
        if (at + 7 > blockEnd) {
            return -1;
        }
        int type = data[at + 6] & 0xff;
        int header;
        if (type >= 1 && type <= 4 || type == 9 || type == 10) {
            header = 7;
        } else if (type >= 5 && type <= 8 || type == 11) {
            header = 11; // recyclable records also cover the log number
        } else {
            return -1;
        }
        int length = (data[at + 4] & 0xff) | (data[at + 5] & 0xff) << 8;
        if (at + header + length > blockEnd) {
            return -1;
        }
        var crc = new java.util.zip.CRC32C();
        crc.update(data, at + 6, header - 6 + length);
        int value = (int) crc.getValue();
        int masked = ((value >>> 15) | (value << 17)) + 0xa282ead8;
        int stored = (data[at] & 0xff) | (data[at + 1] & 0xff) << 8 | (data[at + 2] & 0xff) << 16
                | (data[at + 3] & 0xff) << 24;
        return masked == stored ? header + length : -1;
    }

    private static Path newestWal(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .max(Comparator.comparing(path -> path.getFileName().toString()))
                    .orElseThrow(() -> new IOException("No WAL in " + directory));
        }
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

    private static void append(Path file, byte[] bytes) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(raf.length());
            raf.write(bytes);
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
