import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.IntPredicate;
import org.rocksdb.Checkpoint;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.LiveFileMetaData;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.TablePropertiesCollectorFactory;
import org.rocksdb.WriteOptions;

/**
 * M1-24: does the space of deleted values return when the store goes idle after the Deletes, with the point store's
 * RocksDB options (the defaults)? And what do the candidate ways to start a compaction cost?
 *
 * <p>Each case fills a store with 1 MiB random values, takes a checkpoint, deletes some keys, takes a checkpoint as the
 * last capture at the last applied index does, waits, and takes one more at the same position ("recapture") while
 * dropping the older one. It prints the live table bytes and the bytes that live and checkpoint hold together.
 *
 * <p>Run: {@code java -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar
 * scripts/research/DeletedSpaceProbe.java <empty directory>}
 */
public class DeletedSpaceProbe {
    private static final int MIB = 1 << 20;
    private static final int VALUE = MIB - 1024;

    private enum Way { NONE, COLLECTOR, FILES_WITH_DELETES, FULL }

    public static void main(String[] args) throws Exception {
        RocksDB.loadLibrary();
        Path root = Path.of(args[0]);
        System.out.println("case                          way                 filled  after-deletes  after-idle  "
                + "+recapture  written  seconds");
        for (Way way : Way.values()) {
            run(root, "all of 100 values", way, 100, i -> true);
            run(root, "all of 400 values", way, 400, i -> true);
            run(root, "every 5th of 400", way, 400, i -> i % 5 == 0);
            run(root, "first 40 of 400", way, 400, i -> i < 40);
        }
    }

    private static void run(Path root, String name, Way way, int values, IntPredicate deleted) throws Exception {
        Path directory = root.resolve(name.replace(' ', '-') + "-" + way);
        Files.createDirectories(directory);
        Path live = directory.resolve("live");
        var factory = TablePropertiesCollectorFactory.NewCompactOnDeletionCollectorFactory(128, 16, 0.25);
        try (var options = new Options().setCreateIfMissing(true); var writes = new WriteOptions();
                var statistics = new org.rocksdb.Statistics()) {
            options.setStatistics(statistics);
            if (way == Way.COLLECTOR) {
                options.setTablePropertiesCollectorFactory(List.of(factory));
            }
            try (var db = RocksDB.open(options, live.toString())) {
                var random = new Random(1);
                byte[] value = new byte[VALUE];
                for (int i = 0; i < values; i++) {
                    random.nextBytes(value);
                    db.put(writes, key(i), value);
                }
                checkpoint(db, directory.resolve("image-1"));
                settle(db);
                long filled = tables(live);
                for (int i = 0; i < values; i++) {
                    if (deleted.test(i)) {
                        db.delete(writes, key(i));
                    }
                }
                checkpoint(db, directory.resolve("image-2"));
                delete(directory.resolve("image-1"));
                long afterDeletes = tables(live);
                long before = written(statistics);
                long started = System.nanoTime();
                switch (way) {
                    case NONE, COLLECTOR -> Thread.sleep(3000);
                    case FILES_WITH_DELETES -> compactFilesWithDeletes(db);
                    case FULL -> {
                        try (var range = new CompactRangeOptions().setExclusiveManualCompaction(false)) {
                            db.compactRange(db.getDefaultColumnFamily(), null, null, range);
                        }
                    }
                }
                settle(db);
                double seconds = (System.nanoTime() - started) / 1e9;
                long written = written(statistics) - before;
                long idle = held(directory);
                checkpoint(db, directory.resolve("image-3"));
                delete(directory.resolve("image-2"));
                System.out.printf("%-29s %-19s %6d %14d %11d %11d %8d %8.1f%n", name, way, filled / MIB,
                        afterDeletes / MIB, idle / MIB, held(directory) / MIB, written / MIB, seconds);
            }
        }
        delete(directory);
    }

    /** Compacts the key range of each table that holds deletions, until none above the last level does. */
    private static void compactFilesWithDeletes(RocksDB db) throws Exception {
        for (int round = 0; round < 10; round++) {
            LiveFileMetaData next = null;
            for (var file : db.getLiveFilesMetaData()) {
                if (file.numDeletions() > 0 && !file.beingCompacted()) {
                    next = file;
                    break;
                }
            }
            if (next == null) {
                return;
            }
            // The end of a compactRange is exclusive in RocksJava only for the next key, so extend it by one byte.
            byte[] end = Arrays.copyOf(next.largestKey(), next.largestKey().length + 1);
            try (var range = new CompactRangeOptions().setExclusiveManualCompaction(false)) {
                db.compactRange(db.getDefaultColumnFamily(), next.smallestKey(), end, range);
            }
        }
    }

    private static long written(org.rocksdb.Statistics statistics) {
        return statistics.getTickerCount(org.rocksdb.TickerType.COMPACT_WRITE_BYTES);
    }

    private static void settle(RocksDB db) throws Exception {
        long quietSince = System.nanoTime();
        while (System.nanoTime() - quietSince < 1_000_000_000L) {
            if (db.getLongProperty("rocksdb.num-running-compactions") > 0
                    || db.getLongProperty("rocksdb.compaction-pending") > 0) {
                quietSince = System.nanoTime();
            }
            Thread.sleep(20);
        }
    }

    private static byte[] key(int i) {
        return String.format("key-%06d", i).getBytes(StandardCharsets.US_ASCII);
    }

    private static void checkpoint(RocksDB db, Path target) throws Exception {
        try (var checkpoint = Checkpoint.create(db)) {
            checkpoint.createCheckpoint(target.toString());
        }
    }

    private static long tables(Path directory) throws IOException {
        return bytes(directory, new java.util.HashSet<>());
    }

    /** The table bytes under the live store and every image, each inode once. */
    private static long held(Path directory) throws IOException {
        return bytes(directory, new java.util.HashSet<>());
    }

    private static long bytes(Path directory, Set<Object> seen) throws IOException {
        long total = 0;
        try (var files = Files.walk(directory)) {
            for (Path file : files.filter(f -> f.toString().endsWith(".sst")).toList()) {
                if (seen.add(Files.getAttribute(file, "unix:ino"))) {
                    total += Files.size(file);
                }
            }
        }
        return total;
    }

    private static void delete(Path directory) throws IOException {
        try (var files = Files.walk(directory)) {
            for (Path file : files.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
        }
    }
}
