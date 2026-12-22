import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.IntPredicate;
import org.rocksdb.Checkpoint;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.LiveFileMetaData;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;
import org.rocksdb.WriteOptions;

/**
 * M1-27: can an idle store give back deleted and overwritten values in compaction steps whose input never exceeds a
 * given room, with the image replaced after each step?
 *
 * <p>A step is one {@code compactRange}: for a table of level 0 at its first key, for a lower table over its key range.
 * RocksDB cuts the tables it writes above the last level so that each overlaps at most {@code max_compaction_bytes} of
 * the next level, and it cuts between keys there, so that option bounds what a later step reaches. The cases compare a
 * lowered bound with the default (25 tables). A line shows the largest estimate of a step's input, the largest growth of the
 * disk use while a step ran (all inodes, sampled) and the bytes held before and after.
 *
 * <p>The mode {@code writes} measures what the lowered bound costs a store under random overwrites: the bytes that
 * RocksDB's own compactions write.
 *
 * <p>Run: {@code java -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar
 * scripts/research/BoundedCompactionProbe.java <empty directory> steps <room in MiB> <bound in MiB, 0 for the default>}
 * or {@code ... writes <bound in MiB>} or {@code ... sustained <bound in MiB> <filled GiB> <overwritten GiB> <threads>}.
 * With {@code -Dverbose=true} it prints every step.
 *
 * <p>The steps here run down to the last level, as the first version of M1-27 did. {@code ValueCompactor} stops after one
 * level and has its own tests.
 */
public class BoundedCompactionProbe {
    private static final int MIB = 1 << 20;
    private static final int LAST_LEVEL = 6;

    private record Step(LiveFileMetaData table, byte[] begin, byte[] end, long bytes) {}

    public static void main(String[] args) throws Exception {
        RocksDB.loadLibrary();
        Path root = Path.of(args[0]);
        if (args[1].equals("writes")) {
            writes(root, Long.parseLong(args[2]) * MIB, 1, 2, 1);
            return;
        }
        if (args[1].equals("sustained")) {
            writes(root, Long.parseLong(args[2]) * MIB, Integer.parseInt(args[3]), Integer.parseInt(args[4]),
                    Integer.parseInt(args[5]));
            return;
        }
        long room = Long.parseLong(args[2]);
        long bound = Long.parseLong(args[3]);
        System.out.println("case                  KiB  filled  room bound steps  max-estimate  max-growth  written  "
                + "held-before  held-after  live-data  seconds  end");
        for (int kib : new int[] {1023, 4}) {
            int values = (int) (400L * MIB / (kib == 4 ? 4096 : MIB));
            run(root, "delete every 5th", kib, values, room, bound, i -> i % 5 == 0, true);
            run(root, "delete first 10%", kib, values, room, bound, i -> i < values / 10, true);
            run(root, "overwrite every 5th", kib, values, room, bound, i -> i % 5 == 0, false);
            run(root, "overwrite first 10%", kib, values, room, bound, i -> i < values / 10, false);
        }
        run(root, "delete every 10th", 1023, 1500, room, bound, i -> i % 10 == 0, true);
    }

    private static void run(Path root, String name, int kib, int values, long roomMib, long boundMib,
            IntPredicate changed, boolean delete) throws Exception {
        Path directory = root.resolve(name.replaceAll("[ %]", "-") + "-" + kib);
        Files.createDirectories(directory);
        long room = roomMib * MIB;
        try (var options = new Options().setCreateIfMissing(true); var writes = new WriteOptions();
                var statistics = new Statistics()) {
            options.setStatistics(statistics);
            if (boundMib > 0) {
                options.setMaxCompactionBytes(boundMib * MIB);
            }
            try (var db = RocksDB.open(options, directory.resolve("live").toString())) {
                var random = new Random(1);
                byte[] value = new byte[kib * 1024];
                for (int i = 0; i < values; i++) {
                    random.nextBytes(value);
                    db.put(writes, key(i), value);
                }
                settle(db);
                int live = values;
                for (int i = 0; i < values; i++) {
                    if (changed.test(i)) {
                        if (delete) {
                            db.delete(writes, key(i));
                            live--;
                        } else {
                            random.nextBytes(value);
                            db.put(writes, key(i), value);
                        }
                    }
                }
                int image = 0;
                checkpoint(db, directory.resolve("image-0"));
                settle(db);
                long before = held(directory);
                long writtenBefore = statistics.getTickerCount(TickerType.COMPACT_WRITE_BYTES);
                long started = System.nanoTime();
                int steps = 0;
                long maxEstimate = 0;
                long maxGrowth = 0;
                String end;
                while (true) {
                    Step step = next(db, boundMib == 0 ? 1600L * MIB : boundMib * MIB);
                    if (step == null || step.bytes() > room || steps > 200) {
                        end = step == null ? "done" : steps > 200 ? "NO END"
                                : "NO STEP FITS, smallest " + step.bytes() / MIB;
                        break;
                    }
                    if (Boolean.getBoolean("verbose")) {
                        System.out.println("  L" + step.table().level() + step.table().fileName() + " "
                                + step.table().size() / 1024 + " KiB, " + step.table().numEntries() + " entries, "
                                + step.table().numDeletions() + " deletions: estimate " + step.bytes() / MIB);
                    }
                    var growth = new Growth(directory, held(directory));
                    growth.start();
                    try (var range = new CompactRangeOptions().setExclusiveManualCompaction(false)) {
                        db.compactRange(db.getDefaultColumnFamily(), step.begin(), step.end(), range);
                    }
                    growth.finish();
                    if (growth.max > step.bytes()) {
                        System.out.println("  a step grew " + growth.max / MIB + " with estimate " + step.bytes() / MIB);
                    }
                    maxEstimate = Math.max(maxEstimate, step.bytes());
                    maxGrowth = Math.max(maxGrowth, growth.max);
                    steps++;
                    checkpoint(db, directory.resolve("image-" + (image + 1)));
                    delete(directory.resolve("image-" + image++));
                    settle(db);
                }
                for (int i = 0; i < values; i++) {
                    if ((db.get(key(i)) == null) != (delete && changed.test(i))) {
                        throw new IllegalStateException("Wrong presence of key " + i);
                    }
                }
                System.out.printf("%-20s %4d %7d %5d %5d %5d %13d %11d %8d %12d %11d %10d %8.1f  %s%n", name, kib,
                        values * (long) kib / 1024, roomMib, boundMib, steps, maxEstimate / MIB, maxGrowth / MIB,
                        (statistics.getTickerCount(TickerType.COMPACT_WRITE_BYTES) - writtenBefore) / MIB,
                        before / MIB, held(directory) / MIB, live * (long) kib / 1024,
                        (System.nanoTime() - started) / 1e9, end);
            }
        }
        delete(directory);
    }

    /** The step with the smallest estimated input, or null if no table above the last level has anything to drop. */
    private static Step next(RocksDB db, long bound) throws Exception {
        var tables = db.getLiveFilesMetaData();
        int base = (int) db.getLongProperty("rocksdb.base-level");
        Step smallest = null;
        for (var table : tables) {
            if (table.level() == LAST_LEVEL) {
                continue;
            }
            Step step;
            if (table.level() == 0) {
                // RocksDB takes every table of level 0 that the range reaches, then follows the one key down.
                long bytes = tables.stream().filter(t -> t.level() == 0).mapToLong(LiveFileMetaData::size).sum()
                        + tables.stream().filter(t -> t.level() == base).mapToLong(LiveFileMetaData::size).sum();
                if (base < LAST_LEVEL) {
                    bytes += bound + 64L * MIB;
                }
                step = new Step(table, table.smallestKey(), table.smallestKey(), bytes);
            } else {
                long below = tables.stream().filter(t -> t.level() > table.level() && overlap(t, table))
                        .mapToLong(LiveFileMetaData::size).sum();
                if (below == 0 && table.numDeletions() == 0) {
                    continue;
                }
                step = new Step(table, table.smallestKey(), table.largestKey(), table.size() + below);
            }
            if (smallest == null || step.bytes() < smallest.bytes()) {
                smallest = step;
            }
        }
        return smallest;
    }

    private static boolean overlap(LiveFileMetaData a, LiveFileMetaData b) {
        return Arrays.compareUnsigned(a.smallestKey(), b.largestKey()) <= 0
                && Arrays.compareUnsigned(a.largestKey(), b.smallestKey()) >= 0;
    }

    /** Fills a store with 4 KiB values, then overwrites random keys as fast as the threads can. */
    private static void writes(Path root, long bound, int filledGib, int overwrittenGib, int threads) throws Exception {
        try (var options = new Options().setCreateIfMissing(true); var writes = new WriteOptions();
                var statistics = new Statistics()) {
            options.setStatistics(statistics);
            if (bound > 0) {
                options.setMaxCompactionBytes(bound);
            }
            try (var db = RocksDB.open(options, root.resolve("live").toString())) {
                int perGib = 1024 * MIB / 4096;
                int keys = filledGib * perGib;
                long started = System.nanoTime();
                var random = new Random(1);
                byte[] value = new byte[4096];
                for (int i = 0; i < keys; i++) {
                    random.nextBytes(value);
                    db.put(writes, key(i), value);
                }
                long filled = System.nanoTime();
                var writers = new Thread[threads];
                for (int t = 0; t < threads; t++) {
                    int seed = 2 + t;
                    writers[t] = Thread.ofPlatform().start(() -> {
                        var own = new Random(seed);
                        byte[] bytes = new byte[4096];
                        for (long i = 0; i < (long) overwrittenGib * perGib / threads; i++) {
                            own.nextBytes(bytes);
                            try {
                                db.put(writes, key(own.nextInt(keys)), bytes);
                            } catch (org.rocksdb.RocksDBException failure) {
                                throw new IllegalStateException(failure);
                            }
                        }
                    });
                }
                long mostLevel0 = 0;
                for (var writer : writers) {
                    while (!writer.join(java.time.Duration.ofMillis(20))) {
                        mostLevel0 = Math.max(mostLevel0,
                                Long.parseLong(db.getProperty("rocksdb.num-files-at-level0")));
                    }
                }
                long written = System.nanoTime();
                settle(db);
                var tables = db.getLiveFilesMetaData();
                var levels = new java.util.TreeMap<Integer, Long>();
                tables.forEach(t -> levels.merge(t.level(), t.size() / MIB, Long::sum));
                System.out.printf("bound %d MiB: compactions wrote %d MiB, %d tables, %d above the last level, "
                        + "%d MiB held, filled in %.1f s, overwrote in %.1f s, all %.1f s, stalled %.1f s, "
                        + "at most %d level 0 tables, MiB per level %s%n", bound / MIB,
                        statistics.getTickerCount(TickerType.COMPACT_WRITE_BYTES) / MIB, tables.size(),
                        tables.stream().filter(t -> t.level() < LAST_LEVEL).count(), held(root) / MIB,
                        (filled - started) / 1e9, (written - filled) / 1e9, (System.nanoTime() - started) / 1e9,
                        statistics.getTickerCount(TickerType.STALL_MICROS) / 1e6, mostLevel0, levels);
            }
        }
        delete(root);
    }

    /** Samples the bytes held on disk while a step runs. */
    private static final class Growth extends Thread {
        private final Path directory;
        private final long base;
        private volatile boolean running = true;
        private long max;

        Growth(Path directory, long base) {
            this.directory = directory;
            this.base = base;
        }

        @Override
        public void run() {
            while (running) {
                try {
                    max = Math.max(max, held(directory) - base);
                    Thread.sleep(2);
                } catch (IOException | java.io.UncheckedIOException vanished) {
                    // A file was deleted during the walk.
                } catch (InterruptedException interrupted) {
                    return;
                }
            }
        }

        void finish() throws InterruptedException {
            running = false;
            join();
        }
    }

    private static void settle(RocksDB db) throws Exception {
        long quietSince = System.nanoTime();
        while (System.nanoTime() - quietSince < 300_000_000L) {
            if (db.getLongProperty("rocksdb.num-running-compactions") > 0
                    || db.getLongProperty("rocksdb.compaction-pending") > 0
                    || db.getLongProperty("rocksdb.num-running-flushes") > 0) {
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

    /** The table bytes under the live store and every image, each inode once. */
    private static long held(Path directory) throws IOException {
        Set<Object> seen = new HashSet<>();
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
            for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
        }
    }
}
