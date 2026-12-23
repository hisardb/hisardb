package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.point.ValueCompactor.Outcome;
import io.github.hisardb.point.ValueCompactor.Table;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteOptions;

/** ADR 0009 decision F (M1-27): the bounded compaction steps, on a store whose tables are 256 times smaller. */
@Timeout(120)
class ValueCompactorTest {
    private static final int KIB = 1 << 10;
    private static final long TABLE = 256 * KIB;
    private static final long REACH = 512 * KIB;
    private static final ValueCompactor.Limits LIMITS =
            new ValueCompactor.Limits(REACH, ValueCompactor.MARGIN_BYTES / 256);
    /** The default headroom, as far as steps may use it. */
    private static final long HEADROOM = 4 * KIB * KIB;

    static {
        RocksDB.loadLibrary();
    }

    @TempDir
    Path directory;

    /** A store with small tables and the values family of a point store. */
    private static final class Store implements AutoCloseable {
        private final Path root;
        private final List<ColumnFamilyHandle> families = new ArrayList<>();
        private final RocksDB db;
        private final ValueCompactor compactor;
        private final ValueCompactor.Passes passes;
        private final AtomicLong clock = new AtomicLong();
        /** Null unless a test slows compactions down. A limiter that starts fast does not become slow later. */
        private final org.rocksdb.RateLimiter limiter;
        private final WriteOptions writes = new WriteOptions();
        private final TreeMap<String, byte[]> model = new TreeMap<>();
        private final Random random;
        private int images;

        Store(Path root, long seed) throws RocksDBException {
            this(root, seed, root.resolve("live"), 0);
        }

        /** Closes this store and opens it again with compactions and flushes that write this many bytes a second. */
        Store slowed(long bytesPerSecond) throws RocksDBException {
            close();
            var store = new Store(root, 1, root.resolve("live"), bytesPerSecond);
            store.model.putAll(model);
            store.images = images;
            return store;
        }

        Store(Path root, long seed, Path tables, long bytesPerSecond) throws RocksDBException {
            limiter = bytesPerSecond == 0 ? null : new org.rocksdb.RateLimiter(bytesPerSecond);
            this.root = root;
            random = new Random(seed);
            passes = new ValueCompactor.Passes(tables);
            try (var options = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)
                    .setListeners(List.of(passes));
                    var family = RocksPointStore.valuesOptions().setTargetFileSizeBase(TABLE)
                            .setMaxCompactionBytes(REACH).setWriteBufferSize(TABLE).setMaxBytesForLevelBase(4 * TABLE)) {
                if (limiter != null) {
                    options.setRateLimiter(limiter);
                }
                db = RocksDB.open(options, root.resolve("live").toString(),
                        List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, family),
                                new ColumnFamilyDescriptor("values".getBytes(StandardCharsets.US_ASCII), family)),
                        families);
            }
            compactor = new ValueCompactor(db, families.get(1), passes, LIMITS, clock::get);
        }

        void put(int key, int bytes) throws RocksDBException {
            byte[] value = new byte[bytes];
            random.nextBytes(value);
            db.put(families.get(1), writes, name(key), value);
            model.put(new String(name(key), StandardCharsets.US_ASCII), value);
        }

        void delete(int key) throws RocksDBException {
            db.delete(families.get(1), writes, name(key));
            model.remove(new String(name(key), StandardCharsets.US_ASCII));
        }

        private static byte[] name(int key) {
            return String.format("key-%08d", key).getBytes(StandardCharsets.US_ASCII);
        }

        void flush() throws RocksDBException {
            try (var options = new FlushOptions()) {
                db.flush(options, families.get(1));
            }
        }

        /** The levels below level 0 that hold values. */
        long sortedLevels() {
            return db.getLiveFilesMetaData().stream()
                    .filter(file -> new String(file.columnFamilyName(), StandardCharsets.US_ASCII).equals("values"))
                    .map(org.rocksdb.LiveFileMetaData::level).filter(level -> level > 0).distinct().count();
        }

        /** Replaces the image, which holds the tables that a step replaced. */
        void image() throws Exception {
            try (var checkpoint = Checkpoint.create(db)) {
                checkpoint.createCheckpoint(root.resolve("image-" + ++images).toString());
            }
            if (images > 1) {
                CheckpointStage.deleteTree(root.resolve("image-" + (images - 1)));
            }
        }

        /** RocksDB's own compactions are not part of a step, so the estimate is checked without them. */
        void automatic(boolean enabled) throws RocksDBException {
            db.setOptions(families.get(1), org.rocksdb.MutableColumnFamilyOptions.builder()
                    .setDisableAutoCompactions(!enabled).build());
        }

        void settle() throws Exception {
            int quiet = 0;
            while (quiet < 3) {
                quiet = db.getLongProperty("rocksdb.num-running-compactions") == 0
                        && db.getLongProperty(families.get(1), "rocksdb.compaction-pending") == 0
                        && db.getLongProperty("rocksdb.num-running-flushes") == 0 ? quiet + 1 : 0;
                TimeUnit.MILLISECONDS.sleep(10);
            }
        }

        void verify() throws RocksDBException {
            int seen = 0;
            try (var iterator = db.newIterator(families.get(1))) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    assertArrayEquals(model.get(new String(iterator.key(), StandardCharsets.US_ASCII)),
                            iterator.value());
                    seen++;
                }
                iterator.status();
            }
            assertEquals(model.size(), seen);
        }

        long liveBytes() {
            return model.values().stream().mapToLong(value -> value.length).sum();
        }

        @Override
        public void close() {
            compactor.close();
            families.forEach(ColumnFamilyHandle::close);
            writes.close();
            db.close();
            passes.close();
            if (limiter != null) {
                limiter.close();
            }
        }

        long tables(int level) {
            return db.getLiveFilesMetaData().stream().filter(file -> file.level() == level
                    && new String(file.columnFamilyName(), StandardCharsets.US_ASCII).equals("values")).count();
        }

        long memtable() throws RocksDBException {
            return db.getLongProperty(families.get(1), "rocksdb.cur-size-all-mem-tables");
        }

        /** Adds a table of new values below the tables that overlap it, as far down as RocksDB finds room. */
        void ingest(int from, int step, int count, int bytes) throws Exception {
            String path = root.resolve("ingested").toString();
            try (var env = new org.rocksdb.EnvOptions(); var options = new org.rocksdb.Options();
                    var writer = new org.rocksdb.SstFileWriter(env, options)) {
                writer.open(path);
                for (int i = 0; i < count; i++) {
                    byte[] value = new byte[bytes];
                    random.nextBytes(value);
                    writer.put(name(from + i * step), value);
                    model.put(new String(name(from + i * step), StandardCharsets.US_ASCII), value);
                }
                writer.finish();
            }
            try (var options = new org.rocksdb.IngestExternalFileOptions().setMoveFiles(true)) {
                db.ingestExternalFile(families.get(1), List.of(path), options);
            }
        }

        /** Runs a step with RocksDB's own compactions off and checks that it adds no more than its plan. */
        ValueCompactor.Result checkedStep(long room, boolean deletesMeanwhile, int keys) throws Exception {
            automatic(false);
            long before = PointStoreInspection.tableBytes(root);
            long flushed = memtable() + 64 * KIB;
            var growth = new AtomicLong();
            var planned = new AtomicLong();
            var running = new AtomicBoolean(true);
            var sampler = Thread.ofPlatform().start(() -> {
                while (running.get()) {
                    try {
                        growth.accumulateAndGet(PointStoreInspection.tableBytes(root) - before, Math::max);
                    } catch (IOException vanished) {
                        // Sampled again.
                    }
                }
            });
            ValueCompactor.Result result;
            try {
                result = compactor.step(room, step -> {
                    planned.set(step.bytes());
                    if (deletesMeanwhile) {
                        // As if applied between the plan and the compaction: the step's own key, and one far away.
                        db.delete(families.get(1), writes, step.key());
                        model.remove(new String(step.key(), StandardCharsets.US_ASCII));
                        delete(random.nextInt(keys));
                    }
                });
            } finally {
                running.set(false);
                sampler.join();
                // Before RocksDB may compact by itself again.
                growth.accumulateAndGet(PointStoreInspection.tableBytes(root) - before, Math::max);
                automatic(true);
            }
            assertTrue(growth.get() <= planned.get() + flushed, "a step grew by " + growth.get() + " with a plan of "
                    + planned.get() + " and " + flushed + " for the memtable: " + result);
            return result;
        }

        /** Runs steps in the given room, replacing the image after each, until none is left or none fits. */
        ValueCompactor.Result compactAll(long room) throws Exception {
            for (int steps = 0; steps < 2_000; steps++) {
                var result = compactor.step(room, step -> {});
                if (result.outcome() == Outcome.NOTHING_LEFT || result.outcome() == Outcome.NO_ROOM) {
                    return result;
                }
                image();
                settle();
            }
            throw new AssertionError("the steps never end");
        }

        void assertNearLiveSize() throws Exception {
            verify();
            long held = PointStoreInspection.tableBytes(root);
            assertTrue(held <= liveBytes() * 1.05 + 64 * KIB, held + " bytes held for " + liveBytes() + " live bytes");
        }
    }

    /**
     * Random stores with deletions and overwrites, dense or thin, with small and large values, written in key order or
     * not. Some get Deletes before each step, which wait in the memtable, and some while a step starts. No step ever adds
     * more to the disk than planned, the steps end, every entry stays right, and the store ends near its live size.
     *
     * <p>Seed 6 takes about 100 steps, each with a synced image. On a disk shared with other suites that took more than
     * 120 s three times, without a single slow step (14 to 36 s otherwise).
     */
    @Timeout(360)
    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6})
    void stepsStayWithinTheirPlanAndEndNearTheLiveSize(long seed) throws Exception {
        var random = new Random(seed);
        try (var store = new Store(directory, seed)) {
            int bytes = random.nextBoolean() ? 4 * KIB : 64 * KIB;
            int keys = (int) ((6L + random.nextInt(20)) * KIB * KIB / bytes);
            var order = new ArrayList<>(java.util.stream.IntStream.range(0, keys).boxed().toList());
            if (random.nextBoolean()) {
                java.util.Collections.shuffle(order, random);
            }
            for (int key : order) {
                store.put(key, bytes);
            }
            store.flush();
            store.settle();
            int every = 1 + random.nextInt(20);
            int from = random.nextInt(keys / 2);
            for (int key = from; key < keys; key += every) {
                if (random.nextInt(3) > 0) {
                    store.delete(key);
                } else {
                    store.put(key, bytes);
                }
            }
            store.image();
            store.settle();

            int before = random.nextInt(2) * 6;
            boolean meanwhile = random.nextInt(3) == 0;
            for (int steps = 0;; steps++) {
                assertTrue(steps < 2_000, "the steps end");
                boolean writing = steps < 25;
                for (int i = 0; writing && i < before; i++) {
                    store.delete(random.nextInt(keys));
                }
                var result = store.checkedStep(Long.MAX_VALUE, writing && meanwhile, keys);
                if (result.outcome() == Outcome.NOTHING_LEFT && !writing) {
                    break;
                }
                store.image();
                store.settle();
            }
            store.assertNearLiveSize();
        }
    }

    /**
     * Two Deletes in the memtable, one of the step's own key and one far away, make RocksDB flush a table that spans
     * most of the store and start there. The step notices and writes nothing, and later steps still finish the work.
     */
    @Test
    void aStepThatMeetsMoreThanPlannedIsCanceledBeforeItWrites() throws Exception {
        try (var store = twoLevels()) {
            // Together more than a pass may read by plan, so a pass over all of them is an overrun.
            for (int i = 0; i < 8; i++) {
                store.ingest(100_100 + i * 110_000, 100, 9, 25 * KIB);
            }
            store.image();
            long before = PointStoreInspection.tableBytes(directory);
            var planned = new ArrayList<ValueCompactor.Step>();
            var result = store.compactor.step(Long.MAX_VALUE, step -> {
                planned.add(step);
                store.db.delete(store.families.get(1), store.writes, step.key());
                store.model.remove(new String(step.key(), StandardCharsets.US_ASCII));
                store.delete(1_000_000);
                store.delete(1);
            });
            long growth = PointStoreInspection.tableBytes(directory) - before;
            assertEquals(5, planned.getFirst().table().level());
            assertTrue(planned.getFirst().bytes() < 8 * 9 * 25 * KIB, "the plan is one pass: " + planned.getFirst());
            assertEquals(Outcome.CANCELED, result.outcome());
            assertTrue(growth <= 64 * KIB, "only the memtable was written: " + growth);
            // The next step needs no wait and takes another table.
            assertEquals(Outcome.COMPACTED, store.compactor.step(Long.MAX_VALUE, planned::add).outcome());
            assertTrue(planned.get(0).table() != planned.get(1).table()
                    && !planned.get(0).table().name().equals(planned.get(1).table().name()));
            store.automatic(true);
            store.image();
            store.settle();
            assertEquals(Outcome.NOTHING_LEFT, store.compactAll(Long.MAX_VALUE).outcome());
            store.assertNearLiveSize();
        }
    }

    /** RocksDB adds neighbors to a pass up to twice {@code max_compaction_bytes}. */
    @Test
    void thePlanCoversTheNeighborsThatRocksDbAdds() throws Exception {
        try (var store = twoLevels()) {
            for (int i = 0; i < 6; i++) {
                store.ingest(5_100 + i * 6_000, 100, 9, 12 * KIB);
            }
            store.image();
            assertEquals(Outcome.COMPACTED, store.checkedStep(Long.MAX_VALUE, false, 1).outcome());
            store.verify();
        }
    }

    /** With the default headroom steps finish on a store of three levels, however thin the Deletes are. */
    @ParameterizedTest
    @ValueSource(ints = {10, 50})
    void stepsOfAThreeLevelStoreFitIntoTheHeadroom(int every) throws Exception {
        try (var store = threeLevels(every)) {
            assertTrue(store.sortedLevels() >= 3, "levels: " + store.sortedLevels());
            assertEquals(Outcome.NOTHING_LEFT, store.compactAll(HEADROOM - 1).outcome());
            store.assertNearLiveSize();
        }
    }

    /** A table of a higher level that does not fit does not keep the tables under it from giving space back. */
    @Test
    void aStepThatDoesNotFitDoesNotBlockTheTablesUnderIt() throws Exception {
        try (var store = threeLevels(10)) {
            store.automatic(false);
            // A level 0 table over the whole store reaches all of the base level. No other table holds its keys: if one
            // ended at such a key, its step would start at level 0.
            store.delete(-1);
            store.delete(6 * KIB);
            store.image();
            long held = PointStoreInspection.tableBytes(directory);
            long lower = 2 * REACH + LIMITS.margin() + 128 * KIB;
            var result = store.compactAll(lower);
            assertEquals(Outcome.NO_ROOM, result.outcome());
            assertTrue(result.bytes() > lower);
            assertTrue(store.db.getLiveFilesMetaData().stream().anyMatch(file -> file.level() == 0
                    && new String(file.columnFamilyName(), StandardCharsets.US_ASCII).equals("values")),
                    "the level 0 table is still there");
            store.verify();
            long after = PointStoreInspection.tableBytes(directory);
            assertTrue(after < held, held + " bytes before and " + after + " after the steps");
        }
    }

    /**
     * A step into the last level that RocksDB starts at level 0, because a table there holds its key, also needs room
     * for the compaction that may follow. Without it nothing is written, and the step is not tried again in that room.
     */
    @Test
    void aStepThatStartsHigherThanPlannedNeedsTheRoomForWhatMayFollow() throws Exception {
        try (var store = twoLevels()) {
            store.ingest(5_100, 100, 9, 12 * KIB);
            // The level 0 table spans the ingested one and holds both of its ends.
            store.delete(-1);
            store.delete(5_100);
            store.delete(5_900);
            store.delete(2_000_000);
            store.image();
            assertEquals(1, store.tables(0));
            assertEquals(1, store.tables(5));
            var planned = new ArrayList<ValueCompactor.Step>();
            long lower = 2 * REACH + LIMITS.margin() + 128 * KIB;
            long before = PointStoreInspection.tableBytes(directory);
            var result = store.compactor.step(lower, planned::add);
            assertEquals(5, planned.getFirst().table().level());
            assertEquals(Outcome.CANCELED, result.outcome());
            assertTrue(result.bytes() > lower, "the need that did not fit is reported: " + result);
            var second = store.compactor.step(lower, planned::add);
            assertEquals(Outcome.CANCELED, second.outcome());
            assertEquals(planned.get(0).table().name(), planned.get(1).table().name());
            assertTrue(!java.util.Arrays.equals(planned.get(0).key(), planned.get(1).key()), "the other end is tried");
            assertEquals(before, PointStoreInspection.tableBytes(directory), "nothing was written");
            assertEquals(1, store.tables(0));
            var none = store.compactor.step(lower, step -> {
                throw new AssertionError("no step may run");
            });
            assertEquals(Outcome.NO_ROOM, none.outcome());
            assertEquals(Math.min(result.bytes(), second.bytes()), none.bytes(), "no more than a start needs");
            assertEquals(Outcome.COMPACTED, store.compactor.step(none.bytes(), step -> {}).outcome());
            assertEquals(0, store.tables(0));
            store.verify();
        }
    }

    /**
     * A level 0 table that holds end keys of many tables makes their steps read more than planned. In the same room each
     * end is canceled once at most, a table with a free end is compacted from there, and more room runs the others.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stepsThatReadMoreThanPlannedAreNotCanceledForever(boolean both) throws Exception {
        try (var store = twoLevels()) {
            store.delete(1);
            for (int i = 0; i < 8; i++) {
                store.ingest(100_100 + i * 110_000, 100, 9, 25 * KIB);
            }
            for (int i = 0; i < 8; i++) {
                store.delete(100_900 + i * 110_000);
                if (both) {
                    store.delete(100_100 + i * 110_000);
                }
            }
            store.delete(1_000_000);
            store.image();
            long room = 2 * REACH + LIMITS.margin() + 128 * KIB;
            int canceled = 0;
            ValueCompactor.Result result;
            do {
                result = store.compactor.step(room, step -> {});
                assertTrue(result.outcome() == Outcome.CANCELED || result.outcome() == Outcome.COMPACTED
                        || result.outcome() == Outcome.NO_ROOM, result.toString());
                if (result.outcome() == Outcome.CANCELED) {
                    canceled++;
                    assertTrue(result.bytes() > room, result.toString());
                }
                assertTrue(canceled <= 16, "each end is canceled once");
            } while (result.outcome() != Outcome.NO_ROOM);
            assertTrue(canceled > 0);
            assertEquals(both ? 8 : 0, store.tables(5));
            for (int i = 0; i < 20; i++) {
                assertEquals(result, store.compactor.step(room, step -> {
                    throw new AssertionError("no step may run");
                }));
            }
            assertEquals(Outcome.COMPACTED, store.compactor.step(result.bytes(), step -> {}).outcome());
            store.verify();
        }
    }

    /** The other end of that table may start as planned, whether the first end's key is in level 0 or the memtable. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTableThatIsBlockedFromOneEndIsCompactedFromTheOther(boolean memtable) throws Exception {
        try (var store = twoLevels()) {
            store.ingest(5_100, 100, 9, 12 * KIB);
            if (memtable) {
                store.delete(5_100);
            } else {
                store.delete(-1);
                store.delete(5_900);
                store.delete(2_000_000);
                store.image();
            }
            var planned = new ArrayList<ValueCompactor.Step>();
            long lower = 2 * REACH + LIMITS.margin() + 128 * KIB;
            assertEquals(Outcome.CANCELED, store.compactor.step(lower, planned::add).outcome());
            assertEquals(1, store.tables(5));
            assertEquals(Outcome.COMPACTED, store.compactor.step(lower, planned::add).outcome());
            assertEquals(planned.get(0).table().name(), planned.get(1).table().name());
            assertEquals(0, store.tables(5));
            assertEquals(1, store.tables(0), "level 0 was left alone");
            store.verify();
        }
    }

    @Test
    void aStepThatDoesNotFitIsReportedWithWhatItNeedsAndWritesNothing() throws Exception {
        try (var store = deletedStore()) {
            var none = store.compactor.step(0, step -> {
                throw new AssertionError("no step may run");
            });
            assertEquals(Outcome.NO_ROOM, none.outcome());
            assertTrue(none.bytes() > 0);
            assertEquals(none, store.compactor.step(none.bytes() - 1, step -> {}));
            assertEquals(Outcome.COMPACTED, store.compactor.step(none.bytes(), step -> {}).outcome());
        }
    }

    /** A canceled step leaves nothing behind and runs again in the same room, after a while that grows and ends. */
    @Test
    void aCanceledStepWaitsAndThenRunsInTheSameRoom() throws Exception {
        try (var store = deletedStore()) {
            long before = PointStoreInspection.tableBytes(directory);
            long needed = store.compactor.step(0, step -> {}).bytes();
            long wait = TimeUnit.SECONDS.toNanos(30);
            for (int cancels = 0; cancels < 8; cancels++) {
                assertEquals(Outcome.CANCELED,
                        store.compactor.step(needed, step -> store.compactor.cancel()).outcome());
                store.settle();
                assertEquals(before, PointStoreInspection.tableBytes(directory));
                store.clock.addAndGet((wait << Math.min(cancels, 4)) - 1);
                assertEquals(Outcome.BUSY, store.compactor.step(needed, step -> {}).outcome());
                store.clock.addAndGet(1);
            }
            assertEquals(Outcome.COMPACTED, store.compactor.step(needed, step -> {}).outcome());
            assertEquals(Outcome.CANCELED, store.compactor.step(Long.MAX_VALUE, step -> store.compactor.cancel())
                    .outcome());
            store.clock.addAndGet(wait);
            assertEquals(Outcome.COMPACTED, store.compactor.step(Long.MAX_VALUE, step -> {}).outcome(),
                    "a step that ran resets the wait");
            store.verify();
        }
    }

    /** RocksDB frees a database under a running compaction, so the close must wait for the step. */
    @Test
    void aCloseCancelsARunningStepAndWaitsForIt() throws Exception {
        try (var store = deletedStore()) {
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            // Threads of their own: on two cores the common pool has one, and the step would keep the close from starting.
            var step = new FutureTask<>(() -> {
                try {
                    return store.compactor.step(Long.MAX_VALUE, planned -> {
                        entered.countDown();
                        try {
                            release.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    });
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            Thread.ofPlatform().daemon().start(step);
            assertTrue(entered.await(30, TimeUnit.SECONDS));
            assertEquals(Outcome.BUSY, store.compactor.step(Long.MAX_VALUE, planned -> {}).outcome());
            var close = Thread.ofPlatform().daemon().start(store.compactor::close);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (close.getState() != Thread.State.WAITING) {
                assertTrue(close.isAlive() && System.nanoTime() < until, "the close waits");
                TimeUnit.MILLISECONDS.sleep(5);
            }
            release.countDown();
            assertTrue(close.join(java.time.Duration.ofSeconds(30)), "the close ends after the step");
            assertEquals(Outcome.CANCELED, step.get(30, TimeUnit.SECONDS).outcome());
            assertThrows(StorageErrors.Inactive.class, () -> store.compactor.step(Long.MAX_VALUE, planned -> {}));
        }
    }

    /**
     * A pass that is canceled while it writes, as below the reserve or by a close, gives back the tables that it had
     * already finished. RocksDB alone would keep them until something else makes it scan its directory.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aStepCanceledWhileItWritesLeavesNothingBehind(boolean close) throws Exception {
        // Deletes in one level 0 table above 896 KiB of values on the last level, whatever the timing: the one step
        // rewrites the values into several tables, which takes seconds.
        try (var store = deletesAboveTheLastLevel().slowed(128 * KIB)) {
            store.settle();
            store.automatic(false);
            long before = PointStoreInspection.tableBytes(directory);
            var planned = new AtomicReference<ValueCompactor.Step>();
            var step = new FutureTask<>(() -> store.compactor.step(Long.MAX_VALUE, planned::set));
            long started = System.nanoTime();
            Thread.ofPlatform().daemon().start(step);
            long grown = 0;
            while (grown < 64 * KIB) {
                assertTrue(!step.isDone(), () -> "the step ended before it wrote a table: " + planned.get());
                TimeUnit.MILLISECONDS.sleep(1);
                grown = PointStoreInspection.tableBytes(directory) - before;
            }
            long written = grown;
            long canceledAfter = System.nanoTime() - started;
            if (close) {
                store.compactor.close();
            } else {
                store.compactor.cancel();
            }
            var result = step.get(30, TimeUnit.SECONDS);
            assertEquals(Outcome.CANCELED, result.outcome(), () -> result + " of " + planned.get() + ", canceled after "
                    + canceledAfter / 1_000_000 + " ms with " + written + " bytes written, ended after "
                    + (System.nanoTime() - started) / 1_000_000 + " ms");
            assertEquals(before, PointStoreInspection.tableBytes(directory), "the finished tables are gone");
            store.verify();
            if (!close) {
                store.clock.addAndGet(TimeUnit.SECONDS.toNanos(30));
                assertEquals(Outcome.COMPACTED, store.compactor.step(Long.MAX_VALUE, again -> {}).outcome());
                store.verify();
            }
        }
    }

    /** If the size of a pass cannot be read, it does not run, and the failure reaches the voter. */
    @Test
    void aStepWhoseTablesCannotBeReadFails() throws Exception {
        try (var store = deletedStore(new Store(directory, 1, directory.resolve("elsewhere"), 0))) {
            var failure = assertThrows(IOException.class, () -> store.compactor.step(Long.MAX_VALUE, step -> {}));
            assertEquals(StorageErrors.Kind.IO_ERROR, StorageErrors.classify(failure));
            store.verify();
        }
    }

    @Test
    void aFailedStepIsAnErrorEvenIfItWasCanceled() throws Exception {
        try (var store = deletedStore()) {
            var failure = assertThrows(IOException.class, () -> store.compactor.step(Long.MAX_VALUE, step -> {
                store.compactor.cancel();
                throw new RocksDBException("injected", new org.rocksdb.Status(org.rocksdb.Status.Code.IOError,
                        org.rocksdb.Status.SubCode.None, "injected"));
            }));
            assertEquals(StorageErrors.Kind.IO_ERROR, StorageErrors.classify(failure));
        }
    }

    /** A pass reads what overlaps on its own level and the next, or what RocksDB may add up to twice the bound. */
    @Test
    void thePlanIsOnePass() {
        var bottom = table("bottom", 6, 64, "a", "m", 1000, 0);
        var next = table("next", 6, 64, "n", "z", 1000, 0);
        var top = table("top", 4, 10, "b", "c", 100, 0);
        // Level 5 is empty, so the table only moves there. RocksDB may then compact something on level 5.
        var step = ValueCompactor.steps(List.of(bottom, next, top), 4, 6, new ValueCompactor.Limits(16, 0)).getFirst();
        assertEquals(10, step.bytes());
        assertEquals(32, step.follow());
        // From level 5 the pass reaches one table of the last level, after which nothing follows.
        var low = table("low", 5, 10, "b", "c", 100, 0);
        step = ValueCompactor.steps(List.of(bottom, next, low), 5, 6, new ValueCompactor.Limits(16, 0)).getFirst();
        assertEquals(74, step.bytes());
        assertEquals(0, step.follow());
        // With a larger bound RocksDB may add neighbors, but no more than there are.
        assertEquals(100, ValueCompactor.steps(List.of(bottom, next, low), 5, 6, new ValueCompactor.Limits(50, 0)).getFirst().bytes());
        assertEquals(138, ValueCompactor.steps(List.of(bottom, next, low), 5, 6, new ValueCompactor.Limits(500, 0)).getFirst().bytes());
        // Level 0 tables that overlap, also through one another, go together with all they span on the base level.
        var zero = table("zero", 0, 3, "b", "e", 10, 0);
        var chained = table("chained", 0, 4, "d", "p", 10, 0);
        var apart = table("apart", 0, 5, "x", "y", 10, 0);
        assertEquals(3 + 4 + 64 + 64, ValueCompactor.steps(List.of(bottom, next, zero, chained, apart), 6, 6, new ValueCompactor.Limits(16, 0))
                .stream().filter(each -> each.table() == zero).findFirst().orElseThrow().bytes());
    }

    /** Tables that a higher one covers come last, deletions first, and new data alone is no reason to compact. */
    @Test
    void thePlanStartsAtDeletionsAndLeavesCoveredTablesForLast() {
        var bottom = table("bottom", 6, 64, "a", "m", 1000, 0);
        var other = table("other", 6, 64, "n", "z", 1000, 0);
        var overwrites = table("overwrites", 5, 32, "b", "c", 500, 0);
        var deletions = table("deletions", 5, 1, "o", "p", 100, 100);
        var covered = table("covered", 5, 1, "q", "r", 100, 100);
        var above = table("above", 4, 1, "pz", "s", 1, 0);
        var fresh = table("fresh", 5, 32, "zz", "zzz", 500, 0);
        var steps = ValueCompactor.steps(List.of(bottom, other, overwrites, deletions, covered, above, fresh), 4, 6, new ValueCompactor.Limits(16, 0));
        assertEquals(List.of("deletions", "overwrites", "above", "covered"),
                steps.stream().map(step -> step.table().name()).toList());
        assertEquals(List.of(false, false, false, true), steps.stream().map(ValueCompactor.Step::covered).toList());
        // A table that is covered at one end only starts at the other.
        var half = table("half", 4, 1, "pz", "q", 1, 0);
        var step = ValueCompactor.steps(List.of(other, covered, half), 4, 6, new ValueCompactor.Limits(16, 0)).stream()
                .filter(each -> each.table() == covered).findFirst().orElseThrow();
        assertEquals("r", new String(step.key(), StandardCharsets.US_ASCII));
        assertEquals(false, step.covered());
    }

    /** Level 6 above 1 MiB, so that level 5 is the base level. Keys are multiples of 1,000. */
    private Store twoLevels() throws Exception {
        var store = new Store(directory, 3);
        store.automatic(false);
        for (int key = 0; key < 1_024; key++) {
            store.put(key * 1_000, 4 * KIB);
        }
        try (var options = new org.rocksdb.CompactRangeOptions().setBottommostLevelCompaction(
                org.rocksdb.CompactRangeOptions.BottommostLevelCompaction.kForce)) {
            store.db.compactRange(store.families.get(1), null, null, options);
        }
        return store;
    }

    /** 24 MiB, which stands for 6 GiB, written in random order, with every {@code every}th key deleted. */
    private Store threeLevels(int every) throws Exception {
        var store = new Store(directory, 7);
        var order = new ArrayList<>(java.util.stream.IntStream.range(0, 6 * KIB).boxed().toList());
        java.util.Collections.shuffle(order, store.random);
        for (int key : order) {
            store.put(key, 4 * KIB);
        }
        store.image();
        store.settle();
        for (int key = 0; key < 6 * KIB; key += every) {
            store.delete(key);
        }
        store.image();
        store.settle();
        // How much RocksDB leaves in the highest of the three levels depends on the timing of its compactions: from
        // half a megabyte to nothing at all. New values for keys that are not deleted fill it again.
        for (int key = 1; store.sortedLevels() < 3; key++) {
            assertTrue(key < 6 * KIB, "a store of three levels: " + store.sortedLevels());
            if (key % every != 0) {
                store.put(key, 4 * KIB);
            }
            if (key % 64 == 0) {
                store.settle();
            }
        }
        store.settle();
        store.image();
        return store;
    }

    private Store deletedStore() throws Exception {
        return deletedStore(new Store(directory, 1));
    }

    private static Store deletedStore(Store store) throws Exception {
        for (int key = 0; key < 256; key++) {
            store.put(key, 64 * KIB);
        }
        store.flush();
        store.settle();
        for (int key = 0; key < 256; key += 4) {
            store.delete(key);
        }
        store.image();
        store.settle();
        return store;
    }

    /** 14 values in tables of the last level and Deletes of some of them in one table of level 0. */
    private Store deletesAboveTheLastLevel() throws Exception {
        var store = new Store(directory, 1);
        store.automatic(false);
        for (int key = 0; key < 14; key++) {
            store.put(key, 64 * KIB);
        }
        store.flush();
        store.db.compactRange(store.families.get(1));
        for (int key = 0; key < 14; key += 5) {
            store.delete(key);
        }
        store.flush();
        var levels = store.db.getLiveFilesMetaData().stream()
                .filter(file -> new String(file.columnFamilyName(), StandardCharsets.US_ASCII).equals("values"))
                .map(file -> file.level()).distinct().sorted().toList();
        assertEquals(List.of(0, 6), levels);
        return store;
    }

    private static Table table(String name, int level, long bytes, String smallest, String largest, long entries,
            long deletions) {
        return new Table(name, level, bytes, smallest.getBytes(StandardCharsets.US_ASCII),
                largest.getBytes(StandardCharsets.US_ASCII), entries, deletions, false);
    }
}
