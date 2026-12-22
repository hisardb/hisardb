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
        private final WriteOptions writes = new WriteOptions();
        private final TreeMap<String, byte[]> model = new TreeMap<>();
        private final Random random;
        private int images;

        Store(Path root, long seed) throws RocksDBException {
            this.root = root;
            random = new Random(seed);
            try (var options = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
                    var family = RocksPointStore.familyOptions().setTargetFileSizeBase(TABLE)
                            .setMaxCompactionBytes(REACH).setWriteBufferSize(TABLE).setMaxBytesForLevelBase(4 * TABLE)) {
                db = RocksDB.open(options, root.resolve("live").toString(),
                        List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, family),
                                new ColumnFamilyDescriptor("values".getBytes(StandardCharsets.US_ASCII), family)),
                        families);
            }
            compactor = new ValueCompactor(db, families.get(1), REACH, TABLE);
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
        }
    }

    /**
     * Random stores with deletions and overwrites, dense or thin, with small and large values. No step ever adds more to
     * the disk than its estimate, the steps end, every entry stays right, and the store ends near its live size.
     */
    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
    void stepsStayWithinTheirEstimateAndEndNearTheLiveSize(long seed) throws Exception {
        var random = new Random(seed);
        try (var store = new Store(directory, seed)) {
            int bytes = random.nextBoolean() ? 4 * KIB : 64 * KIB;
            int keys = (int) ((6L + random.nextInt(10)) * KIB * KIB / bytes);
            for (int key = 0; key < keys; key++) {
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

            int steps = 0;
            while (true) {
                store.automatic(false);
                long before = PointStoreInspection.tableBytes(directory);
                var growth = new AtomicLong();
                var estimate = new AtomicLong();
                var running = new AtomicBoolean(true);
                var sampler = Thread.ofPlatform().start(() -> {
                    while (running.get()) {
                        try {
                            growth.accumulateAndGet(PointStoreInspection.tableBytes(directory) - before, Math::max);
                        } catch (IOException vanished) {
                            // Sampled again.
                        }
                    }
                });
                ValueCompactor.Result result;
                try {
                    result = store.compactor.step(Long.MAX_VALUE, step -> estimate.set(step.bytes()));
                } finally {
                    running.set(false);
                    sampler.join();
                    store.automatic(true);
                }
                if (result.outcome() == Outcome.NOTHING_LEFT) {
                    break;
                }
                if (result.outcome() == Outcome.COMPACTED) {
                    assertTrue(growth.get() <= estimate.get(),
                            "a step grew by " + growth.get() + " with estimate " + estimate.get());
                    assertTrue(++steps < 500, "the steps end");
                }
                store.image();
                store.settle();
            }
            store.verify();
            long held = PointStoreInspection.tableBytes(directory);
            assertTrue(held <= store.liveBytes() * 1.05 + 64 * KIB,
                    held + " bytes held for " + store.liveBytes() + " live bytes after " + steps + " steps");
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

    /** A canceled step leaves nothing behind, and only more room lets it run again. */
    @Test
    void aCanceledStepNeedsMoreRoomTheNextTime() throws Exception {
        try (var store = deletedStore()) {
            long before = PointStoreInspection.tableBytes(directory);
            long room = 1L << 30;
            var canceled = new ArrayList<ValueCompactor.Step>();
            // Every step is canceled until none fits any more, each needing twice the room of its last try.
            ValueCompactor.Result result;
            while ((result = store.compactor.step(room, step -> {
                canceled.add(step);
                store.compactor.cancel();
            })).outcome() == Outcome.CANCELED) {
                store.settle();
                assertEquals(before, PointStoreInspection.tableBytes(directory));
                room = canceled.getFirst().room();
                assertTrue(canceled.size() < 200, "canceled steps end");
            }
            assertEquals(Outcome.NO_ROOM, result.outcome());
            assertEquals(canceled.size(), canceled.stream().map(step -> step.table().name()).distinct().count(),
                    "no table is tried again in the same room");
            assertTrue(result.bytes() > room);
            assertEquals(Outcome.COMPACTED, store.compactor.step(result.bytes(), step -> {}).outcome());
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

    /** RocksDB writes a table once on each level it passes, also where nothing overlaps it. */
    @Test
    void theEstimateCountsEveryLevelAStepPasses() {
        var bottom = table("bottom", 6, 64, "a", "m", 1000, 0);
        var top = table("top", 4, 10, "b", "c", 100, 0);
        // Level 5 gets 10 bytes, which stay while level 6 gets 10 + 64.
        assertEquals(84, ValueCompactor.steps(List.of(bottom, top), 4, 6, 16, 8, 0).getFirst().bytes());
        // From level 0: both tables into level 4, then one key's table and its reach on levels 5 and 6.
        var zero = table("zero", 0, 10, "b", "c", 100, 0);
        assertEquals(20 + 2 * 24, ValueCompactor.steps(List.of(bottom, top, zero), 4, 6, 16, 8, 0).stream()
                .filter(step -> step.table() == zero).findFirst().orElseThrow().bytes());
    }

    /** Deletions come first, a table waits for the ones above it, and new data alone is no reason to compact. */
    @Test
    void thePlanStartsAtDeletionsAndNeverBelowAnOverlappingTable() {
        var bottom = table("bottom", 6, 64, "a", "m", 1000, 0);
        var other = table("other", 6, 64, "n", "z", 1000, 0);
        var overwrites = table("overwrites", 5, 32, "b", "c", 500, 0);
        var deletions = table("deletions", 5, 1, "o", "p", 100, 100);
        var covered = table("covered", 5, 1, "q", "r", 100, 100);
        var above = table("above", 4, 1, "q", "q", 1, 0);
        var fresh = table("fresh", 5, 32, "zz", "zzz", 500, 0);
        var steps = ValueCompactor.steps(List.of(bottom, other, overwrites, deletions, covered, above, fresh), 4, 6, 16,
                8, 0);
        assertEquals(List.of("deletions", "overwrites", "above"),
                steps.stream().map(step -> step.table().name()).toList());
        assertEquals(65, steps.get(0).bytes(), "the table and the one it reaches");
        assertEquals(96, steps.get(1).bytes());
    }

    private Store deletedStore() throws Exception {
        var store = new Store(directory, 1);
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

    private static Table table(String name, int level, long bytes, String smallest, String largest, long entries,
            long deletions) {
        return new Table(name, level, bytes, smallest.getBytes(StandardCharsets.US_ASCII),
                largest.getBytes(StandardCharsets.US_ASCII), entries, deletions, false);
    }
}
