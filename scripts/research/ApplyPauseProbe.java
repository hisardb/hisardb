package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDB;

/**
 * M1-40 research probe: how long one apply can take when the store gets entries faster than RocksDB can flush and
 * compact them, which ends in RocksDB's own write stop. No Raft log and no network slow the entries down here, so the
 * pauses are longer than in a group on the same disk. See docs/research/2026-12-22-apply-that-never-returns.md.
 *
 * <p>Arguments: {@code DIR SIZES_MIB SECONDS NOISE [CAPTURES]}. For each store size it overwrites random keys of 1 MiB values without
 * a pause, while {@code NOISE} threads sync 64 KiB each to files on the same disk, and prints a {@code PAUSE} line.
 * With {@code CAPTURES} {@code always} or {@code deferred}, it also captures a checkpoint between two applies after every
 * 205 MiB, as a voter does at the replay debt mark: in any case, or only while the capture would not wait for a compaction.
 * This process holds one store, as a voter's does. A cluster in one JVM shares RocksDB's background threads among its
 * voters, so there a voter also waits for the compactions of the others.
 */
public final class ApplyPauseProbe {
    private static final int VALUE_BYTES = PointCommand.MAX_VALUE_BYTES - 1024;

    private ApplyPauseProbe() {}

    /** Threads that sync to the same disk, and the slowest sync they saw. */
    static final class SyncNoise implements AutoCloseable {
        private final AtomicBoolean ended = new AtomicBoolean();
        private final AtomicLong slowest = new AtomicLong();
        private final List<Thread> threads = new ArrayList<>();

        SyncNoise(Path directory, int count) {
            for (int i = 0; i < count; i++) {
                Path file = directory.resolve("noise-" + i);
                threads.add(Thread.ofPlatform().daemon().start(() -> {
                    var block = ByteBuffer.allocateDirect(64 << 10);
                    try (var channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                        for (long at = 0; !ended.get(); at = (at + block.capacity()) % (64 << 20)) {
                            channel.write(block.clear(), at);
                            long began = System.nanoTime();
                            channel.force(true);
                            slowest.accumulateAndGet(System.nanoTime() - began, Math::max);
                        }
                    } catch (IOException failed) {
                        throw new java.io.UncheckedIOException(failed);
                    }
                }));
            }
        }

        long slowestMillis() {
            return TimeUnit.NANOSECONDS.toMillis(slowest.get());
        }

        @Override
        public void close() throws InterruptedException {
            ended.set(true);
            for (var thread : threads) {
                thread.join();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Path root = Files.createDirectories(Path.of(args[0]));
        int seconds = Integer.parseInt(args[2]);
        int noise = Integer.parseInt(args[3]);
        String captures = args.length > 4 ? args[4] : "none";
        if (!List.of("none", "always", "deferred").contains(captures)) {
            throw new IllegalArgumentException("Unknown capture mode: " + captures);
        }
        System.out.printf("ENV java=%s os=%s %s cpus=%d%n", System.getProperty("java.version"),
                System.getProperty("os.name"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors());
        for (String size : args[1].split(",")) {
            run(Files.createDirectory(root.resolve("pause-" + size + "-" + System.nanoTime())), Integer.parseInt(size),
                    seconds, noise, captures);
        }
    }

    private static void run(Path directory, int storeMib, int seconds, int noiseThreads,
            String captures) throws Exception {
        var incarnation = PointFaultCluster.newIncarnation();
        var random = new Random(storeMib);
        var value = new byte[VALUE_BYTES];
        long index = 1;
        try (var store = RocksPointStore.create(directory.resolve("points"), incarnation);
                var noise = new SyncNoise(directory, noiseThreads)) {
            store.advance(1, 0);
            store.apply(1, index, new PointCommand.Bootstrap(incarnation, PointFaultCluster.NOW));
            var db = (RocksDB) field(store, "db");
            var values = (ColumnFamilyHandle) ((List<?>) field(store, "families")).get(1);
            var ended = new AtomicBoolean();
            var stopped = new AtomicLong();
            var mostTables = new AtomicLong();
            var sampler = Thread.ofPlatform().daemon().start(() -> {
                try {
                    while (!ended.get()) {
                        if (db.getLongProperty(values, "rocksdb.is-write-stopped") != 0) {
                            stopped.incrementAndGet();
                        }
                        mostTables.accumulateAndGet(Long.parseLong(
                                db.getProperty(values, "rocksdb.num-files-at-level0")), Math::max);
                        Thread.sleep(20);
                    }
                } catch (Exception failed) {
                    throw new IllegalStateException(failed);
                }
            });
            var env = org.rocksdb.Env.getDefault();
            System.out.printf("ENV backgroundThreads low=%d high=%d%n",
                    env.getBackgroundThreads(org.rocksdb.Priority.LOW), env.getBackgroundThreads(org.rocksdb.Priority.HIGH));
            long longestCapture = 0;
            long tablesAtLongest = 0;
            int captured = 0;
            int deferred = 0;
            long capturedAt = 0;
            var stages = Files.createDirectory(directory.resolve("stages"));
            long began = System.nanoTime();
            long longest = 0;
            int above = 0;
            while (System.nanoTime() - began < TimeUnit.SECONDS.toNanos(seconds)) {
                random.nextBytes(value);
                var put = new PointCommand.Put(ByteString.copyFromUtf8("key-" + random.nextInt(storeMib)),
                        ByteString.copyFrom(value), incarnation,
                        PointFaultCluster.uuidV7(PointFaultCluster.NOW, (int) index), PointFaultCluster.NOW);
                long at = System.nanoTime();
                store.apply(1, ++index, put);
                long took = System.nanoTime() - at;
                longest = Math.max(longest, took);
                if (took > TimeUnit.SECONDS.toNanos(1)) {
                    above++;
                }
                if (!captures.equals("none") && index - capturedAt >= 205) {
                    if (captures.equals("deferred") && store.captureWouldWait()) {
                        deferred++;
                        continue;
                    }
                    capturedAt = index;
                    long tables = Long.parseLong(db.getProperty(values, "rocksdb.num-files-at-level0"));
                    var stage = stages.resolve("s" + captured++);
                    long start = System.nanoTime();
                    store.checkpointTo(stage);
                    long lasted = System.nanoTime() - start;
                    if (lasted > longestCapture) {
                        longestCapture = lasted;
                        tablesAtLongest = tables;
                    }
                    if (lasted > TimeUnit.SECONDS.toNanos(5)) {
                        System.out.printf("STALL capture ms=%d level0Before=%d level0After=%s%n",
                                TimeUnit.NANOSECONDS.toMillis(lasted), tables,
                                db.getProperty(values, "rocksdb.num-files-at-level0"));
                    }
                    AdmissionThroughputProbe.deleteTree(stage);
                }
            }
            double ran = (System.nanoTime() - began) / 1e9;
            ended.set(true);
            sampler.join();
            System.out.printf("PAUSE storeMiB=%d seconds=%.0f noise=%d applied=%d MiBps=%.1f longestApplyMs=%d"
                    + " appliesAbove1s=%d writeStoppedMs=%d mostLevel0Tables=%d slowestNoiseSyncMs=%d"
                    + " captures=%s captured=%d deferred=%d longestCaptureMs=%d level0AtLongest=%d%n", storeMib, ran,
                    noiseThreads, index - 1, (index - 1) / ran, TimeUnit.NANOSECONDS.toMillis(longest), above,
                    stopped.get() * 20, mostTables.get(), noise.slowestMillis(), captures, captured, deferred,
                    TimeUnit.NANOSECONDS.toMillis(longestCapture), tablesAtLongest);
        }
        AdmissionThroughputProbe.deleteTree(directory);
    }

    static Object field(Object owner, String name) throws ReflectiveOperationException {
        var field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }
}
