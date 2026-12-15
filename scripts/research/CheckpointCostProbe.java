package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Random;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * M1-11b research probe: what one point checkpoint costs, by store size. See
 * docs/research/2026-12-15-checkpoint-cost.md.
 *
 * <p>Arguments: {@code DIR SIZES_MIB SAMPLES DROP_CACHES}, for example {@code /tmp/cost 1024,4096 3 false}. For each
 * size in the comma-separated list it creates a {@link RocksPointStore} in a fresh directory under {@code DIR}, applies
 * a bootstrap and that many Puts of random 1 MiB values under distinct keys through {@link RocksPointStore#apply}, as
 * the state machine does (one synced batch per entry), and prints a {@code LOAD} line. Then, {@code SAMPLES} times, it
 * overwrites 5% of the keys and runs the production checkpoint: {@link CheckpointStage#stage} (RocksDB checkpoint,
 * inventory with SHA-256, file syncs, manifest, verification) and {@link CheckpointPublisher#publish} (verification,
 * image sync, pointer), as {@code LocalCheckpoints.checkpoint} does on the Ratis updater thread. On the published image
 * it then times the parts: {@link CheckpointStage#verify} (two hashing passes and one read-only open),
 * {@link PointRecoveryWitness#readCheckpointPosition} (the open alone), {@link CheckpointStage#syncImage} (one sync
 * pass) and {@link RocksPointStore#checkpointTo} into a scratch directory (the RocksDB checkpoint alone, with nothing
 * left to flush). It prints a {@code SAMPLE} line per checkpoint.
 *
 * <p>With {@code DROP_CACHES} true (Linux with passwordless sudo only) it drops the page cache before the production
 * checkpoint and again before a second, cold, verification, so both warm and cold reads are measured.
 *
 * <p>Build and run from the repository root (the same commands as .github/workflows/research-probe.yml):
 * <pre>
 * mvn -B -o -q -pl server -am compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 * javac -d /tmp/probe -cp server/target/classes:$(cat /tmp/cp.txt) scripts/research/CheckpointCostProbe.java
 * java --enable-native-access=ALL-UNNAMED -cp /tmp/probe:server/target/classes:$(cat /tmp/cp.txt) \
 *     io.github.sefamertkaya.hisardb.point.CheckpointCostProbe /tmp/cost 1024 3 false
 * </pre>
 * The class is compiled into the server's package because the checkpoint classes are package-private; it must run on
 * the application class path, not through the single-file source launcher.
 */
public final class CheckpointCostProbe {
    private static final long MIB = 1L << 20;
    private static final int VALUE_BYTES = PointCommand.MAX_VALUE_BYTES - 1024;
    private static final long NOW = 1_800_000_000_000L;
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[] {
        (byte) 0xff, 0, (byte) 0x9b, 0x6f, (byte) 0xa7, 0x21, 0x49, (byte) 0xc3,
        (byte) 0xa2, 0x05, 0x78, 0x12, (byte) 0xb9, 0x78, (byte) 0x88, 0x7a});
    private static final CheckpointManifest.Identity IDENTITY = new CheckpointManifest.Identity(
            ByteString.copyFrom(new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}), INCARNATION,
            ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {1})));

    private CheckpointCostProbe() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            throw new IllegalArgumentException("Usage: DIR SIZES_MIB SAMPLES DROP_CACHES");
        }
        Path root = Path.of(args[0]).toAbsolutePath();
        int samples = Integer.parseInt(args[2]);
        boolean dropCaches = Boolean.parseBoolean(args[3]);
        Files.createDirectories(root);
        System.out.printf("ENV java=%s os=%s %s cpus=%d maxHeapMiB=%d%n", Runtime.version(),
                System.getProperty("os.name"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(), Runtime.getRuntime().maxMemory() / MIB);
        for (String size : args[1].split(",")) {
            measure(root.resolve("store-" + size + "-" + UUID.randomUUID()), Integer.parseInt(size), samples,
                    dropCaches);
        }
    }

    private static void measure(Path dir, int storeMib, int samples, boolean dropCaches) throws Exception {
        Files.createDirectories(dir);
        var random = new Random(storeMib);
        var value = new byte[VALUE_BYTES];
        long index = 0;
        try (var store = RocksPointStore.create(dir.resolve("points"), INCARNATION);
                var publisher = CheckpointPublisher.create(dir.resolve("checkpoints"), IDENTITY,
                        LocalCheckpoints.MAX_BYTES)) {
            store.bindCheckpointIdentity(IDENTITY);
            store.advance(1, index);
            store.apply(1, ++index, new PointCommand.Bootstrap(INCARNATION, NOW));
            long start = System.nanoTime();
            for (int key = 0; key < storeMib; key++) {
                random.nextBytes(value);
                store.apply(1, ++index, put(key, value, index));
            }
            double loadSeconds = seconds(start);
            System.out.printf("LOAD storeMiB=%d seconds=%.1f MiBps=%.1f storeBytes=%d%n", storeMib, loadSeconds,
                    storeMib / loadSeconds, bytesUnder(dir.resolve("points")));

            for (int sample = 1; sample <= samples; sample++) {
                for (int i = 0; i < Math.max(1, storeMib / 20); i++) {
                    random.nextBytes(value);
                    store.apply(1, ++index, put(random.nextInt(storeMib), value, index));
                }
                if (dropCaches) {
                    dropCaches();
                }
                index = measureSealed(store, publisher, storeMib, sample, random, index, storeMib / loadSeconds / 2);
                if (dropCaches) {
                    dropCaches();
                }
                long t0 = System.nanoTime();
                var staged = CheckpointStage.stage(store, publisher.stagingDirectory(), "s-probe-" + sample, IDENTITY,
                        LocalCheckpoints.MAX_BYTES);
                long t1 = System.nanoTime();
                var published = publisher.publish(publisher.begin(), staged.directory());
                long t2 = System.nanoTime();

                Path image = published.directory();
                long verifyWarm = timed(() -> CheckpointStage.verify(image, IDENTITY, LocalCheckpoints.MAX_BYTES));
                long open = timed(() -> PointRecoveryWitness.readCheckpointPosition(image.resolve(CheckpointStage.DATA),
                        INCARNATION, IDENTITY));
                long sync = timed(() -> CheckpointStage.syncImage(image));
                Path scratch = dir.resolve("scratch");
                long rocks = timed(() -> store.checkpointTo(scratch));
                deleteTree(scratch);
                long verifyCold = -1;
                if (dropCaches) {
                    dropCaches();
                    verifyCold = timed(() -> CheckpointStage.verify(image, IDENTITY, LocalCheckpoints.MAX_BYTES));
                }
                long imageBytes = published.manifest().totalBytes();
                long hashPass = (verifyWarm - open) / 2;
                System.out.printf("SAMPLE storeMiB=%d sample=%d coldPipeline=%s imageBytes=%d files=%d stageMs=%d"
                        + " publishMs=%d totalMs=%d verifyWarmMs=%d verifyColdMs=%d openMs=%d syncMs=%d"
                        + " rocksCheckpointMs=%d hashPassMs=%d hashMiBps=%.0f%n",
                        storeMib, sample, dropCaches, imageBytes, published.manifest().files().size(),
                        ms(t1 - t0), ms(t2 - t1), ms(t2 - t0), ms(verifyWarm), verifyCold < 0 ? -1 : ms(verifyCold),
                        ms(open), ms(sync), ms(rocks), ms(hashPass),
                        hashPass <= 0 ? 0.0 : imageBytes / (double) MIB / (hashPass / 1e9));
            }
        }
        deleteTree(dir);
    }

    /**
     * M1-14 (ADR 0009): the capture on the caller, which application waits for, then sealing with one read and reused
     * table digests and publishing on another thread, while this thread keeps applying Puts as the updater would. The
     * reference image is the one the previous sample's publication left, as in production. The Puts during the publication
     * run at half the load rate of this machine, a sustained rate the device can absorb, so that their latency shows
     * the effect of the publication rather than a growing queue. Prints a {@code SEALED} line.
     */
    private static long measureSealed(RocksPointStore store, CheckpointPublisher publisher, int storeMib, int sample,
            Random random, long index, double writeMibps) throws Exception {
        long c0 = System.nanoTime();
        var captured = CheckpointStage.capture(store, publisher.stagingDirectory(), "c-probe-" + sample);
        long captureNanos = System.nanoTime() - c0;
        var sealedRef = new java.util.concurrent.atomic.AtomicReference<CheckpointStage.Sealed>();
        try (var background = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            long p0 = System.nanoTime();
            var publication = background.submit(() -> {
                try (var pin = publisher.pinIfPublished()) {
                    var sealed = CheckpointStage.seal(captured, publisher.stagingDirectory(), IDENTITY,
                            LocalCheckpoints.MAX_BYTES, pin == null ? null : pin.published(), () -> false,
                            CheckpointStage.ReadObserver.NONE);
                    sealedRef.set(sealed);
                    var published = publisher.publish(publisher.begin(), sealed);
                    return System.nanoTime() - p0;
                }
            });
            var value = new byte[VALUE_BYTES];
            long writes = 0;
            long spacing = (long) (1e9 / writeMibps);
            long next = System.nanoTime();
            long maxApply = 0;
            long totalApply = 0;
            while (!publication.isDone()) {
                long wait = next - System.nanoTime();
                if (wait > 0) {
                    java.util.concurrent.locks.LockSupport.parkNanos(wait);
                    continue;
                }
                next += spacing;
                random.nextBytes(value);
                long a0 = System.nanoTime();
                store.apply(1, ++index, put(random.nextInt(storeMib), value, index));
                long took = System.nanoTime() - a0;
                maxApply = Math.max(maxApply, took);
                totalApply += took;
                writes++;
            }
            long publishNanos = publication.get();
            var sealed = sealedRef.get();
            System.out.printf("SEALED storeMiB=%d sample=%d captureMs=%d sealPublishMs=%d hashedBytes=%d reusedBytes=%d"
                    + " writeMiBps=%.1f writesDuring=%d meanApplyMs=%.2f maxApplyMs=%.2f%n", storeMib, sample, ms(captureNanos),
                    ms(publishNanos), sealed.hashedBytes(), sealed.reusedBytes(), writeMibps, writes,
                    writes == 0 ? 0.0 : totalApply / 1e6 / writes, maxApply / 1e6);
        }
        return index;
    }

    private static PointCommand.Put put(int key, byte[] value, long index) {
        long time = NOW + index;
        return new PointCommand.Put(ByteString.copyFromUtf8("key-" + key), ByteString.copyFrom(value), INCARNATION,
                ByteString.copyFrom(ByteBuffer.allocate(16).putLong((time << 16) | 0x7000)
                        .putLong(Long.MIN_VALUE | index).array()), time);
    }

    @FunctionalInterface
    private interface Step {
        void run() throws Exception;
    }

    private static long timed(Step step) throws Exception {
        long start = System.nanoTime();
        step.run();
        return System.nanoTime() - start;
    }

    private static long ms(long nanos) {
        return nanos / 1_000_000;
    }

    private static double seconds(long start) {
        return (System.nanoTime() - start) / 1e9;
    }

    private static void dropCaches() throws IOException, InterruptedException {
        var process = new ProcessBuilder("sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches")
                .inheritIO().start();
        if (process.waitFor() != 0) {
            throw new IOException("Dropping the page cache failed");
        }
    }

    private static long bytesUnder(Path root) throws IOException {
        try (Stream<Path> files = Files.walk(root)) {
            return files.filter(Files::isRegularFile).mapToLong(path -> {
                try {
                    return Files.size(path);
                } catch (IOException gone) {
                    return 0;
                }
            }).sum();
        }
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException failure) throws IOException {
                if (failure != null) {
                    throw failure;
                }
                Files.delete(directory);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
