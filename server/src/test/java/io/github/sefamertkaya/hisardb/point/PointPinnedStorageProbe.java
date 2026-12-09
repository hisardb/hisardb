package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;

/**
 * Research harness for M1-03e2: how much disk do pinned scan views hold under sustained writes, and how much larger do
 * they make a checkpoint image? A pinned view holds a RocksDB snapshot, so compaction keeps every version it can see.
 *
 * <p>On a one-voter group it loads KEYS keys of VALUE_BYTES, then overwrites random keys with IN_FLIGHT Puts
 * outstanding for SECONDS seconds in each condition, each on a fresh node: {@code none}, no view; {@code one}, one
 * view opened at the start, which its 30-second lease ends; {@code staggered}, a new view every 500 ms, so that up to
 * 60 of the 64 pins are held, each for its lease. Every two seconds it prints the bytes written and the disk used by
 * the store generation, counting each inode once. At the end of the window it takes a checkpoint and prints its size,
 * then the disk used by the store and the checkpoints together.
 *
 * <p>Arguments: {@code DIR KEYS VALUE_BYTES IN_FLIGHT SECONDS}. Not a test: it does not run in the Maven build. See
 * docs/research/2026-12-09-pinned-view-storage.md.
 */
public final class PointPinnedStorageProbe {
    private PointPinnedStorageProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        int keys = Integer.parseInt(args[1]);
        int valueBytes = Integer.parseInt(args[2]);
        int inFlight = Integer.parseInt(args[3]);
        int seconds = Integer.parseInt(args[4]);
        System.out.printf("CONFIG keys %d value %d B in flight %d seconds %d cpus %d java %s%n", keys, valueBytes,
                inFlight, seconds, Runtime.getRuntime().availableProcessors(), System.getProperty("java.version"));
        for (String condition : List.of("none", "one", "staggered")) {
            run(directory.resolve(condition), condition, keys, valueBytes, inFlight, seconds);
        }
        System.exit(0);
    }

    private static void run(Path voter, String condition, int keys, int valueBytes, int inFlight, int seconds)
            throws Exception {
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            var value = randomValue(valueBytes);
            var written = new AtomicLong();
            int[] next = {0};
            write(node, incarnation, keys, value, inFlight, 0, keys, next, written);
            long loaded = written.get();
            System.out.printf("LOADED %-9s %d MB; store %d MB%n", condition, loaded >> 20,
                    diskBytes(stores(voter)) >> 20);

            var random = new java.util.Random(42);
            var pins = new ArrayList<ByteString>();
            long began = System.nanoTime();
            long nextPin = began;
            long nextReport = began;
            var permits = new Semaphore(inFlight);
            var pending = new ArrayList<CompletableFuture<PointResult>>();
            long peakStore = 0;
            // A checkpoint every 10 seconds flushes the memtable, as the automatic checkpoints of a busy node would.
            var checkpoints = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
            checkpoints.scheduleWithFixedDelay(() -> {
                try {
                    var taken = node.takeCheckpoint(120);
                    System.out.printf("CHECKPOINT %-9s t %4.1f s base %s image %d MB store %d MB views %d%n",
                            condition, (System.nanoTime() - began) / 1e9, taken.map(Object::toString).orElse("none"),
                            diskBytes(List.of(voter.resolve("checkpoints"))) >> 20, diskBytes(stores(voter)) >> 20,
                            node.scans().size());
                } catch (IOException | RuntimeException failed) {
                    System.out.println("CHECKPOINT failed: " + failed);
                }
            }, 10, 10, TimeUnit.SECONDS);
            while (System.nanoTime() - began < TimeUnit.SECONDS.toNanos(seconds)) {
                long now = System.nanoTime();
                if (condition.equals("staggered") && now >= nextPin
                        || condition.equals("one") && pins.isEmpty()) {
                    pins.add(node.openScan(new ScanQuery(null, null, 16)).get(30, TimeUnit.SECONDS).scanId());
                    nextPin = now + TimeUnit.MILLISECONDS.toNanos(500);
                }
                if (now >= nextReport) {
                    long store = diskBytes(stores(voter));
                    peakStore = Math.max(peakStore, store);
                    System.out.printf("SAMPLE %-9s t %4.1f s written %d MB store %d MB views %d%n", condition,
                            (now - began) / 1e9, (written.get() - loaded) >> 20, store >> 20, node.scans().size());
                    nextReport = now + TimeUnit.SECONDS.toNanos(2);
                }
                permits.acquire();
                int key = random.nextInt(keys);
                int suffix = next[0]++;
                var future = node.submit(new PointCommand.Put(key(key), randomValue(valueBytes), incarnation,
                        PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW));
                future.whenComplete((result, failure) -> {
                    permits.release();
                    if (failure == null) {
                        written.addAndGet(valueBytes);
                    }
                });
                pending.add(future);
                if (pending.size() > 10_000) {
                    pending.removeIf(CompletableFuture::isDone);
                }
            }
            for (var future : pending) {
                future.get(60, TimeUnit.SECONDS);
            }
            checkpoints.shutdown();
            checkpoints.awaitTermination(120, TimeUnit.SECONDS);
            double elapsed = (System.nanoTime() - began) / 1e9;
            long overwritten = written.get() - loaded;
            long store = diskBytes(stores(voter));
            peakStore = Math.max(peakStore, store);
            var base = node.takeCheckpoint(120);
            long image = diskBytes(List.of(voter.resolve("checkpoints")));
            long both = diskBytes(both(voter));
            System.out.printf("RESULT %-9s overwrote %d MB in %.1f s (%.1f MB/s); views at end %d; store at end %d MB,"
                    + " peak %d MB; checkpoint %s image %d MB; store and checkpoints %d MB%n", condition,
                    overwritten >> 20, elapsed, overwritten / elapsed / 1e6, node.scans().size(), store >> 20,
                    peakStore >> 20, base.map(Object::toString).orElse("none"), image >> 20, both >> 20);
            for (var pin : pins) {
                node.scans().release(pin);
            }
        }
    }

    private static void write(RatisPointNode node, ByteString incarnation, int keys, ByteString value, int inFlight,
            int from, int to, int[] next, AtomicLong written) throws Exception {
        var permits = new Semaphore(inFlight);
        var futures = new ArrayList<CompletableFuture<PointResult>>();
        for (int key = from; key < to; key++) {
            permits.acquire();
            int suffix = next[0]++;
            var future = node.submit(new PointCommand.Put(key(key), value, incarnation,
                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW));
            future.whenComplete((result, failure) -> {
                permits.release();
                if (failure == null) {
                    written.addAndGet(value.size());
                }
            });
            futures.add(future);
        }
        for (var future : futures) {
            future.get(60, TimeUnit.SECONDS);
        }
    }

    /** Bytes of the regular files under {@code roots}, each inode counted once, so hard links count once. */
    static long diskBytes(List<Path> roots) throws IOException {
        var seen = new HashSet<Object>();
        long total = 0;
        for (Path root : roots) {
            if (!Files.exists(root)) {
                continue;
            }
            try (Stream<Path> files = Files.walk(root)) {
                for (Path file : (Iterable<Path>) files::iterator) {
                    try {
                        if (Files.isRegularFile(file) && seen.add(Files.getAttribute(file, "unix:ino"))) {
                            total += Files.size(file);
                        }
                    } catch (java.nio.file.NoSuchFileException gone) {
                        // RocksDB deleted it meanwhile.
                    }
                }
            } catch (java.io.UncheckedIOException walkRace) {
                // A directory vanished during the walk; the next sample counts again.
            }
        }
        return total;
    }

    private static List<Path> stores(Path voter) throws IOException {
        return StoreGenerations.list(voter);
    }

    private static List<Path> both(Path voter) throws IOException {
        var roots = new ArrayList<>(stores(voter));
        roots.add(voter.resolve("checkpoints"));
        return roots;
    }

    private static ByteString randomValue(int bytes) {
        byte[] value = new byte[bytes];
        java.util.concurrent.ThreadLocalRandom.current().nextBytes(value);
        return ByteString.copyFrom(value);
    }

    private static ByteString key(int index) {
        return ByteString.copyFromUtf8(String.format("key-%08d", index));
    }
}
