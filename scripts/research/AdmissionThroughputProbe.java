package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;

/**
 * M1-14 research probe for ADR 0009 acceptance tests 2 and 7: sustained Puts on a three-voter in-process group, with
 * the replay debt admission at several restart reserves and without it. See docs/research/2026-12-15-async-checkpoint.md.
 *
 * <p>Arguments: {@code DIR SIZES_MIB MODES SECONDS WRITERS [REPEATS [NOISE]]}, for example
 * {@code /tmp/adm 1024,4096 R1024,off1024,R2048,off2048 120 4 2}.
 * For each size and mode it starts a fresh group under {@code DIR}, loads that many distinct keys with random 1 MiB
 * values through the leader (retrying a {@code CHECKPOINT_BACKLOG} rejection), and prints a {@code LOAD} line. Every voter
 * then takes a checkpoint, so each mode starts with no debt and no publication in flight. Then, for
 * {@code SECONDS}, {@code WRITERS} closed-loop threads overwrite random loaded keys, so the store keeps its size, while
 * one reader issues a linearizable Get every 20 ms. A writer that is rejected with {@code CHECKPOINT_BACKLOG} waits 50 ms
 * and tries a new Put. The probe samples the leader's replay debt from its log directory every 250 ms. It prints one
 * {@code RUN} line per mode and repetition; the modes alternate within each repetition.
 *
 * <p>Modes: {@code R<MiB>} runs with admission on and that restart reserve, so {@code D_max = R / 5} and the request
 * mark is {@code D_max / 2}. {@code off<MiB>} runs without admission and with Ratis's entry trigger set to the mark's bytes
 * of that reserve in 1 MiB entries ({@code off1024}: 102 entries), so checkpoints start at about the same point but
 * nothing bounds the debt. {@code off} alone means {@code off1024}. Admission requests a checkpoint from the report
 * thread about once a second; Ratis's trigger fires on the next apply, so the two still differ in when they start one.
 *
 * <p>A Put that has no reply within the 5 s submission timeout counts as a timeout: the RPC layer answers it with
 * {@code DEADLINE_EXCEEDED}. Everything runs in one JVM on one disk, so the three voters share the device; the numbers
 * describe this machine, not a deployment.
 *
 * <p>Build and run from the repository root (the same commands as .github/workflows/research-probe.yml):
 * <pre>
 * mvn -B -o -q -pl server -am compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 * javac -d /tmp/probe -cp server/target/classes:$(cat /tmp/cp.txt) scripts/research/AdmissionThroughputProbe.java \
 *     server/src/test/java/io/github/hisardb/point/PointFaultCluster.java
 * java --enable-native-access=ALL-UNNAMED -cp /tmp/probe:server/target/classes:$(cat /tmp/cp.txt) \
 *     io.github.hisardb.point.AdmissionThroughputProbe /tmp/adm 1024 R1024,off1024 120 4
 * </pre>
 */
public final class AdmissionThroughputProbe {
    private static final long MIB = 1L << 20;
    private static final int VALUE_BYTES = PointCommand.MAX_VALUE_BYTES - 1024;
    private static final int LOAD_IN_FLIGHT = 8;

    private AdmissionThroughputProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path root = Files.createDirectories(Path.of(args[0]));
        int[] sizes = Arrays.stream(args[1].split(",")).mapToInt(Integer::parseInt).toArray();
        String[] modes = args[2].split(",");
        int seconds = Integer.parseInt(args[3]);
        int writers = Integer.parseInt(args[4]);
        int repeats = args.length > 5 ? Integer.parseInt(args[5]) : 1;
        int noise = args.length > 6 ? Integer.parseInt(args[6]) : 0;
        System.out.printf("ENV java=%s os=%s %s cpus=%d maxHeapMiB=%d%n", System.getProperty("java.version"),
                System.getProperty("os.name"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(), Runtime.getRuntime().maxMemory() / MIB);
        for (int size : sizes) {
            for (int repeat = 1; repeat <= repeats; repeat++) {
                for (String mode : modes) {
                    Path directory = root.resolve(size + "-" + mode + "-" + repeat);
                    deleteTree(directory);
                    Files.createDirectories(directory);
                    try {
                        run(directory, size, mode, seconds, writers, repeat, noise);
                    } finally {
                        deleteTree(directory);
                    }
                }
            }
        }
    }

    private static void run(Path directory, int sizeMib, String mode, int seconds, int writers, int repeat,
            int noiseThreads)
            throws Exception {
        boolean admission = !mode.startsWith("off");
        String reserveMib = admission ? mode.substring(1) : mode.substring(3);
        long reserve = (reserveMib.isEmpty() ? 1024 : Long.parseLong(reserveMib)) * MIB;
        Consumer<RaftProperties> tuning = properties -> {
            properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, reserve);
            properties.setBoolean(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, admission);
            // The probe measures how long the leader makes no progress (M1-40), so nothing may cut that short.
            properties.setLong(RatisPointNode.LEADER_STALL_LIMIT_KEY, TimeUnit.DAYS.toMillis(1));
            if (!admission) {
                RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, reserve / 5 / 2 / MIB);
            }
        };
        RocksPointStore.BeforeWrite none = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(none, none, none), (from, to) -> true, tuning)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            Path log = logDirectory(cluster.voterRoot(leader));
            var stalls = Thread.ofPlatform().daemon().name("stall-report").start(() -> reportStalls(node));
            var random = new Random(sizeMib);
            var mutations = new AtomicLong(1);

            long loadStart = System.nanoTime();
            var permits = new Semaphore(LOAD_IN_FLIGHT);
            var loadFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            for (int key = 0; key < sizeMib; key++) {
                permits.acquire();
                if (loadFailure.get() != null) {
                    throw new IOException("Loading failed", loadFailure.get());
                }
                int k = key;
                var value = randomValue(random);
                Thread.ofVirtual().start(() -> {
                    try {
                        putAdmitted(cluster, node, k, value, mutations);
                    } catch (Throwable failure) {
                        loadFailure.compareAndSet(null, failure);
                    } finally {
                        permits.release();
                    }
                });
            }
            permits.acquire(LOAD_IN_FLIGHT);
            permits.release(LOAD_IN_FLIGHT);
            if (loadFailure.get() != null) {
                throw new IOException("Loading failed", loadFailure.get());
            }
            double loadSeconds = (System.nanoTime() - loadStart) / 1e9;
            System.out.printf("LOAD storeMiB=%d mode=%s repeat=%d seconds=%.1f MiBps=%.1f%n", sizeMib, mode, repeat,
                    loadSeconds,
                    sizeMib / loadSeconds);
            // Each mode starts from a durable base on every voter, with no publication in flight.
            for (var voter : cluster.nodes()) {
                voter.takeCheckpoint(1_800);
            }

            // Only now: with much noise, loading would run into the submission timeout.
            var noise = new ApplyPauseProbe.SyncNoise(directory, noiseThreads);
            var stop = new AtomicBoolean();
            var latencies = new ConcurrentLinkedQueue<Long>();
            var getLatencies = new ConcurrentLinkedQueue<Long>();
            var accepted = new AtomicLong();
            var rejected = new AtomicLong();
            var timeouts = new AtomicLong();
            var errors = new ConcurrentLinkedQueue<String>();
            var gets = new AtomicLong();
            var getRejected = new AtomicLong();
            var getTimeouts = new AtomicLong();
            var threads = new ArrayList<Thread>();
            for (int w = 0; w < writers; w++) {
                var writerRandom = new Random(sizeMib * 31L + w);
                threads.add(Thread.ofPlatform().name("writer-" + w).start(() -> {
                    while (!stop.get()) {
                        int key = writerRandom.nextInt(sizeMib);
                        var value = randomValue(writerRandom);
                        long started = System.nanoTime();
                        try {
                            node.submit(put(cluster, key, value, mutations)).get(30, TimeUnit.SECONDS);
                            latencies.add(System.nanoTime() - started);
                            accepted.incrementAndGet();
                        } catch (ExecutionException failure) {
                            if (failure.getCause() instanceof ReplayDebt.Backlog) {
                                rejected.incrementAndGet();
                                sleep(50);
                            } else if (failure.getCause() instanceof TimeoutException) {
                                timeouts.incrementAndGet();
                            } else {
                                errors.add(String.valueOf(failure.getCause()));
                                sleep(50);
                            }
                        } catch (TimeoutException hung) {
                            timeouts.incrementAndGet();
                        } catch (Exception failure) {
                            errors.add(String.valueOf(failure));
                        }
                    }
                }));
            }
            threads.add(Thread.ofPlatform().name("reader").start(() -> {
                var readerRandom = new Random(7);
                while (!stop.get()) {
                    long started = System.nanoTime();
                    try {
                        node.submit(new PointCommand.Get(key(readerRandom.nextInt(sizeMib))))
                                .get(30, TimeUnit.SECONDS);
                        getLatencies.add(System.nanoTime() - started);
                        gets.incrementAndGet();
                    } catch (ExecutionException failure) {
                        if (failure.getCause() instanceof ReplayDebt.Backlog) {
                            getRejected.incrementAndGet();
                        } else if (failure.getCause() instanceof TimeoutException) {
                            getTimeouts.incrementAndGet();
                        } else {
                            errors.add("get " + failure.getCause());
                        }
                    } catch (TimeoutException hung) {
                        getTimeouts.incrementAndGet();
                    } catch (Exception failure) {
                        errors.add("get " + failure);
                    }
                    sleep(20);
                }
            }));

            long runStart = System.nanoTime();
            long maxDebt = 0;
            long sumDebt = 0;
            long samples = 0;
            long firstBase = node.publishedBase().map(TermIndex::getIndex).orElse(-1L);
            long lastBase = firstBase;
            int bases = 0;
            while (System.nanoTime() - runStart < TimeUnit.SECONDS.toNanos(seconds)) {
                long base = node.publishedBase().map(TermIndex::getIndex).orElse(-1L);
                if (base != lastBase) {
                    bases++;
                    lastBase = base;
                }
                try {
                    long debt = ReplayDebt.sample(log, base);
                    maxDebt = Math.max(maxDebt, debt);
                    sumDebt += debt;
                    samples++;
                } catch (IOException raced) {
                    // A segment closed or purged under the listing; the next sample sees it.
                }
                sleep(250);
            }
            stop.set(true);
            for (var thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(60));
            }
            double runSeconds = (System.nanoTime() - runStart) / 1e9;
            long[] sorted = latencies.stream().mapToLong(Long::longValue).sorted().toArray();
            long[] getSorted = getLatencies.stream().mapToLong(Long::longValue).sorted().toArray();
            long limit = admission ? reserve / 5 : -1;
            long mark = reserve / 5 / 2;
            System.out.printf("RUN storeMiB=%d mode=%s repeat=%d markMiB=%.0f DmaxMiB=%.0f seconds=%.0f writers=%d"
                    + " accepted=%d"
                    + " MiBps=%.1f rejected=%d timeouts=%d errors=%d p50Ms=%.0f p99Ms=%.0f p999Ms=%.0f maxMs=%.0f"
                    + " meanDebtMiB=%.0f maxDebtMiB=%.0f bases=%d failedPublications=%d gets=%d getRejected=%d"
                    + " getTimeouts=%d getP99Ms=%.0f getMaxMs=%.0f stallMs=%s leads=%s noise=%d slowestNoiseSyncMs=%d deferredCaptures=%d%n",
                    sizeMib, mode, repeat, mark / (double) MIB, limit / (double) MIB, runSeconds, writers, accepted.get(),
                    accepted.get() * (VALUE_BYTES / (double) MIB) / runSeconds, rejected.get(), timeouts.get(),
                    errors.size(), percentile(sorted, 0.5), percentile(sorted, 0.99), percentile(sorted, 0.999),
                    percentile(sorted, 1.0), samples == 0 ? 0 : sumDebt / (double) samples / MIB,
                    maxDebt / (double) MIB, bases, node.failedPublications(), gets.get(), getRejected.get(),
                    getTimeouts.get(), percentile(getSorted, 0.99), percentile(getSorted, 1.0),
                    node.longestStalls(), node.isLeader(), noiseThreads,
                    noise.slowestMillis(), node.machine().deferredCaptures());
            noise.close();
            stalls.interrupt();
            errors.stream().distinct().limit(5).forEach(error -> System.out.println("ERROR " + error));
        }
    }

    /**
     * Prints what the leader's threads do and how its store stands, every 5 seconds while its applied index does not
     * move although entries are committed or a lock stays taken (M1-40).
     */
    private static void reportStalls(RatisPointNode node) {
        try {
            long applied = -1;
            long since = System.nanoTime();
            long reported = since;
            long began = since;
            while (true) {
                Thread.sleep(200);
                long now = System.nanoTime();
                var progress = node.logProgress();
                if (progress.applied() != applied) {
                    applied = progress.applied();
                    since = now;
                } else if (now - since > 5_000_000_000L && now - reported > 5_000_000_000L) {
                    reported = now;
                    boolean printed = false;
                    for (var thread : Thread.getAllStackTraces().entrySet()) {
                        var frames = Arrays.stream(thread.getValue()).map(StackTraceElement::toString)
                                .filter(frame -> frame.contains("hisardb") || frame.contains("rocksdb")).toList();
                        if (frames.stream().anyMatch(frame -> frame.contains("rocksdb"))) {
                            printed = true;
                            System.out.printf("STALL at=%ds for=%.1fs %s thread=%s %s%n", (now - began) / 1_000_000_000,
                                    (now - since) / 1e9, progress, thread.getKey().getName(),
                                    frames.subList(0, Math.min(6, frames.size())));
                        }
                    }
                    if (printed) {
                        System.out.println("STALL " + storeState(node));
                    }
                }
            }
        } catch (InterruptedException ended) {
            // The run is over.
        } catch (Exception failed) {
            System.out.println("ERROR stall report " + failed);
        }
    }

    private static String storeState(RatisPointNode node) throws Exception {
        var store = ApplyPauseProbe.field(node.machine(), "store");
        var db = (org.rocksdb.RocksDB) ApplyPauseProbe.field(store, "db");
        var values = (org.rocksdb.ColumnFamilyHandle) ((List<?>) ApplyPauseProbe.field(store, "families")).get(1);
        var state = new StringBuilder("values:");
        for (String name : List.of("num-files-at-level0", "num-immutable-mem-table", "is-write-stopped",
                "actual-delayed-write-rate", "estimate-pending-compaction-bytes", "num-running-compactions",
                "num-running-flushes", "mem-table-flush-pending", "compaction-pending", "cur-size-all-mem-tables")) {
            state.append(' ').append(name).append('=').append(db.getProperty(values, "rocksdb." + name));
        }
        return state.toString();
    }

    private static void putAdmitted(PointFaultCluster cluster, RatisPointNode node, int key, ByteString value,
            AtomicLong mutations) throws Exception {
        while (true) {
            try {
                node.submit(put(cluster, key, value, mutations)).get(60, TimeUnit.SECONDS);
                return;
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof ReplayDebt.Backlog)) {
                    throw failure;
                }
                sleep(50);
            }
        }
    }

    private static PointCommand.Put put(PointFaultCluster cluster, int key, ByteString value, AtomicLong mutations) {
        return new PointCommand.Put(key(key), value, cluster.incarnation(),
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, (int) mutations.getAndIncrement()),
                PointFaultCluster.NOW);
    }

    private static ByteString key(int key) {
        return ByteString.copyFromUtf8(String.format("key-%08d", key));
    }

    private static ByteString randomValue(Random random) {
        var bytes = new byte[VALUE_BYTES];
        random.nextBytes(bytes);
        return ByteString.copyFrom(bytes);
    }

    private static double percentile(long[] sortedNanos, double fraction) {
        if (sortedNanos.length == 0) {
            return 0;
        }
        int index = (int) Math.min(sortedNanos.length - 1, Math.ceil(fraction * sortedNanos.length) - 1);
        return sortedNanos[Math.max(0, index)] / 1e6;
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    static void deleteTree(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        Files.walkFileTree(directory, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException failure) throws IOException {
                if (failure != null) {
                    throw failure;
                }
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
