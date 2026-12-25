package io.github.hisardb.point;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Research harness for M2-07: what do scan pages of up to 16,384 rows cost the Gets and Puts of the same group? Three
 * nodes with two groups run in one process: one group holds rows of 100 B, the other rows of 2,000 B, whose pages of
 * 1,024 rows are as large as the cap of 2 MiB allows already. A client sends 300 Gets and 300 Puts a second to the
 * leader of the scanned group, each measured from the time at which it was due. Four readers meanwhile scan the group:
 * without a pause, or at a given number of rows a second, so that both page sizes do the same work.
 *
 * <p>Arguments: {@code DIR ROWS SECONDS ROUNDS ROUND_TRIPS_MS}. The kernel adds the round trip to the loopback device;
 * any value but 0 needs Linux and sudo. Not a test. See docs/research/2026-12-25-scan-page-rows.md.
 */
public final class ScanPageLoadProbe {
    private static final int READERS = 4;
    private static final int RATE = 300;
    private static final int PACED_ROWS = 200_000;
    private static final long STARTED = System.nanoTime();
    private static final AtomicInteger MUTATIONS = new AtomicInteger(1);

    /**
     * The clock of all nodes and clients. A group keeps the outcomes of at most 65,536 mutations of the last 60 s and
     * refuses more. So each mutation moves the clock by another millisecond, and the load can go as fast as it likes.
     */
    private static final Clock CLOCK = new Clock() {
        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(PointFaultCluster.NOW + MUTATIONS.get()
                    + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - STARTED));
        }
    };

    /** The rows of a page (0: no scans), the size of the values, rows a second (0: no pause), one connection for all. */
    private record Cell(int pageRows, int valueBytes, int rowsPerSecond, boolean shared) {
        int group() {
            return valueBytes == 100 ? 0 : 1;
        }
    }

    private static final List<Cell> CELLS = List.of(new Cell(0, 100, 0, false), new Cell(1_024, 100, 0, false),
            new Cell(4_096, 100, 0, false), new Cell(16_384, 100, 0, false), new Cell(1_024, 100, PACED_ROWS, false),
            new Cell(16_384, 100, PACED_ROWS, false), new Cell(1_024, 100, 0, true), new Cell(16_384, 100, 0, true),
            new Cell(1_024, 2_000, 0, false));

    private ScanPageLoadProbe() {
    }

    public static void main(String[] args) throws Exception {
        int rows = Integer.parseInt(args[1]);
        int seconds = Integer.parseInt(args[2]);
        int rounds = Integer.parseInt(args[3]);
        var servers = new ArrayList<Server>();
        try (var cluster = new HostCluster(Files.createDirectories(Path.of(args[0])), 2, properties -> {}, "g1")) {
            cluster.startAll();
            for (var host : cluster.hosts) {
                servers.add(host.serveLoopback(CLOCK));
            }
            long began = System.nanoTime();
            load(cluster, servers, 0, rows, 100);
            load(cluster, servers, 1, rows / 10, 2_000);
            System.out.printf("LOAD %d rows in %.0f s, %d processors%n", rows + rows / 10,
                    (System.nanoTime() - began) / 1e9, Runtime.getRuntime().availableProcessors());
            for (int round = 0; round <= rounds; round++) {
                for (String roundTrip : args[4].split(",")) {
                    delay(Double.parseDouble(roundTrip));
                    try {
                        // A changed delay can cost an election.
                        Thread.sleep(3_000);
                        for (int c = 0; c < CELLS.size(); c++) {
                            // Every round starts at another cell, and round 0 warms up.
                            var cell = CELLS.get((c + round * 2) % CELLS.size());
                            measure(cluster, servers, cell, rows, roundTrip, round, round == 0 ? Math.min(4, seconds) : seconds);
                        }
                    } finally {
                        delay(0);
                    }
                }
            }
            servers.forEach(Server::shutdownNow);
        }
        System.exit(0);
    }

    private static ManagedChannel channel(List<Server> servers, int leader) {
        return NettyChannelBuilder.forAddress("127.0.0.1", servers.get(leader).getPort()).usePlaintext()
                .maxInboundMessageSize(4 << 20).build();
    }

    private static void measure(HostCluster cluster, List<Server> servers, Cell cell, int rows, String roundTrip, int round,
            int seconds) throws Exception {
        int group = cell.group();
        int stored = group == 0 ? rows : rows / 10;
        int leader = cluster.awaitLeader(group, -1);
        var points = channel(servers, leader);
        var scans = cell.shared() ? points : channel(servers, leader);
        long warm = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        long until = warm + TimeUnit.SECONDS.toNanos(seconds);
        var gets = new ConcurrentLinkedQueue<Long>();
        var puts = new ConcurrentLinkedQueue<Long>();
        var pages = new ConcurrentLinkedQueue<Long>();
        var readRows = new AtomicLong();
        var readBytes = new AtomicLong();
        var failures = new AtomicLong();
        var threads = new ArrayList<Thread>();
        if (cell.pageRows() > 0) {
            for (int r = 0; r < READERS; r++) {
                threads.add(Thread.ofPlatform().start(() -> read(scans, cell, group, warm, until, pages, readRows,
                        readBytes, failures)));
            }
        }
        long cpu = cpu();
        long wall = System.nanoTime();
        threads.add(Thread.ofPlatform().start(() -> {
            var stub = PointServiceGrpc.newFutureStub(points);
            long due = System.nanoTime();
            for (int i = 0; due < until; i++, due += TimeUnit.SECONDS.toNanos(1) / (2 * RATE)) {
                while (System.nanoTime() < due) {
                    LockSupport.parkNanos(due - System.nanoTime());
                }
                var key = key(group, ThreadLocalRandom.current().nextInt(stored));
                var timed = stub.withDeadlineAfter(20, TimeUnit.SECONDS);
                var into = i % 2 == 0 ? gets : puts;
                com.google.common.util.concurrent.ListenableFuture<?> answer = i % 2 == 0
                        ? timed.get(GetRequest.newBuilder().setKey(key).build())
                        : timed.put(put(cluster, key, cell.valueBytes()));
                long from = due;
                answer.addListener(() -> {
                    long took = System.nanoTime() - from;
                    if (answer.state() != java.util.concurrent.Future.State.SUCCESS) {
                        if (failures.incrementAndGet() == 1) {
                            System.out.println("ERROR first failure " + answer.exceptionNow());
                        }
                    } else if (from >= warm) {
                        into.add(took);
                    }
                }, MoreExecutors.directExecutor());
            }
        }));
        for (var thread : threads) {
            thread.join();
        }
        double busy = (double) (cpu() - cpu) / (System.nanoTime() - wall) / Runtime.getRuntime().availableProcessors();
        scans.shutdown();
        points.shutdown();
        points.awaitTermination(30, TimeUnit.SECONDS);
        long[] sorted = sorted(pages);
        System.out.printf("%s round trip %s ms round %d rows %d value %d B %s%s: Get %s; Put %s; pages %.0f/s p50 %.1f p99 %.1f"
                + " ms; %.0f k rows/s %.1f MB/s; busy %.0f%%; failures %d%n", round == 0 ? "WARMUP" : "RESULT", roundTrip,
                round, cell.pageRows(), cell.valueBytes(), cell.pageRows() == 0 ? "none"
                        : cell.rowsPerSecond() == 0 ? "full" : "paced", cell.shared() ? " shared" : "", text(gets),
                text(puts), (double) sorted.length / seconds, at(sorted, 0.5), at(sorted, 0.99),
                readRows.get() / 1e3 / seconds, readBytes.get() / 1e6 / seconds, 100 * busy, failures.get());
    }

    private static void read(ManagedChannel channel, Cell cell, int group, long warm, long until,
            ConcurrentLinkedQueue<Long> pages, AtomicLong readRows, AtomicLong readBytes, AtomicLong failures) {
        var stub = PointServiceGrpc.newBlockingStub(channel);
        var first = ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(cell.pageRows())
                .setLower(ByteString.copyFromUtf8("g" + group)).setUpper(ByteString.copyFromUtf8("g" + group + "~")))
                .build();
        if (group == 0) {
            first = first.toBuilder().setStart(first.getStart().toBuilder().clearLower()).build();
        }
        var request = first;
        long due = System.nanoTime();
        while (System.nanoTime() < until) {
            while (System.nanoTime() < due) {
                LockSupport.parkNanos(due - System.nanoTime());
            }
            long began = System.nanoTime();
            try {
                var page = stub.withDeadlineAfter(20, TimeUnit.SECONDS).scan(request);
                if (began >= warm) {
                    pages.add(System.nanoTime() - began);
                    readRows.addAndGet(page.getRowsCount());
                    readBytes.addAndGet(page.getSerializedSize());
                }
                if (cell.rowsPerSecond() > 0) {
                    due += TimeUnit.SECONDS.toNanos(1) * READERS * page.getRowsCount() / cell.rowsPerSecond();
                }
                request = page.hasContinuation()
                        ? ScanRequest.newBuilder().setContinuation(page.getContinuation()).build() : first;
            } catch (io.grpc.StatusRuntimeException failed) {
                if (failures.incrementAndGet() == 1) {
                    System.out.println("ERROR first failure " + failed + " " + failed.getTrailers());
                }
                request = first;
            }
        }
    }

    private static void load(HostCluster cluster, List<Server> servers, int group, int rows, int valueBytes)
            throws Exception {
        var channel = channel(servers, cluster.awaitLeader(group, -1));
        var stub = PointServiceGrpc.newFutureStub(channel);
        var permits = new Semaphore(256);
        var failures = new AtomicLong();
        for (int row = 0; row < rows; row++) {
            permits.acquire();
            var answer = stub.withDeadlineAfter(60, TimeUnit.SECONDS).put(put(cluster, key(group, row), valueBytes));
            answer.addListener(() -> {
                if (answer.state() != java.util.concurrent.Future.State.SUCCESS) {
                    failures.incrementAndGet();
                }
                permits.release();
            }, MoreExecutors.directExecutor());
        }
        permits.acquire(256);
        channel.shutdown();
        if (failures.get() > 0) {
            throw new IllegalStateException(failures + " rows were not loaded");
        }
    }

    private static PutRequest put(HostCluster cluster, ByteString key, int valueBytes) {
        var value = new byte[valueBytes];
        ThreadLocalRandom.current().nextBytes(value);
        return PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFrom(value))
                .setClusterIncarnation(cluster.incarnation).setMutationId(PointFaultCluster.uuidV7(CLOCK.millis(),
                        MUTATIONS.getAndIncrement())).build();
    }

    private static ByteString key(int group, int row) {
        return ByteString.copyFromUtf8("g%d-%08d".formatted(group, row));
    }

    private static long cpu() {
        return ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean())
                .getProcessCpuTime();
    }

    private static long[] sorted(ConcurrentLinkedQueue<Long> nanos) {
        return nanos.stream().mapToLong(Long::longValue).sorted().toArray();
    }

    private static double at(long[] sorted, double quantile) {
        return sorted.length == 0 ? 0 : sorted[(int) (sorted.length * quantile)] / 1e6;
    }

    private static String text(ConcurrentLinkedQueue<Long> nanos) {
        long[] sorted = sorted(nanos);
        return "p50 %.1f p99 %.1f p99.9 %.1f ms".formatted(at(sorted, 0.5), at(sorted, 0.99), at(sorted, 0.999));
    }

    /** Half of the round trip in each direction, for everything that passes the loopback device. */
    private static void delay(double roundTripMillis) throws Exception {
        if (!System.getProperty("os.name").equals("Linux")) {
            if (roundTripMillis != 0) {
                throw new IllegalArgumentException("A delay needs Linux");
            }
            return;
        }
        var command = roundTripMillis == 0
                ? List.of("sudo", "-n", "tc", "qdisc", "del", "dev", "lo", "root")
                : List.of("sudo", "-n", "tc", "qdisc", "replace", "dev", "lo", "root", "netem", "limit", "100000", "delay",
                        Math.round(roundTripMillis * 500) + "us");
        int status = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).start().waitFor();
        if (status != 0 && roundTripMillis != 0) {
            throw new IllegalStateException(String.join(" ", command) + " ended with " + status);
        }
    }
}
