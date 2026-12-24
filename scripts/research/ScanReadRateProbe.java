package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Research harness for the 30 seconds of a scan view (M2-02): how much can a client read in that time? A cluster of
 * three nodes and GROUPS groups in one process serves real pages over gRPC. A reader takes one group, reads it page by
 * page with the largest page (1,024 rows, 2 MiB; the workflow can build a server with another row limit) and starts again at its end, so the rate does not depend on how much
 * was loaded. The delays are added by the kernel to every packet of the loopback device, so clients, leaders and
 * followers are all one round trip apart.
 *
 * <p>Arguments: {@code DIR GROUPS ROWS VALUE_BYTES SECONDS WRITERS ROUND_TRIPS_MS}. ROWS are loaded into each group.
 * WRITERS overwrite rows in a closed loop in every second cell. ROUND_TRIPS_MS is a list with commas; any value but 0
 * needs Linux and sudo. The rows are read from memory: disks are not measured here. Not a test. See
 * docs/research/2026-12-24-scan-view-time.md.
 */
public final class ScanReadRateProbe {
    private ScanReadRateProbe() {
    }

    public static void main(String[] args) throws Exception {
        int groups = Integer.parseInt(args[1]);
        int rows = Integer.parseInt(args[2]);
        int valueBytes = Integer.parseInt(args[3]);
        int seconds = Integer.parseInt(args[4]);
        int writers = Integer.parseInt(args[5]);
        var bounds = new String[groups - 1];
        for (int g = 1; g < groups; g++) {
            bounds[g - 1] = prefix(g);
        }
        var servers = new ArrayList<Server>();
        var channels = new ArrayList<ManagedChannel>();
        try (var cluster = new HostCluster(Files.createDirectories(Path.of(args[0])), groups, properties -> {}, bounds)) {
            cluster.startAll();
            var suffixes = new AtomicInteger(1);
            var loads = new ArrayList<CompletableFuture<Void>>();
            long began = System.nanoTime();
            for (int g = 0; g < groups; g++) {
                int group = g;
                loads.add(CompletableFuture.runAsync(() -> load(cluster, group, rows, valueBytes, suffixes),
                        task -> Thread.ofPlatform().start(task)));
            }
            for (var load : loads) {
                load.get();
            }
            System.out.printf("LOAD %d groups with %d rows of %d B in %.0f s%n", groups, rows, valueBytes,
                    (System.nanoTime() - began) / 1e9);
            for (var host : cluster.hosts) {
                servers.add(host.serveLoopback(PointFaultCluster.CLOCK));
                channels.add(NettyChannelBuilder.forAddress("127.0.0.1", servers.getLast().getPort()).usePlaintext()
                        .maxInboundMessageSize(4 << 20).build());
            }
            for (String roundTrip : args[6].split(",")) {
                double millis = Double.parseDouble(roundTrip);
                delay(millis);
                try {
                    // A changed delay can cost an election.
                    Thread.sleep(3_000);
                    for (int load : writers == 0 ? new int[] {0} : new int[] {0, writers}) {
                        for (int readers : new int[] {1, groups}) {
                            measure(cluster, channels, roundTrip, groups, rows, valueBytes, readers, load, seconds,
                                    suffixes);
                        }
                    }
                } finally {
                    delay(0);
                }
            }
            channels.forEach(ManagedChannel::shutdownNow);
            servers.forEach(Server::shutdownNow);
        }
        System.exit(0);
    }

    private static void measure(HostCluster cluster, List<ManagedChannel> channels, String roundTrip, int groups, int rows,
            int valueBytes, int readers, int writers, int seconds, AtomicInteger suffixes) throws Exception {
        long warm = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        long until = warm + TimeUnit.SECONDS.toNanos(seconds);
        var bytes = new AtomicLong();
        var readRows = new AtomicLong();
        var puts = new AtomicLong();
        var failures = new AtomicLong();
        var pages = java.util.Collections.synchronizedList(new ArrayList<Long>());
        var threads = new ArrayList<Thread>();
        var leaders = new int[groups];
        for (int g = 0; g < groups; g++) {
            leaders[g] = cluster.awaitLeader(g, -1);
        }
        for (int r = 0; r < readers; r++) {
            int group = r;
            threads.add(Thread.ofPlatform().start(() -> {
                var stub = PointServiceGrpc.newBlockingStub(channels.get(leaders[group]));
                var start = ScanStart.newBuilder().setLimit(ScanQuery.MAX_ROWS).setUpper(ByteString.copyFromUtf8(prefix(group) + "~"));
                if (group > 0) {
                    start.setLower(ByteString.copyFromUtf8(prefix(group)));
                }
                var first = ScanRequest.newBuilder().setStart(start).build();
                var request = first;
                while (System.nanoTime() < until) {
                    long began = System.nanoTime();
                    try {
                        var page = stub.withDeadlineAfter(20, TimeUnit.SECONDS).scan(request);
                        if (began >= warm && page.hasContinuation()) {
                            // The last page of a pass is shorter than the others.
                            pages.add(System.nanoTime() - began);
                            bytes.addAndGet(page.getSerializedSize());
                            readRows.addAndGet(page.getRowsCount());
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
            }));
        }
        for (int w = 0; w < writers; w++) {
            int group = w % groups;
            threads.add(Thread.ofPlatform().start(() -> {
                while (System.nanoTime() < until) {
                    try {
                        put(cluster.node(leaders[group], group), cluster, group,
                                ThreadLocalRandom.current().nextInt(rows), valueBytes, suffixes).get(20, TimeUnit.SECONDS);
                        puts.incrementAndGet();
                    } catch (Exception failed) {
                        failures.incrementAndGet();
                    }
                }
            }));
        }
        for (var thread : threads) {
            thread.join();
        }
        long[] sorted = pages.stream().mapToLong(Long::longValue).sorted().toArray();
        double median = sorted.length == 0 ? Double.NaN : sorted[sorted.length / 2] / 1e6;
        double p99 = sorted.length == 0 ? Double.NaN : sorted[(int) (sorted.length * 0.99)] / 1e6;
        double each = (double) bytes.get() / seconds / readers / 1e6;
        System.out.printf("RESULT value %d B round trip %s ms parts %d writers %d: page p50 %.1f p99 %.1f ms, %.0f KB;"
                + " one part %.1f MB/s, in 30 s %.0f MB and %.2f M rows; all parts %.1f MB/s; puts/s %.0f; failures %d%n",
                valueBytes, roundTrip, readers, writers, median, p99,
                sorted.length == 0 ? 0 : bytes.get() / 1e3 / sorted.length, each, each * 30,
                readRows.get() * 30.0 / seconds / readers / 1e6, each * readers, (double) puts.get() / (seconds + 1),
                failures.get());
    }

    private static void load(HostCluster cluster, int group, int rows, int valueBytes, AtomicInteger suffixes) {
        try {
            int inFlight = Math.max(1, Math.min(256, (1 << 20) / valueBytes));
            var permits = new Semaphore(inFlight);
            var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            for (int row = 0; row < rows; row++) {
                permits.acquire();
                loadRow(cluster, group, row, valueBytes, suffixes, 20, failure, permits);
            }
            permits.acquire(inFlight);
            if (failure.get() != null) {
                throw new IllegalStateException("The load of group " + group + " failed", failure.get());
            }
        } catch (RuntimeException failed) {
            throw failed;
        } catch (Exception failed) {
            throw new IllegalStateException(failed);
        }
    }

    /** Twelve groups that load at once overload a small machine, so a row may need several attempts. */
    private static void loadRow(HostCluster cluster, int group, int row, int valueBytes, AtomicInteger suffixes, int attempts,
            java.util.concurrent.atomic.AtomicReference<Throwable> failure, Semaphore permits) {
        CompletableFuture<PointResult> put;
        try {
            put = put(cluster.node(cluster.awaitLeader(group, -1), group), cluster, group, row, valueBytes, suffixes);
        } catch (Exception failed) {
            put = CompletableFuture.failedFuture(failed);
        }
        put.whenComplete((result, failed) -> {
            if (failed == null && result == PointResult.Ack.OK) {
                permits.release();
            } else if (attempts > 1) {
                CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS, task -> Thread.ofVirtual().start(task))
                        .execute(() -> loadRow(cluster, group, row, valueBytes, suffixes, attempts - 1, failure, permits));
            } else {
                failure.compareAndSet(null, failed != null ? failed : new IllegalStateException("" + result));
                permits.release();
            }
        });
    }

    private static CompletableFuture<PointResult> put(RatisPointNode node, HostCluster cluster, int group, int row,
            int valueBytes, AtomicInteger suffixes) {
        var value = new byte[valueBytes];
        ThreadLocalRandom.current().nextBytes(value);
        return node.submit(new PointCommand.Put(ByteString.copyFromUtf8(prefix(group) + "-%08d".formatted(row)),
                ByteString.copyFrom(value), cluster.incarnation, PointFaultCluster.uuidV7(PointFaultCluster.NOW,
                        suffixes.getAndIncrement()), PointFaultCluster.NOW));
    }

    private static String prefix(int group) {
        return "g%02d".formatted(group);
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
