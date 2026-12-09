package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.github.sefamertkaya.hisardb.v1.ScanRequest;
import io.github.sefamertkaya.hisardb.v1.ScanResponse;
import io.github.sefamertkaya.hisardb.v1.ScanRow;
import io.github.sefamertkaya.hisardb.v1.ScanStart;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Research harness for M1-03e1: does sending scan pages under the state machine monitor delay the apply of writes?
 * A scan page is built and written to the gRPC stream inside {@code RatisPointStateMachine.replyWhileReady}, the
 * monitor that {@code applyTransaction} also takes.
 *
 * <p>On a three-voter in-process group with the scan RPC on, it loads ROWS rows of VALUE_BYTES, then measures PUTS
 * sequential 1 KiB Puts through the leader's gRPC service in three conditions, interleaved for ROUNDS rounds: no
 * scans; SCANNERS clients scanning the whole range in small pages (8 rows); and the same clients in maximum-size pages
 * (limit 1024, so each page stops before 2 MiB). It prints the Put latency percentiles, the scan pages and bytes per
 * second of each condition, and the time to build and serialize one maximum-size page outside any lock.
 *
 * <p>Arguments: {@code DIR ROWS VALUE_BYTES PUTS SCANNERS ROUNDS}. Not a test: it does not run in the Maven build. One
 * host, every voter in one JVM, so the scanners, the voters and the client share the CPUs. See
 * docs/research/2026-12-09-scan-page-apply-delay.md.
 */
public final class PointScanApplyDelayProbe {
    private static final ByteString LOWER = ByteString.copyFromUtf8("row-");
    private static final ByteString UPPER = ByteString.copyFromUtf8("rox");
    // Times each scan response written to the stream, which the service does inside the state machine monitor.
    private static final java.util.concurrent.ConcurrentLinkedQueue<Long> SENDS =
            new java.util.concurrent.ConcurrentLinkedQueue<>();
    private static final io.grpc.ServerInterceptor SEND_TIMER = new io.grpc.ServerInterceptor() {
        @Override
        public <Q, A> io.grpc.ServerCall.Listener<Q> interceptCall(io.grpc.ServerCall<Q, A> call,
                io.grpc.Metadata headers, io.grpc.ServerCallHandler<Q, A> next) {
            return next.startCall(new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<>(call) {
                @Override
                public void sendMessage(A message) {
                    long start = System.nanoTime();
                    super.sendMessage(message);
                    if (message instanceof ScanResponse) {
                        SENDS.add(System.nanoTime() - start);
                    }
                }
            }, headers);
        }
    };

    private PointScanApplyDelayProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        int rows = Integer.parseInt(args[1]);
        int valueBytes = Integer.parseInt(args[2]);
        int puts = Integer.parseInt(args[3]);
        int scanners = Integer.parseInt(args[4]);
        int rounds = Integer.parseInt(args[5]);
        System.out.printf("CONFIG rows %d value %d B puts %d scanners %d rounds %d cpus %d java %s%n", rows,
                valueBytes, puts, scanners, rounds, Runtime.getRuntime().availableProcessors(),
                System.getProperty("java.version"));
        RocksPointStore.BeforeWrite none = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(none, none, none), (from, to) -> true,
                properties -> properties.setBoolean(RatisPointNode.SCAN_RPC_KEY, true))) {
            int leader = cluster.awaitLeader();
            RatisPointNode node = cluster.nodes().get(leader);
            load(cluster, node, rows, valueBytes);
            pageSerialization(cluster, node);
            try (var rpc = cluster.rpc(leader, SEND_TIMER)) {
                int[] next = {rows};
                measure(cluster, node, rpc, "warmup", 0, 0, puts, next);
                for (int round = 1; round <= rounds; round++) {
                    measure(cluster, node, rpc, "none", 0, 0, puts, next);
                    measure(cluster, node, rpc, "small", scanners, 8, puts, next);
                    measure(cluster, node, rpc, "max", scanners, 1024, puts, next);
                }
            }
        }
        System.exit(0);
    }

    private static void load(PointFaultCluster cluster, RatisPointNode node, int rows, int valueBytes)
            throws Exception {
        var value = ByteString.copyFrom(new byte[valueBytes]);
        var permits = new Semaphore(64);
        var futures = new ArrayList<CompletableFuture<PointResult>>();
        for (int i = 0; i < rows; i++) {
            permits.acquire();
            var future = node.submit(new PointCommand.Put(key(i), value, cluster.incarnation(),
                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, i), PointFaultCluster.NOW));
            future.whenComplete((result, failure) -> permits.release());
            futures.add(future);
        }
        for (var future : futures) {
            future.get(60, TimeUnit.SECONDS);
        }
    }

    /** The cost of building and serializing one maximum-size page, without any lock. */
    private static void pageSerialization(PointFaultCluster cluster, RatisPointNode node) throws Exception {
        try (var rpc = cluster.rpc(cluster.nodes().indexOf(node))) {
            var first = rpc.stub().withDeadlineAfter(30, TimeUnit.SECONDS).scan(ScanRequest.newBuilder()
                    .setStart(ScanStart.newBuilder().setLower(LOWER).setUpper(UPPER).setLimit(1024)).build());
            List<ScanRow> rows = first.getRowsList();
            long[] nanos = new long[400];
            long bytes = 0;
            for (int i = 0; i < nanos.length; i++) {
                long began = System.nanoTime();
                var response = ScanResponse.newBuilder().addAllRows(rows).setContinuation(first.getContinuation())
                        .build();
                bytes = response.toByteArray().length;
                nanos[i] = System.nanoTime() - began;
            }
            long[] measured = Arrays.copyOfRange(nanos, 100, nanos.length);
            Arrays.sort(measured);
            System.out.printf("PAGE rows %d bytes %d build+serialize P50 %.3f ms P99 %.3f ms max %.3f ms%n",
                    rows.size(), bytes, measured[measured.length / 2] / 1e6,
                    measured[(int) (measured.length * 0.99)] / 1e6, measured[measured.length - 1] / 1e6);
        }
    }

    private static void measure(PointFaultCluster cluster, RatisPointNode node, PointFaultCluster.Rpc rpc,
            String label, int scanners, int limit, int puts, int[] next) throws Exception {
        var running = new AtomicBoolean(true);
        var pages = new AtomicLong();
        var bytes = new AtomicLong();
        var failures = new AtomicLong();
        var kinds = new java.util.concurrent.ConcurrentHashMap<String, Long>();
        var threads = new ArrayList<Thread>();
        for (int s = 0; s < scanners; s++) {
            var thread = Thread.ofPlatform().name("scanner-" + s).start(() -> {
                var stub = rpc.stub();
                while (running.get()) {
                    try {
                        var request = ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLower(LOWER)
                                .setUpper(UPPER).setLimit(limit))
                                .build();
                        while (running.get()) {
                            var page = stub.withDeadlineAfter(30, TimeUnit.SECONDS).scan(request);
                            pages.incrementAndGet();
                            bytes.addAndGet(page.getSerializedSize());
                            if (!page.hasContinuation()) {
                                break;
                            }
                            request = ScanRequest.newBuilder().setContinuation(page.getContinuation()).build();
                        }
                    } catch (RuntimeException failed) {
                        failures.incrementAndGet();
                        var status = io.grpc.Status.fromThrowable(failed);
                        var trailers = io.grpc.Status.trailersFromThrowable(failed);
                        String reason = trailers == null ? null : trailers.get(PointRpcService.REJECTION_REASON);
                        kinds.merge(status.getCode() + (reason == null ? "" : "/" + reason), 1L, Long::sum);
                    }
                }
            });
            threads.add(thread);
        }
        if (scanners > 0) {
            TimeUnit.MILLISECONDS.sleep(500);
        }
        // How long a thread waits for the monitor that apply and page delivery share, sampled every millisecond.
        var waits = new java.util.concurrent.ConcurrentLinkedQueue<Long>();
        var sampler = Thread.ofPlatform().name("monitor-sampler").start(() -> {
            while (running.get()) {
                long start = System.nanoTime();
                try {
                    node.replyWhileHealthy(() -> {});
                } catch (java.io.IOException unavailable) {
                    continue;
                }
                waits.add(System.nanoTime() - start);
                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
            }
        });
        var stub = rpc.stub();
        var value = ByteString.copyFrom(new byte[1024]);
        long[] nanos = new long[puts];
        SENDS.clear();
        long pagesBefore = pages.get();
        long bytesBefore = bytes.get();
        long began = System.nanoTime();
        for (int i = 0; i < puts; i++) {
            int suffix = next[0]++;
            var request = cluster.put(ByteString.copyFromUtf8(String.format("put-%08d", suffix)), value, suffix);
            long start = System.nanoTime();
            PutResponse response = stub.withDeadlineAfter(30, TimeUnit.SECONDS).put(request);
            nanos[i] = System.nanoTime() - start;
            if (!response.equals(PutResponse.getDefaultInstance())) {
                throw new IllegalStateException("Unexpected Put response " + response);
            }
        }
        double seconds = (System.nanoTime() - began) / 1e9;
        long pagesDuring = pages.get() - pagesBefore;
        long bytesDuring = bytes.get() - bytesBefore;
        running.set(false);
        for (var thread : threads) {
            thread.join();
        }
        sampler.join();
        long[] wait = waits.stream().mapToLong(Long::longValue).sorted().toArray();
        long[] sends = SENDS.stream().mapToLong(Long::longValue).sorted().toArray();
        if (sends.length > 0) {
            System.out.printf("SEND   %-6s page sends %d: P50 %.3f ms P99 %.3f ms max %.3f ms; monitor held by sends %.1f%%%n",
                    label, sends.length, sends[sends.length / 2] / 1e6, sends[(int) (sends.length * 0.99)] / 1e6,
                    sends[sends.length - 1] / 1e6, 100.0 * java.util.stream.LongStream.of(sends).sum() / 1e9
                    / ((System.nanoTime() - began) / 1e9));
        }
        if (!kinds.isEmpty()) {
            System.out.println("FAILED " + label + " " + kinds);
        }
        Arrays.sort(nanos);
        System.out.printf("RESULT %-6s puts %d in %.2f s; Put P50 %.2f ms P99 %.2f ms P99.9 %.2f ms max %.2f ms;"
                + " pages %.0f/s %.1f MB/s; scan failures %d; monitor wait P50 %.3f ms P99 %.3f ms P99.9 %.3f ms"
                + " max %.3f ms (%d samples)%n",
                label, puts, seconds, nanos[puts / 2] / 1e6,
                nanos[(int) (puts * 0.99)] / 1e6, nanos[(int) (puts * 0.999)] / 1e6, nanos[puts - 1] / 1e6,
                pagesDuring / seconds, bytesDuring / seconds / 1e6, failures.get(), wait[wait.length / 2] / 1e6,
                wait[(int) (wait.length * 0.99)] / 1e6, wait[(int) (wait.length * 0.999)] / 1e6,
                wait[wait.length - 1] / 1e6, wait.length);
    }

    private static ByteString key(int index) {
        return ByteString.copyFromUtf8(String.format("row-%08d", index));
    }
}
