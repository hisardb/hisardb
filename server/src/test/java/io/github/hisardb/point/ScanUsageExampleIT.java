package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutResponse;
import io.github.hisardb.v1.RenewScanRequest;
import io.github.hisardb.v1.ScanPart;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanRow;
import io.github.hisardb.v1.ScanStart;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Deadline;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The scan usage examples of {@code docs/features/scan-usage.md} (M1-03e4). Each example lies between
 * {@code docs:start} and {@code docs:end} markers and uses only the generated bindings and gRPC; the guide must
 * show each one exactly, which {@link #theGuideShowsExactlyTheseExamples()} checks. The other tests run them against
 * three voters with the default configuration, in which scans are served, or against four groups on three nodes with
 * {@code hisardb.point.snapshots.enabled}.
 */
class ScanUsageExampleIT {
    private static final Path GUIDE = Path.of("..", "docs", "features", "scan-usage.md");
    private static final Path SOURCE = Path.of("src", "test", "java", "io", "github", "hisardb",
            "point", "ScanUsageExampleIT.java");

    @TempDir
    Path directory;

    // docs:start reason
    static final Metadata.Key<String> REASON = Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER);

    /** The machine-readable reason of a rejection, or an empty string if it has none. */
    static String reason(StatusRuntimeException failure) {
        Metadata trailers = failure.getTrailers();
        String reason = trailers == null ? null : trailers.get(REASON);
        return reason == null ? "" : reason;
    }
    // docs:end reason

    // docs:start page
    /**
     * Reasons after which nothing was proposed and the same request may be sent again after a backoff. A continuation
     * keeps its view after SCAN_PAGE_CAPACITY_EXHAUSTED; at STORAGE_SPACE_LOW the leader soon releases its views, and
     * the retried continuation then requires a restart.
     */
    static final Set<String> RETRY_SAME_REQUEST = Set.of("SCAN_PAGE_CAPACITY_EXHAUSTED", "SCAN_CAPACITY_EXHAUSTED",
            "STORAGE_SPACE_LOW");

    /**
     * Sends one Scan request, and the same request again after a transient failure, until {@code deadline}. A scan
     * changes no data, so its retries need no identity.
     */
    static ScanResponse page(PointServiceGrpc.PointServiceBlockingStub stub, ScanRequest request, Instant deadline)
            throws InterruptedException {
        long backoffMillis = 20;
        while (true) {
            try {
                long left = Math.max(1, Duration.between(Instant.now(), deadline).toMillis());
                return stub.withDeadlineAfter(Math.min(left, 5_000), TimeUnit.MILLISECONDS).scan(request);
            } catch (StatusRuntimeException failure) {
                Status.Code code = failure.getStatus().getCode();
                boolean retry = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                        || (code == Status.Code.RESOURCE_EXHAUSTED && RETRY_SAME_REQUEST.contains(reason(failure)));
                if (!retry || Instant.now().plusMillis(backoffMillis).isAfter(deadline)) {
                    throw failure;
                }
                Thread.sleep(backoffMillis);
                backoffMillis = Math.min(2 * backoffMillis, 1_000);
            }
        }
    }
    // docs:end page

    // docs:start read
    /**
     * Reads the keys in [lower, upper) in unsigned byte order, pageRows rows per page; a null bound is unbounded.
     * The pages of one view show one committed state. If the view is lost, the scan continues on a new view from the
     * last key it returned, so the rows before and after that point come from different states.
     */
    static void readRange(PointServiceGrpc.PointServiceBlockingStub stub, ByteString lower, ByteString upper,
            int pageRows, Instant deadline, Consumer<ScanRow> rows) throws InterruptedException {
        ByteString last = null;
        ScanRequest request = start(lower, upper, pageRows);
        while (request != null) {
            ScanResponse response;
            try {
                response = page(stub, request, deadline);
            } catch (StatusRuntimeException failure) {
                if (!"SCAN_RESTART_REQUIRED".equals(reason(failure)) || Instant.now().isAfter(deadline)) {
                    throw failure;
                }
                // The new view starts at the last key returned, inclusive; the loop below skips that row.
                request = start(last == null ? lower : last, upper, pageRows);
                continue;
            }
            for (ScanRow row : response.getRowsList()) {
                if (!row.getKey().equals(last)) {
                    rows.accept(row);
                    last = row.getKey();
                }
            }
            request = response.hasContinuation()
                    ? ScanRequest.newBuilder().setContinuation(response.getContinuation()).build()
                    : null;
        }
    }

    static ScanRequest start(ByteString lower, ByteString upper, int pageRows) {
        ScanStart.Builder start = ScanStart.newBuilder().setLimit(pageRows);
        if (lower != null) {
            start.setLower(lower);
        }
        if (upper != null) {
            start.setUpper(upper);
        }
        return ScanRequest.newBuilder().setStart(start).build();
    }
    // docs:end read

    // docs:start close
    /**
     * Returns the first rows from lower on and abandons the scan. CloseScan releases its view at once; without it
     * the view would hold its snapshot until its lease ends.
     */
    static List<ScanRow> firstRows(PointServiceGrpc.PointServiceBlockingStub stub, ByteString lower, int rows,
            Instant deadline) throws InterruptedException {
        // The first pages can be empty, or hold fewer rows, although more rows follow.
        var first = new ArrayList<ScanRow>();
        ScanRequest request = start(lower, null, rows);
        while (true) {
            ScanResponse response = page(stub, request, deadline);
            for (ScanRow row : response.getRowsList()) {
                if (first.size() < rows) {
                    first.add(row);
                }
            }
            if (!response.hasContinuation()) {
                return first;
            }
            request = ScanRequest.newBuilder().setContinuation(response.getContinuation()).build();
            if (first.size() == rows) {
                break;
            }
        }
        try {
            stub.withDeadlineAfter(5, TimeUnit.SECONDS).closeScan(
                    CloseScanRequest.newBuilder().setContinuation(request.getContinuation()).build());
        } catch (StatusRuntimeException ignored) {
            // The rows are already read, and the view ends with its lease anyway.
        }
        return first;
    }
    // docs:end close

    // docs:start snapshot
    static final Metadata.Key<String> ENDED = Metadata.Key.of("hisardb-scan-ended", Metadata.ASCII_STRING_MARSHALLER);

    /**
     * Reads the keys in [lower, upper) of all groups as they were at one moment. {@code nodes} has a stub for each node
     * ID. If a part is lost, the whole scan starts again, because a new view of one part would show another moment.
     */
    static List<ScanRow> readSnapshot(Map<String, PointServiceGrpc.PointServiceBlockingStub> nodes, ByteString lower,
            ByteString upper, int pageRows, Instant deadline) throws InterruptedException {
        var any = List.copyOf(nodes.values());
        var request = OpenScanRequest.newBuilder().setStart(start(lower, upper, pageRows).getStart()).build();
        for (int attempt = 0;; attempt++) {
            try {
                // Any node takes the request, so another one is asked after a failure.
                var opened = any.get(attempt % any.size()).withDeadlineAfter(
                        Math.max(1, Math.min(6_000, Duration.between(Instant.now(), deadline).toMillis())),
                        TimeUnit.MILLISECONDS).openScan(request);
                return readParts(nodes, opened.getPartsList(), deadline);
            } catch (StatusRuntimeException failure) {
                boolean retry = switch (failure.getStatus().getCode()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED -> true;
                    default -> "SCAN_RESTART_REQUIRED".equals(reason(failure));
                };
                var trailers = failure.getTrailers();
                String ended = trailers == null ? null : trailers.get(ENDED);
                // The same scan would meet these limits again. Read a smaller range, or its parts side by side.
                boolean tooLong = "MAX_AGE".equals(ended) || "WRITTEN_BYTES".equals(ended);
                if (!retry || tooLong || Instant.now().plusMillis(200).isAfter(deadline)) {
                    throw failure;
                }
                Thread.sleep(200);
            }
        }
    }

    /** Reads one part after the other and renews all that are not finished. */
    private static List<ScanRow> readParts(Map<String, PointServiceGrpc.PointServiceBlockingStub> nodes,
            List<ScanPart> parts, Instant deadline) throws InterruptedException {
        var unread = new ConcurrentLinkedQueue<>(parts);
        var rows = new ArrayList<ScanRow>();
        // Set when a part that waits has lost its view. What was read so far is then of no use.
        var lost = new AtomicReference<String>();
        try (var renewals = Executors.newSingleThreadScheduledExecutor()) {
            // A view ends 30 seconds after the last page or renewal.
            var renewal = renewals.scheduleWithFixedDelay(() -> renew(nodes, unread, lost), 8, 8, TimeUnit.SECONDS);
            try {
                for (ScanPart part : parts) {
                    var token = part.getToken();
                    while (token != null) {
                        if (lost.get() != null) {
                            var why = new Metadata();
                            why.put(REASON, "SCAN_RESTART_REQUIRED");
                            why.put(ENDED, lost.get());
                            throw Status.FAILED_PRECONDITION.withDescription("A part that waited has ended")
                                    .asRuntimeException(why);
                        }
                        // A node that does not answer for so long may have lost the view.
                        var patience = Instant.now().plusSeconds(10);
                        var page = page(nodes.get(part.getNode()), ScanRequest.newBuilder().setContinuation(token).build(),
                                patience.isBefore(deadline) ? patience : deadline);
                        rows.addAll(page.getRowsList());
                        token = page.hasContinuation() ? page.getContinuation() : null;
                    }
                    unread.remove(part);
                }
                return rows;
            } finally {
                renewal.cancel(false);
                // One second for all of them. A view that this does not reach ends without renewals. The part that was
                // read last comes last, because its node may be the one that does not answer.
                var until = Deadline.after(1, TimeUnit.SECONDS);
                for (ScanPart part : List.copyOf(unread).reversed()) {
                    try {
                        nodes.get(part.getNode()).withDeadline(until).closeScan(CloseScanRequest.newBuilder()
                                .setContinuation(part.getToken()).build());
                    } catch (StatusRuntimeException ignored) {
                        // Its node may be the reason why the scan ended.
                    }
                }
            }
        }
    }

    private static void renew(Map<String, PointServiceGrpc.PointServiceBlockingStub> nodes, Queue<ScanPart> unread,
            AtomicReference<String> lost) {
        unread.stream().collect(Collectors.groupingBy(ScanPart::getNode)).forEach((node, parts) -> {
            var request = RenewScanRequest.newBuilder();
            parts.forEach(part -> request.addContinuations(part.getToken()));
            try {
                var answer = nodes.get(node).withDeadlineAfter(2, TimeUnit.SECONDS).renewScan(request.build());
                for (int i = 0; i < parts.size(); i++) {
                    // The reader may have finished a part meanwhile. Its view may end.
                    if (answer.getScans(i).hasEnded() && unread.contains(parts.get(i))) {
                        lost.set(answer.getScans(i).getEnded().getReason());
                    }
                }
            } catch (RuntimeException ignored) {
                // The next renewal tries again. An exception that leaves this method would stop them all.
            }
        });
    }
    // docs:end snapshot

    @Test
    @Timeout(120)
    void theExamplesReadCloseAndResumeOnThreeVoters() throws Exception {
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), (s, r) -> true)) {
            int leaderSlot = cluster.awaitLeader();
            var leader = cluster.nodes().get(leaderSlot);
            try (var rpc = cluster.rpc(leaderSlot)) {
                var stub = rpc.stub();
                var reference = new TreeMap<ByteString, ByteString>(ScanQuery.ORDER);
                int sequence = 0;
                for (var key : List.of("00", "00ff", "01", "10", "1000", "1001", "7f", "80", "8000", "a0", "fe", "ff",
                        "ff00", "ff01", "ffff")) {
                    var bytes = hex(key);
                    assertEquals(PutResponse.getDefaultInstance(), stub.withDeadlineAfter(20, TimeUnit.SECONDS)
                            .put(cluster.put(bytes, bytes.concat(hex("aa")), ++sequence)));
                    reference.put(bytes, bytes.concat(hex("aa")));
                }
                Instant deadline = Instant.now().plusSeconds(60);

                // Every key once, in unsigned order, over pages of 4 rows; then a bounded range.
                var all = new ArrayList<ByteString>();
                readRange(stub, null, null, 4, deadline, row -> all.add(row.getKey()));
                assertEquals(List.copyOf(reference.keySet()), all);
                var bounded = new ArrayList<ByteString>();
                readRange(stub, hex("10"), hex("8000"), 2, deadline, row -> bounded.add(row.getKey()));
                assertEquals(List.copyOf(reference.subMap(hex("10"), hex("8000")).keySet()), bounded);
                // Each finished view waits briefly for a replay; start the next case without them.
                leader.scans().releaseAll();

                // A lost view: the next continuation requires a restart, and the example resumes after the last row.
                var resumed = new ArrayList<ByteString>();
                var released = new AtomicInteger();
                readRange(stub, null, null, 3, deadline, row -> {
                    resumed.add(row.getKey());
                    if (resumed.size() == 5) {
                        released.addAndGet(leader.scans().releaseAll());
                    }
                });
                assertEquals(1, released.get(), "the view was lost in the middle of the scan");
                assertEquals(List.copyOf(reference.keySet()), resumed);

                leader.scans().releaseAll();
                // An abandoned scan releases its view at once.
                var first = firstRows(stub, hex("7f"), 2, deadline);
                assertEquals(List.of(hex("7f"), hex("80")), first.stream().map(ScanRow::getKey).toList());
                assertEquals(0, leader.scans().size(), "CloseScan released the view");
                assertEquals(0, leader.liveSnapshots());
            }
        }
    }

    @Test
    @Timeout(120)
    void thePageExampleRetriesOnlyTransientFailures() throws Exception {
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), (s, r) -> true)) {
            int leaderSlot = cluster.awaitLeader();
            try (var rpc = cluster.rpc(leaderSlot)) {
                stubPut(rpc, cluster);
                var failures = new ArrayDeque<StatusRuntimeException>();
                var stub = rpc.stub().withInterceptors(failFirstScans(failures));
                Instant deadline = Instant.now().plusSeconds(30);

                failures.add(Status.UNAVAILABLE.asRuntimeException());
                failures.add(Status.DEADLINE_EXCEEDED.asRuntimeException());
                failures.add(rejected(Status.RESOURCE_EXHAUSTED, "SCAN_PAGE_CAPACITY_EXHAUSTED"));
                failures.add(rejected(Status.RESOURCE_EXHAUSTED, "STORAGE_SPACE_LOW"));
                failures.add(rejected(Status.RESOURCE_EXHAUSTED, "SCAN_CAPACITY_EXHAUSTED"));
                var page = page(stub, start(null, null, 10), deadline);
                assertEquals(List.of(hex("42")), page.getRowsList().stream().map(ScanRow::getKey).toList());
                assertTrue(failures.isEmpty(), "every transient failure was retried");

                for (var permanent : List.of(Status.INVALID_ARGUMENT.asRuntimeException(),
                        rejected(Status.FAILED_PRECONDITION, "SCAN_RESTART_REQUIRED"),
                        Status.RESOURCE_EXHAUSTED.withDescription("Point message exceeds 2 MiB").asRuntimeException())) {
                    failures.clear();
                    failures.add(permanent);
                    var thrown = assertThrows(StatusRuntimeException.class,
                            () -> page(stub, start(null, null, 10), deadline));
                    assertEquals(permanent.getStatus().getCode(), thrown.getStatus().getCode());
                    assertEquals(reason(permanent), reason(thrown));
                }

                // The deadline bounds the retries.
                failures.clear();
                for (int i = 0; i < 100; i++) {
                    failures.add(Status.UNAVAILABLE.asRuntimeException());
                }
                var bounded = Instant.now().plusMillis(300);
                assertThrows(StatusRuntimeException.class, () -> page(stub, start(null, null, 10), bounded));
                assertTrue(Instant.now().isBefore(bounded.plusSeconds(2)), "the retries stopped at the deadline");
            }
        }
    }

    /** The renewals of the example run every 8 seconds, and the views here end after 10. */
    @Test
    @Timeout(180)
    void theSnapshotExampleReadsAllGroupsAndStartsAgainWhenAPartIsLost() throws Exception {
        try (var cluster = OpenScanIT.cluster(directory, properties -> properties.setLong(RatisPointNode.SCAN_LEASE_KEY,
                10_000)); var clients = new OpenScanIT.Clients(cluster)) {
            var keys = new ArrayList<String>();
            for (int group = 0; group < 4; group++) {
                for (int row = 0; row < 3; row++) {
                    cluster.put(group, group + "-" + row, "v", 10 * group + row + 1);
                    keys.add(group + "-" + row);
                }
            }
            var pages = new AtomicInteger();
            var lost = new AtomicInteger();
            var stubs = new HashMap<String, PointServiceGrpc.PointServiceBlockingStub>();
            for (int host = 0; host < 3; host++) {
                var stub = PointServiceGrpc.newBlockingStub(clients.channels.get(host));
                stubs.put(cluster.id(host).toString(), stub.withInterceptors(beforeScans(() -> {
                    int page = pages.incrementAndGet();
                    if (page == 4) {
                        // The first attempt loses every part that it has not read.
                        for (int group = 0; group < 4; group++) {
                            lost.addAndGet(cluster.node(cluster.awaitLeader(group, -1), group).scans().releaseAll());
                        }
                    } else if (page > 4) {
                        // The last part waits for longer than a view stays without a sign.
                        Thread.sleep(2_000);
                    }
                })));
            }
            var rows = readSnapshot(stubs, null, null, 2, Instant.now().plusSeconds(90));
            assertEquals(keys, rows.stream().map(row -> row.getKey().toStringUtf8()).toList());
            assertTrue(lost.get() > 0);
            assertEquals(4 + 8, pages.get(), "the second attempt read every part once");

            var narrow = readSnapshot(stubs, ByteString.copyFromUtf8("1-1"), ByteString.copyFromUtf8("2-1"), 2,
                    Instant.now().plusSeconds(30));
            assertEquals(List.of("1-1", "1-2", "2-0"), narrow.stream().map(row -> row.getKey().toStringUtf8()).toList());
        }
    }

    private interface Step {
        void run() throws Exception;
    }

    private static ClientInterceptor beforeScans(Step step) {
        return new ClientInterceptor() {
            @Override
            public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options,
                    Channel next) {
                if (method.getFullMethodName().equals(PointServiceGrpc.getScanMethod().getFullMethodName())) {
                    try {
                        step.run();
                    } catch (Exception failure) {
                        throw new AssertionError(failure);
                    }
                }
                return next.newCall(method, options);
            }
        };
    }

    /** The guide shows each example exactly, and no other Java code. */
    @Test
    void theGuideShowsExactlyTheseExamples() throws IOException {
        String source = Files.readString(SOURCE);
        var regions = new ArrayList<String>();
        var marked = Pattern.compile("// docs:start (\\w+)\\n(.*?)\\n\\s*// docs:end \\1", Pattern.DOTALL)
                .matcher(source);
        while (marked.find()) {
            regions.add(dedent(marked.group(2)));
        }
        String guide = Files.readString(GUIDE);
        var blocks = new ArrayList<String>();
        var fenced = Pattern.compile("```java\\n(.*?)\\n```", Pattern.DOTALL).matcher(guide);
        while (fenced.find()) {
            blocks.add(fenced.group(1));
        }
        assertEquals(5, regions.size(), "the examples in this class");
        assertEquals(regions, blocks, "the guide's Java blocks, in order");
    }

    private static String dedent(String region) {
        var lines = region.lines().toList();
        int indent = lines.stream().filter(line -> !line.isBlank())
                .mapToInt(line -> line.length() - line.stripLeading().length()).min().orElse(0);
        return String.join("\n", lines.stream().map(line -> line.isBlank() ? "" : line.substring(indent)).toList());
    }

    private static void stubPut(PointFaultCluster.Rpc rpc, PointFaultCluster cluster) {
        assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                .put(cluster.put(hex("42"), hex("aa"), 1)));
    }

    private static StatusRuntimeException rejected(Status status, String reason) {
        var trailers = new Metadata();
        trailers.put(REASON, reason);
        return status.asRuntimeException(trailers);
    }

    /** Fails the next Scan calls with the queued failures, without sending them, then lets calls through. */
    private static ClientInterceptor failFirstScans(ArrayDeque<StatusRuntimeException> failures) {
        return new ClientInterceptor() {
            @Override
            public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options,
                    Channel next) {
                StatusRuntimeException failure = "Scan".equals(method.getBareMethodName()) ? failures.poll() : null;
                if (failure == null) {
                    return next.newCall(method, options);
                }
                return new ClientCall<>() {
                    @Override
                    public void start(Listener<R> listener, Metadata headers) {
                        var trailers = failure.getTrailers();
                        listener.onClose(failure.getStatus(), trailers == null ? new Metadata() : trailers);
                    }

                    @Override
                    public void request(int messages) {}

                    @Override
                    public void cancel(String message, Throwable cause) {}

                    @Override
                    public void halfClose() {}

                    @Override
                    public void sendMessage(Q message) {}
                };
            }
        };
    }

    private static ByteString hex(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
