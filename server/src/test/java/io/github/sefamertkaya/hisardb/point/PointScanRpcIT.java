package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.CloseScanRequest;
import io.github.sefamertkaya.hisardb.v1.CloseScanResponse;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.ScanRequest;
import io.github.sefamertkaya.hisardb.v1.ScanResponse;
import io.github.sefamertkaya.hisardb.v1.ScanRow;
import io.github.sefamertkaya.hisardb.v1.ScanStart;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;

/** The scan RPC on three voters and the single-group failure histories of the scan contract (M1-03d). */
class PointScanRpcIT {
    private static final HexFormat HEX = HexFormat.of();
    private static final List<ByteString> NOTABLE = List.of(hex("00"), hex("00ff"), hex("7f"), hex("80"), hex("ff"),
            hex("ff00"));

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);
    private final AtomicInteger mutations = new AtomicInteger();

    @Test
    @Timeout(180)
    void pagesFollowTheViewAcrossMutationsAndATerminalPageReplaysUntilClosed() throws Exception {
        try (var cluster = start(properties -> {
            // No view in this test may end by time: the eviction check below counts the finished views.
            properties.setLong(RatisPointNode.SCAN_LEASE_KEY, Duration.ofMinutes(10).toMillis());
            properties.setLong(RatisPointNode.SCAN_TERMINAL_HOLD_KEY, Duration.ofMinutes(10).toMillis());
        }, (t, i, c) -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            int followerSlot = (leader + 1) % PointFaultCluster.VOTERS;
            try (var rpc = cluster.rpc(leader); var follower = cluster.rpc(followerSlot)) {
                var stub = rpc.stub();
                var reference = new TreeMap<ByteString, ByteString>(ScanQuery.ORDER);
                for (var key : List.of(hex("ff00"), hex("80"), hex("00"), hex("7f"), hex("ff"), hex("00ff"),
                        hex("0000"), hex("01"))) {
                    put(stub, cluster, key, key.concat(hex("aa")));
                    reference.put(key, key.concat(hex("aa")));
                }
                var expected = new ArrayList<>(reference.entrySet());

                var first = scan(stub, start(null, null, 1));
                var rows = new ArrayList<>(first.getRowsList());
                long term = node.currentTerm();
                ByteString scanId = ScanToken.decode(first.getContinuation()).scanId();
                ByteString terminalToken = null;
                long markersBefore = markers(node, scanId);
                ScanResponse last = first;
                int continuations = 0;
                while (last.hasContinuation()) {
                    // Writes between pages are invisible to the view.
                    put(stub, cluster, hex("00" + String.format("%02x", continuations)), hex("bb"));
                    delete(stub, cluster, expected.get(Math.min(continuations + 1, expected.size() - 1)).getKey());
                    var request = ScanRequest.newBuilder().setContinuation(last.getContinuation()).build();
                    var page = scan(stub, request);
                    assertEquals(page, scan(stub, request), "a replayed continuation returns the same page");
                    continuations++;
                    rows.addAll(page.getRowsList());
                    if (!page.hasContinuation()) {
                        // The terminal response was lost: the previous token replays it while the view is live.
                        assertEquals(page, scan(stub, request));
                        terminalToken = request.getContinuation();
                    }
                    last = page;
                }
                assertEquals(expected.stream().map(e -> row(e.getKey(), e.getValue())).toList(), rows);
                assertEquals(NOTABLE, rows.stream().map(ScanRow::getKey).filter(NOTABLE::contains).toList(),
                        "the notable keys in unsigned order");
                assertEquals(term, node.currentTerm());
                // Every continuation, a replay included, committed a fresh marker for the view.
                assertEquals(2L * continuations + 1, markers(node, scanId) - markersBefore,
                        "one marker per continuation call: " + continuations + " pages twice, the terminal one thrice");

                var token = terminalToken;
                assertEquals(CloseScanResponse.getDefaultInstance(),
                        stub.withDeadlineAfter(10, TimeUnit.SECONDS).closeScan(close(token)));
                assertEquals(0, node.scans().size());
                assertEquals(0, node.liveSnapshots());
                assertReason(Status.Code.FAILED_PRECONDITION, PointRpcService.SCAN_RESTART_REQUIRED,
                        () -> scan(stub, ScanRequest.newBuilder().setContinuation(token).build()));
                assertEquals(CloseScanResponse.getDefaultInstance(),
                        stub.withDeadlineAfter(10, TimeUnit.SECONDS).closeScan(close(token)),
                        "closing a closed scan succeeds");

                // More terminal initial pages than the pin budget, empty ones included, leave no pin behind.
                for (int i = 0; i < ScanRegistry.MAX_PINS + 6; i++) {
                    var page = i % 2 == 0 ? scan(stub, start(null, null, ScanQuery.MAX_ROWS))
                            : scan(stub, start(hex("10"), hex("11"), 5));
                    assertFalse(page.hasContinuation());
                    assertEquals(i % 2 == 0, page.getRowsCount() > 0);
                }
                assertEquals(0, node.scans().size());
                assertEquals(0, node.liveSnapshots());
                // The pin budget: 64 live views, then a start is refused until a view closes.
                var open = new ArrayList<ByteString>();
                for (int i = 0; i < ScanRegistry.MAX_PINS; i++) {
                    open.add(scan(stub, start(null, null, 1)).getContinuation());
                }
                assertReason(Status.Code.RESOURCE_EXHAUSTED, PointRpcService.SCAN_CAPACITY_EXHAUSTED,
                        () -> scan(stub, start(null, null, 1)));
                for (var held : open) {
                    stub.withDeadlineAfter(10, TimeUnit.SECONDS).closeScan(close(held));
                }
                assertEquals(0, node.scans().size());
                assertEquals(0, node.liveSnapshots());

                // M1-03e3: clients that read a multi-page scan to its end and never close it do not exhaust the
                // pins. Each finished view waits briefly for a replay and gives way to a new scan.
                put(stub, cluster, hex("5000"), hex("cc"));
                put(stub, cluster, hex("5001"), hex("dd"));
                for (int i = 0; i < ScanRegistry.MAX_PINS + 6; i++) {
                    var page = scan(stub, start(hex("50"), hex("51"), 1));
                    var request = ScanRequest.newBuilder().setContinuation(page.getContinuation()).build();
                    var end = scan(stub, request);
                    assertFalse(end.hasContinuation());
                    assertEquals(List.of(row(hex("5000"), hex("cc")), row(hex("5001"), hex("dd"))),
                            List.of(page.getRows(0), end.getRows(0)));
                    if (i == ScanRegistry.MAX_PINS + 5) {
                        assertEquals(end, scan(stub, request), "the newest finished view still replays");
                    }
                }
                assertEquals(ScanRegistry.MAX_PINS, node.scans().size(), "finished views wait for a replay");
                node.scans().releaseAll();
                assertEquals(0, node.liveSnapshots());

                long committed = node.logProgress().committed();
                assertEquals(ScanResponse.getDefaultInstance(), scan(stub, start(hex("40"), hex("40"), 3)),
                        "equal bounds answer an empty final page");
                // No command was committed for it. Ratis may still append its own entry meanwhile, such as the
                // configuration entry of a re-election on a slow runner (CI runs 48312844465 and 48347763142).
                for (long index = committed + 1; index <= node.logProgress().committed(); index++) {
                    var command = node.commandAt(index);
                    assertTrue(command.isEmpty(), "without consensus: entry " + index + " is " + command);
                }

                // Input and token errors.
                assertReason(Status.Code.INVALID_ARGUMENT, null, () -> scan(stub, ScanRequest.getDefaultInstance()));
                assertReason(Status.Code.INVALID_ARGUMENT, null, () -> scan(stub, start(hex("02"), hex("01"), 3)));
                assertReason(Status.Code.INVALID_ARGUMENT, null, () -> scan(stub, start(null, null, 0)));
                var live = scan(stub, start(null, null, 1)).getContinuation();
                var altered = live.toByteArray();
                altered[altered.length - 1] ^= 1;
                assertReason(Status.Code.INVALID_ARGUMENT, null,
                        () -> scan(stub, ScanRequest.newBuilder().setContinuation(ByteString.copyFrom(altered)).build()));
                assertReason(Status.Code.INVALID_ARGUMENT, null, () -> stub.withDeadlineAfter(10, TimeUnit.SECONDS)
                        .closeScan(close(ByteString.copyFrom(altered))));
                var otherVersion = live.toByteArray();
                otherVersion[0] = 2;
                assertReason(Status.Code.FAILED_PRECONDITION, PointRpcService.SCAN_RESTART_REQUIRED,
                        () -> scan(stub, ScanRequest.newBuilder().setContinuation(ByteString.copyFrom(otherVersion))
                                .build()));
                assertEquals(CloseScanResponse.getDefaultInstance(), stub.withDeadlineAfter(10, TimeUnit.SECONDS)
                        .closeScan(close(ByteString.copyFrom(otherVersion))), "a token of another version closes nothing");
                assertEquals(1, node.scans().size());

                // A follower serves no scan, and does not know the leader's tokens.
                assertReason(Status.Code.UNAVAILABLE, null, () -> scan(follower.stub(), start(null, null, 1)));
                assertReason(Status.Code.FAILED_PRECONDITION, PointRpcService.SCAN_RESTART_REQUIRED,
                        () -> scan(follower.stub(), ScanRequest.newBuilder().setContinuation(live).build()));
                assertEquals(0, cluster.nodes().get(followerSlot).liveSnapshots());
                stub.withDeadlineAfter(10, TimeUnit.SECONDS).closeScan(close(live));
                assertEquals(0, node.liveSnapshots());
            }
        }
    }

    @Test
    @Timeout(180)
    void aQuorumLossBetweenPagesIsTransientInTheSameTermAndATermChangeRequiresARestart() throws Exception {
        // Long election timeouts keep the leader and its term through a short isolation.
        // A short submission timeout lets the marker fail on the server while the leader keeps its term.
        Consumer<RaftProperties> slowElections = properties -> {
            RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(3, TimeUnit.SECONDS));
            RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(6, TimeUnit.SECONDS));
            properties.setLong(RatisPointNode.SUBMISSION_TIMEOUT_KEY, 700);
        };
        try (var cluster = start(slowElections, (t, i, c) -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                for (int i = 0; i < 6; i++) {
                    put(stub, cluster, ByteString.copyFrom(new byte[] {(byte) i}), hex("0" + i));
                }
                var first = scan(stub, start(null, null, 2));
                var request = ScanRequest.newBuilder().setContinuation(first.getContinuation()).build();
                long term = node.currentTerm();
                put(stub, cluster, ByteString.copyFrom(new byte[] {2}), hex("ff"));

                isolated.set(leader);
                long isolatedAt = System.nanoTime();
                // The server's submission times out and answers; the client's own deadline is far away.
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> stub.withDeadlineAfter(20, TimeUnit.SECONDS).scan(request));
                assertEquals(Status.Code.DEADLINE_EXCEEDED, failure.getStatus().getCode(), failure.toString());
                assertTrue(System.nanoTime() - isolatedAt < Duration.ofSeconds(2).toNanos(), "answered by the server");
                System.out.printf("During the isolation the continuation failed with %s%n", failure.getStatus().getCode());
                assertTrue(node.isLeader(), "still the leader during the short isolation");
                assertEquals(term, node.currentTerm());
                assertEquals(1, node.scans().size(), "a transient failure keeps the view");
                isolated.set(-1);
                assertTrue(System.nanoTime() - isolatedAt < Duration.ofSeconds(3).toNanos(),
                        "the isolation stayed below the election timeout");

                var page = scan(stub, request);
                assertEquals(List.of(row(ByteString.copyFrom(new byte[] {2}), hex("02")),
                        row(ByteString.copyFrom(new byte[] {3}), hex("03"))), page.getRowsList(),
                        "after healing, the retry reads the original pinned data");
                assertEquals(term, node.currentTerm(), "in the same term");

                // A longer isolation ends the leadership: the view is gone for good.
                isolated.set(leader);
                await(() -> !node.isLeader(), "the isolated leader steps down", Duration.ofSeconds(30));
                isolated.set(-1);
                int next = cluster.awaitLeader();
                await(() -> node.scans().size() == 0, "the lost leadership releases the view", Duration.ofSeconds(10));
                assertReason(Status.Code.FAILED_PRECONDITION, PointRpcService.SCAN_RESTART_REQUIRED,
                        () -> scan(stub, request));
                assertEquals(0, node.liveSnapshots());
                assertTrue(cluster.nodes().get(next).currentTerm() > term);
            }
        }
    }

    @Test
    @Timeout(180)
    void anExpiredLeaseOrARestartedLeaderRequiresANewScan() throws Exception {
        Consumer<RaftProperties> shortLease = properties -> properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 2_000);
        try (var cluster = start(shortLease, (t, i, c) -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            ScanResponse first;
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                for (int i = 0; i < 4; i++) {
                    put(stub, cluster, ByteString.copyFrom(new byte[] {(byte) i}), hex("aa"));
                }
                var expiring = scan(stub, start(null, null, 1));
                await(() -> node.scans().size() == 0, "the sweeper ends the view after its lease",
                        Duration.ofSeconds(10));
                assertReason(Status.Code.FAILED_PRECONDITION, PointRpcService.SCAN_RESTART_REQUIRED,
                        () -> scan(stub, ScanRequest.newBuilder().setContinuation(expiring.getContinuation()).build()));
                assertEquals(0, node.liveSnapshots());
                first = scan(stub, start(null, null, 1));
            }

            node.close();
            try (var restarted = RatisPointNode.recover(cluster.voterRoot(leader), cluster.peerId(leader),
                    cluster.group(), cluster.incarnation(), (t, i, c) -> {}, allow(), shortLease)) {
                await(() -> restarted.logProgress().applied() > 0, "the restarted voter applies", Duration.ofSeconds(60));
                try (var rpc = new PointFaultCluster.Rpc(restarted, PointFaultCluster.CLOCK)) {
                    assertReason(Status.Code.FAILED_PRECONDITION, PointRpcService.SCAN_RESTART_REQUIRED,
                            () -> scan(rpc.stub(), ScanRequest.newBuilder().setContinuation(first.getContinuation())
                                    .build()));
                }
                assertEquals(0, restarted.scans().size());
            }
        }
    }

    @Test
    @Timeout(180)
    void aCancelledStartReleasesItsReservationBeforeTheMarkerApplies() throws Exception {
        var holdMarkers = new AtomicBoolean();
        RocksPointStore.BeforeWrite slowMarker = (term, index, command) -> {
            if (holdMarkers.get() && command instanceof PointCommand.ScanMarker) {
                try {
                    Thread.sleep(3_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        try (var cluster = start(properties -> {}, slowMarker)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                put(stub, cluster, hex("01"), hex("aa"));
                holdMarkers.set(true);
                long committed = node.logProgress().committed();
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> stub.withDeadlineAfter(1, TimeUnit.SECONDS).scan(start(null, null, 5)));
                assertEquals(Status.Code.DEADLINE_EXCEEDED, failure.getStatus().getCode());
                await(() -> node.scans().size() == 0, "the cancelled start releases its reservation",
                        Duration.ofMillis(1_500));
                await(() -> node.logProgress().applied() > committed + 0 && markerApplied(node, committed),
                        "the marker applies later", Duration.ofSeconds(20));
                holdMarkers.set(false);
                assertEquals(0, node.scans().size());
                assertEquals(0, node.liveSnapshots(), "the late marker pins nothing");
            }
        }
    }

    @Test
    @Timeout(180)
    void anIteratorFailureReturnsNoRowsReleasesTheViewAndFailsStopTheLeader() throws Exception {
        // Several voters share this JVM: the fail stop fences and is recorded instead of ending the test run.
        try (var cluster = start(properties -> properties.set(RatisPointNode.FAIL_STOP_KEY, "fence"),
                (t, i, c) -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                for (int i = 0; i < 5; i++) {
                    put(stub, cluster, ByteString.copyFrom(new byte[] {(byte) i}), hex("aa"));
                }
                // The third status check of a two-row first page is its lookahead, after two rows were read.
                var calls = new AtomicInteger();
                node.useScanCursors(iterator -> new FailingCursor(ScanPages.rocksCursor(iterator), calls, 3, 0));
                assertReason(Status.Code.INTERNAL, null, () -> scan(stub, start(null, null, 2)));
                assertEquals(3, calls.get());
                // A corrupt block is a permanent fence of class A: the leader fails stop (ADR 0008).
                var health = node.health();
                assertTrue(health.stopped() && !health.serving(), health.toString());
                assertEquals("A scan page read failed", health.reason());
                assertEquals(0, node.scans().size());
                assertEquals(0, node.liveSnapshots());
                // A stopped node refuses as unavailable, so a client retargets.
                assertReason(Status.Code.UNAVAILABLE, null, () -> scan(stub, start(null, null, 2)));
            }
            // The exit of a real process ends the leadership; here the stopped node is closed instead.
            node.close();
            int next = cluster.awaitLeaderExcluding(leader);
            try (var rpc = cluster.rpc(next)) {
                put(rpc.stub(), cluster, hex("09"), hex("bb"));
                assertTrue(cluster.nodes().get(next).health().serving());
            }
        }
    }

    @Test
    @Timeout(180)
    void aFirstPageWhoseCallerLeftReleasesItsView() throws Exception {
        try (var cluster = start(properties -> {}, (t, i, c) -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                for (int i = 0; i < 4; i++) {
                    put(stub, cluster, ByteString.copyFrom(new byte[] {(byte) i}), hex("aa"));
                }
                // The view is captured, then the first page takes longer than the caller waits.
                var reads = new AtomicInteger();
                node.useScanCursors(iterator -> {
                    reads.incrementAndGet();
                    return new FailingCursor(ScanPages.rocksCursor(iterator), new AtomicInteger(), -1, 2_000);
                });
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> stub.withDeadlineAfter(1, TimeUnit.SECONDS).scan(start(null, null, 1)));
                assertEquals(Status.Code.DEADLINE_EXCEEDED, failure.getStatus().getCode());
                await(() -> reads.get() == 1 && node.scans().size() == 0 && node.liveSnapshots() == 0,
                        "the undelivered first page releases its view before the lease ends", Duration.ofSeconds(5));
            }
        }
    }

    /**
     * M1-03e3: with every page slot in use, a start and a continuation are refused with a reason before anything is
     * proposed, and the refused continuation keeps its view, so the same request succeeds once a slot is free.
     */
    @Test
    @Timeout(120)
    void scanRequestsBeyondThePageLimitAreRefusedBeforeAnythingIsProposed() throws Exception {
        var hold = new AtomicBoolean();
        var released = new java.util.concurrent.atomic.AtomicReference<>(new java.util.concurrent.CountDownLatch(1));
        RocksPointStore.BeforeWrite gate = (term, index, command) -> {
            if (hold.get() && command instanceof PointCommand.ScanMarker) {
                try {
                    released.get().await(30, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        try (var cluster = start(properties -> properties.setInt(RatisPointNode.SCAN_PAGE_LIMIT_KEY, 1), gate)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                put(stub, cluster, hex("01"), hex("aa"));
                put(stub, cluster, hex("02"), hex("bb"));
                var first = scan(stub, start(null, null, 1));
                var next = ScanRequest.newBuilder().setContinuation(first.getContinuation()).build();

                long before = allMarkers(node);
                hold.set(true);
                var held = rpc.futureStub().withDeadlineAfter(30, TimeUnit.SECONDS).scan(start(null, null, 1));
                await(() -> allMarkers(node) == before + 1, "the held start committed its marker",
                        Duration.ofSeconds(10));
                assertReason(Status.Code.RESOURCE_EXHAUSTED, PointRpcService.SCAN_PAGE_CAPACITY_EXHAUSTED,
                        () -> scan(stub, start(null, null, 1)));
                assertReason(Status.Code.RESOURCE_EXHAUSTED, PointRpcService.SCAN_PAGE_CAPACITY_EXHAUSTED,
                        () -> scan(stub, next));
                Thread.sleep(300);
                assertEquals(before + 1, allMarkers(node), "the refused requests proposed nothing");
                assertEquals(2, node.scans().size(), "the refused continuation kept its view");

                hold.set(false);
                released.get().countDown();
                assertEquals(List.of(row(hex("01"), hex("aa"))), held.get(30, TimeUnit.SECONDS).getRowsList());
                // The server returns the slot after the page is sent and the marker's submission ends, so the client may
                // see the page first (CI run 48368117364). A busy answer is retryable with the same request.
                ScanResponse end = null;
                long retryUntil = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (end == null) {
                    try {
                        end = scan(stub, next);
                    } catch (StatusRuntimeException busy) {
                        if (busy.getStatus().getCode() != Status.Code.RESOURCE_EXHAUSTED
                                || System.nanoTime() > retryUntil) {
                            throw busy;
                        }
                        Thread.sleep(20);
                    }
                }
                assertEquals(List.of(row(hex("02"), hex("bb"))), end.getRowsList(), "the same request, retried");
                assertFalse(end.hasContinuation());

                // A start whose caller leaves while its marker is held answers at once, but keeps its slot until the
                // marker's submission ends: the marker is still proposed.
                long beforeCancel = allMarkers(node);
                int viewsBefore = node.scans().size();
                released.set(new java.util.concurrent.CountDownLatch(1));
                hold.set(true);
                var cancelled = assertThrows(StatusRuntimeException.class, () -> stub.withDeadlineAfter(1,
                        TimeUnit.SECONDS).scan(start(null, null, 1)));
                assertEquals(Status.Code.DEADLINE_EXCEEDED, cancelled.getStatus().getCode());
                await(() -> allMarkers(node) == beforeCancel + 1, "the cancelled start's marker committed",
                        Duration.ofSeconds(10));
                assertReason(Status.Code.RESOURCE_EXHAUSTED, PointRpcService.SCAN_PAGE_CAPACITY_EXHAUSTED,
                        () -> scan(stub, start(null, null, 1)));
                hold.set(false);
                released.get().countDown();
                await(() -> {
                    try {
                        scan(stub, start(null, null, ScanQuery.MAX_ROWS));
                        return true;
                    } catch (StatusRuntimeException busy) {
                        return false;
                    }
                }, "the slot returned once the marker applied", Duration.ofSeconds(10));
                await(() -> node.scans().size() == viewsBefore, "the cancelled start left no view", Duration.ofSeconds(10));
            }
        }
    }

    /** Scans are served by default (M1-03e4); an operator who turns them off gets UNIMPLEMENTED for both RPCs. */
    @Test
    @Timeout(60)
    void anOperatorCanTurnScansOff() throws Exception {
        try (var cluster = start(properties -> properties.setBoolean(RatisPointNode.SCAN_RPC_KEY, false),
                (t, i, c) -> {})) {
            int leader = cluster.awaitLeader();
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                assertReason(Status.Code.UNIMPLEMENTED, null, () -> scan(stub, start(null, null, 1)));
                assertReason(Status.Code.UNIMPLEMENTED, null, () -> stub.withDeadlineAfter(10, TimeUnit.SECONDS)
                        .closeScan(close(ByteString.EMPTY)));
                assertEquals(0, cluster.nodes().get(leader).scans().size());
            }
        }
    }

    private static long allMarkers(RatisPointNode node) throws Exception {
        long count = 0;
        long committed = node.logProgress().committed();
        for (long index = 1; index <= committed; index++) {
            if (node.commandAt(index).orElse(null) instanceof PointCommand.ScanMarker) {
                count++;
            }
        }
        return count;
    }

    private PointFaultCluster start(Consumer<RaftProperties> tuning, RocksPointStore.BeforeWrite hook)
            throws IOException {
        return PointFaultCluster.start(directory, List.of(hook, hook, hook), allow(), tuning);
    }

    private java.util.function.BiPredicate<RaftPeerId, RaftPeerId> allow() {
        return (sender, receiver) -> {
            int blocked = isolated.get();
            if (blocked < 0) {
                return true;
            }
            var id = RaftPeerId.valueOf("point-" + blocked);
            return !sender.equals(id) && !receiver.equals(id);
        };
    }

    private void put(PointServiceGrpc.PointServiceBlockingStub stub, PointFaultCluster cluster, ByteString key,
            ByteString value) {
        stub.withDeadlineAfter(20, TimeUnit.SECONDS).put(PutRequest.newBuilder().setKey(key).setValue(value)
                .setClusterIncarnation(cluster.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutations.incrementAndGet())).build());
    }

    private void delete(PointServiceGrpc.PointServiceBlockingStub stub, PointFaultCluster cluster, ByteString key) {
        stub.withDeadlineAfter(20, TimeUnit.SECONDS).delete(DeleteRequest.newBuilder().setKey(key)
                .setClusterIncarnation(cluster.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutations.incrementAndGet())).build());
    }

    private static ScanResponse scan(PointServiceGrpc.PointServiceBlockingStub stub, ScanRequest request) {
        return stub.withDeadlineAfter(20, TimeUnit.SECONDS).scan(request);
    }

    private static ScanRequest start(ByteString lower, ByteString upper, int limit) {
        var start = ScanStart.newBuilder().setLimit(limit);
        if (lower != null) {
            start.setLower(lower);
        }
        if (upper != null) {
            start.setUpper(upper);
        }
        return ScanRequest.newBuilder().setStart(start).build();
    }

    private static CloseScanRequest close(ByteString token) {
        return CloseScanRequest.newBuilder().setContinuation(token).build();
    }

    private static ScanRow row(ByteString key, ByteString value) {
        return ScanRow.newBuilder().setKey(key).setValue(value).build();
    }

    /** The committed scan markers of one scan in the node's log. */
    private static long markers(RatisPointNode node, ByteString scanId) throws Exception {
        long count = 0;
        long committed = node.logProgress().committed();
        for (long index = 1; index <= committed; index++) {
            var command = node.commandAt(index);
            if (command.isPresent() && command.get() instanceof PointCommand.ScanMarker marker
                    && marker.scanId().equals(scanId)) {
                count++;
            }
        }
        return count;
    }

    private static boolean markerApplied(RatisPointNode node, long after) throws Exception {
        long applied = node.logProgress().applied();
        for (long index = after + 1; index <= applied; index++) {
            if (node.commandAt(index).orElse(null) instanceof PointCommand.ScanMarker) {
                return true;
            }
        }
        return false;
    }

    private static void assertReason(Status.Code code, String reason, org.junit.jupiter.api.function.Executable call) {
        var failure = assertThrows(StatusRuntimeException.class, call);
        assertEquals(code, failure.getStatus().getCode(), failure.toString());
        var trailers = failure.getTrailers();
        assertEquals(reason, trailers == null ? null : trailers.get(PointRpcService.REJECTION_REASON));
    }

    private static ByteString hex(String hex) {
        return ByteString.copyFrom(HEX.parseHex(hex));
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description, Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }

    /** Fails the {@code failAt}-th status check of every cursor it wraps, counting across cursors. */
    /** Counts status checks and fails the one numbered {@code failAt}; waits {@code delayMillis} before a first seek. */
    private record FailingCursor(ScanPages.Cursor cursor, AtomicInteger calls, int failAt, long delayMillis)
            implements ScanPages.Cursor {
        @Override
        public void seekToFirst() {
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            cursor.seekToFirst();
        }

        @Override
        public void seek(byte[] key) {
            cursor.seek(key);
        }

        @Override
        public void next() {
            cursor.next();
        }

        @Override
        public boolean isValid() {
            return cursor.isValid();
        }

        @Override
        public byte[] key() {
            return cursor.key();
        }

        @Override
        public byte[] value() {
            return cursor.value();
        }

        @Override
        public void status() throws RocksDBException {
            cursor.status();
            if (calls.incrementAndGet() == failAt) {
                // A corrupt block fences (ADR 0007, ADR 0008). An I/O error would fail stop this test's JVM.
                throw new RocksDBException("injected block checksum mismatch", new org.rocksdb.Status(
                        org.rocksdb.Status.Code.Corruption, org.rocksdb.Status.SubCode.None, "block checksum mismatch"));
            }
        }
    }
}
