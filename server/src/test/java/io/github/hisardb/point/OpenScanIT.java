package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.OpenScanResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.RenewScanRequest;
import io.github.hisardb.v1.RenewedScan;
import io.github.hisardb.v1.Route;
import io.github.hisardb.v1.ScanPart;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ForwardingServerCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A client that reads several groups of three nodes with OpenScan (ADR 0013 decision 6, M2-02c1). */
@Timeout(180)
class OpenScanIT {
    private static final int GROUPS = 4;
    private static final Clock CLOCK = Clock.fixed(Instant.ofEpochMilli(PointFaultCluster.NOW), ZoneOffset.UTC);

    @TempDir
    Path directory;

    private int suffix;

    @Test
    void theRowsOfAllGroupsAreOfOneMomentInOrderAndPageByPage() throws Exception {
        try (var cluster = cluster(); var clients = new Clients(cluster)) {
            var expected = new ArrayList<String>();
            for (int group = 0; group < GROUPS; group++) {
                for (int row = 0; row < 5; row++) {
                    write(cluster, group, group + "-" + row, "old");
                    expected.add(group + "-" + row + "=old");
                }
            }
            for (int host = 0; host < 3; host++) {
                var opened = clients.stub(host).openScan(request(null, null, 2));
                assertEquals(GROUPS, opened.getPartsCount());
                assertEquals(cluster.maps[0].digest(), opened.getMapDigest());
                // Written after the snapshot and before any row is read.
                for (int group = 0; group < GROUPS; group++) {
                    write(cluster, group, group + "-0", "new " + host);
                    write(cluster, group, group + "-9", "new");
                }
                var others = clients.stub((host + 1) % 3).openScan(request(null, null, 100));
                // The end of one scan leaves the views of the other ones.
                others.getPartsList().forEach(part -> clients.of(part).closeScan(CloseScanRequest.newBuilder()
                        .setContinuation(part.getToken()).build()));
                assertEquals(expected, rows(clients, opened, 2), "from node " + host);
                for (int group = 0; group < GROUPS; group++) {
                    expected.set(expected.indexOf(group + "-0=" + (host == 0 ? "old" : "new " + (host - 1))),
                            group + "-0=new " + host);
                }
                if (host == 0) {
                    for (int group = GROUPS - 1; group >= 0; group--) {
                        expected.add(5 * group + 5, group + "-9=new");
                    }
                }
            }
            // Bounds inside of groups. The parts say what they hold, without gaps.
            var part = clients.stub(0).openScan(request("0-3", "2-2", 100));
            assertEquals(List.of("0-3..1", "1..2", "2..2-2"), part.getPartsList().stream().map(any ->
                    any.getLower().toStringUtf8() + ".." + any.getUpper().toStringUtf8()).toList());
            assertEquals(expected.subList(expected.indexOf("0-3=old"), expected.indexOf("2-2=old")),
                    rows(clients, part, 100));
            // The first page can be asked for again.
            var again = clients.stub(0).openScan(request("1", "2", 2));
            var first = ScanRequest.newBuilder().setContinuation(again.getParts(0).getToken()).build();
            var node = clients.of(again.getParts(0));
            assertEquals(node.scan(first).getRowsList(), node.scan(first).getRowsList());
            close(clients, again);
            clean(cluster);
        }
    }

    @Test
    void requestsThatCannotBeServedPinNothing() throws Exception {
        try (var cluster = cluster(); var clients = new Clients(cluster)) {
            assertEquals(0, clients.stub(0).openScan(request("1", "1", 1)).getPartsCount());
            assertEquals(Status.Code.INVALID_ARGUMENT, failure(clients, request("2", "1", 1)).getStatus().getCode());
            assertEquals(Status.Code.INVALID_ARGUMENT, failure(clients, request("1", "3", 0)).getStatus().getCode());
            var other = request(null, null, 1).toBuilder().setRoute(Route.newBuilder().setMapEpoch(1)
                    .setMapDigest(ByteString.copyFromUtf8("another"))).build();
            assertEquals(HostRpcService.KEYSPACE_MAP_MISMATCH, reason(failure(clients, other)));

            for (int host = 0; host < 3; host++) {
                cluster.isolate(host, 2);
            }
            var unavailable = assertThrows(StatusRuntimeException.class, () -> clients.stub(0)
                    .withDeadlineAfter(4, TimeUnit.SECONDS).openScan(request(null, null, 1)));
            assertEquals(Status.Code.UNAVAILABLE, unavailable.getStatus().getCode(), unavailable.toString());
            assertEquals(HostRpcService.SCAN_SNAPSHOT_UNAVAILABLE, reason(unavailable));
            assertEquals(cluster.groupId(2).getUuid().toString(),
                    unavailable.getTrailers().get(HostRpcService.FAILED_GROUP));
            close(clients, clients.stub(0).openScan(request("0", "2", 1)));
            for (int host = 0; host < 3; host++) {
                cluster.heal(host, 2);
            }
            cluster.awaitLeader(2, -1);
            clean(cluster);
        }
    }

    /** The lease is short, because an answer that left before its client did is lost, and only the lease ends its views. */
    @Test
    void aClientThatLeavesKeepsNothingForLongerThanALease() throws Exception {
        try (var cluster = cluster(directory, properties -> properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 5_000));
                var clients = new Clients(cluster)) {
            for (int i = 0; i < 100; i++) {
                var call = PointServiceGrpc.newFutureStub(clients.channels.get(i % 3)).openScan(request(null, null, 1));
                Thread.sleep(i % 40);
                call.cancel(true);
            }
            clean(cluster);
            close(clients, clients.stub(0).openScan(request(null, null, 1)));
        }
    }

    /** One group cannot take part when the client leaves. A search that went on would find a snapshot soon after. */
    @Test
    void aClientThatLeavesEndsTheSearch() throws Exception {
        try (var cluster = cluster(); var clients = new Clients(cluster)) {
            close(clients, clients.stub(0).openScan(request(null, null, 1)));
            for (int host = 0; host < 3; host++) {
                cluster.isolate(host, 2);
            }
            var calls = new ArrayList<com.google.common.util.concurrent.ListenableFuture<OpenScanResponse>>();
            for (int host = 0; host < 3; host++) {
                calls.add(PointServiceGrpc.newFutureStub(clients.channels.get(host)).openScan(request(null, null, 1)));
            }
            cluster.await(() -> !idle(cluster), "a coordinator works on them");
            long before = taken(cluster);
            calls.forEach(call -> assertTrue(call.cancel(true)));
            for (int host = 0; host < 3; host++) {
                cluster.heal(host, 2);
            }
            Thread.sleep(SnapshotRouter.LONGEST);
            assertEquals(before, taken(cluster), "a search went on");
            clean(cluster);
            close(clients, clients.stub(0).openScan(request(null, null, 1)));
        }
    }

    private static long taken(HostCluster cluster) throws Exception {
        long taken = 0;
        for (var host : cluster.running()) {
            taken += host.snapshots().ask(SnapshotCoordinator::counters).taken();
        }
        return taken;
    }

    private static boolean idle(HostCluster cluster) throws Exception {
        for (var host : cluster.running()) {
            if (!host.snapshots().ask(SnapshotCoordinator::idle)) {
                return false;
            }
        }
        return true;
    }

    @Test
    void aClientThatLeavesWhileItsAnswerGoesOutKeepsNothing() throws Exception {
        var sending = new CompletableFuture<Void>();
        try (var cluster = cluster()) {
            var server = cluster.hosts[0].serveLoopback(CLOCK, new ServerInterceptor() {
                @Override
                public <Q, A> ServerCall.Listener<Q> interceptCall(ServerCall<Q, A> call, Metadata headers,
                        ServerCallHandler<Q, A> next) {
                    return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
                        @Override
                        public void sendMessage(A message) {
                            sending.complete(null);
                            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                            while (!isCancelled() && System.nanoTime() < until) {
                                Thread.onSpinWait();
                            }
                            super.sendMessage(message);
                        }
                    }, headers);
                }
            });
            var channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var call = PointServiceGrpc.newFutureStub(channel).openScan(request(null, null, 1));
                sending.get(20, TimeUnit.SECONDS);
                assertTrue(call.cancel(true));
                clean(cluster);
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
            }
        }
    }

    /** ADR 0013, "How long a client may read": signs keep a scan, and each limit ends one that never stops. */
    @Test
    void aScanLivesOnTheSignsOfItsClientUntilALimitEndsIt() throws Exception {
        try (var cluster = cluster(directory, properties -> {
            properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 3_000);
            properties.setLong(RatisPointNode.SCAN_MAX_AGE_KEY, 12_000);
            properties.setLong(RatisPointNode.SCAN_WRITTEN_KEY, 500_000);
        }); var clients = new Clients(cluster)) {
            for (int group = 0; group < GROUPS; group++) {
                for (int row = 0; row < 3; row++) {
                    write(cluster, group, group + "-" + row, "old");
                }
            }
            // One part after the other, for longer than two leases. The parts that wait are renewed.
            var opened = clients.stub(0).openScan(request(null, null, 1));
            var silent = clients.stub(1).openScan(request("0", "1", 1)).getParts(0);
            write(cluster, 3, "3-0", "new");
            long began = System.nanoTime();
            var values = new ArrayList<String>();
            for (var part : opened.getPartsList()) {
                var token = part.getToken();
                while (token != null) {
                    var page = clients.of(part).scan(ScanRequest.newBuilder().setContinuation(token).build());
                    page.getRowsList().forEach(row -> values.add(row.getValue().toStringUtf8()));
                    token = page.hasContinuation() ? page.getContinuation() : null;
                    Thread.sleep(600);
                    for (var waiting : opened.getPartsList().subList(opened.getPartsList().indexOf(part) + 1, GROUPS)) {
                        var live = renew(clients, waiting).getLive();
                        assertTrue(live.getMillisWithoutSign() > 2_000 && live.getMillisWithoutSign() <= 3_000, "" + live);
                        assertTrue(live.getMillisAtMost() <= 12_000, "" + live);
                    }
                }
            }
            assertTrue(System.nanoTime() - began > TimeUnit.SECONDS.toNanos(6));
            assertEquals(java.util.Collections.nCopies(3 * GROUPS, "old"), values);
            assertEquals("NO_SIGN", renew(clients, silent).getEnded().getReason());
            ended(clients, silent, "NO_SIGN");

            // Each page is a sign too, also one that is asked for again.
            var slow = clients.stub(1).openScan(request("0", "1", 1)).getParts(0);
            for (int i = 0; i < 6; i++) {
                assertEquals(1, clients.of(slow).scan(ScanRequest.newBuilder().setContinuation(slow.getToken()).build())
                        .getRowsCount());
                Thread.sleep(900);
            }
            assertTrue(renew(clients, slow).hasLive());

            // A client that never stops. Nothing is written meanwhile, so its age ends it.
            var endless = clients.stub(2).openScan(request("1", "2", 1)).getParts(0);
            began = System.nanoTime();
            while (renew(clients, endless).hasLive()) {
                Thread.sleep(200);
            }
            long lived = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
            assertTrue(lived > 10_000 && lived < 13_000, "it lived " + lived + " ms");
            ended(clients, endless, "MAX_AGE");

            // Two groups together write more than the limit. No group alone does.
            var both = clients.stub(2).openScan(request("1", "3", 1));
            for (int i = 0; i < 20; i++) {
                Thread.sleep(200);
                both.getPartsList().forEach(part -> assertTrue(renew(clients, part).hasLive()));
            }
            for (int i = 0; i < 3; i++) {
                write(cluster, 1, "1-0", "v".repeat(100_000));
                write(cluster, 2, "2-0", "v".repeat(100_000));
            }
            boolean one = both.getParts(0).getNode().equals(both.getParts(1).getNode());
            // Goes on with its signs, or a slow machine would end the views for their silence.
            for (int i = 0; i < 12; i++) {
                Thread.sleep(200);
                both.getPartsList().forEach(part -> renew(clients, part));
            }
            if (one) {
                assertTrue(both.getPartsList().stream().anyMatch(part ->
                        renew(clients, part).getEnded().getReason().equals("WRITTEN_BYTES")));
            }
            for (int i = 0; i < 6; i++) {
                write(cluster, 1, "1-0", "v".repeat(100_000));
                renew(clients, both.getParts(0));
            }
            cluster.await(() -> renew(clients, both.getParts(0)).getEnded().getReason().equals("WRITTEN_BYTES"),
                    "the group alone writes more than the limit");
            ended(clients, both.getParts(0), "WRITTEN_BYTES");

            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class, () -> clients.stub(0)
                    .renewScan(RenewScanRequest.getDefaultInstance())).getStatus().getCode());
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class, () -> clients.stub(0)
                    .renewScan(RenewScanRequest.newBuilder().addContinuations(ByteString.copyFromUtf8("\001x")).build()))
                    .getStatus().getCode());
            clean(cluster);
        }
    }

    /**
     * Clients keep every snapshot of a group. A scan over all groups takes the place of the youngest one, which hears
     * why it ended, and the oldest scan is read to its end.
     */
    @Test
    void aGroupWhoseSnapshotsAreAllKeptStillTakesANewScan() throws Exception {
        try (var cluster = cluster(directory, properties -> properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 5_000));
                var clients = new Clients(cluster)) {
            for (int group = 0; group < GROUPS; group++) {
                write(cluster, group, group + "-0", "old");
                write(cluster, group, group + "-1", "old");
            }
            var oldest = clients.stub(0).openScan(request(null, null, 1));
            var group = oldest.getParts(1);
            write(cluster, 1, "1-0", "new");
            var kept = new ArrayList<ScanPart>();
            for (int i = 1; i < ScanRegistry.MAX_PINS; i++) {
                var page = clients.of(group).scan(ScanRequest.newBuilder().setStart(request("1", "2", 1).getStart())
                        .build());
                kept.add(group.toBuilder().setToken(page.getContinuation()).build());
                if (i % 10 == 0) {
                    oldest.getPartsList().forEach(part -> assertTrue(renew(clients, part).hasLive()));
                    kept.forEach(part -> assertTrue(renew(clients, part).hasLive()));
                }
            }
            long full = System.nanoTime();
            while (System.nanoTime() - full < TimeUnit.MILLISECONDS.toNanos(5_500)) {
                oldest.getPartsList().forEach(part -> assertTrue(renew(clients, part).hasLive()));
                kept.forEach(part -> assertTrue(renew(clients, part).hasLive()));
                Thread.sleep(300);
            }

            var opened = clients.stub(2).openScan(request(null, null, 1));
            var last = kept.removeLast();
            assertEquals("SNAPSHOT_LIMIT", renew(clients, last).getEnded().getReason());
            ended(clients, last, "SNAPSHOT_LIMIT");
            assertEquals(List.of("0-0=old", "0-1=old", "1-0=new", "1-1=old"), rows(clients, opened, 1).subList(0, 4));
            kept.forEach(part -> assertTrue(renew(clients, part).hasLive()));
            assertEquals(List.of("0-0=old", "0-1=old", "1-0=old", "1-1=old"), rows(clients, oldest, 1).subList(0, 4));
            for (var part : kept) {
                clients.of(part).closeScan(CloseScanRequest.newBuilder().setContinuation(part.getToken()).build());
            }
            clean(cluster);
        }
    }

    private static RenewedScan renew(Clients clients, ScanPart part) {
        return clients.of(part).renewScan(RenewScanRequest.newBuilder().addContinuations(part.getToken()).build())
                .getScans(0);
    }

    private static void ended(Clients clients, ScanPart part, String reason) {
        var lost = assertThrows(StatusRuntimeException.class, () -> clients.of(part).scan(ScanRequest.newBuilder()
                .setContinuation(part.getToken()).build()));
        assertEquals(PointRpcService.SCAN_RESTART_REQUIRED, reason(lost));
        assertEquals(reason, lost.getTrailers().get(PointRpcService.SCAN_ENDED));
    }

    @Test
    void aPartWhoseLeaderChangesNeedsANewScan() throws Exception {
        try (var cluster = cluster(); var clients = new Clients(cluster)) {
            for (int group = 0; group < GROUPS; group++) {
                write(cluster, group, group + "-0", "1");
            }
            var opened = clients.stub(0).openScan(request(null, null, 1));
            int leader = cluster.awaitLeader(1, -1);
            cluster.lead(1, (leader + 1) % 3);
            cluster.await(() -> !cluster.node(leader, 1).isLeader(), "the former leader knows");
            for (int group = 0; group < GROUPS; group++) {
                var part = opened.getParts(group);
                var read = ScanRequest.newBuilder().setContinuation(part.getToken()).build();
                if (group == 1) {
                    var lost = assertThrows(StatusRuntimeException.class, () -> clients.of(part).scan(read));
                    assertEquals(PointRpcService.SCAN_RESTART_REQUIRED, reason(lost));
                } else {
                    assertEquals(1, clients.of(part).scan(read).getRowsCount());
                }
            }
            close(clients, opened);
            assertEquals(GROUPS, rows(clients, clients.stub(2).openScan(request(null, null, 1)), 1).size());
            clean(cluster);
        }
    }

    // Helpers

    private HostCluster cluster() throws Exception {
        return cluster(directory, properties -> {});
    }

    static HostCluster cluster(Path directory, Consumer<RaftProperties> tuning) throws Exception {
        var cluster = new HostCluster(directory, GROUPS,
                properties -> {
                    properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
                    tuning.accept(properties);
                }, "1", "2", "3");
        cluster.startAll();
        var addresses = new HashMap<String, String>();
        cluster.peers.forEach(peer -> addresses.put(peer.getId().toString(), peer.getAddress()));
        for (var host : cluster.running()) {
            host.startSnapshots(addresses);
        }
        return cluster;
    }

    private void write(HostCluster cluster, int group, String key, String value) throws Exception {
        cluster.put(group, key, value, ++suffix);
    }

    private static OpenScanRequest request(String lower, String upper, int limit) {
        var start = ScanStart.newBuilder().setLimit(limit);
        if (lower != null) {
            start.setLower(ByteString.copyFromUtf8(lower));
        }
        if (upper != null) {
            start.setUpper(ByteString.copyFromUtf8(upper));
        }
        return OpenScanRequest.newBuilder().setStart(start).build();
    }

    /** Reads the parts side by side and returns their rows in key order. */
    private static List<String> rows(Clients clients, OpenScanResponse opened, int limit) throws Exception {
        var parts = new ArrayList<CompletableFuture<List<String>>>();
        for (var part : opened.getPartsList()) {
            parts.add(CompletableFuture.supplyAsync(() -> {
                var rows = new ArrayList<String>();
                var token = part.getToken();
                while (true) {
                    var page = clients.of(part).scan(ScanRequest.newBuilder().setContinuation(token).build());
                    assertTrue(page.getRowsCount() <= limit);
                    page.getRowsList().forEach(row -> rows.add(row.getKey().toStringUtf8() + "="
                            + row.getValue().toStringUtf8()));
                    if (!page.hasContinuation()) {
                        clients.of(part).closeScan(CloseScanRequest.newBuilder().setContinuation(token).build());
                        return rows;
                    }
                    token = page.getContinuation();
                }
            }, task -> Thread.ofVirtual().start(task)));
        }
        var rows = new ArrayList<String>();
        for (var part : parts) {
            rows.addAll(part.get(30, TimeUnit.SECONDS));
        }
        return rows;
    }

    private static void close(Clients clients, OpenScanResponse opened) {
        opened.getPartsList().forEach(part -> clients.of(part).closeScan(CloseScanRequest.newBuilder()
                .setContinuation(part.getToken()).build()));
    }

    private static StatusRuntimeException failure(Clients clients, OpenScanRequest request) {
        return assertThrows(StatusRuntimeException.class, () -> clients.stub(1).openScan(request));
    }

    private static String reason(StatusRuntimeException failure) {
        return failure.getTrailers().get(PointRpcService.REJECTION_REASON);
    }

    /** Sooner than a lease ends: nothing waits for it. */
    private static void clean(HostCluster cluster) throws Exception {
        long begin = System.nanoTime();
        for (int host = 0; host < 3; host++) {
            for (int group = 0; group < GROUPS; group++) {
                var voter = cluster.node(host, group);
                cluster.await(() -> voter.liveSnapshots() == 0 && voter.scans().size() == 0
                        && !voter.scans().hold().holds(), "voter " + host + " of group " + group + " keeps nothing");
            }
        }
        assertFalse(System.nanoTime() - begin > TimeUnit.SECONDS.toNanos(15), "views waited for their lease");
        assertEquals(List.of(), cluster.processStops);
    }

    static final class Clients implements AutoCloseable {
        final List<Server> servers = new ArrayList<>();
        final List<ManagedChannel> channels = new ArrayList<>();
        private final HostCluster cluster;

        Clients(HostCluster cluster) throws Exception {
            this.cluster = cluster;
            for (var host : cluster.running()) {
                servers.add(host.serveLoopback(CLOCK));
                channels.add(ManagedChannelBuilder.forAddress("127.0.0.1", servers.getLast().getPort()).usePlaintext()
                        .build());
            }
        }

        PointServiceGrpc.PointServiceBlockingStub stub(int host) {
            return PointServiceGrpc.newBlockingStub(channels.get(host)).withDeadlineAfter(20, TimeUnit.SECONDS);
        }

        PointServiceGrpc.PointServiceBlockingStub of(ScanPart part) {
            int host = 0;
            while (!cluster.id(host).toString().equals(part.getNode())) {
                host++;
            }
            return stub(host);
        }

        @Override
        public void close() {
            channels.forEach(ManagedChannel::shutdownNow);
            servers.forEach(Server::shutdownNow);
        }
    }
}
