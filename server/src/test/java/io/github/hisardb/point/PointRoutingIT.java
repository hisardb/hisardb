package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.Route;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** One client endpoint for each node of a cluster with several groups (ADR 0012, M2-01e). */
@Timeout(240)
class PointRoutingIT {
    private static final Clock CLOCK = Clock.fixed(Instant.ofEpochMilli(PointFaultCluster.NOW), ZoneOffset.UTC);

    @TempDir
    Path directory;

    /** The endpoints of the three hosts and a client for each. */
    private static final class Endpoints implements AutoCloseable {
        final HostCluster cluster;
        final KeyspaceMap map;
        final List<Server> servers = new ArrayList<>();
        final List<ManagedChannel> channels = new ArrayList<>();

        Endpoints(HostCluster cluster) throws Exception {
            this.cluster = cluster;
            this.map = cluster.maps[0];
            for (var host : cluster.running()) {
                servers.add(host.serveLoopback(CLOCK));
                channels.add(NettyChannelBuilder.forAddress("127.0.0.1", servers.getLast().getPort()).usePlaintext()
                        .build());
            }
        }

        PointServiceGrpc.PointServiceBlockingStub at(int host) {
            return PointServiceGrpc.newBlockingStub(channels.get(host)).withDeadlineAfter(20, TimeUnit.SECONDS);
        }

        /** Asks one node after another, as a client does that knows no leader. */
        <T> T anywhere(Function<PointServiceGrpc.PointServiceBlockingStub, T> call) throws Exception {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (true) {
                for (int host = 0; host < HostCluster.HOSTS; host++) {
                    try {
                        return call.apply(at(host));
                    } catch (StatusRuntimeException failure) {
                        if (failure.getStatus().getCode() != Status.Code.UNAVAILABLE || System.nanoTime() > until) {
                            throw failure;
                        }
                    }
                }
                Thread.sleep(20);
            }
        }

        Route route(ByteString key) {
            return Route.newBuilder().setMapEpoch(map.epoch()).setMapDigest(map.digest())
                    .setGroupId(HostRpcService.bytes(map.owner(key).groupId())).build();
        }

        PutRequest put(ByteString key, String value, int suffix) {
            return PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value))
                    .setClusterIncarnation(cluster.incarnation)
                    .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix)).setRoute(route(key)).build();
        }

        long[] flushed() throws java.io.IOException {
            var all = new ArrayList<Long>();
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                for (int group = 0; group < cluster.groups.size(); group++) {
                    all.add(cluster.node(host, group).logProgress().flushed());
                }
            }
            return all.stream().mapToLong(Long::longValue).toArray();
        }

        @Override
        public void close() throws Exception {
            for (var channel : channels) {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
            for (var server : servers) {
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    /** The keys of the specification's order row, with a bound on some of them. */
    @Test
    void everyKeyReachesTheGroupThatHoldsIt() throws Exception {
        var keys = List.of(hex("00"), hex("00ff"), hex("7f"), hex("80"), hex("ff"), hex("ff00"));
        try (var cluster = HostCluster.withBounds(directory, properties -> {}, hex("00ff"), hex("80"), hex("ff00"))) {
            cluster.startAll();
            try (var clients = new Endpoints(cluster)) {
                int suffix = 1;
                for (var key : keys) {
                    var request = clients.put(key, HexFormat.of().formatHex(key.toByteArray()), suffix++);
                    clients.anywhere(stub -> stub.put(request));
                }
                int[] owners = {0, 1, 1, 2, 2, 3};
                for (int i = 0; i < keys.size(); i++) {
                    var key = keys.get(i);
                    int owner = owners[i];
                    assertEquals(cluster.groupId(owner).getUuid(), clients.map.owner(key).groupId());
                    int leader = cluster.awaitLeader(owner, -1);
                    var found = (PointResult.Found) cluster.node(leader, owner).submit(new PointCommand.Get(key))
                            .get(20, TimeUnit.SECONDS);
                    assertEquals(HexFormat.of().formatHex(key.toByteArray()), found.value().toStringUtf8());
                    // Without a route, the map of the server decides.
                    assertEquals(found.value(), clients.anywhere(stub -> stub.get(GetRequest.newBuilder().setKey(key)
                            .build())).getValue());
                }
                // Range by range, the scans give every key once and in order.
                var seen = new ArrayList<ByteString>();
                for (var range : clients.map.ranges()) {
                    seen.addAll(scan(clients, range, 1));
                }
                assertEquals(keys, seen);
                // Snapshots over several groups are off by default.
                var off = assertThrows(StatusRuntimeException.class, () -> clients.at(0).openScan(OpenScanRequest
                        .newBuilder().setStart(ScanStart.newBuilder().setLimit(1)).build()));
                assertEquals(Status.Code.UNIMPLEMENTED, off.getStatus().getCode());
                clients.anywhere(stub -> stub.delete(DeleteRequest.newBuilder().setKey(keys.get(3))
                        .setClusterIncarnation(cluster.incarnation).setRoute(clients.route(keys.get(3)))
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 100)).build()));
                assertTrue(clients.anywhere(stub -> stub.get(GetRequest.newBuilder().setKey(keys.get(3)).build()))
                        .hasMissing());
            }
        }
    }

    /** Reads a range through the endpoints, page by page, starting on whichever node leads its group. */
    private static List<ByteString> scan(Endpoints clients, KeyspaceMap.Range range, int limit) throws Exception {
        var start = ScanStart.newBuilder().setLimit(limit);
        if (!range.lower().isEmpty()) {
            start.setLower(range.lower());
        }
        if (range.upper() != null) {
            start.setUpper(range.upper());
        }
        var keys = new ArrayList<ByteString>();
        return clients.anywhere(stub -> {
            keys.clear();
            var page = stub.scan(ScanRequest.newBuilder().setStart(start).build());
            page.getRowsList().forEach(row -> keys.add(row.getKey()));
            while (page.hasContinuation()) {
                page = stub.scan(ScanRequest.newBuilder().setContinuation(page.getContinuation()).build());
                page.getRowsList().forEach(row -> keys.add(row.getKey()));
            }
            return List.copyOf(keys);
        });
    }

    @Test
    void aRequestWithAnotherMapOrGroupIsRefusedBeforeAnyEffect() throws Exception {
        var a = ByteString.copyFromUtf8("a");
        var z = ByteString.copyFromUtf8("z");
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            try (var clients = new Endpoints(cluster)) {
                clients.anywhere(stub -> stub.put(clients.put(a, "1", 1)));
                clients.anywhere(stub -> stub.put(clients.put(z, "1", 2)));
                cluster.awaitQuiet();
                long[] before = clients.flushed();
                var other = cluster.map("n");
                assertNotEquals(clients.map.digest(), other.digest());
                var right = clients.route(a);
                for (int host = 0; host < HostCluster.HOSTS; host++) {
                    var stub = clients.at(host);
                    for (var wrong : List.of(right.toBuilder().setMapDigest(other.digest()).build(),
                            right.toBuilder().setMapEpoch(2).build(), Route.getDefaultInstance())) {
                        refused(HostRpcService.KEYSPACE_MAP_MISMATCH, () -> stub.put(clients.put(a, "2", 3).toBuilder()
                                .setRoute(wrong).build()));
                        refused(HostRpcService.KEYSPACE_MAP_MISMATCH, () -> stub.get(GetRequest.newBuilder().setKey(a)
                                .setRoute(wrong).build()));
                        refused(HostRpcService.KEYSPACE_MAP_MISMATCH, () -> stub.delete(DeleteRequest.newBuilder()
                                .setKey(a).setClusterIncarnation(cluster.incarnation).setRoute(wrong)
                                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 4)).build()));
                        refused(HostRpcService.KEYSPACE_MAP_MISMATCH, () -> stub.scan(ScanRequest.newBuilder()
                                .setStart(ScanStart.newBuilder().setLimit(1)).setRoute(wrong).build()));
                    }
                    refused(HostRpcService.WRONG_GROUP, () -> stub.put(clients.put(a, "2", 5).toBuilder()
                            .setRoute(clients.route(z)).build()));
                    for (var crossing : List.of(ScanStart.newBuilder().setLimit(1), ScanStart.newBuilder().setLimit(1)
                            .setLower(a).setUpper(z), ScanStart.newBuilder().setLimit(1).setLower(a))) {
                        refused(HostRpcService.SCAN_CROSSES_GROUPS, () -> stub.scan(ScanRequest.newBuilder()
                                .setStart(crossing).build()));
                    }
                    // The rules of the point API come first: this is another cluster, whatever the route says.
                    var foreign = assertThrows(StatusRuntimeException.class, () -> stub.put(clients.put(a, "2", 6)
                            .toBuilder().setClusterIncarnation(PointFaultCluster.newIncarnation())
                            .setRoute(Route.getDefaultInstance()).build()));
                    assertEquals("MUTATION_INCARNATION_MISMATCH",
                            foreign.getTrailers().get(PointRpcService.REJECTION_REASON));
                    var empty = assertThrows(StatusRuntimeException.class, () -> stub.get(GetRequest.newBuilder()
                            .build()));
                    assertEquals(Status.Code.INVALID_ARGUMENT, empty.getStatus().getCode());
                }
                org.junit.jupiter.api.Assertions.assertArrayEquals(before, clients.flushed(), "nothing was proposed");
                assertEquals("1", clients.anywhere(stub -> stub.get(GetRequest.newBuilder().setKey(a).build())).getValue()
                        .toStringUtf8());
            }
        }
    }

    @Test
    void anEndpointWithoutAMapRefusesARoute() throws Exception {
        var a = ByteString.copyFromUtf8("a");
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            var server = PointRpcService.startLoopback(cluster.node(cluster.awaitLeader(0, -1), 0), CLOCK);
            var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var stub = PointServiceGrpc.newBlockingStub(channel);
                var route = Route.newBuilder().setMapEpoch(1).build();
                for (var call : List.<org.junit.jupiter.api.function.Executable>of(
                        () -> stub.get(GetRequest.newBuilder().setKey(a).setRoute(route).build()),
                        () -> stub.delete(DeleteRequest.newBuilder().setKey(a).setRoute(route)
                                .setClusterIncarnation(cluster.incarnation)
                                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1)).build()),
                        () -> stub.scan(ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(1))
                                .setRoute(route).build()))) {
                    var refusal = assertThrows(StatusRuntimeException.class, call);
                    assertEquals(Status.Code.FAILED_PRECONDITION, refusal.getStatus().getCode(), refusal.toString());
                    assertEquals(HostRpcService.KEYSPACE_MAP_MISMATCH,
                            refusal.getTrailers().get(PointRpcService.REJECTION_REASON));
                    assertFalse(refusal.getTrailers().containsKey(HostRpcService.MAP_EPOCH), "it has no epoch to name");
                }
                assertTrue(stub.get(GetRequest.newBuilder().setKey(a).build()).hasMissing());
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
            }
        }
    }

    @Test
    void anEndpointWithoutScansSaysSo() throws Exception {
        try (var cluster = new HostCluster(directory, 2,
                properties -> properties.setBoolean(RatisPointNode.SCAN_RPC_KEY, false), "m")) {
            cluster.startAll();
            try (var clients = new Endpoints(cluster)) {
                var stub = clients.at(0);
                for (org.junit.jupiter.api.function.Executable call : List.<org.junit.jupiter.api.function.Executable>of(
                        () -> stub.scan(ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(1)).build()),
                        () -> stub.closeScan(CloseScanRequest.getDefaultInstance()))) {
                    assertEquals(Status.Code.UNIMPLEMENTED,
                            assertThrows(StatusRuntimeException.class, call).getStatus().getCode());
                }
            }
        }
    }

    @Test
    void aClientFollowsTheLeaderWithTheSameMutation() throws Exception {
        var a = ByteString.copyFromUtf8("a");
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            try (var clients = new Endpoints(cluster)) {
                int old = cluster.awaitLeader(0, -1);
                var first = clients.put(a, "1", 1);
                clients.anywhere(stub -> stub.put(first));
                int follower = (old + 1) % HostCluster.HOSTS;
                cluster.await(() -> {
                    var elsewhere = assertThrows(StatusRuntimeException.class, () -> clients.at(follower).put(first));
                    assertEquals(Status.Code.UNAVAILABLE, elsewhere.getStatus().getCode());
                    return cluster.id(old).toString().equals(elsewhere.getTrailers().get(PointRpcService.LEADER_HINT));
                }, "the follower names the leader");

                cluster.isolate(old, 0);
                int next = cluster.awaitLeader(0, old);
                clients.at(next).put(clients.put(a, "2", 2));
                clients.at(next).put(first);
                assertEquals("2", clients.at(next).get(GetRequest.newBuilder().setKey(a).build()).getValue()
                        .toStringUtf8(), "the retry is the same mutation and does not apply again");
                // The other group goes on through the same endpoint of the node that is cut off for this one.
                clients.anywhere(stub -> stub.put(clients.put(ByteString.copyFromUtf8("z"), "1", 3)));
                cluster.heal(old, 0);
            }
        }
    }

    @Test
    void aTokenFindsItsGroupUntilTheVoterStartsAgain() throws Exception {
        var a = ByteString.copyFromUtf8("a");
        var b = ByteString.copyFromUtf8("b");
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            try (var clients = new Endpoints(cluster)) {
                clients.anywhere(stub -> stub.put(clients.put(a, "1", 1)));
                clients.anywhere(stub -> stub.put(clients.put(b, "1", 2)));
                int leader = cluster.awaitLeader(0, -1);
                var start = ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(1)
                        .setUpper(ByteString.copyFromUtf8("m"))).setRoute(clients.route(a)).build();
                var stub = clients.at(leader);
                var token = stub.scan(start).getContinuation();
                refused(HostRpcService.WRONG_GROUP, () -> stub.scan(ScanRequest.newBuilder().setContinuation(token)
                        .setRoute(clients.route(ByteString.copyFromUtf8("z"))).build()));
                assertEquals(b, stub.scan(ScanRequest.newBuilder().setContinuation(token).setRoute(clients.route(a))
                        .build()).getRows(0).getKey());
                var forged = token.toByteArray();
                forged[forged.length - 1] ^= 1;
                var altered = assertThrows(StatusRuntimeException.class, () -> stub.scan(ScanRequest.newBuilder()
                        .setContinuation(ByteString.copyFrom(forged)).build()));
                assertEquals(Status.Code.INVALID_ARGUMENT, altered.getStatus().getCode());
                var malformed = assertThrows(StatusRuntimeException.class, () -> stub.scan(ScanRequest.newBuilder()
                        .setContinuation(token.substring(0, 5)).build()));
                assertEquals(Status.Code.INVALID_ARGUMENT, malformed.getStatus().getCode());
                stub.closeScan(CloseScanRequest.newBuilder().setContinuation(token).build());
                stub.closeScan(CloseScanRequest.newBuilder().setContinuation(token).build());
                restart(() -> stub.scan(ScanRequest.newBuilder().setContinuation(token).build()));
                var live = stub.scan(start).getContinuation();
                restart(() -> clients.at((leader + 1) % HostCluster.HOSTS).scan(ScanRequest.newBuilder()
                        .setContinuation(live).build()));
            }
        }
    }

    @Test
    void aNodeWithoutAVoterOfTheGroupNamesWhereToAsk() throws Exception {
        var nodes = List.of("n1", "n2", "n3", "n4");
        var here = new UUID(0, 1);
        var elsewhere = new UUID(0, 2);
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, List.of(
                new KeyspaceMap.Range(ByteString.EMPTY, ByteString.copyFromUtf8("m"), here, nodes.subList(0, 3), "n1"),
                new KeyspaceMap.Range(ByteString.copyFromUtf8("m"), null, elsewhere, nodes.subList(1, 4), "n4")));
        int port = Integer.parseInt(PointFaultCluster.newPeers().getFirst().getAddress().split(":")[1]);
        Files.createDirectories(directory.resolve("n1"));
        assertThrows(IllegalArgumentException.class, () -> RatisPointHost.open(directory.resolve("n1"),
                RaftPeerId.valueOf("n5"), port, map, properties -> {}, null), "a node that the map does not name");
        try (var host = RatisPointHost.open(directory.resolve("n1"), RaftPeerId.valueOf("n1"), port, map,
                properties -> {}, null)) {
            assertEquals(1, host.limits().voters());
            var server = host.serveLoopback(CLOCK);
            var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var stub = PointServiceGrpc.newBlockingStub(channel).withDeadlineAfter(20, TimeUnit.SECONDS);
                var z = assertThrows(StatusRuntimeException.class, () -> stub.get(GetRequest.newBuilder()
                        .setKey(ByteString.copyFromUtf8("z")).build()));
                assertEquals(Status.Code.UNAVAILABLE, z.getStatus().getCode());
                assertEquals(HostRpcService.GROUP_NOT_ON_NODE, z.getTrailers().get(PointRpcService.REJECTION_REASON));
                assertEquals("1", z.getTrailers().get(HostRpcService.MAP_EPOCH));
                assertEquals("n4", z.getTrailers().get(PointRpcService.LEADER_HINT));
                // A voter that has not started, or restarts, is a node that cannot serve now.
                var a = assertThrows(StatusRuntimeException.class, () -> stub.get(GetRequest.newBuilder()
                        .setKey(ByteString.copyFromUtf8("a")).build()));
                assertEquals(Status.Code.UNAVAILABLE, a.getStatus().getCode());
                assertFalse(a.getTrailers() != null && a.getTrailers().containsKey(PointRpcService.REJECTION_REASON));
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void refused(String reason, org.junit.jupiter.api.function.Executable call) {
        var refusal = assertThrows(StatusRuntimeException.class, call);
        assertEquals(Status.Code.FAILED_PRECONDITION, refusal.getStatus().getCode(), refusal.toString());
        assertEquals(reason, refusal.getTrailers().get(PointRpcService.REJECTION_REASON));
        assertEquals("1", refusal.getTrailers().get(HostRpcService.MAP_EPOCH));
    }

    private static void restart(org.junit.jupiter.api.function.Executable call) {
        var refusal = assertThrows(StatusRuntimeException.class, call);
        assertEquals(PointRpcService.SCAN_RESTART_REQUIRED, refusal.getTrailers().get(PointRpcService.REJECTION_REASON));
    }

    private static ByteString hex(String digits) {
        return ByteString.copyFrom(HexFormat.of().parseHex(digits));
    }
}
