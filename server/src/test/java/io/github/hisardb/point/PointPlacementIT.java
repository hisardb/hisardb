package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Two groups that divide the keys: A holds what lies below "m", B the rest (ADR 0012, M2-01c). */
@Timeout(240)
class PointPlacementIT {
    private static final int A = 0;
    private static final int B = 1;
    private static final SizeInBytes ENTRY_LIMIT = SizeInBytes.valueOf("4MB");

    @TempDir
    Path directory;

    @Test
    void aGroupProposesNothingForAKeyOfAnotherGroup() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            cluster.put(A, "a", "in A", 1);
            cluster.put(A, "lzz", "in A", 2);
            cluster.put(B, "m", "in B", 3);
            cluster.put(B, "z", "in B", 4);
            int leader = cluster.awaitLeader(A, -1);
            var node = cluster.node(leader, A);
            long flushed = cluster.settled(node);
            for (var command : List.of(put(cluster, "m", 5), put(cluster, "z", 6),
                    new PointCommand.Delete(key("m"), cluster.incarnation,
                            PointFaultCluster.uuidV7(PointFaultCluster.NOW, 7), PointFaultCluster.NOW),
                    new PointCommand.Get(key("m")))) {
                refused(node.submit(command));
            }
            for (var query : List.of(new ScanQuery(null, null, 10), new ScanQuery(key("a"), key("m\0"), 10),
                    new ScanQuery(key("m"), null, 10))) {
                refused(node.openScan(query));
            }
            assertEquals(flushed, node.logProgress().flushed(), "nothing was proposed");
            var view = node.openScan(new ScanQuery(null, key("m"), 10)).get(20, TimeUnit.SECONDS);
            assertEquals(new ScanQuery(null, key("m"), 10), view.query());

            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.hosts[host].close();
                cluster.recover(host);
            }
            cluster.requireAll(A, new TreeMap<>(java.util.Map.of("a", "in A", "lzz", "in A")));
            cluster.requireAll(B, new TreeMap<>(java.util.Map.of("m", "in B", "z", "in B")));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The epoch is the same and the groups are the same: only the digest says that the maps differ. */
    @Test
    void aVoterDoesNotStartAgainWithAnotherMap() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            cluster.put(A, "a", "1", 1);
            cluster.hosts[2].close();
            var own = cluster.maps[2];
            for (var other : new KeyspaceMap[] {cluster.map("n"),
                    new KeyspaceMap(own.incarnation(), 2, own.ranges())}) {
                cluster.maps[2] = other;
                assertThrows(StorageErrors.CheckFailed.class, () -> cluster.recover(2));
                cluster.hosts[2].close();
            }
            // Its log and its images are bound as well, should the genesis ever be replaced.
            Path raft = cluster.voterRoot(2, A).resolve("raft");
            var group = cluster.groups.get(A);
            var uuid = cluster.groupId(A).getUuid();
            RatisLogRecovery.verify(raft, group, cluster.incarnation, Ownership.of(own, uuid),
                    ENTRY_LIMIT, List.of(), null, List.of(), null);
            for (var ownership : new Ownership[] {null, Ownership.of(cluster.maps[2], uuid)}) {
                var refusal = assertThrows(java.io.IOException.class, () -> RatisLogRecovery.verify(raft, group,
                        cluster.incarnation, ownership, ENTRY_LIMIT, List.of(), null,
                        List.of(), null));
                assertTrue(refusal.getMessage().contains("is not a command of this group"), refusal.getMessage());
            }
            cluster.maps[2] = own;
            cluster.recover(2);
            cluster.put(A, "b", "2", 2);
            long target = cluster.node(cluster.awaitLeader(A, -1), A).logProgress().committed();
            cluster.await(() -> cluster.node(2, A).logProgress().applied() >= target, "the voter catches up");
        }
    }

    /** A deployment that gave one node another map: the group does not begin, and the refusal names the node. */
    @Test
    void aGroupDoesNotBeginWhileAVoterHasAnotherMap() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.maps[2] = cluster.map("n");
            startHosts(cluster);
            lead(cluster, 0, A);
            for (int leader : new int[] {0, 2}) {
                lead(cluster, leader, A);
                var others = leader == 2 ? "[point-0, point-1]" : "[point-2]";
                cluster.await(() -> {
                    var refused = refusal(cluster.node(leader, A).submit(bootstrap(cluster, leader, A)));
                    return refused.contains("no confirmation from " + others);
                }, "host " + leader + " finds the voters with another map");
            }
            // Without a bootstrap nothing else is accepted, also by the voter with the other map while it leads.
            refusal(cluster.node(2, A).submit(put(cluster, "m", 1)));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * A leader with another map, or without one, past the check of the bootstrap. No other voter takes its entries, so
     * nothing that it proposes commits, and nobody stops. The voters with the right map begin the group without it.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void noVoterTakesTheEntriesOfAnotherMap(boolean withoutMap) throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.maps[2] = withoutMap ? null : cluster.map("n");
            startHosts(cluster);
            lead(cluster, 2, A);
            // Without a map the voter does not even ask.
            var wrong = withoutMap ? cluster.node(2, A).submit(bootstrap(cluster, 2, A))
                    : cluster.node(2, A).propose(bootstrap(cluster, 2, A));
            refusal(wrong);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                assertFalse(cluster.node(host, A).machine().bootstrapApplied(), "host " + host);
            }

            cluster.isolate(2, A);
            cluster.await(() -> {
                for (int host = 0; host < 2; host++) {
                    if (cluster.node(host, A).isLeader()) {
                        var begun = cluster.node(host, A).propose(bootstrap(cluster, host, A));
                        return begun.handle((result, failure) -> failure == null).get(20, TimeUnit.SECONDS);
                    }
                }
                return false;
            }, "a voter with the right map begins the group");
            cluster.put(A, "a", "1", 2);
            cluster.heal(2, A);
            Thread.sleep(2_000);
            cluster.put(A, "b", "2", 3);
            cluster.requireAll(A, new TreeMap<>(java.util.Map.of("a", "1", "b", "2")));
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                assertFalse(cluster.node(host, A).isFenced(), "host " + host);
            }
            assertFalse(cluster.node(2, A).machine().bootstrapApplied(), "it took none of theirs either");
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * The first leader of a group has a wrong address for a voter. Its first entry is the configuration, before anything
     * is proposed. Stored by a majority, it would stop the others for good.
     */
    @Test
    void noVoterTakesAConfigurationWithAnotherAddress() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.mistaken.put(2, group -> RaftGroup.valueOf(group.getGroupId(), group.getPeers().stream()
                    .map(peer -> !peer.getId().equals(cluster.id(1)) ? peer
                            : RaftPeer.newBuilder(peer).setAddress("127.0.0.1:1").build()).toList()));
            for (int host = 0; host < 2; host++) {
                cluster.muted.add(A + cluster.id(host).toString());
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.start(host);
            }
            cluster.await(() -> cluster.node(2, A).isLeader(), "the node with the wrong address leads");
            Thread.sleep(2_000);
            for (int host = 0; host < 2; host++) {
                assertEquals(-1, cluster.node(host, A).logProgress().flushed(), "host " + host + " stored nothing");
                assertFalse(cluster.node(host, A).isFenced(), "host " + host);
            }

            cluster.isolate(2, A);
            cluster.muted.clear();
            cluster.await(() -> cluster.node(0, A).isLeader() || cluster.node(1, A).isLeader(), "a right one leads");
            int leader = cluster.node(0, A).isLeader() ? 0 : 1;
            cluster.await(() -> cluster.node(1 - leader, A).logProgress().committed() >= 0, "its entry commits");
            // Both also start again from what they stored.
            for (int host = 0; host < 2; host++) {
                assertFalse(cluster.node(host, A).isFenced(), "host " + host);
                cluster.hosts[host].close();
                cluster.recover(host);
            }
        }
    }

    private static void startHosts(HostCluster cluster) throws Exception {
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.start(host);
        }
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.awaitConfigured(host, A);
        }
    }

    /** {@link HostCluster#lead} for a group that has not begun. */
    private static void lead(HostCluster cluster, int wanted, int group) throws Exception {
        cluster.await(() -> {
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                if (host != wanted && cluster.node(host, group).isLeader()) {
                    cluster.isolate(host, group);
                    // Longer than the longest election timeout, after which it steps down.
                    Thread.sleep(2_000);
                    cluster.heal(host, group);
                }
            }
            return cluster.node(wanted, group).isLeader();
        }, "host " + wanted + " leads");
    }

    private static PointCommand.Bootstrap bootstrap(HostCluster cluster, int host, int group) {
        return new PointCommand.Bootstrap(cluster.incarnation, PointFaultCluster.NOW,
                cluster.node(host, group).clusterProfile());
    }

    /** Why the operation failed. */
    private static String refusal(java.util.concurrent.CompletableFuture<PointResult> operation) {
        return String.valueOf(assertThrows(ExecutionException.class, () -> operation.get(20, TimeUnit.SECONDS))
                .getCause().getMessage());
    }

    /** The host takes only the voters that the map gives it, with exactly the peers of the map. */
    @Test
    void aHostTakesOnlyTheVotersOfItsMap() throws Exception {
        var peers = PointFaultCluster.newPeers();
        var names = peers.stream().map(peer -> peer.getId().toString()).toList();
        var incarnation = PointFaultCluster.newIncarnation();
        var here = new UUID(1, 1);
        var elsewhere = new UUID(1, 2);
        var map = new KeyspaceMap(incarnation, 1, List.of(
                new KeyspaceMap.Range(ByteString.EMPTY, key("m"), here, names, names.getFirst()),
                new KeyspaceMap.Range(key("m"), null, elsewhere, List.of(names.get(1), names.get(2), "point-9"),
                        "point-9")));
        int port = Integer.parseInt(peers.getFirst().getAddress().split(":")[1]);
        try (var host = RatisPointHost.open(directory, peers.getFirst().getId(), port, map, properties -> {},
                FailStop.FENCE)) {
            var foreign = List.of(peers.get(0), peers.get(1),
                    RaftPeer.newBuilder().setId("point-9").setAddress(peers.get(2).getAddress()).build());
            var other = new Ownership(2, Ownership.of(map, here).mapDigest(), here, ByteString.EMPTY, key("m"));
            for (var voter : List.of(voter(here, foreign, incarnation, Ownership.of(map, here)),
                    voter(elsewhere, peers, incarnation, Ownership.of(map, elsewhere)),
                    voter(here, peers, PointFaultCluster.newIncarnation(), Ownership.of(map, here)),
                    voter(here, peers, incarnation, other), voter(here, peers, incarnation, null))) {
                assertThrows(IllegalArgumentException.class, () -> host.start(voter), voter.toString());
                assertTrue(java.nio.file.Files.notExists(voter.directory()));
            }
            host.start(voter(here, peers, incarnation, Ownership.of(map, here)));
        }
        assertThrows(IllegalArgumentException.class, () -> RatisPointHost.open(directory, peers.getFirst().getId(),
                port, map, properties -> properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, false),
                FailStop.FENCE));
    }

    private RatisPointHost.Voter voter(UUID group, List<RaftPeer> peers, ByteString incarnation, Ownership ownership) {
        return new RatisPointHost.Voter(directory.resolve("voter-" + group),
                RaftGroup.valueOf(RaftGroupId.valueOf(group), peers), incarnation, ownership);
    }

    /** A damaged base is replaced by one of a peer with the same map, and an image of another map is refused. */
    @Test
    void aVoterRebuildsItsBaseWithItsMap() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 12, 3_500, written);
            int host = (cluster.awaitLeader(A, -1) + 1) % HostCluster.HOSTS;
            cluster.awaitQuiet();
            for (int h = 0; h < HostCluster.HOSTS; h++) {
                cluster.node(h, A).takeCheckpoint(30);
            }
            cluster.hosts[host].close();
            var root = cluster.voterRoot(host, A).resolve("checkpoints");
            var id = cluster.groupId(A).getUuid();
            for (var wrong : new Ownership[] {null, Ownership.of(cluster.map("n"), id)}) {
                assertThrows(java.io.IOException.class, () -> LocalCheckpoints.openPublisher(root,
                        cluster.groups.get(A), cluster.incarnation, wrong, cut -> {}).close());
            }
            LocalCheckpoints.openPublisher(root, cluster.groups.get(A), cluster.incarnation,
                    Ownership.of(cluster.maps[host], id), cut -> {}).close();
            int damaged = 0;
            try (var files = java.nio.file.Files.walk(root)) {
                for (var table : files.filter(file -> file.toString().endsWith(".sst")).toList()) {
                    byte[] content = java.nio.file.Files.readAllBytes(table);
                    content[content.length / 2] ^= 1;
                    // A new file: the live store may have a hard link to the old one.
                    java.nio.file.Files.delete(table);
                    java.nio.file.Files.write(table, content);
                    damaged++;
                }
            }
            assertTrue(damaged > 0);
            cluster.recover(host);
            cluster.fill(A, 200, 3, 10, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void aFollowerInstallsAnImageOfItsRange() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 5, 10, written);
            int host = (cluster.awaitLeader(A, -1) + 1) % HostCluster.HOSTS;
            cluster.isolate(host, A);
            int leader = cluster.awaitLeader(A, host);
            long own = cluster.node(host, A).logProgress().flushed();
            cluster.fill(A, 100, 12, 3_500, written);
            cluster.node(leader, A).takeCheckpoint(30).orElseThrow();
            cluster.await(() -> cluster.node(leader, A).logStartIndex() > own + 1, "the leader purges what it needs");
            cluster.heal(host, A);
            long target = cluster.node(leader, A).logProgress().committed();
            cluster.await(() -> cluster.node(host, A) != null && cluster.node(host, A).logProgress().applied() >= target,
                    "the follower installs");
            assertTrue(cluster.node(host, A).reloadsStarted() > 0);

            // And starts again from it.
            cluster.hosts[host].close();
            cluster.recover(host);
            assertTrue(cluster.node(host, A).restoredFrom().orElseThrow().getIndex() > own);
            cluster.fill(A, 200, 3, 10, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static void refused(java.util.concurrent.CompletableFuture<?> request) {
        var failure = assertThrows(ExecutionException.class, () -> request.get(20, TimeUnit.SECONDS));
        assertInstanceOf(Ownership.NotOwned.class, failure.getCause());
    }

    private static PointCommand put(HostCluster cluster, String key, int suffix) {
        return new PointCommand.Put(key(key), key("value"), cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW);
    }

    private static ByteString key(String text) {
        return ByteString.copyFromUtf8(text);
    }
}
