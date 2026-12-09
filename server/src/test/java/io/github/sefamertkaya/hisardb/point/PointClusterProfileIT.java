package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** M1-08: every voter runs the committed cluster profile, and peers stay on loopback without mutual TLS. */
class PointClusterProfileIT {
    @TempDir
    Path directory;

    /**
     * One voter of three runs without follower install. Whichever profile the first leader's bootstrap commits, every
     * voter whose switches differ stops with a reason that names both profiles, and the others keep serving.
     */
    @Test
    @Timeout(60)
    void aVoterWhoseSwitchesDifferFromTheCommittedProfileStops() throws Exception {
        var starts = new AtomicInteger();
        Consumer<RaftProperties> tuning = properties -> {
            if (starts.getAndIncrement() == 2) {
                properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, false);
            }
        };
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        try (var cluster = PointFaultCluster.start(directory, hooks, (from, to) -> true, tuning)) {
            assertEquals(new ClusterProfile(false, true), cluster.nodes().get(2).clusterProfile());
            int leader = cluster.awaitLeader();
            var committed = cluster.nodes().get(leader).clusterProfile();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            for (var node : cluster.nodes()) {
                var own = node.clusterProfile();
                if (own.equals(committed)) {
                    assertFalse(node.health().stopped(), node.health().toString());
                    continue;
                }
                while (!node.health().stopped() && System.nanoTime() < deadline) {
                    TimeUnit.MILLISECONDS.sleep(20);
                }
                assertEquals(new RatisPointNode.Health(false, true,
                        RatisPointStateMachine.profileMismatch(committed, own)), node.health());
            }
            System.out.println("Committed profile " + committed + " by voter " + leader);
        }
    }

    /**
     * A voter restarted with other switches than the committed profile does not serve: while its store replays the
     * log from the start, the replayed bootstrap fails stop; once a published base holds the profile, the start
     * refuses. With the committed switches it starts and serves.
     */
    @Test
    @Timeout(60)
    void aRestartWithOtherSwitchesRefusesAndTheCommittedOnesStart() throws Exception {
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        Path voter = directory.resolve("single");
        Consumer<RaftProperties> fence = properties -> properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation, index -> {}, (t, i, c) -> {},
                (from, to) -> true, fence)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            assertEquals(RatisPointNode.Health.SERVING, node.health());
        }
        var other = new ClusterProfile(true, false);
        Consumer<RaftProperties> otherSwitches =
                fence.andThen(properties -> properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, false));
        String mismatch = RatisPointStateMachine.profileMismatch(ClusterProfile.REFERENCE, other);
        try (var replaying = RatisPointNode.recover(voter, local.getId(), group, incarnation, (t, i, c) -> {},
                (from, to) -> true, otherSwitches)) {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!replaying.health().stopped() && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(20);
            }
            assertEquals(new RatisPointNode.Health(false, true, mismatch), replaying.health(),
                    "the replayed bootstrap stops it");
        }
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation, (t, i, c) -> {},
                (from, to) -> true, fence)) {
            awaitServing(node);
            node.takeCheckpoint(30).orElseThrow();
        }
        var refused = assertThrows(java.io.IOException.class, () -> RatisPointNode.recover(voter, local.getId(),
                group, incarnation, (t, i, c) -> {}, (from, to) -> true, otherSwitches));
        assertEquals(mismatch, refused.getMessage(), "the restored base holds the profile");
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation, (t, i, c) -> {},
                (from, to) -> true, fence)) {
            assertEquals(ClusterProfile.REFERENCE, node.clusterProfile());
            awaitServing(node);
        }
    }

    private static void awaitServing(RatisPointNode node) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!node.health().serving() && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(20);
        }
        assertEquals(RatisPointNode.Health.SERVING, node.health());
    }

    /** A peer address outside loopback refuses the start before anything is written: no mutual TLS yet. */
    @Test
    void aPeerOutsideLoopbackRefusesTheStart() throws Exception {
        var peers = new ArrayList<>(PointFaultCluster.newPeers());
        for (String address : List.of("10.1.2.3:" + port(peers.get(1)), "localhost:" + port(peers.get(1)))) {
            peers.set(1, RaftPeer.newBuilder().setId(peers.get(1).getId()).setAddress(address).build());
            var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
            Path voter = directory.resolve("voter-" + address.replace(':', '-'));
            var refused = assertThrows(IllegalArgumentException.class, () -> RatisPointNode.start(voter,
                    peers.get(0).getId(), group, PointFaultCluster.newIncarnation()));
            assertTrue(refused.getMessage().startsWith("Peer communication outside loopback requires mutual TLS"),
                    refused.getMessage());
            assertFalse(Files.exists(voter), "nothing is written");
        }
    }

    private static String port(RaftPeer peer) {
        return peer.getAddress().substring(peer.getAddress().indexOf(':') + 1);
    }
}
