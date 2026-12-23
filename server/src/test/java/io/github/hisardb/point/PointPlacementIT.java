package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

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
            long flushed = node.logProgress().flushed();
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

    /** A deployment that gave one node another map: its voters stop before the first effect, and the others serve. */
    @Test
    void aVoterWithAnotherMapAppliesNothing() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.maps[2] = cluster.map("n");
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.start(host);
            }
            for (int group : new int[] {A, B}) {
                cluster.awaitLeader(group, 2);
                cluster.put(group, group == A ? "a" : "x", "1", 1 + group);
                cluster.await(() -> !cluster.node(2, group).health().serving() && cluster.node(2, group).isFenced(),
                        "the voter of group " + group + " is fenced");
                var failure = String.valueOf(cluster.node(2, group).health().reason());
                assertTrue(failure.contains("Committed point application failed"), failure);
                cluster.put(group, group == A ? "b" : "y", "2", 10 + group);
            }
            assertThrows(ExecutionException.class,
                    () -> cluster.node(2, A).submit(new PointCommand.Get(key("a"))).get(20, TimeUnit.SECONDS));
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
