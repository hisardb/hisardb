package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Which nodes are ready while a voter is missing, replaced or away (ADR 0015 decision 8, M3-08d). */
@Timeout(300)
class NodeStatusIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;

    @TempDir
    Path directory;

    private final NodeStatus[] statuses = new NodeStatus[SPARE + 1];

    /** As the program does: it knows all addresses and starts to look before its voters start. */
    private void watch(HostCluster cluster, int host) {
        var addresses = new HashMap<String, String>();
        for (int other = 0; other <= SPARE; other++) {
            addresses.put(cluster.id(other).toString(), cluster.peer(other).getAddress());
        }
        cluster.hosts[host].introduce(addresses);
        statuses[host] = new NodeStatus(cluster.hosts[host], cluster.mapOf(host), () -> null, () -> null);
        cluster.hosts[host].tells(statuses[host]);
        statuses[host].start();
    }

    private void stop(HostCluster cluster, int host) throws Exception {
        statuses[host].leave();
        assertFalse(statuses[host].missing().isEmpty(), "a node that stops says so first");
        statuses[host].close();
        cluster.hosts[host].close();
    }

    private void awaitReady(HostCluster cluster, int... hosts) throws Exception {
        for (int host : hosts) {
            cluster.await(() -> statuses[host].missing().isEmpty(), "node " + host + " is ready");
        }
    }

    private List<String> told = new ArrayList<>();

    private boolean mayStop(int asked) throws InterruptedException {
        told = new ArrayList<>();
        return statuses[asked].tell(told::add);
    }

    @Test
    void aRollingRestartGoesOnAfterADiskWasLostAndItsVoterReplaced() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            cluster.openSpare();
            for (int host = 0; host <= SPARE; host++) {
                watch(cluster, host);
            }
            awaitReady(cluster, 0, 1, 2, SPARE);
            cluster.await(() -> mayStop(0), "all is well");

            // The disk of a node is lost.
            int gone = 1;
            stop(cluster, gone);
            assertFalse(mayStop(0), () -> "a node is away: " + told);
            CheckpointStage.deleteTree(cluster.hostRoot(gone));
            Files.createDirectories(cluster.hostRoot(gone));
            cluster.openHost(gone);
            watch(cluster, gone);
            cluster.await(() -> statuses[gone].missing().stream().filter(why -> why.contains("has no voter of it"))
                    .count() == 2, "the node says what it lacks");
            assertFalse(mayStop(0), () -> "a disk is lost: " + told);

            // Another node takes the voter of each range. The node with the empty disk is not needed then.
            for (int g = 0; g < 2; g++) {
                cluster.hosts[SPARE].replace(cluster.voter(SPARE, g), cluster.groupId(g).getUuid(),
                        cluster.id(gone).toString(), Duration.ofSeconds(60));
            }
            awaitReady(cluster, 0, 2, SPARE, gone);
            cluster.await(() -> mayStop(0), "the range is whole again");

            // Each node goes and comes back once the ones before are ready. All of them get ready again.
            for (int host : new int[] {0, 2, SPARE}) {
                stop(cluster, host);
                assertFalse(mayStop(gone), () -> "one node is away: " + told);
                cluster.recover(host);
                watch(cluster, host);
                awaitReady(cluster, 0, 2, SPARE, gone);
                int asked = gone;
                cluster.await(() -> mayStop(asked), "node " + host + " is back");
            }
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        } finally {
            closeAll();
        }
    }

    @Test
    void aNodeWhoseVotersWereReplacedGetsReadyAgain() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            cluster.fill(A, 1, 5, 100, new TreeMap<>());
            cluster.openSpare();
            for (int host = 0; host <= SPARE; host++) {
                watch(cluster, host);
            }
            int replaced = 2;
            cluster.hosts[SPARE].replace(cluster.voter(SPARE, A), cluster.groupId(A).getUuid(),
                    cluster.id(replaced).toString(), Duration.ofSeconds(60));
            cluster.await(() -> cluster.status(replaced, A).state() == RatisPointHost.State.ENDED, "the voter has ended");
            awaitReady(cluster, 0, 1, SPARE, replaced);
            stop(cluster, replaced);
            cluster.recover(replaced);
            watch(cluster, replaced);
            awaitReady(cluster, replaced);
            cluster.await(() -> mayStop(replaced), "the voter that ended is in nobody's way");
            assertTrue(told.stream().anyMatch(line -> line.contains("group 2 on")), () -> told.toString());
        } finally {
            closeAll();
        }
    }

    private void closeAll() {
        for (var status : statuses) {
            if (status != null) {
                status.close();
            }
        }
    }

    /** Under writes the followers are always a few entries behind the leader, so the command has to wait for them. */
    @Test
    void aNodeWithoutARangeThatIsAwayIsInNobodysWayUnderWrites() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            cluster.openSpare();
            for (int host = 0; host <= SPARE; host++) {
                watch(cluster, host);
            }
            awaitReady(cluster, 0, 1, 2, SPARE);
            stop(cluster, SPARE);
            var over = new java.util.concurrent.atomic.AtomicBoolean();
            var writers = new ArrayList<java.util.concurrent.CompletableFuture<Void>>();
            for (int w = 0; w < 4; w++) {
                int from = 1 + w * 100_000;
                writers.add(java.util.concurrent.CompletableFuture.runAsync(() -> {
                    for (int i = from; !over.get(); i++) {
                        try {
                            cluster.fill(A, i, 1, 100, new TreeMap<>());
                        } catch (Exception failed) {
                            throw new AssertionError(failed);
                        }
                    }
                }));
            }
            int yes = 0;
            try {
                for (int question = 0; question < 20; question++) {
                    yes += mayStop(0) ? 1 : 0;
                }
            } finally {
                over.set(true);
            }
            for (var writer : writers) {
                writer.get(60, java.util.concurrent.TimeUnit.SECONDS);
            }
            // A leadership may move once.
            assertTrue(yes >= 15, yes + " of 20, last: " + told);
        } finally {
            closeAll();
        }
    }

    /** Its node was ready, and it stays so. But without another one the range would have no majority. */
    @Test
    void noNodeMayStopWhileAFollowerGetsNothing() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            cluster.fill(A, 1, 20, 500, written);
            for (int host = 0; host < SPARE; host++) {
                watch(cluster, host);
            }
            awaitReady(cluster, 0, 1, 2);
            cluster.await(() -> mayStop(0), "all is well");
            int leader = cluster.awaitLeader(A, -1);
            int cut = (leader + 1) % 3;
            cluster.isolate(cut, A);
            cluster.fill(A, 21, 100, 500, written);
            for (int asked = 0; asked < 3; asked++) {
                assertFalse(mayStop(asked), () -> "a follower is cut off: " + told);
                assertTrue(told.stream().anyMatch(line -> line.contains(cluster.id(cut) + ": ")
                        && line.contains("does not get to")), () -> told.toString());
            }
        } finally {
            closeAll();
        }
    }
}
