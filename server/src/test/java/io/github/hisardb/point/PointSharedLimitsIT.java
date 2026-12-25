package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** M2-01d: the voters of a running host really share the limits of {@link ProcessLimits}. */
class PointSharedLimitsIT {
    private static final int GROUPS = 4;
    private static final long MEMTABLE = 2 * ProcessLimits.MIN_MEMTABLE_BYTES;

    @TempDir
    Path directory;

    /**
     * Two voters of a host publish and do not get on. A third one waits, serves meanwhile and may restart, and so may
     * one of the two. Then everybody gets a turn.
     */
    @Test
    void aHostPublishesTwoCheckpointsAtATimeAndARestartGivesTheTurnBack() throws Exception {
        try (var cluster = new HostCluster(directory, GROUPS,
                properties -> properties.setLong(ProcessLimits.MEMTABLES_KEY, GROUPS * MEMTABLE))) {
            cluster.startAll();
            var written = new ArrayList<TreeMap<String, String>>();
            for (int group = 0; group < GROUPS; group++) {
                written.add(new TreeMap<>());
                cluster.fill(group, 0, 7, 100, written.get(group));
            }
            cluster.awaitQuiet();
            var turns = cluster.hosts[0].limits().checkpoints();
            long reserve = cluster.node(0, 0).storage().reserveBytes();
            assertEquals(0, reserve % GROUPS);
            assertEquals(GROUPS * RatisPointNode.storageReserve(new org.apache.ratis.conf.RaftProperties()), reserve,
                    "the levels of each voter leave room for the restart of all");
            for (int group = 0; group < GROUPS; group++) {
                assertEquals(MEMTABLE, cluster.node(0, group).machine().memtableLimitBytes(), "group " + group);
            }

            var goOn = new CountDownLatch[] {new CountDownLatch(1), new CountDownLatch(1)};
            var hashing = new CountDownLatch(2);
            var publications = new ArrayList<FutureTask<java.util.Optional<TermIndex>>>();
            for (int group = 0; group < 2; group++) {
                var release = goOn[group];
                cluster.node(0, group).onLocalCheckpointCut(cut -> {
                    if (cut == LocalCheckpoints.Cut.HASHING) {
                        hashing.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            throw new StorageErrors.CheckFailed("interrupted");
                        }
                    }
                });
                publications.add(publish(cluster.node(0, group)));
            }
            assertTrue(hashing.await(30, TimeUnit.SECONDS));
            for (int group = 2; group < GROUPS; group++) {
                publications.add(publish(cluster.node(0, group)));
                int waiting = group - 1;
                cluster.await(() -> turns.waiting() == waiting, "group " + group + " waits for a turn");
            }
            TimeUnit.MILLISECONDS.sleep(500);
            for (var publication : publications) {
                assertFalse(publication.isDone());
            }
            for (int group = 0; group < GROUPS; group++) {
                cluster.put(group, "key-0", "while two publish", 100 + group);
                written.get(group).put("key-0", "while two publish");
            }

            // One that waits leaves the queue.
            restart(cluster, 3, () -> {});
            assertEquals(1, turns.waiting());
            // One that publishes gives its turn to the one that still waits.
            restart(cluster, 0, goOn[0]::countDown);
            assertTrue(publications.get(2).get(30, TimeUnit.SECONDS).isPresent());
            assertTrue(cluster.node(0, 2).machine().longestCheckpointWaitMillis() >= 500);
            goOn[1].countDown();
            assertTrue(publications.get(1).get(30, TimeUnit.SECONDS).isPresent());

            for (int group = 0; group < GROUPS; group++) {
                // A voter that restarted without a base has none to publish before it applied its log again.
                int replaying = group;
                long applied = cluster.node(1, group).machine().getLastAppliedTermIndex().getIndex();
                cluster.await(() -> cluster.node(0, replaying).machine().getLastAppliedTermIndex().getIndex() >= applied,
                        "the voter of group " + group + " applies its log");
                assertTrue(cluster.node(0, group).takeCheckpoint(30).isPresent());
                assertEquals(MEMTABLE, cluster.node(0, group).machine().memtableLimitBytes(), "after a restart too");
                cluster.requireAll(group, written.get(group));
            }
            cluster.await(cluster.hosts[0].limits()::idle, "nobody holds or waits for anything");
            assertEquals(java.util.List.of(), cluster.processStops);
        }
    }

    private static FutureTask<java.util.Optional<TermIndex>> publish(RatisPointNode node) {
        var task = new FutureTask<>(() -> node.takeCheckpoint(240));
        Thread.ofPlatform().daemon().start(task);
        return task;
    }

    private static void restart(HostCluster cluster, int group, Runnable meanwhile) throws Exception {
        var old = cluster.node(0, group);
        old.machine().failStopDivision("test", null);
        meanwhile.run();
        cluster.await(() -> cluster.status(0, group).retirements() == 1
                && cluster.status(0, group).state() == RatisPointHost.State.SERVING, "group " + group + " restarts");
        assertNotSame(old, cluster.node(0, group));
    }
}
