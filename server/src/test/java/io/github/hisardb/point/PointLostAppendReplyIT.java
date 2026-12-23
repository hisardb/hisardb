package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * M1-48: a follower writes an entry, but its answer is lost with the connection. The leader does not send the entry
 * again. Without the patch it learns that the follower has it only from the answer to a later entry, and a new leader
 * whose first entry this is takes no later one: the group stands still until the third voter comes back.
 */
class PointLostAppendReplyIT {
    @TempDir
    Path directory;

    @Test
    void anEntryCommitsAlthoughTheOnlyAnswerWasLost() throws Exception {
        var held = new AtomicReference<CountDownLatch>();
        var writing = new CountDownLatch(1);
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.onLogFlush(0, index -> {
                var latch = held.get();
                if (latch != null && Thread.currentThread().getName().startsWith("point-1@")) {
                    writing.countDown();
                    await(latch);
                }
            });
            cluster.startAll();
            cluster.lead(0, 0);
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 7, 10, written);
            var leader = cluster.node(0, 0);
            // The put has to be the only entry that the follower misses.
            long before = cluster.settled(leader);
            cluster.await(() -> cluster.node(1, 0).logProgress().flushed() == before, "the follower has all of it");
            cluster.isolate(2, 0);

            var release = new CountDownLatch(1);
            held.set(release);
            var put = leader.submit(new PointCommand.Put(com.google.protobuf.ByteString.copyFromUtf8("key-0"),
                    com.google.protobuf.ByteString.copyFromUtf8("last"), cluster.incarnation,
                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, 900), PointFaultCluster.NOW));
            assertTrue(writing.await(20, TimeUnit.SECONDS), "the follower writes the entry");
            // The connection breaks, and with it goes the answer that was due on its streams.
            leader.raftServer().getServerRpc().handleException(cluster.id(1), new java.io.IOException("lost"), true);
            TimeUnit.MILLISECONDS.sleep(500);
            held.set(null);
            release.countDown();

            cluster.await(() -> cluster.node(1, 0).logProgress().flushed() > before, "the follower holds the entry");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (leader.logProgress().committed() <= before && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            assertTrue(leader.logProgress().committed() > before, "two of three hold it: " + leader.raftStateSummary());
            assertTrue(leader.isLeader());
            // To break the connection takes longer than the put waits for its own answer, so it counts as unknown.
            assertTrue(put.handle((result, failure) -> true).get(20, TimeUnit.SECONDS));
            cluster.put(0, "key-0", "after", 901);
            written.put("key-0", "after");
            cluster.requireAll(0, written);
        }
    }

    /** The case that stands still for good without the patch: the lost answer is for the first entry of a term. */
    @Test
    void aNewLeaderBecomesReadyAlthoughTheAnswerToItsFirstEntryWasLost() throws Exception {
        var held = new AtomicReference<CountDownLatch>();
        var writing = new CountDownLatch(1);
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.onLogFlush(0, index -> {
                var latch = held.get();
                int host = Thread.currentThread().getName().charAt("point-".length()) - '0';
                if (latch != null && !leads(cluster, host)) {
                    writing.countDown();
                    await(latch);
                }
            });
            cluster.startAll();
            cluster.lead(0, 0);
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 7, 10, written);
            long before = cluster.settled(cluster.node(0, 0));
            for (int host = 1; host < HostCluster.HOSTS; host++) {
                int follower = host;
                cluster.await(() -> cluster.node(follower, 0).logProgress().flushed() == before, "it has all of it");
            }

            var release = new CountDownLatch(1);
            held.set(release);
            cluster.isolate(0, 0);
            assertTrue(writing.await(30, TimeUnit.SECONDS), "a follower writes the first entry of the new term");
            int host = leads(cluster, 1) ? 1 : 2;
            var leader = cluster.node(host, 0);
            var follower = cluster.node(3 - host, 0);
            assertTrue(leader.isLeader());
            leader.raftServer().getServerRpc().handleException(cluster.id(3 - host), new java.io.IOException("lost"),
                    true);
            TimeUnit.MILLISECONDS.sleep(500);
            held.set(null);
            release.countDown();
            cluster.await(() -> follower.logProgress().flushed() > before, "the follower holds the entry");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (leader.logProgress().committed() <= before && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            assertTrue(leader.logProgress().committed() > before, "two of three hold it: " + leader.raftStateSummary());
            cluster.put(0, "key-0", "after", 901);
            written.put("key-0", "after");
            assertTrue(leader.isLeader(), "without another election");
        }
    }

    private static boolean leads(HostCluster cluster, int host) {
        try {
            return cluster.node(host, 0).isLeader();
        } catch (java.io.IOException restarting) {
            return false;
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
