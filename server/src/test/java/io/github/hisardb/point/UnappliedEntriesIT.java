package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** What a follower holds in memory of the entries that it has not applied (M1-66). */
class UnappliedEntriesIT {
    private static final int LIMIT = 200;

    @TempDir
    Path directory;

    private final CountDownLatch go = new CountDownLatch(1);
    private final AtomicReference<String> held = new AtomicReference<>("nobody");

    private static void limited(RaftProperties properties) {
        properties.setLong(ProcessLimits.UNAPPLIED_ENTRIES_KEY, LIMIT);
        RaftServerConfigKeys.Log.Appender.setBufferElementLimit(properties, 20);
    }

    /** Holds the apply of the voter that {@link #held} names. */
    private void holdable(HostCluster cluster) {
        cluster.onApply(0, (term, index, command) -> {
            if (Thread.currentThread().getName().startsWith(held.get())) {
                try {
                    go.await();
                } catch (InterruptedException e) {
                    throw new java.io.IOException(e);
                }
            }
        });
    }

    private static Map<?, ?> contexts(RatisPointNode node) throws Exception {
        var division = node.division();
        var method = division.getClass().getDeclaredMethod("getTransactionContextMapForTesting");
        method.setAccessible(true);
        return (Map<?, ?>) method.invoke(division);
    }

    private static long unapplied(RatisPointNode node) throws Exception {
        var progress = node.logProgress();
        return progress.flushed() - progress.applied();
    }

    @Test
    @Timeout(120)
    void aFollowerHoldsNoValuesThatItHasNotApplied() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {});
                // Closed first: a voter ends only once its apply does.
                AutoCloseable release = go::countDown) {
            holdable(cluster);
            cluster.startAll();
            int follower = (cluster.awaitLeader(0, -1) + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            cluster.awaitQuiet();
            held.set(cluster.id(follower).toString());
            cluster.fill(0, 5, 100, 1_000, written);
            cluster.await(() -> unapplied(cluster.node(follower, 0)) >= 100, "the follower has the entries in its log");
            assertEquals(0, contexts(cluster.node(follower, 0)).size());
            go.countDown();
            cluster.awaitQuiet();
            cluster.requireAll(0, written);
        }
    }

    @Test
    @Timeout(120)
    void aFollowerTakesNoEntriesPastTheLimitAndCatchesUpFromTheLog() throws Exception {
        try (var cluster = new HostCluster(directory, 1, UnappliedEntriesIT::limited);
                AutoCloseable release = go::countDown) {
            holdable(cluster);
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int follower = (leader + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            cluster.awaitQuiet();
            held.set(cluster.id(follower).toString());
            long began = System.nanoTime();
            cluster.fill(0, 5, 400, 100, written);
            long most = unapplied(cluster.node(follower, 0));
            System.out.printf("Not applied %d of at least 400, written in %d ms%n", most,
                    (System.nanoTime() - began) / 1_000_000);
            // What was on its way when the limit was reached is on top.
            assertTrue(most < LIMIT + 200, "not applied: " + most);
            assertTrue(most > LIMIT - 40, "not applied: " + most);
            // To ask the follower would wait for its apply.
            assertEquals(leader, cluster.awaitLeader(0, follower), "nobody else took the lead");
            began = System.nanoTime();
            go.countDown();
            cluster.awaitQuiet();
            System.out.printf("Caught up after %d ms%n", (System.nanoTime() - began) / 1_000_000);
            cluster.requireAll(0, written);
        }
    }

    /** With one voter away the group needs the one at the limit. It goes on as soon as that one applies. */
    @Test
    @Timeout(120)
    void aGroupThatNeedsAFollowerAtTheLimitGoesOnOnceItApplies() throws Exception {
        try (var cluster = new HostCluster(directory, 1, UnappliedEntriesIT::limited);
                AutoCloseable release = go::countDown) {
            holdable(cluster);
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int follower = (leader + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            cluster.awaitQuiet();
            held.set(cluster.id(follower).toString());
            cluster.fill(0, 5, 300, 100, written);
            cluster.hosts[3 - leader - follower].close();
            cluster.hosts[3 - leader - follower] = null;
            var later = Thread.ofPlatform().daemon().start(() -> {
                try {
                    Thread.sleep(3_000);
                } catch (InterruptedException e) {
                    // The test is over.
                }
                go.countDown();
            });
            long began = System.nanoTime();
            cluster.fill(0, 305, 1, 100, written);
            long millis = (System.nanoTime() - began) / 1_000_000;
            System.out.printf("The Put that needed the follower took %d ms%n", millis);
            assertTrue(millis > 2_000, "nobody could commit it before");
            later.join();
            cluster.fill(0, 306, 300, 100, written);
            cluster.requireAll(0, written);
        }
    }

    /**
     * After a restart of all voters the logs hold far more entries than the limit, and nobody knows that they are
     * committed. The new leader commits them only once a follower took an entry of its own, so nobody may refuse that.
     */
    @Test
    @Timeout(120)
    void aGroupThatRestartsWithMoreThanTheLimitGoesOn() throws Exception {
        try (var cluster = new HostCluster(directory, 1, UnappliedEntriesIT::limited)) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 250, 100, written);
            // One voter misses the end, so it needs entries past what it has not applied.
            int away = (cluster.awaitLeader(0, -1) + 1) % HostCluster.HOSTS;
            cluster.hosts[away].close();
            cluster.hosts[away] = null;
            cluster.fill(0, 250, 250, 100, written);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                if (host != away) {
                    cluster.hosts[host].close();
                    cluster.hosts[host] = null;
                }
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.recover(host);
            }
            cluster.fill(0, 500, 5, 100, written);
            cluster.awaitQuiet();
            cluster.requireAll(0, written);
        }
    }

    /**
     * The leader sends what was refused again. All requests in flight are refused together, and only one of the answers
     * may make it do so. A slow follower would otherwise get hundreds of requests a second. And no refusal may leave a
     * stream between the two open.
     */
    @Test
    @Timeout(120)
    void aLeaderDoesNotFloodAFollowerThatRefuses() throws Exception {
        var counted = new AtomicReference<>("nobody");
        var requests = new java.util.concurrent.atomic.AtomicLong();
        String received = "RaftServerImpl.appendEntries";
        org.apache.ratis.util.CodeInjectionForTesting.put(received, (local, remote, args) -> {
            if (String.valueOf(local).equals(counted.get()) && java.util.Arrays.stream(args).anyMatch(argument ->
                    argument instanceof org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto request
                            && request.getEntriesCount() > 0)) {
                requests.incrementAndGet();
            }
            return false;
        });
        try (var cluster = new HostCluster(directory, 1, UnappliedEntriesIT::limited);
                AutoCloseable release = go::countDown) {
            holdable(cluster);
            cluster.startAll();
            int follower = (cluster.awaitLeader(0, -1) + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            cluster.awaitQuiet();
            held.set(cluster.id(follower).toString());
            cluster.fill(0, 5, 400, 100, written);
            long calls = openCalls();
            counted.set(cluster.id(follower).toString());
            Thread.sleep(8_000);
            long count = requests.get();
            long more = openCalls() - calls;
            System.out.printf("While the follower refuses for 8 s: %d requests with entries, %d more calls%n", count, more);
            assertTrue(count >= 2, "the leader tries again");
            assertTrue(count <= 160, "requests: " + count);
            assertTrue(more <= 2, "calls that stay open: " + more);
            go.countDown();
            cluster.awaitQuiet();
            cluster.requireAll(0, written);
        } finally {
            org.apache.ratis.util.CodeInjectionForTesting.remove(received);
        }
    }

    /**
     * A leader that was cut off holds entries past the end of the next leader's log. Its refusal must not make that
     * leader wait for its own log to grow so far.
     */
    @Test
    @Timeout(120)
    void anEarlierLeaderWithALongerLogCatchesUp() throws Exception {
        try (var cluster = new HostCluster(directory, 1, UnappliedEntriesIT::limited);
                AutoCloseable release = go::countDown) {
            holdable(cluster);
            cluster.startAll();
            int earlier = cluster.awaitLeader(0, -1);
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            cluster.awaitQuiet();
            held.set(cluster.id(earlier).toString());
            for (int i = 0; i < 2 * LIMIT; i++) {
                putWithoutAnswer(cluster, earlier, 1_000 + i);
            }
            cluster.await(() -> unapplied(cluster.node(earlier, 0)) > LIMIT + 100
                    && cluster.node(earlier, 0).logProgress().committed() > LIMIT + 100, "the leader is behind");
            cluster.isolate(earlier, 0);
            for (int i = 0; i < 60; i++) {
                putWithoutAnswer(cluster, earlier, 2_000 + i);
            }
            int next = cluster.awaitLeader(0, earlier);
            assertTrue(cluster.node(earlier, 0).logProgress().flushed() > cluster.node(next, 0).logProgress().flushed() + 20,
                    "the earlier leader has the longer log");
            cluster.heal(earlier, 0);
            Thread.sleep(3_000);
            go.countDown();
            // Nobody writes any more, so the log of the next leader does not grow past the end of the other one. To ask
            // for the leader (awaitLeader) would write.
            cluster.await(() -> {
                var there = cluster.node(earlier, 0).logProgress();
                var here = cluster.node(next, 0).logProgress();
                return there.flushed() == here.flushed() && there.applied() == here.applied();
            }, "the earlier leader has caught up");
            cluster.requireAll(0, written);
        }
    }

    /** The calls between the voters that this process holds, after a full collection. */
    private static long openCalls() throws Exception {
        String classes = (String) java.lang.management.ManagementFactory.getPlatformMBeanServer().invoke(
                new javax.management.ObjectName("com.sun.management:type=DiagnosticCommand"), "gcClassHistogram",
                new Object[] {new String[0]}, new String[] {String[].class.getName()});
        return classes.lines().map(line -> line.strip().split("\\s+"))
                .filter(words -> words.length > 3 && words[3].equals(PeerGate.GuardedCall.class.getName()))
                .mapToLong(words -> Long.parseLong(words[1])).sum();
    }

    private static void putWithoutAnswer(HostCluster cluster, int host, int suffix) throws Exception {
        cluster.node(host, 0).submit(new PointCommand.Put(com.google.protobuf.ByteString.copyFromUtf8("tail"),
                com.google.protobuf.ByteString.copyFromUtf8("v" + suffix), cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW));
    }
}
