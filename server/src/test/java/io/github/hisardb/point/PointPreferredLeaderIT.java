package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The leaders of a cluster spread over its nodes as the keyspace map says (ADR 0012, M2-01f). Host g leads group g. */
@Timeout(240)
class PointPreferredLeaderIT {
    /** Inside the range of group 1. */
    private static final ScanQuery SCAN =
            new ScanQuery(ByteString.copyFromUtf8("i"), ByteString.copyFromUtf8("o"), 1);

    @TempDir
    Path directory;

    /**
     * ADR 0013, "How long a client may read", rule 6. The return waits for a scan that began before it was possible. If
     * scans follow each other without a gap and none ends by itself, the preferred node leads again after the greatest
     * age of a view all the same.
     */
    @Test
    void theReturnWaitsForScansButNotForThoseThatFollowThem() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            awaitSpread(cluster);
            for (boolean endless : new boolean[] {false, true}) {
                cluster.isolate(1, 1);
                var leader = cluster.node(cluster.awaitLeader(1, 1), 1);
                var first = leader.openScan(SCAN).get(10, TimeUnit.SECONDS).scanId();
                var scans = new ArrayList<>(List.of(first));
                cluster.heal(1, 1);
                cluster.await(() -> leader.handover().orElseThrow().lastAttempt() == LeaderHandover.Outcome.WAITS_FOR_SCANS,
                        "the preferred node could lead again");
                long began = System.nanoTime();
                while (leader.isLeader() && System.nanoTime() - began < TimeUnit.SECONDS.toNanos(30)) {
                    try {
                        if (endless) {
                            scans.add(leader.openScan(SCAN).get(10, TimeUnit.SECONDS).scanId());
                        } else if (System.nanoTime() - began > TimeUnit.SECONDS.toNanos(2)) {
                            leader.scans().release(first);
                        }
                    } catch (java.util.concurrent.ExecutionException handover) {
                        // It refuses requests while it hands over.
                        System.out.println("The scan at " + millis(began) + " ms: " + handover.getCause());
                    }
                    scans.forEach(leader.scans()::sign);
                    Thread.sleep(200);
                }
                long took = millis(began);
                System.out.println("PREFERRED LEADER back after " + took + " ms, " + scans.size() + " scans");
                assertTrue(endless ? took >= 4_000 && took < 11_000 : took >= 2_000 && took < 5_000, took + " ms");
                assertTrue(!endless || scans.size() > 15, scans.size() + " scans");
                awaitSpread(cluster);
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static long millis(long began) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
    }

    private HostCluster cluster() throws Exception {
        return new HostCluster(directory, 3, properties -> {
            properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 3_000);
            properties.setLong(RatisPointNode.SCAN_MAX_AGE_KEY, 6_000);
            properties.setLong(RatisPointNode.PREFERRED_LEADER_AFTER_KEY, 500);
            properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 50);
        }, "h", "p");
    }

    private static void awaitSpread(HostCluster cluster) throws Exception {
        for (int g = 0; g < 3; g++) {
            int group = g;
            cluster.await(() -> cluster.node(group, group) != null && cluster.node(group, group).isLeader(),
                    "host " + group + " leads group " + group);
        }
    }

    /** How often a leader handed over to the preferred one of groups 1 and 2. */
    private static long returns(HostCluster cluster) {
        long returns = 0;
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            returns += cluster.node(host, 1).preferredReturns() + cluster.node(host, 2).preferredReturns();
        }
        return returns;
    }

    @Test
    void theLeadersSpreadAndComeBackAfterARestart() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            awaitSpread(cluster);
            var written = List.of(new TreeMap<String, String>(), new TreeMap<String, String>(),
                    new TreeMap<String, String>());
            String[] prefix = {"a", "j", "r"};
            for (int round = 0; round < 2; round++) {
                cluster.hosts[0].close();
                for (int group = 0; group < 3; group++) {
                    String key = prefix[group] + round;
                    cluster.put(group, key, "while host 0 is away", 10 * round + group);
                    written.get(group).put(key, "while host 0 is away");
                }
                cluster.recover(0);
                awaitSpread(cluster);
                for (int group = 0; group < 3; group++) {
                    cluster.requireAll(group, written.get(group));
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void aNodeThatIsSlowOrLowOnSpaceDoesNotGetItsLeadersBack() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            awaitSpread(cluster);
            var lowOnSpace = cluster.node(1, 1);
            var space = lowOnSpace.storage();
            space.useProbe(() -> space.reserveBytes());
            var slow = cluster.node(2, 2);
            // The others are fast whatever the machine does: a leader that is as slow itself hands over all the same.
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                long probe = host == 2 ? 200_000_000L : 1_000_000L;
                cluster.node(host, 2).onSyncProbe(measured -> probe);
            }
            // A leader counts a handover only after the transfer has returned, and its successor may lead before that.
            Thread.sleep(2_000);
            long before = returns(cluster);
            for (int away : new int[] {1, 2}) {
                int host = away;
                cluster.isolate(host, host);
                cluster.awaitLeader(host, host);
                cluster.heal(host, host);
                // It hears of the new term only now.
                cluster.await(() -> !cluster.node(host, host).isLeader(), "host " + host + " steps down");
            }
            // Many times the wait of half a second, in which a healthy node gets its leaders back. An election may still
            // make one of them the leader, so what counts is that nobody hands over.
            Thread.sleep(8_000);
            assertEquals(before, returns(cluster), "nobody handed over");
            space.useProbe(() -> 4 * space.reserveBytes());
            slow.onSyncProbe(measured -> 1_000_000L);
            awaitSpread(cluster);
        }
    }
}
