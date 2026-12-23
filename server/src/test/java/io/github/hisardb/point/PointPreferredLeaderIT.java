package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The leaders of a cluster spread over its nodes as the keyspace map says (ADR 0012, M2-01f). Host g leads group g. */
@Timeout(240)
class PointPreferredLeaderIT {
    @TempDir
    Path directory;

    private HostCluster cluster() throws Exception {
        return new HostCluster(directory, 3, properties -> {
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
            long before = returns(cluster);
            for (int away : new int[] {1, 2}) {
                int host = away;
                cluster.isolate(host, host);
                cluster.awaitLeader(host, host);
                cluster.heal(host, host);
                // It hears of the new term only now.
                cluster.await(() -> !cluster.node(host, host).isLeader(), "host " + host + " steps down");
            }
            // Many times the wait of half a second, in which a healthy node gets its leaders back.
            long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(8);
            while (System.nanoTime() < until) {
                assertNotEquals(true, lowOnSpace.isLeader(), "low on space");
                assertNotEquals(true, slow.isLeader(), "slow");
                Thread.sleep(50);
            }
            assertEquals(before, returns(cluster), "nobody handed over");
            space.useProbe(() -> 4 * space.reserveBytes());
            slow.onSyncProbe(measured -> 1_000_000L);
            awaitSpread(cluster);
        }
    }
}
