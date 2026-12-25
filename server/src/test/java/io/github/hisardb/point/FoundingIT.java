package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The founding of ranges by three hosts, and a host that lost its disk (ADR 0014 decisions 3 and 4). */
@Timeout(180)
class FoundingIT {
    @TempDir
    Path directory;

    private static String failure(HostCluster cluster, int host, int group) {
        return String.valueOf(cluster.status(host, group).failure());
    }

    private static void close(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        cluster.hosts[host] = null;
    }

    @Test
    void twoVotersDoNotStartWithoutTheThirdAndARestartGoesOn() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.start(0);
            cluster.start(1);
            cluster.await(() -> failure(cluster, 0, 0).contains("waits for the voters on point-2"), "host 0 waits");
            Thread.sleep(1_000);
            for (int host = 0; host < 2; host++) {
                assertEquals(RatisPointHost.State.FOUNDING, cluster.status(host, 0).state());
                assertNull(cluster.node(host, 0));
            }
            close(cluster, 1);
            cluster.recover(1);
            assertEquals(RatisPointHost.State.FOUNDING, cluster.status(1, 0).state());

            cluster.start(2);
            for (int group = 0; group < 2; group++) {
                var written = new TreeMap<String, String>();
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 50, written);
                cluster.requireAll(group, written);
            }
            int leader = cluster.awaitLeader(0, -1);
            var begun = assertThrows(StorageErrors.CheckFailed.class,
                    () -> cluster.hosts[leader].abandonFounding(cluster.groupId(0)));
            assertTrue(begun.getMessage().contains("has begun"), begun.getMessage());
            assertNotNull(cluster.node(leader, 0), "it serves on");
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * A host whose disk was replaced comes back under its name. It gets no voter by itself, and also if the operator asks
     * for a founding by mistake, its voter never votes: the others know another one.
     */
    @Test
    void aHostWithALostDiskNeverVotesAgain() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(0, 1, 5, 50, written);
            close(cluster, 2);
            for (int group = 0; group < 2; group++) {
                CheckpointStage.deleteTree(cluster.rangeRoot(2, group));
            }
            var refused = assertThrows(StorageErrors.CheckFailed.class, () -> cluster.recover(2));
            assertTrue(refused.getMessage().contains("has no voter of the range"), refused.getMessage());
            assertTrue(Files.notExists(cluster.rangeRoot(2, 0)));
            close(cluster, 2);

            cluster.start(2);
            cluster.await(() -> failure(cluster, 2, 0).contains("has begun"), "the others have begun with another one");
            // Only one of the old voters is left. With a vote of the new one it would lead.
            int leader = cluster.awaitLeader(0, -1);
            cluster.fill(0, 10, 3, 50, written);
            close(cluster, leader);
            Thread.sleep(5_000);
            assertNull(cluster.node(2, 0));
            int left = 1 - leader;
            assertTrue(!cluster.node(left, 0).isLeader(), "no majority without the lost voter");
            cluster.hosts[2].abandonFounding(cluster.groupId(0));
            cluster.recover(leader);
            cluster.awaitLeader(0, 2);
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A deployment that gave one node another map. The range begins once the operator has corrected it. */
    @Test
    void aRangeIsNotFoundedWithTwoMaps() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var right = cluster.maps[2];
            cluster.maps[2] = cluster.map("n");
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.start(host);
            }
            Thread.sleep(2_000);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                assertEquals(RatisPointHost.State.FOUNDING, cluster.status(host, 0).state());
                assertTrue(failure(cluster, host, 0).contains(host == 2 ? "point-0, point-1" : "point-2"),
                        failure(cluster, host, 0));
            }
            for (int group = 0; group < 2; group++) {
                cluster.hosts[2].abandonFounding(cluster.groupId(group));
            }
            close(cluster, 2);
            cluster.maps[2] = right;
            cluster.start(2);
            for (int group = 0; group < 2; group++) {
                var written = new TreeMap<String, String>();
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 50, written);
                cluster.requireAll(group, written);
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }
}
