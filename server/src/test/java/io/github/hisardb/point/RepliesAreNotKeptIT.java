package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** No voter keeps the reply of a write that has ended, whatever the rate of the writes (M1-65). */
class RepliesAreNotKeptIT {
    @TempDir
    Path directory;

    @Test
    @Timeout(120)
    void noVoterKeepsRepliesAlsoAfterARestart() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.awaitLeader(0, -1);
            cluster.fill(0, 0, 200, 100, written);
            cluster.awaitQuiet();
            requireNone(cluster);
            // A restart applies the log again, and Ratis would keep a reply for each entry then too.
            cluster.hosts[1].close();
            cluster.recover(1);
            cluster.await(() -> cluster.node(1, 0) != null, "the voter starts");
            cluster.awaitLeader(0, -1);
            cluster.fill(0, 200, 20, 100, written);
            cluster.awaitQuiet();
            requireNone(cluster);
            cluster.requireAll(0, written);
        }
    }

    private static void requireNone(HostCluster cluster) throws Exception {
        // Ratis counts at most every 100 ms.
        Thread.sleep(150);
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            assertEquals(0, cluster.node(host, 0).division().getRetryCache().getStatistics().size(), "voter " + host);
        }
    }
}
