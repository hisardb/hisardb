package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** M1-52: the logs of a process hold a limited number of entries, and the voters with many of them make room. */
class PointHostLogEntriesIT {
    @Test
    @Timeout(180)
    void theBusyVotersTakeACheckpointWhenTheProcessHoldsTooManyEntries(@TempDir Path directory) throws Exception {
        // Ratis adds an entry of its own after a write that comes alone, so a write makes about two.
        int limit = 1_000;
        try (var cluster = new HostCluster(directory, 4, properties -> {
            HostCluster.installing(properties);
            properties.setLong(ProcessLimits.LOG_ENTRIES_KEY, limit);
        })) {
            cluster.startAll();
            var before = new long[HostCluster.HOSTS][4];
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                for (int group = 0; group < 4; group++) {
                    before[host][group] = base(cluster.node(host, group));
                }
            }
            var written = List.of(new TreeMap<String, String>(), new TreeMap<String, String>(),
                    new TreeMap<String, String>(), new TreeMap<String, String>());
            cluster.fill(0, 0, 250, 10, written.get(0));
            cluster.fill(2, 0, 40, 10, written.get(2));
            Thread.sleep(2_500); // The voters look once a second.
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                assertEquals(before[host][0], base(cluster.node(host, 0)), "far more than the others, but room is left");
            }
            cluster.fill(1, 0, 300, 10, written.get(1));
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                int h = host;
                cluster.await(() -> cluster.hosts[h].limits().logEntries().total() <= limit
                        && (base(cluster.node(h, 0)) > before[h][0] || base(cluster.node(h, 1)) > before[h][1]),
                        "host " + h + " makes room");
                assertEquals(before[h][2], base(cluster.node(h, 2)), "a voter with few entries takes no checkpoint");
                assertEquals(before[h][3], base(cluster.node(h, 3)), "an idle voter takes none");
            }
            for (int group = 0; group < 3; group++) {
                cluster.requireAll(group, written.get(group));
            }
        }
    }

    private static long base(RatisPointNode node) {
        return node.publishedBase().map(base -> base.getIndex()).orElse(-1L);
    }
}
