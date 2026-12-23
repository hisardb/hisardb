package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M2-00: the process dies while one of its voters restarts alone. The next process recovers both voters, and both
 * groups then commit with their votes only.
 */
class PointHostCrashIT {
    @TempDir
    Path directory;

    /** The steps, and moments after the fence, in microseconds, that spread over the close and the recovery. */
    @ParameterizedTest
    @ValueSource(strings = {"FENCED", "RELEASED", "RECOVERED", "AFTER-1000", "AFTER-10000", "AFTER-40000", "AFTER-120000",
            "AFTER-300000"})
    @Timeout(180)
    void aProcessKilledWhileAVoterRestartsRecoversBothGroups(String dieAt) throws Exception {
        try (var cluster = new HostCluster(directory.resolve("cluster"), 2, HostCluster::installing);
                var child = PointHostProcess.start(cluster, 2, control("first"), false, dieAt)) {
            cluster.start(0);
            cluster.start(1);
            child.awaitFile("ready");
            var written = List.of(new TreeMap<String, String>(), new TreeMap<String, String>());
            for (int group = 0; group < 2; group++) {
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 10, 500, written.get(group));
                cluster.awaitConfigured(2, group);
            }
            child.fence();
            // Writes go on meanwhile, so that the log of the restarting voter is not at rest.
            cluster.fill(0, 100, 20, 200, written.get(0));
            assertEquals(PointHostProcess.Child.KILLED, child.awaitDeath(), child::consoleOrFailure);
            try (var again = PointHostProcess.start(cluster, 2, control("second"), true, "NEVER")) {
                again.awaitFile("ready");
                // Only two hosts are left, so the recovered voters have to vote and to acknowledge.
                cluster.hosts[0].close();
                cluster.hosts[0] = null;
                for (int group = 0; group < 2; group++) {
                    for (int n = 0; n < 3; n++) {
                        put(cluster, group, 200 + n, written.get(group));
                    }
                    cluster.requireAll(group, written.get(group));
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static void put(HostCluster cluster, int group, int suffix, TreeMap<String, String> written)
            throws Exception {
        cluster.put(group, "after", "value-" + suffix, suffix);
        written.put("after", "value-" + suffix);
    }

    private Path control(String name) throws java.io.IOException {
        java.nio.file.Files.createDirectories(directory.resolve("cluster"));
        return directory.resolve(name);
    }
}
