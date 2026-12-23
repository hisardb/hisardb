package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * M1-43: a voter stops while its log worker shortens a closed segment, and starts again by itself. A leader is cut off
 * and fills a segment with entries that nobody else receives; the next leader's entries then replace them. The steps are
 * too short to hit with a kill, so a file under the name that the worker is about to use makes it stop there. That
 * leaves the files that a kill at the same place leaves.
 */
class PointLogTruncationCrashIT {
    private static final Duration LIMIT = Duration.ofSeconds(60);

    enum Stop {
        /** The later segments are deleted, the segment is still whole. */
        BEFORE_THE_SEGMENT_OPENS,
        /** The segment is shorter, but does not have its new name yet. */
        AFTER_THE_SEGMENT_IS_SHORTER
    }

    @TempDir
    Path directory;

    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.normal(directory);
    }

    @ParameterizedTest
    @EnumSource(Stop.class)
    @Timeout(240)
    void aVoterThatStoppedWhileItShortenedAClosedSegmentStartsAgain(Stop stop) throws Exception {
        var options = PointVoterProcess.Options.NONE.with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, 1 << 20);
        try (var cluster = new VoterProcesses(directory, disks(directory), options)) {
            cluster.start();
            for (int i = 0; i < 5; i++) {
                cluster.put(cluster.nextPut("shared-" + i, 100), LIMIT);
            }
            cluster.awaitCaughtUp(LIMIT);
            int old = cluster.awaitLeader(LIMIT);
            cluster.isolate(old);
            long before = cluster.voter(old).sampleProgress().flushed();
            for (int i = 0; i < 25; i++) {
                cluster.sendWithoutWaiting(old, cluster.nextPut("stranded-" + i, 100_000));
            }
            long until = System.nanoTime() + LIMIT.toNanos();
            while (cluster.voter(old).sampleProgress().flushed() < before + 25) {
                assertTrue(System.nanoTime() < until, "the stranded leader writes its Puts" + cluster.describe());
                TimeUnit.MILLISECONDS.sleep(20);
            }
            int leader = otherLeader(cluster, old);
            for (int i = 0; i < 5; i++) {
                cluster.put(cluster.nextPut("current-" + i, 100), LIMIT);
            }

            Path log = currentLog(cluster, old);
            var stranded = PointRaftLogTruncationDiskFaultIT.terms(log);
            var replacing = PointRaftLogTruncationDiskFaultIT.terms(currentLog(cluster, leader));
            long conflict = stranded.keySet().stream().filter(index -> replacing.containsKey(index)
                    && !stranded.get(index).equals(replacing.get(index))).findFirst().orElseThrow();
            long start = -1;
            for (String name : segments(log)) {
                var range = name.substring("log_".length()).split("-");
                if (range.length == 2 && Long.parseLong(range[0]) < conflict && conflict <= Long.parseLong(range[1])) {
                    start = Long.parseLong(range[0]);
                }
            }
            assertTrue(start >= 0, "a closed segment holds the first stranded entry " + conflict + ": " + segments(log));
            System.out.println("Before the truncation at " + conflict + ": " + segments(log));

            Path obstacle = Files.createFile(log.resolve(stop == Stop.BEFORE_THE_SEGMENT_OPENS
                    ? "log_inprogress_" + start : "log_" + start + "-" + (conflict - 1)));
            cluster.healAll();
            cluster.voter(old).awaitExit(LIMIT);
            cluster.kill(old); // The process has ended; its volume may now lose what was not synced.
            assertEquals(0, Files.size(obstacle), "the worker stopped at the obstacle");
            Files.delete(obstacle);
            System.out.println("Stopped " + stop + ": " + segments(log));

            cluster.recover(old);
            for (int i = 0; i < 5; i++) {
                cluster.put(cluster.nextPut("closing-" + i, 100), LIMIT);
            }
            cluster.awaitCaughtUp(LIMIT);
            cluster.assertOneLeaderPerTerm();
            cluster.stopAndCompare();
        }
    }

    private static int otherLeader(VoterProcesses cluster, int old) throws Exception {
        long until = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < until) {
            int leader = cluster.awaitLeader(LIMIT);
            if (leader != old) {
                return leader;
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        throw new AssertionError("No other voter led" + cluster.describe());
    }

    private static List<String> segments(Path log) throws Exception {
        try (var files = Files.list(log)) {
            return files.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("log_")).sorted()
                    .toList();
        }
    }

    private static Path currentLog(VoterProcesses cluster, int slot) throws Exception {
        try (var groups = Files.list(cluster.voterPath(slot).resolve("raft"))) {
            return groups.findFirst().orElseThrow().resolve("current");
        }
    }
}
