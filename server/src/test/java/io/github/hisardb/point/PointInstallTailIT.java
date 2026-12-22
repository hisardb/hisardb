package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * M1-41: an old leader with a long uncommitted tail is killed while it installs the next leader's base. Ratis 3.2.1
 * answers each append during an install with the end of the installing voter's log, here the end of the tail. The
 * leader takes that as the voter's next entry even past its own last one, and then sends neither entries nor another
 * notification, so the restarted voter would stay behind until enough later writes come. Here none does.
 */
class PointInstallTailIT {
    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final int TAIL = 400;
    private static final Pattern LEADER =
            Pattern.compile("start=(\\d+) followers=\\[(\\S+), (\\S+)] next=\\[(\\d+), (\\d+)]");

    @TempDir
    Path directory;

    @Test
    @Timeout(300)
    void anOldLeaderKilledDuringItsInstallCatchesUpWithoutFurtherWrites() throws Exception {
        SteadyLeader.run(directory, this::killDuringTheInstall);
    }

    private void killDuringTheInstall(Path directory) throws Exception {
        try (var cluster = new VoterProcesses(directory, VoterDisks.normal(directory),
                PointVoterProcess.Options.INSTALLING, List.of())) {
            cluster.start();
            write(cluster, 20);
            int old = cluster.awaitLeader(LIMIT);
            var installing = cluster.voter(old);
            cluster.isolate(old);
            for (int i = 0; i < TAIL; i++) {
                cluster.sendWithoutWaiting(old, cluster.nextPut("tail-" + i, 512));
            }
            long tail;
            while ((tail = installing.sampleProgress().flushed()) < TAIL) {
                TimeUnit.MILLISECONDS.sleep(25);
            }
            // Paused, it answers nothing, so the next leader waits with one append instead of trying entry after entry.
            // Its position for this voter then falls behind the start of its own log once that is purged.
            installing.pause();
            write(cluster, 60);
            int leader = cluster.lastLeader();
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != old) {
                    cluster.voter(slot).requestCheckpoint();
                }
            }
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != old) {
                    String published = cluster.voter(slot).awaitCheckpointResult();
                    assertTrue(published.startsWith("OK "), published);
                }
            }
            awaitLeaderLacksTheNextEntryOf(cluster.id(old).toString(), cluster.voter(leader));
            installing.rearmInstallStep(FollowerInstall.Step.PUBLISHED);
            cluster.healAll();
            installing.resume();
            // Its tail contradicts the base, so it does not get further than this step without a restart.
            installing.awaitInstallStep();
            // Entries after the base, but fewer than the tail holds.
            write(cluster, 5);
            TimeUnit.SECONDS.sleep(3);
            long last = cluster.voter(leader).progress().flushed();
            assertTrue(tail > last + 20, "the tail ends at " + tail + ", the new leader's log at " + last);
            cluster.kill(old);
            cluster.recover(old);
            cluster.awaitCaughtUp(Duration.ofSeconds(30));
            write(cluster, 5);
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
        }
    }

    /** Otherwise the leader sends entries first and may then treat the voter as a new peer, which hides the fault. */
    private static void awaitLeaderLacksTheNextEntryOf(String voter, PointVoterProcess leader) throws Exception {
        long until = System.nanoTime() + LIMIT.toNanos();
        while (true) {
            // Published about once a second, so it can still show the log before the purge.
            String state = leader.raftState();
            var matcher = LEADER.matcher(state);
            if (matcher.find()) {
                int at = matcher.group(2).startsWith(voter + "@") ? 4 : 5;
                if (Long.parseLong(matcher.group(at)) < Long.parseLong(matcher.group(1))) {
                    return;
                }
            }
            SteadyLeader.require(leader, "while it purged its log");
            assertTrue(System.nanoTime() < until, state);
            TimeUnit.MILLISECONDS.sleep(100);
        }
    }

    private static void write(VoterProcesses cluster, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            cluster.put(cluster.nextPut("key-" + i % 12, 512), LIMIT);
        }
    }
}
