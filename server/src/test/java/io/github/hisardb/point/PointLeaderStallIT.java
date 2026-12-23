package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * ADR 0007, the M1-40 amendment, with every voter in a process of its own: work of a voter's node never returns and
 * gives no error. As the leader the voter fails stop and the others go on. As a follower it holds up nobody and stays.
 */
@Timeout(180)
class PointLeaderStallIT {
    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final int STALL_LIMIT_MILLIS = 3_000;
    private static final int VALUE_BYTES = 512;

    @TempDir
    Path directory;

    private VoterProcesses start() throws Exception {
        var cluster = new VoterProcesses(directory, VoterDisks.normal(directory), PointVoterProcess.Options.INSTALLING
                .with(RatisPointNode.LEADER_STALL_LIMIT_KEY, STALL_LIMIT_MILLIS));
        try {
            cluster.start();
            write(cluster, "before", 20);
            return cluster;
        } catch (Exception | Error failure) {
            cluster.close();
            throw failure;
        }
    }

    private static void write(VoterProcesses cluster, String key, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            cluster.put(cluster.nextPut(key + "-" + i, VALUE_BYTES), LIMIT);
        }
    }

    /** Waits until nothing is on its way, so that a lock taken now leaves no committed entry unapplied. */
    private static void awaitRest(PointVoterProcess voter) throws Exception {
        long restSince = System.nanoTime();
        long until = restSince + LIMIT.toNanos();
        var last = voter.progress();
        while (System.nanoTime() - restSince < TimeUnit.MILLISECONDS.toNanos(500)) {
            assertTrue(System.nanoTime() < until, "the leader comes to rest");
            TimeUnit.MILLISECONDS.sleep(20);
            var now = voter.progress();
            if (!now.equals(last) || now.applied() < now.flushed()) {
                restSince = System.nanoTime();
            }
            last = now;
        }
    }

    private static void hang(PointVoterProcess voter, PointVoterProcess.Hang hang) throws Exception {
        voter.hang(hang);
        if (hang == PointVoterProcess.Hang.CAPTURE) {
            voter.requestCheckpoint();
            TimeUnit.MILLISECONDS.sleep(500);
        }
    }

    private static final String APPLY_WAITS = "committed entries wait";
    private static final String LOCK_TAKEN = "stayed taken";

    private static List<String> phrases(PointVoterProcess.Hang hang) {
        return switch (hang) {
            case APPLY -> List.of(APPLY_WAITS);
            case LOG -> List.of("appended entries wait");
            // Requests do not take the apply's lock (M1-39), so the write commits and waits. The clock of the lock may
            // have started a little earlier.
            case CAPTURE, ADMISSION -> List.of(APPLY_WAITS, LOCK_TAKEN);
        };
    }

    private static void assertStoppedForTheStall(PointVoterProcess voter, PointVoterProcess.Hang hang)
            throws Exception {
        var exit = voter.awaitExit(Duration.ofSeconds(30));
        assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
        var stops = exit.console().lines().filter(line -> line.startsWith("HisarDB fail stop:")).toList();
        assertEquals(1, stops.size(), exit.console());
        assertTrue(phrases(hang).stream().anyMatch(stops.getFirst()::contains), stops.getFirst());
    }

    /** Nothing is committed and waits here, so only the clock of the lock can see it. */
    @Test
    void anIdleLeaderWhoseLockStaysTakenStops() throws Exception {
        try (var cluster = start()) {
            int old = cluster.lastLeader();
            awaitRest(cluster.voter(old));
            hang(cluster.voter(old), PointVoterProcess.Hang.ADMISSION);
            var exit = cluster.voter(old).awaitExit(Duration.ofSeconds(30));
            assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
            assertTrue(exit.console().lines().anyMatch(line -> line.startsWith("HisarDB fail stop:")
                    && line.contains(LOCK_TAKEN)), exit.console());
            write(cluster, "without", 5);
            cluster.recover(old);
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
        }
    }

    @ParameterizedTest
    @EnumSource(PointVoterProcess.Hang.class)
    void aLeaderWhoseWorkNeverReturnsStopsAndTheOthersGoOn(PointVoterProcess.Hang hang) throws Exception {
        try (var cluster = start()) {
            int old = cluster.lastLeader();
            awaitRest(cluster.voter(old));
            hang(cluster.voter(old), hang);
            long began = System.nanoTime();
            // The write that meets the stall is sent again to the next leader and must be applied once.
            cluster.put(cluster.nextPut("during", VALUE_BYTES), LIMIT);
            System.out.printf("Stalled %s: acknowledged by voter %d after %d ms, was %d%n", hang, cluster.lastLeader(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began), old);
            assertNotEquals(old, cluster.lastLeader());
            assertStoppedForTheStall(cluster.voter(old), hang);
            write(cluster, "without", 20);
            cluster.recover(old);
            write(cluster, "after", 20);
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
            cluster.assertOneLeaderPerTerm();
        }
    }

    @ParameterizedTest
    @EnumSource(value = PointVoterProcess.Hang.class, names = {"APPLY", "LOG"})
    void aFollowerWhoseWorkDoesNotReturnHoldsUpNobodyAndStays(PointVoterProcess.Hang hang) throws Exception {
        try (var cluster = start()) {
            int leader = cluster.lastLeader();
            int follower = (leader + 1) % cluster.size();
            cluster.voter(follower).hang(hang);
            long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(3 * STALL_LIMIT_MILLIS);
            for (int i = 0; System.nanoTime() < until; i++) {
                assertEquals(null, cluster.tryPut(cluster.nextPut("during-" + i % 50, VALUE_BYTES)),
                        () -> "the majority goes on" + cluster.describe());
                TimeUnit.MILLISECONDS.sleep(20);
            }
            assertTrue(cluster.voter(follower).isAlive(), "a stalled follower is not stopped");
            cluster.voter(follower).endHang(hang);
            write(cluster, "after", 20);
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
        }
    }

    @Test
    void aStallThatEndsBeforeTheLimitStopsNobody() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.lastLeader();
            for (int round = 0; round < 3; round++) {
                for (var hang : PointVoterProcess.Hang.values()) {
                    awaitRest(cluster.voter(leader));
                    hang(cluster.voter(leader), hang);
                    var release = Thread.ofVirtual().start(() -> {
                        try {
                            TimeUnit.MILLISECONDS.sleep(STALL_LIMIT_MILLIS / 3);
                            cluster.voter(leader).endHang(hang);
                        } catch (Exception failed) {
                            throw new IllegalStateException(failed);
                        }
                    });
                    long began = System.nanoTime();
                    cluster.put(cluster.nextPut("round-" + round + hang, VALUE_BYTES), LIMIT);
                    assertTrue(System.nanoTime() - began > TimeUnit.MILLISECONDS.toNanos(STALL_LIMIT_MILLIS / 6),
                            "the write waited for the stall: " + hang);
                    release.join();
                    assertEquals(leader, cluster.lastLeader(), cluster::describe);
                }
            }
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
        }
    }

    /** An orderly close waits for the state machine's lock while the voter still leads. */
    @Test
    void aLeaderThatClosesDuringAStallStopsToo() throws Exception {
        try (var cluster = start()) {
            int old = cluster.lastLeader();
            cluster.voter(old).hang(PointVoterProcess.Hang.APPLY);
            cluster.sendWithoutWaiting(old, cluster.nextPut("unknown", VALUE_BYTES));
            TimeUnit.MILLISECONDS.sleep(300);
            cluster.voter(old).requestStop();
            assertStoppedForTheStall(cluster.voter(old), PointVoterProcess.Hang.APPLY);
            cluster.recover(old);
            write(cluster, "after", 20);
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
        }
    }
}
