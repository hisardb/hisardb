package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * ADR 0009, the M1-15 amendment, with every voter in a process of its own: a leader whose checkpoint publication hangs
 * reaches its replay debt bound and hands the leadership over, with and without a kill on the way. Writes go on
 * through another voter, no acknowledged one is lost, and the three voters end in the same state.
 */
class PointLeaderHandoverCrashIT {
    private static final int VALUE_BYTES = 2048;
    private static final Duration LIMIT = Duration.ofSeconds(60);

    enum Kill {
        NONE,
        /** The old leader, while it holds every proposal and before it asks for the transfer. */
        OLD_BEFORE_THE_TRANSFER,
        /** The old leader, once Ratis answered. */
        OLD_AFTER_THE_TRANSFER,
        /** The new leader, as soon as it leads. */
        NEW
    }

    @TempDir
    Path directory;

    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.normal(directory);
    }

    @ParameterizedTest
    @EnumSource(Kill.class)
    @Timeout(300)
    void aLeaderWhosePublicationHangsHandsOver(Kill kill) throws Exception {
        var options = PointVoterProcess.Options.INSTALLING
                .with(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, true)
                .with(RatisPointNode.REPLAY_DEBT_MAX_KEY, 256 << 10)
                .with(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, 64 << 10)
                // The defaults of the pending limits and a store generation need this much for a restart; the voters'
                // volumes are as large as in production only in this respect.
                .with(RatisPointNode.STORAGE_RESERVE_KEY, 1L << 30)
                .with(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, 2_000);
        try (var cluster = new VoterProcesses(directory, disks(directory), options)) {
            cluster.start();
            cluster.put(cluster.nextPut("first", VALUE_BYTES), LIMIT);
            int old = cluster.lastLeader();
            cluster.voter(old).armPublisherCut(CheckpointPublisher.Cut.MANIFEST_CHECKED);
            if (kill == Kill.OLD_BEFORE_THE_TRANSFER) {
                cluster.voter(old).armHandoverStep(LeaderHandover.Step.HELD);
            } else if (kill == Kill.OLD_AFTER_THE_TRANSFER) {
                cluster.voter(old).armHandoverStep(LeaderHandover.Step.TRANSFERRED);
            }
            int puts = 0;
            while (true) {
                var request = cluster.nextPut("key-" + puts++ % 50, VALUE_BYTES);
                var rejected = cluster.tryPut(request);
                if (rejected != null) {
                    assertEquals(PointRpcService.CHECKPOINT_BACKLOG,
                            rejected.getTrailers() == null ? null
                                    : rejected.getTrailers().get(PointRpcService.REJECTION_REASON),
                            () -> rejected + cluster.describe());
                    long held = System.nanoTime();
                    if (kill == Kill.OLD_BEFORE_THE_TRANSFER || kill == Kill.OLD_AFTER_THE_TRANSFER) {
                        cluster.voter(old).awaitHandoverStep();
                        cluster.kill(old);
                    } else if (kill == Kill.NEW) {
                        cluster.kill(awaitOtherLeader(cluster, old));
                    }
                    // After the new leader was killed, the third voter wins, or the old one, which may admit a few
                    // more or hand over once more.
                    cluster.put(request, LIMIT);
                    // An estimate between two samples counts too much, so the old leader may admit a few more.
                    while (kill == Kill.NONE && cluster.lastLeader() == old) {
                        assertTrue(puts < 2_000, "the leader never handed over" + cluster.describe());
                        cluster.put(cluster.nextPut("key-" + puts++ % 50, VALUE_BYTES), LIMIT);
                    }
                    System.out.printf("Handover with %s: %d puts before the hold, admitted again after %d ms by voter %d,"
                            + " was %d%n", kill, puts, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - held),
                            cluster.lastLeader(), old);
                    break;
                }
                assertTrue(puts < 2_000, "the leader never held a Put");
            }
            if (Boolean.getBoolean("hisardb.probe.keep-consoles")) {
                for (int slot = 0; slot < cluster.size(); slot++) {
                    cluster.voter(slot).keepConsole("handover-" + kill + "-" + slot);
                }
            }
            if (kill == Kill.NONE) {
                assertNotEquals(old, cluster.lastLeader(), "another voter accepts writes");
                assertTrue(cluster.voter(old).console().contains("handed the leadership to"), "the old leader says so");
            }
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (!cluster.voter(slot).isAlive()) {
                    cluster.recover(slot);
                }
            }
            // Other keys, so that they do not hide a lost write from before.
            for (int i = 0; i < 50; i++) {
                cluster.put(cluster.nextPut("closing-" + i, VALUE_BYTES), LIMIT);
            }
            cluster.awaitCaughtUp(LIMIT);
            cluster.stopAndCompare();
        }
    }

    private static int awaitOtherLeader(VoterProcesses cluster, int old) throws Exception {
        long until = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < until) {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != old && cluster.voter(slot).progress().leader()) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(5);
        }
        throw new AssertionError("No other voter led" + cluster.describe());
    }
}
