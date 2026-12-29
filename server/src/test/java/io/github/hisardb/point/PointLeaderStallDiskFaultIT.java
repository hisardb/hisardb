package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * ADR 0007, the M1-40 amendment, on a volume that really hangs: the device is suspended, so its reads and writes wait
 * without an error. A leader on it stops leading, although its process cannot end before the device answers, because a
 * thread waits inside the kernel. Runs only on Linux with passwordless sudo, like every {@code *DiskFaultIT}.
 */
@Timeout(600)
class PointLeaderStallDiskFaultIT {
    /** What lies on the device that hangs. */
    enum Hung { LOG_AND_STORE, LOG, STORE }

    private static final int STALL_LIMIT_MILLIS = 5_000;

    @TempDir
    Path directory;

    private static PointVoterProcess.Options options(int limitMillis) {
        return PointVoterProcess.Options.NONE.with(RatisPointNode.LEADER_STALL_LIMIT_KEY, limitMillis);
    }

    @ParameterizedTest
    @EnumSource(Hung.class)
    void aLeaderOnAHungDeviceStopsLeadingAndRestartsOnceItAnswers(Hung hung) throws Exception {
        // A restart does not keep the options: the limit of a voter that moved is given again, or the default holds.
        int limit = hung == Hung.LOG ? (int) RatisPointNode.DEFAULT_LEADER_STALL_LIMIT_MILLIS : STALL_LIMIT_MILLIS;
        try (var cluster = DiskFaultCluster.start(directory, hung == Hung.LOG_AND_STORE ? Set.of(0) : Set.of(),
                slot -> options(STALL_LIMIT_MILLIS))) {
            int victim = 0;
            cluster.writeAvoiding(-1, 20);
            switch (hung) {
                case LOG_AND_STORE -> { }
                case LOG -> cluster.moveRaftOntoDevice(victim);
                case STORE -> cluster.moveStoreOntoDevice(victim, options(STALL_LIMIT_MILLIS));
            }
            cluster.lead(victim);
            cluster.write(victim, 10);
            var stalled = cluster.voter(victim);
            var device = cluster.device(victim);
            device.suspend();
            try {
                if (hung == Hung.STORE) {
                    // The page cache takes the store's unsynced writes, so entries are applied on until something needs the
                    // device: here the WAL sync of a checkpoint capture, which holds the store meanwhile.
                    stalled.requestCheckpoint();
                    TimeUnit.MILLISECONDS.sleep(500);
                }
                long began = System.nanoTime();
                int unknown = cluster.nextValue();
                var answer = stalled.futureStub().withDeadlineAfter(3, TimeUnit.SECONDS).put(cluster.put(unknown));
                int next = awaitOtherLeader(cluster, victim, Duration.ofMillis(limit).plusSeconds(20));
                long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
                System.out.printf("Hung %s: voter %d led after %d ms, the limit is %d ms; the old process %s%n", hung, next,
                        millis, limit, stalled.isAlive() ? "waits in the kernel" : "ended");
                assertTrue(millis >= limit, "not before the limit");
                assertTrue(answer.isDone() && answer.state() != java.util.concurrent.Future.State.SUCCESS,
                        "the hung leader acknowledged nothing");
                // The same mutation on the new leader settles the unknown outcome.
                SetupWrites.put(cluster::voter, next, () -> cluster.awaitLeader(victim), cluster.put(unknown));
                cluster.acknowledged(unknown);
                cluster.writeAvoiding(victim, 20);
                String stop = stalled.console().lines().filter(line -> line.startsWith("HisarDB fail stop:"))
                        .findFirst().orElse("none");
                System.out.println(stop);
                assertTrue(stop.startsWith("HisarDB fail stop: A leader made no progress for " + limit + " ms: "), stop);
                // The capture also keeps requests from being proposed, so either clock may be first.
                assertEquals(hung != Hung.STORE, stop.contains("appended entries wait"), stop);
                if (stalled.isAlive()) {
                    // Its lock keeps a second process off the directory until the kernel lets it go.
                    System.out.println("A restart meanwhile: " + restartMeanwhile(cluster, victim));
                    assertTrue(stalled.isAlive(), "still waiting");
                }
            } finally {
                device.resume();
            }
            assertEquals(FailStop.EXIT_STATUS, stalled.awaitExit(Duration.ofSeconds(30)).status());
            // The second process may have waited for the device too, and would take the lock now.
            cluster.awaitRefusedEnded();
            cluster.recoverAndConverge(victim);
        }
    }

    /** Starts the voter again while the device hangs. It must not get ready; whether it ends is up to the kernel. */
    private static String restartMeanwhile(DiskFaultCluster cluster, int victim) throws Exception {
        try {
            var lines = cluster.refusedRecover(victim, PointVoterProcess.Options.NONE).lines().toList();
            return "refused: " + lines.stream().filter(line -> line.startsWith("Exception")).findFirst().orElse("?");
        } catch (java.io.IOException waiting) {
            assertTrue(waiting.getMessage().contains("kept running"), waiting::toString);
            return "waits for the device too";
        }
    }

    /** The other two go on, and the follower catches up without a restart once its device answers. */
    @Test
    void aFollowerOnAHungDeviceHoldsUpNobodyAndCatchesUp() throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(0), slot -> options(STALL_LIMIT_MILLIS))) {
            int victim = 0;
            // Any voter may have won the first election, so the writes go to it before another one leads.
            cluster.writeAvoiding(-1, 20);
            int leader = cluster.awaitLeader(-1);
            System.out.println("Hung follower: voter " + leader + " led first");
            if (leader == victim) {
                cluster.lead(1);
            }
            cluster.awaitCaughtUp(-1);
            var device = cluster.device(victim);
            device.suspend();
            try {
                long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(2 * STALL_LIMIT_MILLIS);
                while (System.nanoTime() < until) {
                    cluster.writeAvoiding(victim, 10);
                }
            } finally {
                device.resume();
            }
            cluster.writeAvoiding(-1, 5);
            cluster.awaitCaughtUp(-1);
            assertTrue(cluster.voter(victim).isAlive(), "a stalled follower is not stopped");
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).stopGracefully();
            }
            var state = DiskFaultCluster.dump(cluster.voterPath(1).resolve("points"));
            assertTrue(Files.isDirectory(cluster.voterPath(victim).resolve("points")));
            assertEquals(state, DiskFaultCluster.dump(cluster.voterPath(victim).resolve("points")));
            assertEquals(state, DiskFaultCluster.dump(cluster.voterPath(2).resolve("points")));
        }
    }

    private static int awaitOtherLeader(DiskFaultCluster cluster, int victim, Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < until) {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != victim && cluster.voter(slot).progress().leader()) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        throw new AssertionError("No other voter led" + PointVoterProcess.describeAll("hung", cluster.size(),
                cluster::voter));
    }
}
