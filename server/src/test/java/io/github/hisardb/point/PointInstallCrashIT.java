package io.github.hisardb.point;

import static io.github.hisardb.point.PointFaultCluster.NOW;
import static io.github.hisardb.point.PointFaultCluster.get;
import static io.github.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Kills a follower's JVM at each point of an install (M1-02e6b), restarts it and compares it with the voters that
 * kept running. Every voter runs with both install switches and the purging profile.
 *
 * <p>A SIGKILL ends the process but not the operating system, so the page cache survives. These tests do not show
 * what a power loss at the same point would leave on disk; {@link PointInstallDiskFaultIT} does.
 */
class PointInstallCrashIT {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");
    private static final HexFormat HEX = HexFormat.of();

    @TempDir
    Path directory;

    private final Map<Integer, Integer> lastValue = new TreeMap<>();
    private int next = 1;
    private int inspections;

    /** Where the voters live. Here a kill leaves the page cache; the disk fault subclass cuts the power instead. */
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.normal(directory);
    }

    /** Where the follower is killed: at a publisher cut of the install's publication, or at an install step. */
    record KillPoint(CheckpointPublisher.Cut cut, FollowerInstall.Step step) {
        boolean pointerSwitched() {
            return cut == null || cut.ordinal() >= CheckpointPublisher.Cut.POINTER_SWITCHED.ordinal();
        }

        @Override
        public String toString() {
            return cut != null ? "cut " + cut : "step " + step;
        }
    }

    static Stream<KillPoint> killPoints() {
        if (System.getProperty("killPoint") != null) {
            return killPointsAll().filter(p -> p.toString().equals(System.getProperty("killPoint")));
        }
        return killPointsAll();
    }

    static Stream<KillPoint> killPointsAll() {
        return Stream.concat(Stream.of(CheckpointPublisher.Cut.values()).map(cut -> new KillPoint(cut, null)),
                Stream.of(FollowerInstall.Step.values()).map(step -> new KillPoint(null, step)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("killPoints")
    @Timeout(400)
    void aFollowerKilledDuringAnInstallRecoversAndEqualsAHealthyVoter(KillPoint point) throws Exception {
        killAndRecover(point, false);
    }

    static Stream<KillPoint> afterALeaderChange() {
        return Stream.of(new KillPoint(CheckpointPublisher.Cut.POINTER_STAGED, null),
                new KillPoint(null, FollowerInstall.Step.PUBLISHED));
    }

    /**
     * After a leader change the notification carries the new leader's configuration entry, whose index lies beyond
     * the follower's log, and Ratis persists it before the install publishes anything.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("afterALeaderChange")
    @Timeout(400)
    void aFollowerKilledDuringAnInstallAfterALeaderChangeRecovers(KillPoint point) throws Exception {
        killAndRecover(point, true);
    }

    private void killAndRecover(KillPoint point, boolean leaderChange) throws Exception {
        SteadyLeader.run(directory, attempt -> killAndRecover(attempt, point, leaderChange));
    }

    private void killAndRecover(Path directory, KillPoint point, boolean leaderChange) throws Exception {
        lastValue.clear();
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters();
            int leader = awaitLeader(cluster, -1);
            write(cluster, leader, 20);
            awaitCaughtUp(cluster, -1);
            int victim = (leader + 1) % cluster.size();
            int other = (leader + 2) % cluster.size();
            Path victimRoot = cluster.voterPath(victim);
            long victimFlushed = cluster.voter(victim).sampleProgress().flushed();

            // Cut the victim off in both directions, let the others checkpoint and purge past it.
            cluster.voter(victim).isolateInbound();
            cluster.voter(leader).blockSender(cluster.id(victim));
            cluster.voter(other).blockSender(cluster.id(victim));
            write(cluster, leader, 150);
            awaitApplied(cluster.voter(other), cluster.voter(leader).sampleProgress().committed());
            cluster.voter(leader).requestCheckpoint();
            checkpointIndex(cluster.voter(leader).awaitCheckpointResult());
            cluster.voter(other).requestCheckpoint();
            checkpointIndex(cluster.voter(other).awaitCheckpointResult());
            Path leaderRoot = cluster.voterPath(leader);
            await(() -> lowestSegmentStart(leaderRoot) > victimFlushed + 1,
                    "the leader purges past the isolated follower");
            SteadyLeader.require(cluster.voter(leader), "while it purged its log");
            if (leaderChange) {
                // The old leader's process ends, so the next leader starts a new term with a configuration entry.
                // Ratis does not sync the deletions of a purge, so a power loss right after it brings the purged
                // segments back, and the old leader could then feed the victim from its log instead of an install.
                // The purge here stands for one long past: the old leader's disk is synced before its kill.
                cluster.disks.sync(leader);
                cluster.voter(leader).kill();
                cluster.disks.afterKill(leader);
                assertTrue(lowestSegmentStart(leaderRoot) > victimFlushed + 1,
                        "the old leader's purge survives its restart");
                cluster.recover(leader).blockSender(cluster.id(victim));
                leader = awaitLeader(cluster, victim);
                write(cluster, leader, 5);
                other = 3 - victim - leader;
            }
            var offered = pointerOf(cluster, leader).orElseThrow();
            long base = offered.index();

            if (point.cut() != null) {
                cluster.voter(victim).armPublisherCut(point.cut());
            } else {
                cluster.voter(victim).armInstallStep(point.step());
            }
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).healInbound();
            }
            if (point.cut() != null) {
                assertEquals(point.cut(), cluster.voter(victim).awaitPublisherCut());
            } else {
                assertEquals(point.step(), awaitInstallStep(cluster, leader, victim));
            }
            if (leaderChange) {
                // Ratis starts the install first and writes the configuration of the notification after that, on
                // another thread. The install stands still at its cut or step meanwhile.
                long began = System.nanoTime();
                await(() -> persistedConfiguration(victimRoot).getTerm() == 0,
                        "Ratis persists the notification's configuration");
                System.out.printf("The configuration was there %d ms after %s%n",
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began), point);
                if (cluster.disks.cutsPower()) {
                    // The sync of the directory follows the rename that was just seen.
                    Thread.sleep(500);
                }
            }
            cluster.voter(victim).kill();
            cluster.disks.afterKill(victim);

            var configuration = persistedConfiguration(victimRoot);
            System.out.printf("Killed at %s: configuration file index %d term %d, segments %s%n", point,
                    configuration.getIndex(), configuration.getTerm(), segmentNames(victimRoot));
            if (leaderChange) {
                assertEquals(0, configuration.getTerm(), "Ratis persisted the notification's configuration");
                assertTrue(configuration.getIndex() > base, "and its index lies beyond the base");
            }
            assertEquals(List.of(new PointRecoveryWitness.Position(offered.term(), base)),
                    InstallRecord.read(victimRoot), "the record names the offer before anything is published");
            var pointer = pointerOf(cluster, victim);
            // The switch is a rename that only the directory sync makes durable, so a power loss may undo it.
            boolean switched = point.pointerSwitched() && !(cluster.disks.cutsPower()
                    && point.cut() == CheckpointPublisher.Cut.POINTER_SWITCHED && pointer.isEmpty());
            if (switched) {
                assertEquals(base, pointer.orElseThrow().index(), "the switched pointer names the installed base");
            } else {
                assertTrue(pointer.isEmpty(), "an unswitched pointer still names nothing: " + pointer);
            }

            write(cluster, leader, 10);
            long barrier = cluster.voter(leader).sampleProgress().committed();
            var restarted = cluster.recover(victim);
            var restored = restarted.restoredFrom();
            if (switched) {
                assertEquals(base, restored.orElseThrow(), "the restart uses the installed base");
            } else {
                assertTrue(restored.isEmpty(), "the restart replays its own log and installs again");
            }
            awaitApplied(restarted, barrier);
            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            assertEquals(List.of(), InstallRecord.read(victimRoot),
                    "the record is gone once the log holds an entry after the base");
            stopAndCompare(cluster, victim, base);
            System.out.printf("Verified %s at %s%s: base %d, restored from %s%n",
                    cluster.disks.cutsPower() ? "power loss" : "kill", point,
                    leaderChange ? " after a leader change" : "", base,
                    restored.isPresent() ? restored.getAsLong() : "its own log");
        }
    }

    /**
     * The leader dies while it streams its base (M1-02e6d). Ratis hands the follower no further notification while
     * its attempt runs, so the attempt must end on the term change for the new leader to be heard. The new leader holds
     * a later base than the dead one, which tells the two sources apart.
     */
    @org.junit.jupiter.api.Test
    @Timeout(400)
    void aLeaderThatDiesDuringTheTransferEndsTheAttemptAndTheNextLeaderInstalls() throws Exception {
        SteadyLeader.run(directory, this::aLeaderThatDiesDuringTheTransferEndsTheAttemptAndTheNextLeaderInstallsIn);
    }

    private void aLeaderThatDiesDuringTheTransferEndsTheAttemptAndTheNextLeaderInstallsIn(Path directory) throws Exception {
        lastValue.clear();
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters();
            int leader = awaitLeader(cluster, -1);
            write(cluster, leader, 20);
            awaitCaughtUp(cluster, -1);
            int victim = (leader + 1) % cluster.size();
            int other = (leader + 2) % cluster.size();
            isolateAndPurgePast(cluster, leader, victim, other, true);
            write(cluster, leader, 60);
            awaitApplied(cluster.voter(other), cluster.voter(leader).sampleProgress().committed());
            cluster.voter(other).requestCheckpoint();
            long nextBase = checkpointIndex(cluster.voter(other).awaitCheckpointResult());
            long deadBase = pointerOf(cluster, leader).orElseThrow().index();
            assertTrue(nextBase > deadBase, "the next leader's base " + nextBase + " is later than " + deadBase);

            cluster.voter(leader).holdNextTransferChunk();
            healAll(cluster);
            System.out.println("Leader holds the transfer at " + cluster.voter(leader).awaitTransferHeld());
            cluster.voter(leader).kill();
            cluster.disks.afterKill(leader);
            assertEquals(other, awaitLeader(cluster, victim), "the voter with the full log leads");
            write(cluster, other, 5);
            long barrier = cluster.voter(other).sampleProgress().committed();
            awaitApplied(cluster.voter(victim), barrier);
            assertTrue(cluster.voter(victim).isAlive(), "no fail stop: nothing was published before the term change");
            assertEquals(nextBase, pointerOf(cluster, victim).orElseThrow().index(),
                    "the follower installed the next leader's base");

            cluster.recover(leader);
            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            stopAndCompare(cluster, victim, nextBase);
        }
    }

    /**
     * The follower publishes the old leader's base, the leader dies before the answer, and the next leader still holds
     * the follower's next entry. Ratis 3.2.1 then refuses its appends until a notification consumes the answer, and
     * the next leader never sends one. The follower repeats the notification to itself (M1-32): it reloads the base
     * without a restart, and the two voters that are left commit again.
     */
    @org.junit.jupiter.api.Test
    @Timeout(400)
    void aFollowerFinishesItsInstallWhenTheNextLeaderStillHoldsItsNextEntry() throws Exception {
        SteadyLeader.run(directory, this::aFollowerFinishesItsInstallWhenTheNextLeaderStillHoldsItsNextEntryIn);
    }

    private void aFollowerFinishesItsInstallWhenTheNextLeaderStillHoldsItsNextEntryIn(Path directory) throws Exception {
        lastValue.clear();
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters();
            int leader = awaitLeader(cluster, -1);
            write(cluster, leader, 20);
            awaitCaughtUp(cluster, -1);
            int victim = (leader + 1) % cluster.size();
            int other = (leader + 2) % cluster.size();
            // Only the leader checkpoints, so the next leader keeps its whole log.
            isolateAndPurgePast(cluster, leader, victim, other, false);
            long base = pointerOf(cluster, leader).orElseThrow().index();

            cluster.voter(victim).armInstallStep(FollowerInstall.Step.PUBLISHED);
            healAll(cluster);
            assertEquals(FollowerInstall.Step.PUBLISHED, awaitInstallStep(cluster, leader, victim));
            cluster.voter(leader).kill();
            cluster.disks.afterKill(leader);
            // The follower refuses appends until its answer is consumed, so the next leader cannot commit yet.
            awaitLeadership(cluster.voter(other));
            cluster.voter(victim).releaseInstallStep();

            write(cluster, awaitLeader(cluster, -1), 10);
            long barrier = cluster.voter(other).sampleProgress().committed();
            awaitApplied(cluster.voter(victim), barrier);
            assertTrue(cluster.voter(victim).isAlive(), "no fail stop: the follower consumed its own answer");
            assertEquals(base, pointerOf(cluster, victim).orElseThrow().index(), "the answered base is published");

            cluster.recover(leader);
            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            stopAndCompare(cluster, victim, base);
        }
    }

    /**
     * The follower publishes the old leader's base, the leader dies before the answer, and the next leader has purged at
     * least as far. Its notification consumes the answer: the follower reloads the base without a fail stop and catches
     * up, by log or by another install.
     */
    @org.junit.jupiter.api.Test
    @Timeout(400)
    void anAnswerConsumedByTheNextLeaderReloadsWithoutAFailStop() throws Exception {
        SteadyLeader.run(directory, this::anAnswerConsumedByTheNextLeaderReloadsWithoutAFailStopIn);
    }

    private void anAnswerConsumedByTheNextLeaderReloadsWithoutAFailStopIn(Path directory) throws Exception {
        lastValue.clear();
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters();
            int leader = awaitLeader(cluster, -1);
            write(cluster, leader, 20);
            awaitCaughtUp(cluster, -1);
            int victim = (leader + 1) % cluster.size();
            int other = (leader + 2) % cluster.size();
            isolateAndPurgePast(cluster, leader, victim, other, true);
            long base = pointerOf(cluster, leader).orElseThrow().index();

            cluster.voter(victim).armInstallStep(FollowerInstall.Step.PUBLISHED);
            healAll(cluster);
            assertEquals(FollowerInstall.Step.PUBLISHED, awaitInstallStep(cluster, leader, victim));
            replaceLeader(cluster, leader, other, victim);
            // Ratis 3.2.1 accepts a notification during an install only if its first entry is not below the one of
            // the notification that started the install. The old leader purged up to its base, so its first entry
            // was at most base + 1. A first segment on disk at or beyond that bounds the next leader's first entry,
            // which Ratis advances before it deletes the files.
            Path otherRoot = cluster.voterPath(other);
            for (int round = 0; lowestSegmentStart(otherRoot) <= base; round++) {
                assertTrue(round < 6, "the next leader purged past " + base);
                write(cluster, other, 40);
                cluster.voter(other).requestCheckpoint();
                checkpointIndex(cluster.voter(other).awaitCheckpointResult());
                Thread.sleep(500);
            }
            cluster.voter(victim).releaseInstallStep();

            write(cluster, other, 5);
            long barrier = cluster.voter(other).sampleProgress().committed();
            awaitApplied(cluster.voter(victim), barrier);
            assertTrue(cluster.voter(victim).isAlive(), "the answer was consumed, so there was no fail stop");
            long installed = pointerOf(cluster, victim).orElseThrow().index();
            assertTrue(installed >= base, "the follower's base " + installed + " is not below the answer " + base);

            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            stopAndCompare(cluster, victim, installed);
            System.out.printf("Answer %d consumed by the next leader; the follower ends at base %d%n", base, installed);
        }
    }

    /** Cuts the victim off in both directions and lets the leader, and the other voter if asked, purge past it. */
    /**
     * Crash matrix row "follower publishes S, then dies ... during reload/purge" (M1-02f2). After Ratis consumed the
     * install answer it purges the follower's old log below the installed base. The follower first fills many
     * segments, so that purge removes many files, and is killed as soon as the first one disappears. The kill lands
     * inside the purge only sometimes; every state must restart from the installed base and converge.
     */
    @org.junit.jupiter.api.RepeatedTest(3)
    @Timeout(400)
    void aFollowerKilledWhileRatisPurgesItsOldLogAfterAnInstallRecovers() throws Exception {
        SteadyLeader.run(directory, this::aFollowerKilledWhileRatisPurgesItsOldLogAfterAnInstallRecoversIn);
    }

    private void aFollowerKilledWhileRatisPurgesItsOldLogAfterAnInstallRecoversIn(Path directory) throws Exception {
        lastValue.clear();
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters();
            int leader = awaitLeader(cluster, -1);
            write(cluster, leader, 500);
            awaitCaughtUp(cluster, -1);
            int victim = (leader + 1) % cluster.size();
            int other = (leader + 2) % cluster.size();
            Path victimRoot = cluster.voterPath(victim);
            isolateAndPurgePast(cluster, leader, victim, other, true);
            var segmentsBefore = segmentNames(victimRoot);
            long base = pointerOf(cluster, leader).orElseThrow().index();

            healAll(cluster);
            long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
            while (segmentCountOrMax(victimRoot) >= segmentsBefore.size()) {
                if (System.nanoTime() > deadline) {
                    fail("The follower never purged its old log after the install");
                }
                Thread.sleep(0, 200_000);
            }
            cluster.voter(victim).kill();
            cluster.disks.afterKill(victim);
            var remaining = segmentNames(victimRoot);
            assertContiguous(remaining);
            assertEquals(base, pointerOf(cluster, victim).orElseThrow().index(),
                    "the installed base is published before Ratis purges the old log");
            System.out.printf("Killed at the post-install purge: %d segments before, %d after the kill (%s), base %d%n",
                    segmentsBefore.size(), remaining.size(),
                    // The loop above saw a file deleted before the kill, so finding them all means the cut undid it.
                    remaining.containsAll(segmentsBefore) ? "no deletion survived"
                            : remaining.stream().anyMatch(segmentsBefore::contains) && remaining.size() > 1
                                    ? "partial purge" : "purge complete", base);

            write(cluster, leader, 10);
            long barrier = cluster.voter(leader).sampleProgress().committed();
            var restarted = cluster.recover(victim);
            assertEquals(base, restarted.restoredFrom().orElseThrow(), "the restart uses the installed base");
            awaitApplied(restarted, barrier);
            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            assertEquals(List.of(), InstallRecord.read(victimRoot),
                    "the record is gone once the log holds an entry after the base");
            stopAndCompare(cluster, victim, base);
        }
    }

    /** The number of segment files, or the largest count while the directory is changing under the listing. */
    private static long segmentCountOrMax(Path voterRoot) {
        try {
            return segmentNames(voterRoot).size();
        } catch (IOException | java.io.UncheckedIOException e) {
            return Long.MAX_VALUE;
        }
    }

    private static final Pattern CLOSED_SEGMENT = Pattern.compile("log_(\\d+)-(\\d+)");
    private static final Pattern OPEN_SEGMENT = Pattern.compile("log_inprogress_(\\d+)");

    /** Every retained segment follows the previous one without a gap, and at most the last one is open. */
    private static void assertContiguous(List<String> names) {
        var ranges = new TreeMap<Long, Long>();
        for (String name : names) {
            var closed = CLOSED_SEGMENT.matcher(name);
            var open = OPEN_SEGMENT.matcher(name);
            if (closed.matches()) {
                ranges.put(Long.parseLong(closed.group(1)), Long.parseLong(closed.group(2)));
            } else if (open.matches()) {
                ranges.put(Long.parseLong(open.group(1)), Long.MAX_VALUE);
            }
        }
        long expected = -1;
        for (var range : ranges.entrySet()) {
            if (expected >= 0) {
                assertEquals(expected, range.getKey(), "the retained segments are contiguous: " + names);
            }
            expected = range.getValue() == Long.MAX_VALUE ? -1 : range.getValue() + 1;
        }
    }

    private void isolateAndPurgePast(Processes cluster, int leader, int victim, int other, boolean otherPurges)
            throws Exception {
        long victimFlushed = cluster.voter(victim).sampleProgress().flushed();
        cluster.voter(victim).isolateInbound();
        cluster.voter(leader).blockSender(cluster.id(victim));
        cluster.voter(other).blockSender(cluster.id(victim));
        write(cluster, leader, 150);
        awaitApplied(cluster.voter(other), cluster.voter(leader).sampleProgress().committed());
        cluster.voter(leader).requestCheckpoint();
        checkpointIndex(cluster.voter(leader).awaitCheckpointResult());
        await(() -> lowestSegmentStart(cluster.voterPath(leader)) > victimFlushed + 1,
                "the leader purges past the isolated follower");
        SteadyLeader.require(cluster.voter(leader), "while it purged its log");
        if (otherPurges) {
            cluster.voter(other).requestCheckpoint();
            checkpointIndex(cluster.voter(other).awaitCheckpointResult());
            await(() -> lowestSegmentStart(cluster.voterPath(other)) > victimFlushed + 1,
                    "the other voter purges past the isolated follower");
        }
    }

    /**
     * Kills the leader and restarts it under the lead of the next one. The follower in the install refuses appends until
     * its answer is consumed, so only the old leader's return restores a quorum. Until then the next leader depends on
     * the replies of that one follower and steps down when they are late for 300 ms, which a loaded machine does; the
     * old leader may then win. It is killed again in that case.
     */
    private static void replaceLeader(Processes cluster, int leader, int next, int installing) throws Exception {
        for (int attempt = 1;; attempt++) {
            cluster.voter(leader).kill();
            cluster.disks.afterKill(leader);
            awaitLeadership(cluster.voter(next));
            cluster.recover(leader);
            if (awaitLeader(cluster, installing) == next) {
                return;
            }
            assertTrue(attempt < 5, "the old leader won " + attempt + " elections after its restart");
            System.out.println("The old leader led again after its restart; killed again");
        }
    }

    /**
     * Waits until the install is held at its armed step. If the leadership moves first, the next leader may not need an
     * install: the follower must then catch up without one, and the scenario starts again.
     */
    private static FollowerInstall.Step awaitInstallStep(Processes cluster, int leader, int installing)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (!cluster.voter(installing).heldAtInstallStep()) {
            if (cluster.voter(installing).isAlive() && System.nanoTime() < deadline) {
                if (!cluster.voter(leader).sampleProgress().leader()
                        && !cluster.voter(installing).heldAtInstallStep()) {
                    cluster.voter(installing).releaseInstallStep();
                    awaitCaughtUp(cluster, -1);
                    throw new SteadyLeader.Moved("the leadership moved before the install, and the follower caught up");
                }
                TimeUnit.MILLISECONDS.sleep(100);
            } else {
                fail("Voter " + installing + " did not reach the install step\n"
                        + PointVoterProcess.describeAll("voters", cluster.size(), cluster::voter));
            }
        }
        return cluster.voter(installing).awaitInstallStep();
    }

    /** Waits until a voter reports that it leads, without needing a quorum to commit anything. */
    private static void awaitLeadership(PointVoterProcess voter) throws Exception {
        await(() -> voter.progress().leader(), "the voter leads");
    }

    private static void healAll(Processes cluster) throws IOException {
        for (int slot = 0; slot < cluster.size(); slot++) {
            cluster.voter(slot).healInbound();
        }
    }

    /** Stops every voter and compares the victim's state, base and acknowledged values with the others. */
    private void stopAndCompare(Processes cluster, int victim, long base) throws Exception {
        for (int slot = 0; slot < cluster.size(); slot++) {
            cluster.voter(slot).stopGracefully();
        }
        assertEquals(base, pointerOf(cluster, victim).orElseThrow().index(), "the installed base stays published");
        assertRootHoldsOnly(cluster, victim);
        var victimState = VoterState.dump(VoterState.newestGeneration(cluster.voterPath(victim)));
        for (int slot = 0; slot < cluster.size(); slot++) {
            if (slot != victim) {
                assertEquals(VoterState.dump(VoterState.newestGeneration(cluster.voterPath(slot))), victimState,
                        "voter " + slot + " and the installed voter hold the same state");
            }
        }
        var expected = new TreeMap<String, String>();
        lastValue.forEach((key, value) -> expected.put(HEX.formatHex(("key-" + key).getBytes()),
                HEX.formatHex(valueBytes(value).toByteArray())));
        assertEquals(expected, victimState.get("values"), "the installed voter holds the acknowledged values");
        assertFalse(victimState.get("outcomes").isEmpty(), "the comparison includes retry state");
    }

    private static List<String> segmentNames(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.map(path -> path.getFileName().toString())
                    .filter(name -> SEGMENT.matcher(name).matches()).sorted().toList();
        }
    }

    private void assertRootHoldsOnly(Processes cluster, int slot) throws IOException {
        Path root = cluster.voterPath(slot).resolve("checkpoints");
        var published = pointerOf(cluster, slot).orElseThrow();
        try (Stream<Path> images = Files.list(root.resolve(CheckpointPublisher.IMAGES))) {
            assertEquals(Set.of(published.imageName()),
                    new TreeSet<>(images.map(path -> path.getFileName().toString()).toList()),
                    "only the published image remains");
        }
        assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER_TMP)), "no staged pointer is left");
        try (Stream<Path> staged = Files.list(root.resolve(CheckpointPublisher.STAGING))) {
            assertEquals(List.of(), staged.toList(), "no stage is left");
        }
        try (Stream<Path> entries = Files.list(cluster.voterPath(slot))) {
            assertFalse(entries.anyMatch(path -> path.getFileName().toString().startsWith("restore-")),
                    "no staged restore is left");
        }
    }

    /**
     * Writes {@code count} acknowledged puts through {@code leader} and records them. A put with an unknown outcome is
     * retried on the current leader with the same mutation ID ({@link SetupWrites}).
     */
    private void write(Processes cluster, int leader, int count) {
        for (int i = 0; i < count; i++) {
            int value = next++;
            int key = value % 6;
            var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + key))
                    .setValue(valueBytes(value)).setClusterIncarnation(cluster.incarnation)
                    .setMutationId(uuidV7(NOW, value)).build();
            leader = SetupWrites.put(cluster::voter, leader, () -> awaitLeader(cluster, -1), request);
            lastValue.put(key, value);
        }
    }

    private static ByteString valueBytes(int value) {
        byte[] bytes = new byte[512];
        java.util.Arrays.fill(bytes, (byte) value);
        return ByteString.copyFrom(bytes);
    }

    private static long checkpointIndex(String result) {
        assertTrue(result.startsWith("OK "), "the checkpoint was published: " + result);
        return Long.parseLong(result.substring(3));
    }

    private static int awaitLeader(Processes cluster, int excluded) throws Exception {
        // Longer than an install answer may wait, so that a voter that fails stop then has printed why.
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot == excluded) {
                    continue;
                }
                if (cluster.voter(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("No eligible voter answered a committed read" + cluster.everStarted.stream()
                .map(voter -> "\n" + voter.describeFailure())
                .collect(java.util.stream.Collectors.joining()));
    }

    private static void awaitCaughtUp(Processes cluster, int excluded) throws Exception {
        long committed = cluster.voter(awaitLeader(cluster, excluded)).sampleProgress().committed();
        try {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != excluded) {
                    awaitApplied(cluster.voter(slot), committed);
                }
            }
        } catch (AssertionError stalled) {
            System.out.println(PointVoterProcess.describeAll("caught-up", cluster.size(), cluster::voter));
            throw stalled;
        }
    }

    private static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        long applied;
        do {
            applied = voter.progress().applied();
            if (applied >= index) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(25);
        } while (System.nanoTime() < deadline);
        fail("A voter applied " + applied + " and never reached " + index + "\n" + voter.describeFailure());
    }

    /** The base a voter's pointer names, read from a copy so that the inspection leaves the original alone. */
    private Optional<CheckpointPublisher.Published> pointerOf(Processes cluster, int slot) throws IOException {
        Path copy = directory.resolve("inspection-" + inspections++);
        copyTree(cluster.voterPath(slot).resolve("checkpoints"), copy);
        try (var publisher = LocalCheckpoints.openPublisher(copy, cluster.group, cluster.incarnation)) {
            return publisher.current();
        }
    }

    private static void copyTree(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                Path destination = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(path, destination);
                }
            }
        }
    }

    /** The configuration entry in {@code raft-meta.conf}. One from a notification has term 0. */
    private static org.apache.ratis.proto.RaftProtos.LogEntryProto persistedConfiguration(Path voterRoot)
            throws IOException {
        return org.apache.ratis.proto.RaftProtos.LogEntryProto.parseFrom(
                Files.readAllBytes(logDirectory(voterRoot).resolve("raft-meta.conf")));
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .mapToLong(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).min().orElseThrow();
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(10);
        }
        fail("Timed out waiting: " + description);
    }

    private static final class Processes implements AutoCloseable {
        private final Path directory;
        private final VoterDisks disks;
        private final ByteString incarnation = PointFaultCluster.newIncarnation();
        private final List<RaftPeer> peers;
        private final RaftGroup group;
        private final List<PointVoterProcess> voters = new ArrayList<>();
        private final List<PointVoterProcess> everStarted = new ArrayList<>();
        private int recoveries;

        Processes(Path directory, VoterDisks disks) throws IOException {
            this.directory = directory;
            this.disks = disks;
            this.peers = PointFaultCluster.newPeers();
            this.group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        }

        int size() {
            return peers.size();
        }

        org.apache.ratis.protocol.RaftPeerId id(int slot) {
            return peers.get(slot).getId();
        }

        void startVoters() throws Exception {
            for (int slot = 0; slot < peers.size(); slot++) {
                var voter = PointVoterProcess.start(voterPath(slot), directory.resolve("control-" + slot),
                        id(slot), group, incarnation, false, PointVoterProcess.Cut.NONE, ByteString.EMPTY,
                        PointVoterProcess.Options.INSTALLING);
                voters.add(voter);
                everStarted.add(voter);
            }
            for (var voter : voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
        }

        PointVoterProcess voter(int slot) {
            return voters.get(slot);
        }

        private PointVoterProcess launchRecovery(int slot) throws IOException {
            var restarted = PointVoterProcess.start(voterPath(slot), directory.resolve("recovery-" + recoveries++),
                    id(slot), group, incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY,
                    PointVoterProcess.Options.INSTALLING);
            everStarted.add(restarted);
            return restarted;
        }

        PointVoterProcess recover(int slot) throws Exception {
            var restarted = launchRecovery(slot);
            voters.set(slot, restarted);
            try {
                restarted.awaitReady();
            } catch (IOException failed) {
                throw new IOException("The restarted voter did not start: " + restarted.describeFailure(), failed);
            }
            return restarted;
        }

        Path voterPath(int slot) {
            return disks.parent(slot).resolve(peers.get(slot).getId().toString());
        }

        @Override
        public void close() throws IOException {
            IOException failure = null;
            for (var voter : everStarted.reversed()) {
                try {
                    voter.close();
                } catch (IOException closeFailed) {
                    if (failure == null) {
                        failure = closeFailed;
                    } else {
                        failure.addSuppressed(closeFailed);
                    }
                }
            }
            try {
                disks.close();
            } catch (IOException closeFailed) {
                if (failure == null) {
                    failure = closeFailed;
                } else {
                    failure.addSuppressed(closeFailed);
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
