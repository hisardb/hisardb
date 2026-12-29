package io.github.hisardb.point;

import static io.github.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A follower that missed entries the leader has purged installs the leader's published base, reloads from it,
 * replays the committed suffix and ends up equal to a healthy voter.
 */
class PointFollowerInstallIT {
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);

    @Test
    @Timeout(300)
    void aLaggingFollowerInstallsTheLeadersBaseAndEqualsAHealthyVoter() throws Exception {
        int leader;
        int lagging;
        int other;
        long firstRetained;
        long installedAt;
        org.apache.ratis.protocol.RaftGroup group;
        com.google.protobuf.ByteString incarnation;
        try (var cluster = start()) {
            group = cluster.group();
            incarnation = cluster.incarnation();
            leader = cluster.awaitLeader();
            lagging = (leader + 1) % PointFaultCluster.VOTERS;
            other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            long followerFlushed = lagPastAPurge(cluster, leader, lagging, other);
            firstRetained = lowestSegmentStart(cluster.voterRoot(leader));

            long target = cluster.nodes().get(leader).logProgress().committed();
            await(() -> {
                var failure = follower.installFailure();
                if (failure.isPresent()) {
                    throw new AssertionError("the install attempt failed", failure.get());
                }
                return follower.logProgress().applied() >= target;
            }, "the follower installs and catches up to " + target + ", applied "
                    + follower.logProgress().applied());
            installedAt = follower.publishedBase().orElseThrow().getIndex();
            assertTrue(installedAt >= firstRetained - 1,
                    "the follower's base " + installedAt + " covers what the leader purged, first retained "
                            + firstRetained);
            assertTrue(installedAt > followerFlushed, "the base is ahead of what the follower had");

            // The reloaded follower keeps replicating and checkpointing like a healthy voter.
            write(cluster, leader, 306, 20);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            for (var node : cluster.nodes()) {
                awaitApplied(node, committed);
            }
            assertTrue(follower.takeCheckpoint(30).orElseThrow().getIndex() >= committed,
                    "the reloaded follower publishes a base of its own prefix");
        }
        var follower = newestGeneration(directory.resolve("point-" + lagging));
        var healthy = newestGeneration(directory.resolve("point-" + other));
        assertTrue(!follower.equals(healthy));
        var expected = dump(healthy);
        var actual = dump(follower);
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        // Closing the cluster changes leaders, and the entries of the new term reach only the voters still running,
        // so the marker's term and index (bytes 20 to 35 of 36) depend on the shutdown order. Everything else in
        // the marker (format, incarnation, watermark, retry counter) must be equal.
        assertEquals(withoutPosition(expected.get("default").get(hex("point-state"))),
                withoutPosition(actual.get("default").get(hex("point-state"))), "watermark and retry counter");
        assertTrue(!expected.get("outcomes").isEmpty(), "the comparison includes retry state");
        // ADR 0006: the reload retired the generation it replaced and recorded the installed base in the ledger.
        assertEquals(1, generations(directory.resolve("point-" + lagging)).size(),
                "the follower retired its old generation");
        assertFalse(WitnessLedger.read(directory.resolve("point-" + lagging), incarnation).orElseThrow()
                .isEmpty(), "the ledger holds the installed base");

        // Last, because a restart adds a generation. The follower restarts from its own later base over the log Ratis kept.
        try (var restarted = RatisPointNode.recover(directory.resolve("point-" + lagging),
                RaftPeerId.valueOf("point-" + lagging), group, incarnation)) {
            assertTrue(restarted.restoredFrom().orElseThrow().getIndex() >= installedAt,
                    "restart uses a base at or after the installed one");
        }
    }

    @Test
    @Timeout(300)
    void aFailingTransferRetriesInsideTheAttemptAndStillInstalls() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            var failures = new AtomicInteger();
            for (var node : cluster.nodes()) {
                node.onTransferChunk((file, offset) -> {
                    if (failures.incrementAndGet() <= 3) {
                        throw new StorageErrors.TransferFailed("injected transfer failure " + failures.get());
                    }
                });
            }
            lagPastAPurge(cluster, leader, lagging, other);
            long target = cluster.nodes().get(leader).logProgress().committed();
            await(() -> follower.logProgress().applied() >= target, "the follower installs despite failed transfers");
            assertTrue(failures.get() > 3, "the injected failures were reached and then the transfer ran: " + failures);
            assertTrue(follower.installFailure().isPresent(), "the attempt recorded why it retried");
        }
    }

    /**
     * ADR 0009 decision E: an install that keeps failing must not stop a voter below Normal from replacing its image,
     * because that may free the space the install needs. Here every transfer fails until the follower has done so.
     */
    @Test
    @Timeout(300)
    void aFollowerBelowNormalReplacesItsImageBetweenTheTriesOfAnInstall() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            for (var node : cluster.nodes()) {
                node.onTransferChunk((file, offset) -> {
                    if (follower.recaptures() == 0) {
                        throw new StorageErrors.TransferFailed("injected until the follower replaced its image");
                    }
                });
            }
            lagPastAPurge(cluster, leader, lagging, other, 1, () -> {
                follower.takeCheckpoint(30).orElseThrow();
                PointStoreInspection.compact(follower);
            });
            await(() -> follower.installFailure().isPresent(), "a transfer failed");
            assertEquals(0, follower.recaptures());
            follower.storage().useProbe(() -> follower.storage().reserveBytes());
            await(() -> follower.recaptures() > 0, "the image is replaced between two tries");
            long target = cluster.nodes().get(leader).logProgress().committed();
            await(() -> follower.logProgress().applied() >= target, "and the install then finishes");
        }
    }

    /**
     * The same with entries applied after the follower's base: then the ordinary checkpoint is due, but Ratis refuses
     * to ask for one while the install is unanswered. Every transfer fails until the follower has a newer base.
     */
    @Test
    @Timeout(300)
    void aFollowerBelowNormalPublishesItsNewerPrefixBetweenTheTriesOfAnInstall() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            var transfer = new java.util.concurrent.atomic.AtomicBoolean();
            for (var node : cluster.nodes()) {
                node.onTransferChunk((file, offset) -> {
                    if (!transfer.get()) {
                        throw new StorageErrors.TransferFailed("injected until the follower published a newer base");
                    }
                });
            }
            write(cluster, leader, 1, 5);
            awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
            long base = follower.takeCheckpoint(30).orElseThrow().getIndex();
            lagPastAPurge(cluster, leader, lagging, other, 6, () -> PointStoreInspection.compact(follower));
            await(() -> follower.installFailure().isPresent(), "a transfer failed");
            assertEquals(base, follower.publishedBase().orElseThrow().getIndex());
            long applied = follower.logProgress().applied();
            assertTrue(applied > base, "entries were applied after the base");
            follower.storage().useProbe(() -> follower.storage().reserveBytes());
            await(() -> follower.publishedBase().orElseThrow().getIndex() == applied,
                    "the applied prefix is published between two tries");
            transfer.set(true);
            long target = cluster.nodes().get(leader).logProgress().committed();
            await(() -> follower.logProgress().applied() >= target, "and the install then finishes");
        }
    }

    /**
     * M1-30: a slow log sync can outlast the install. The entries queued behind it are then covered by the installed
     * base, and the follower must go on appending once the sync ends.
     */
    @Test
    @Timeout(300)
    void aFollowerWhoseLogWritesWaitDuringAnInstallAppendsAgain() throws Exception {
        var gated = new AtomicInteger(-1);
        var gateFrom = new java.util.concurrent.atomic.AtomicLong(Long.MAX_VALUE);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        try (var cluster = start(cut -> {}, gates(gated, gateFrom, entered, release))) {
            try {
                int leader = cluster.awaitLeader();
                int lagging = (leader + 1) % PointFaultCluster.VOTERS;
                int other = (leader + 2) % PointFaultCluster.VOTERS;
                var follower = cluster.nodes().get(lagging);
                write(cluster, leader, 1, 5);
                awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());

                // Entries that wait at the leader arrive in one request: the first is held in its sync, the rest queue.
                isolated.set(lagging);
                long before = follower.logProgress().flushed();
                write(cluster, leader, 6, 10);
                gateFrom.set(before + 1);
                gated.set(lagging);
                isolated.set(-1);
                assertTrue(entered.await(30, TimeUnit.SECONDS), "the follower's log sync is held");
                await(() -> lastLogIndex(follower) > before + 5, "entries queue behind the held sync");
                System.out.println("Held: " + follower.raftStateSummary());
                isolated.set(lagging);
                write(cluster, leader, 16, 300);
                awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
                cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
                cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
                await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > before + 11
                        && lowestSegmentStart(cluster.voterRoot(other)) > before + 11,
                        "both other voters purge past the held entries");
                isolated.set(-1);
                await(() -> follower.publishedBase().isPresent()
                        && follower.logProgress().applied() > before + 11, "the install ends while the sync is held");
                System.out.println("Installed: " + follower.raftStateSummary());
                // Ratis learns of the installed base with the next notification and then waits for the queued writes.
                await(PointFollowerInstallIT::waitsForQueuedWrites, "the install waits for the queued writes");
                release.countDown();

                write(cluster, leader, 316, 20);
                long target = cluster.nodes().get(leader).logProgress().committed();
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (follower.logProgress().applied() < target && System.nanoTime() < until) {
                    Thread.sleep(50);
                }
                System.out.println("After the sync: " + follower.raftStateSummary() + ", target " + target
                        + ", health " + follower.health());
                assertTrue(follower.logProgress().applied() >= target, "the follower appends again");
                assertTrue(follower.health().serving(), follower.health().toString());
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * M1-32: requests accepted before the install extend the follower's log past the leader's first entry while the
     * install runs. The leader can then send entries instead of notifications, and Ratis refuses them until a
     * notification consumes the answer. The follower must finish the install and go on without a restart. Which of the
     * two the leader sends depends on whether it heard of the held entries: since M1-41 a refusal alone makes it notify
     * again. {@code PointInstallCrashIT} covers a leader that never notifies.
     */
    @Test
    @Timeout(300)
    void aFollowerThatCatchesUpWithTheLeadersLogDuringAnInstallGoesOn() throws Exception {
        var gated = new AtomicInteger(-1);
        var gateFrom = new java.util.concurrent.atomic.AtomicLong(Long.MAX_VALUE);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        // A follower lets requests into its log before the earlier ones are synced, up to a quarter of the log's queue
        // (M1-51). With a queue of four, only the first request enters it and the others wait outside, as they do behind
        // a long queue.
        try (var cluster = start(cut -> {}, gates(gated, gateFrom, entered, release), properties -> {
            installing(properties);
            org.apache.ratis.server.RaftServerConfigKeys.Log.setQueueElementLimit(properties, 4);
        })) {
            try {
                int leader = cluster.awaitLeader();
                int lagging = (leader + 1) % PointFaultCluster.VOTERS;
                int other = (leader + 2) % PointFaultCluster.VOTERS;
                var follower = cluster.nodes().get(lagging);
                write(cluster, leader, 1, 5);
                awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
                var reached = new java.util.concurrent.atomic.AtomicBoolean();
                follower.onInstallStep(step -> {
                    if (step == FollowerInstall.Step.PUBLISHED && !reached.get()) {
                        // The held requests enter the log now, before the answer.
                        release.countDown();
                        long first = lowestSegmentStart(cluster.voterRoot(leader));
                        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                        boolean passed = false;
                        while (System.nanoTime() < until && !passed) {
                            Thread.sleep(20);
                            passed = lastLogIndex(follower) >= first;
                        }
                        System.out.println("Published, leader's first entry " + first + ": " + follower.raftStateSummary()
                                + " | " + cluster.nodes().get(leader).raftStateSummary());
                        reached.set(passed);
                    }
                });

                // Fill the segment, so that the leader starts a new one a few entries after the held one. The leader has
                // only about eight requests under way to a follower, and the log can grow by no more than those.
                write(cluster, leader, 6, 3, 3500);
                awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
                // The first entry is held in its sync, and the requests after it wait for it outside the log.
                long before = follower.logProgress().flushed();
                gateFrom.set(before + 1);
                gated.set(lagging);
                int next = 9;
                while (segmentStarts(cluster.voterRoot(leader)).getLast() <= before + 1) {
                    write(cluster, leader, next++, 1, 3500);
                }
                assertTrue(entered.await(30, TimeUnit.SECONDS), "the follower's log sync is held");
                write(cluster, leader, next, 12, 100);
                next += 12;
                var base = cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
                await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > before + 1,
                        "the leader purges the held entry");
                awaitApplied(cluster.nodes().get(other), base.getIndex());
                System.out.println("Held at " + (before + 1) + ": " + cluster.nodes().get(leader).raftStateSummary());
                // A new connection makes the leader fall back to what the follower acknowledged.
                isolated.set(lagging);
                Thread.sleep(1000);
                isolated.set(-1);

                await(reached::get, "the log passes the leader's first entry before the answer");
                write(cluster, leader, next, 20);
                long target = cluster.nodes().get(leader).logProgress().committed();
                await(() -> follower.logProgress().applied() >= target, "the follower goes on after the install");
                System.out.println("After the install: " + follower.raftStateSummary());
                assertTrue(follower.reloadsStarted() > 0, "Ratis consumed the answer");
                assertTrue(follower.health().serving(), follower.health().toString());
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * M1-51: a follower takes entries into its log behind a held sync, and the leader purges some of them. It must not
     * count them before their sync. If they are lost, the follower installs a base; otherwise it needs none.
     */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(300)
    void aFollowerWithUnsyncedEntriesThatTheLeaderPurgedGoesOn(boolean lost) throws Exception {
        var gated = new AtomicInteger(-1);
        var gateFrom = new java.util.concurrent.atomic.AtomicLong(Long.MAX_VALUE);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        try (var cluster = start(cut -> {}, gates(gated, gateFrom, entered, release))) {
            try {
                int leader = cluster.awaitLeader();
                int lagging = (leader + 1) % PointFaultCluster.VOTERS;
                var node = cluster.nodes().get(leader);
                var follower = cluster.nodes().get(lagging);
                write(cluster, leader, 1, 5);
                write(cluster, leader, 6, 3, 3500);
                awaitApplied(follower, node.logProgress().committed());
                await(() -> follower.logProgress().flushed() == node.logProgress().flushed(), "all is synced");
                long before = follower.logProgress().flushed();
                gateFrom.set(before + 1);
                gated.set(lagging);
                int next = 9;
                while (segmentStarts(cluster.voterRoot(leader)).getLast() <= before + 1) {
                    write(cluster, leader, next++, 1, 3500);
                }
                assertTrue(entered.await(30, TimeUnit.SECONDS), "the follower's log sync is held");
                write(cluster, leader, next, 12, 100);
                next += 12;
                node.takeCheckpoint(30).orElseThrow();
                await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > before + 1,
                        "the leader purges the held entry");
                long end = node.logProgress().flushed();
                await(() -> lastLogIndex(follower) == end, "the follower's log holds what is not synced");
                // Several heartbeats, whose answers must not count the entries.
                Thread.sleep(1000);
                System.out.println("Unsynced after " + before + ": " + node.raftStateSummary());
                assertEquals(before, follower.logProgress().flushed());
                assertTrue(matches(node).contains(before), "nothing unsynced counts: " + node.raftStateSummary());

                if (!lost) {
                    release.countDown();
                    await(() -> matches(node).stream().allMatch(match -> match >= end), "the entries count once synced");
                    write(cluster, leader, next, 20);
                    awaitApplied(follower, node.logProgress().committed());
                    assertEquals(0, follower.reloadsStarted(), "no install");
                    return;
                }
                Path group;
                try (Stream<Path> groups = Files.list(cluster.voterRoot(lagging).resolve("raft"))) {
                    group = groups.filter(Files::isDirectory).findFirst().orElseThrow();
                }
                Path markFile = group.resolve(org.apache.ratis.server.raftlog.segmented.LogMark.FILE_NAME);
                byte[] mark = Files.readAllBytes(markFile);
                isolated.set(lagging);
                var closing = new java.util.concurrent.FutureTask<Void>(() -> {
                    follower.close();
                    return null;
                });
                Thread.ofPlatform().daemon().start(closing);
                Thread.sleep(500);
                release.countDown();
                closing.get(60, TimeUnit.SECONDS);
                isolated.set(-1);
                // As after a power loss: the log and the mark end with what was synced.
                long open = segmentStarts(cluster.voterRoot(lagging)).getLast();
                assertTrue(open <= before, "the held entry lies in the segment that was open: " + open);
                Path segment = group.resolve("current").resolve("log_inprogress_" + open);
                try (var channel = java.nio.channels.FileChannel.open(segment,
                        java.nio.file.StandardOpenOption.WRITE)) {
                    channel.truncate(LogMarks.end(segment, (int) (before - open + 1)));
                }
                Files.write(markFile, mark);
                assertEquals(before, LogMarks.lastEntry(group).getIndex());
                try (var again = restart(cluster, lagging)) {
                    write(cluster, leader, next, 20);
                    awaitApplied(again, node.logProgress().committed());
                    System.out.println("After the loss: " + again.raftStateSummary());
                    assertTrue(again.publishedBase().orElseThrow().getIndex() > before, "it installed a base");
                    assertTrue(again.health().serving(), again.health().toString());
                }
            } finally {
                release.countDown();
            }
        }
    }

    private static List<Long> matches(RatisPointNode leader) throws IOException {
        var match = java.util.regex.Pattern.compile("match=\\[([^\\]]*)]").matcher(leader.raftStateSummary());
        return match.find() ? Stream.of(match.group(1).split(", ")).map(Long::valueOf).toList() : List.of();
    }

    /** Holds the log syncs of the gated voter from the given entry on. */
    private static List<java.util.function.LongConsumer> gates(AtomicInteger gated,
            java.util.concurrent.atomic.AtomicLong from, java.util.concurrent.CountDownLatch entered,
            java.util.concurrent.CountDownLatch release) {
        var flushes = new java.util.ArrayList<java.util.function.LongConsumer>();
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            int voter = slot;
            flushes.add(index -> {
                if (voter == gated.get() && index >= from.get()) {
                    entered.countDown();
                    try {
                        release.await(200, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
        }
        return flushes;
    }

    private static long lastLogIndex(RatisPointNode node) throws IOException {
        var last = java.util.regex.Pattern.compile("last=\\(t:\\d+, i:(\\d+)\\)").matcher(node.raftStateSummary());
        return last.find() ? Long.parseLong(last.group(1)) : -1;
    }

    private static boolean waitsForQueuedWrites() {
        return Thread.getAllStackTraces().values().stream().flatMap(java.util.Arrays::stream)
                .anyMatch(frame -> frame.getMethodName().equals("awaitQueuedTasks"));
    }

    @Test
    @Timeout(300)
    void aCorruptOfferedImageIsRefusedUntilTheLeaderPublishesAGoodOne() throws Exception {
        int lagging;
        int other;
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            lagging = (leader + 1) % PointFaultCluster.VOTERS;
            other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            var corrupted = new AtomicInteger();
            lagPastAPurge(cluster, leader, lagging, other, 1,
                    () -> corrupted.set(corruptImages(cluster.voterRoot(leader))));
            assertTrue(corrupted.get() > 0, "the leader's image was damaged");
            await(() -> follower.installFailure().isPresent(), "the follower tries the damaged image");
            long before = follower.logProgress().applied();
            Thread.sleep(3_000);
            var failure = follower.installFailure().orElseThrow();
            assertTrue(failure.getMessage().contains("Digest mismatch"), failure.toString());
            assertTrue(Files.notExists(cluster.voterRoot(lagging).resolve("checkpoints")
                    .resolve(CheckpointPublisher.POINTER)), "nothing was published from the damaged image");
            assertTrue(follower.publishedBase().isEmpty());
            assertEquals(before, follower.logProgress().applied(), "the follower waits without applying");

            // The leader publishes a new, intact base; the waiting attempt then installs it.
            write(cluster, leader, 306, 10);
            long newBase = cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow().getIndex();
            long target = cluster.nodes().get(leader).logProgress().committed();
            awaitApplied(follower, target);
            assertTrue(follower.publishedBase().orElseThrow().getIndex() >= newBase,
                    "the follower installed the intact base");
            write(cluster, leader, 316, 10);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            for (var node : cluster.nodes()) {
                awaitApplied(node, committed);
            }
        }
        var expected = dump(newestGeneration(directory.resolve("point-" + other)));
        var actual = dump(newestGeneration(directory.resolve("point-" + lagging)));
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        assertEquals(withoutPosition(expected.get("default").get(hex("point-state"))),
                withoutPosition(actual.get("default").get(hex("point-state"))), "watermark and retry counter");
    }

    @Test
    @Timeout(300)
    void aFollowerThatLagsAgainAfterAnInstallInstallsAgain() throws Exception {
        int lagging;
        int other;
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            lagging = (leader + 1) % PointFaultCluster.VOTERS;
            other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            lagPastAPurge(cluster, leader, lagging, other);
            awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
            long first = follower.publishedBase().orElseThrow().getIndex();

            lagPastAPurge(cluster, leader, lagging, other, 400, () -> {});
            long target = cluster.nodes().get(leader).logProgress().committed();
            awaitApplied(follower, target);
            long second = follower.publishedBase().orElseThrow().getIndex();
            assertTrue(second > first, "a second install moved the base from " + first + " to " + second);
            write(cluster, leader, 800, 10);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            for (var node : cluster.nodes()) {
                awaitApplied(node, committed);
            }
            assertEquals(List.of(), InstallRecord.read(cluster.voterRoot(lagging)),
                    "both install positions were retired");
        }
        var expected = dump(newestGeneration(directory.resolve("point-" + other)));
        var actual = dump(newestGeneration(directory.resolve("point-" + lagging)));
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        assertEquals(withoutPosition(expected.get("default").get(hex("point-state"))),
                withoutPosition(actual.get("default").get(hex("point-state"))), "watermark and retry counter");
    }

    /**
     * Crash matrix row "delay final publication of local S until after follower installation at a later S and
     * purge" (M1-02f1). The follower's own publication of its prefix is held before its pointer switch while the
     * other voters purge past it and it is notified to install. The install waits for the held publication without holding a
     * lock (ADR 0009 decision A6), so it cannot finish first. After the release the local base is published, then the
     * install publishes the later base, and neither the live pointer nor a restart over the retained log goes back to
     * the local base.
     */
    @Test
    @Timeout(300)
    void aLocalPublicationHeldAcrossAnInstallNeverLowersTheBase() throws Exception {
        var holdSlot = new AtomicInteger(-1);
        var held = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var heldOn = new java.util.concurrent.atomic.AtomicReference<String>();
        CheckpointPublisher.Hook hook = cut -> {
            int slot = holdSlot.get();
            String thread = Thread.currentThread().getName();
            if (slot >= 0 && cut == CheckpointPublisher.Cut.POINTER_STAGED && thread.startsWith("point-" + slot + "@")
                    && heldOn.compareAndSet(null, thread)) {
                held.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while held", e);
                }
            }
        };
        int lagging;
        long localBase;
        long installed;
        org.apache.ratis.protocol.RaftGroup group;
        ByteString incarnation;
        var background = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var cluster = start(hook)) {
            group = cluster.group();
            incarnation = cluster.incarnation();
            int leader = cluster.awaitLeader();
            lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            var follower = cluster.nodes().get(lagging);
            write(cluster, leader, 1, 5);
            awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
            isolated.set(lagging);
            localBase = follower.logProgress().applied();
            long followerFlushed = follower.logProgress().flushed();

            holdSlot.set(lagging);
            var local = background.submit(() -> follower.takeCheckpoint(120));
            assertTrue(held.await(30, TimeUnit.SECONDS), "the follower's local publication reaches the hold");
            System.out.printf("Held the local publication of %d on %s%n", localBase, heldOn.get());

            write(cluster, leader, 6, 300);
            awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
            await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1
                    && lowestSegmentStart(cluster.voterRoot(other)) > followerFlushed + 1,
                    "both other voters purge past the isolated follower");
            isolated.set(-1);

            String installThread = "point-install-point-" + lagging;
            await(() -> blocked(installThread), "the install attempt waits behind the held local publication");
            Thread.sleep(2_000);
            System.out.println("The install attempt waits at " + waitingAt(installThread));
            assertEquals(0, follower.reloadsStarted(), "nothing was installed while the local publication was held");
            assertTrue(follower.publishedBase().isEmpty(), "nothing was published while the local publication was held");
            assertTrue(blocked(installThread), "the install attempt is still waiting");

            release.countDown();
            var localResult = local.get(60, TimeUnit.SECONDS);
            assertTrue(localResult.orElseThrow().getIndex() >= localBase, "the held local publication completed");

            long target = cluster.nodes().get(leader).logProgress().committed();
            await(() -> {
                var failure = follower.installFailure();
                if (failure.isPresent()) {
                    throw new AssertionError("the install attempt failed", failure.get());
                }
                return follower.logProgress().applied() >= target;
            }, "the follower installs after the release and catches up to " + target);
            assertTrue(follower.reloadsStarted() > 0, "the follower installed");
            installed = follower.publishedBase().orElseThrow().getIndex();
            assertTrue(installed > localBase, "the installed base " + installed + " is above the local " + localBase);
        } finally {
            release.countDown();
            background.shutdownNow();
        }
        try (var publisher = LocalCheckpoints.openPublisher(directory.resolve("point-" + lagging).resolve("checkpoints"),
                group, incarnation)) {
            long pointer = publisher.current().orElseThrow().index();
            assertTrue(pointer >= installed, "the pointer names the installed base or a later one, not the local one: "
                    + pointer);
        }
        try (var restarted = RatisPointNode.recover(directory.resolve("point-" + lagging),
                RaftPeerId.valueOf("point-" + lagging), group, incarnation)) {
            assertTrue(restarted.restoredFrom().orElseThrow().getIndex() >= installed,
                    "a restart over the retained log uses the installed base or a later one, never the local one");
        }
    }

    /** The innermost project frames of a thread, which show the monitor it waits for. */
    private static String waitingAt(String threadName) {
        return Thread.getAllStackTraces().entrySet().stream().filter(e -> e.getKey().getName().equals(threadName))
                .findFirst().map(e -> java.util.Arrays.stream(e.getValue())
                        .filter(f -> f.getClassName().startsWith("io.github.hisardb")).limit(3)
                        .map(f -> f.getClassName().substring(f.getClassName().lastIndexOf('.') + 1) + "."
                                + f.getMethodName() + ":" + f.getLineNumber())
                        .collect(java.util.stream.Collectors.joining(" < ")))
                .orElse("(no such thread)");
    }

    /**
     * Whether the thread waits inside the state machine: blocked on a lock, or, since ADR 0009 decision A6, waiting for
     * a pending publication without holding one. That wait looks from time to time whether the attempt is given up.
     */
    private static boolean blocked(String threadName) {
        return Thread.getAllStackTraces().entrySet().stream()
                .anyMatch(e -> e.getKey().getName().equals(threadName)
                        && java.util.EnumSet.of(Thread.State.BLOCKED, Thread.State.WAITING,
                                Thread.State.TIMED_WAITING).contains(e.getKey().getState())
                        && java.util.Arrays.stream(e.getValue())
                                .anyMatch(f -> f.getClassName().endsWith(".RatisPointStateMachine")));
    }

    /** Isolates a follower, lets the other two checkpoint and purge past it, and heals. Returns what it had flushed. */
    private long lagPastAPurge(PointFaultCluster cluster, int leader, int lagging, int other) throws Exception {
        return lagPastAPurge(cluster, leader, lagging, other, 1, () -> {});
    }

    @FunctionalInterface
    private interface Step {
        void run() throws Exception;
    }

    private long lagPastAPurge(PointFaultCluster cluster, int leader, int lagging, int other, int first,
            Step beforeHeal) throws Exception {
        var follower = cluster.nodes().get(lagging);
        write(cluster, leader, first, 5);
        awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
        isolated.set(lagging);
        long followerFlushed = follower.logProgress().flushed();
        write(cluster, leader, first + 5, 300);
        awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
        cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
        cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
        // Both, so that whichever of them leads after the heal no longer holds what the follower needs.
        await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1
                && lowestSegmentStart(cluster.voterRoot(other)) > followerFlushed + 1,
                "both other voters purge past the isolated follower");
        beforeHeal.run();
        isolated.set(-1);
        return followerFlushed;
    }

    /**
     * Flips a byte in every RocksDB options file of a voter's checkpoint images. Those files are copied into an
     * image, never linked to the live store, so the voter itself keeps working.
     */
    private static int corruptImages(Path voterRoot) throws IOException {
        int corrupted = 0;
        try (Stream<Path> files = Files.walk(voterRoot.resolve("checkpoints").resolve(CheckpointPublisher.IMAGES))) {
            for (Path file : files.filter(path -> path.getFileName().toString().startsWith("OPTIONS-")).toList()) {
                byte[] bytes = Files.readAllBytes(file);
                bytes[bytes.length / 2] ^= 0x20;
                Files.write(file, bytes);
                corrupted++;
            }
        }
        return corrupted;
    }

    private PointFaultCluster start() throws IOException {
        return start(cut -> {});
    }

    private PointFaultCluster start(CheckpointPublisher.Hook publisherHook) throws IOException {
        return start(publisherHook, List.of(index -> {}, index -> {}, index -> {}));
    }

    private PointFaultCluster start(CheckpointPublisher.Hook publisherHook,
            List<java.util.function.LongConsumer> beforeLogFlushes) throws IOException {
        return start(publisherHook, beforeLogFlushes, PointFollowerInstallIT::installing);
    }

    private PointFaultCluster start(CheckpointPublisher.Hook publisherHook,
            List<java.util.function.LongConsumer> beforeLogFlushes,
            java.util.function.Consumer<org.apache.ratis.conf.RaftProperties> settings) throws IOException {
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        return PointFaultCluster.start(directory, hooks, beforeLogFlushes, (sender, receiver) -> {
            int blocked = isolated.get();
            if (blocked < 0) {
                return true;
            }
            var id = RaftPeerId.valueOf("point-" + blocked);
            return !sender.equals(id) && !receiver.equals(id);
        }, settings, publisherHook);
    }

    /**
     * M1-35: a leader that was cut off returns with uncommitted entries that end above everything the group has, and
     * the group purged what it needs. It installs the group's base, drops those entries at a restart and then counts
     * toward a commit, with no help from the third voter or from later writes.
     */
    @Test
    @Timeout(300)
    void aFormerLeaderWhoseTailEndsAboveTheGroupsLogInstallsAndCommitsWithoutTheThirdVoter() throws Exception {
        try (var cluster = start()) {
            var tail = strandedTail(cluster, false);
            var node = cluster.nodes().get(tail.leader());
            long base = node.publishedBase().orElseThrow().getIndex();
            assertTrue(tail.end() > node.logProgress().flushed(), "the tail ends above the group's log");
            cluster.nodes().get(3 - tail.old() - tail.leader()).close();
            isolated.set(-1);
            var follower = cluster.nodes().get(tail.old());
            await(() -> follower.health().stopped(), "the former leader stops after the publication");
            assertEquals(RatisPointStateMachine.INSTALL_DROPS_LOG_TAIL, follower.health().reason());
            follower.close();
            try (var again = restart(cluster, tail.old())) {
                assertEquals(base, again.restoredFrom().orElseThrow().getIndex());
                // Without a majority the group's leader stepped down. Either voter can win now, with the other's vote: the
                // restarted one too when the base reaches the end of the group's log.
                await(() -> {
                    if (!node.isLeader() && !again.isLeader()) {
                        return false;
                    }
                    try {
                        write(cluster, again.isLeader() ? again : node, 5_000, 1, 100);
                        return true;
                    } catch (io.grpc.StatusRuntimeException noLeaderYet) {
                        return false;
                    }
                }, "a write commits with two voters");
                long committed = node.logProgress().committed();
                await(() -> again.logProgress().applied() >= committed, "the restarted voter follows");
                assertTrue(again.health().serving(), () -> again.health().toString());
            }
        }
    }

    /**
     * M1-35: the tail ends exactly at the installed base, and the voter stops between the publication and the answer.
     * The restart drops the tail. The restart's own rules are checked on the same files: only the install record
     * explains the contradiction, and a committed entry in the tail refuses it.
     */
    @Test
    @Timeout(300)
    void aRestartDropsATailThatContradictsTheInstalledBaseAtItsEnd() throws Exception {
        SteadyLeader.run(directory, attempt -> {
            directory = attempt;
            isolated.set(-1);
            dropATailThatEndsAtTheBase();
        });
    }

    private void dropATailThatEndsAtTheBase() throws Exception {
        try (var cluster = start()) {
            var tail = strandedTail(cluster, true);
            var node = cluster.nodes().get(tail.leader());
            var published = node.publishedBase().orElseThrow();
            assertEquals(tail.end(), published.getIndex(), "the base lies at the end of the tail");
            var follower = cluster.nodes().get(tail.old());
            var reached = new java.util.concurrent.CountDownLatch(1);
            follower.onInstallStep(step -> {
                if (step == FollowerInstall.Step.PUBLISHED) {
                    reached.countDown();
                    Thread.sleep(100_000);
                }
            });
            isolated.set(-1);
            assertTrue(reached.await(60, TimeUnit.SECONDS), "the base is published");
            follower.close();

            var root = cluster.voterRoot(tail.old());
            var base = new PointRecoveryWitness.Position(published.getTerm(), published.getIndex());
            var witnesses = new java.util.ArrayList<>(PointRecoveryWitness.load(root, cluster.incarnation()));
            witnesses.add(base);
            var size = SizeInBytes.valueOf("4MB");
            var raft = root.resolve("raft");
            assertEquals(java.util.List.of(base), InstallRecord.read(root));
            assertFalse(RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size, witnesses, base,
                    java.util.List.of(base)).coveredSegments().isEmpty(), "every segment goes");
            var unexplained = org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
                    () -> RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size, witnesses, base,
                            java.util.List.of()));
            assertTrue(unexplained.getMessage().contains("disagrees with durably applied"), unexplained.getMessage());
            // A base inside the tail replaces it as well, unless an entry of the tail was applied.
            var inside = new PointRecoveryWitness.Position(base.term(), base.index() - 5);
            var older = new java.util.ArrayList<>(PointRecoveryWitness.load(root, cluster.incarnation()));
            older.removeIf(position -> position.index() > inside.index());
            older.add(inside);
            assertFalse(RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size, older, inside,
                    java.util.List.of(inside)).coveredSegments().isEmpty());
            older.add(new PointRecoveryWitness.Position(tail.term(), tail.end()));
            var committed = org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
                    () -> RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size, older, inside,
                            java.util.List.of(inside)));
            assertTrue(committed.getMessage().contains("by an applied position after the base"), committed.getMessage());
            checkContradictionRules(cluster, raft, tail, base, inside);

            try (var again = restart(cluster, tail.old())) {
                assertEquals(base.index(), again.restoredFrom().orElseThrow().getIndex());
                write(cluster, tail.leader(), 5_000, 5);
                long target = node.logProgress().committed();
                await(() -> again.logProgress().applied() >= target, "the restarted voter follows");
            }
        }
    }

    /** The rest of the restart's rules for a contradicting log, on copies of the stopped voter's log. */
    private void checkContradictionRules(PointFaultCluster cluster, java.nio.file.Path raft, Tail tail,
            PointRecoveryWitness.Position base, PointRecoveryWitness.Position inside) throws Exception {
        var size = SizeInBytes.valueOf("4MB");
        // An earlier base that an unfinished start left behind contradicts the log as well (the review's fault 1).
        var both = java.util.List.of(inside, base);
        assertFalse(RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size, both, base,
                java.util.List.of(base)).coveredSegments().isEmpty());
        // The log cannot hold a committed position after it contradicts one.
        var agreeing = java.util.List.of(inside, new PointRecoveryWitness.Position(tail.term(), base.index()));
        refused("contradicts an earlier one", cluster, raft, agreeing, agreeing.getLast());
        // The log's own metadata says that index 1 is committed.
        var early = new PointRecoveryWitness.Position(base.term(), 1);
        refused("by the commit index in the log", cluster, raft, java.util.List.of(early), early);

        // An applied configuration entry in the tail. One from a notification has no term and says nothing.
        var copy = directory.resolve("contradiction-copy");
        copyTree(raft, copy);
        var file = copy.resolve(cluster.group().getGroupId().getUuid().toString()).resolve("current/raft-meta.conf");
        var configuration = org.apache.ratis.proto.RaftProtos.LogEntryProto.parseFrom(java.nio.file.Files.readAllBytes(file));
        java.nio.file.Files.write(file, configuration.toBuilder().setTerm(tail.term()).setIndex(base.index()).build()
                .toByteArray());
        refused("by the applied configuration", cluster, copy, java.util.List.of(base), base);
        java.nio.file.Files.write(file, configuration.toBuilder().setTerm(0).setIndex(base.index() + 500).build()
                .toByteArray());
        var accepted = RatisLogRecovery.verify(copy, cluster.group(), cluster.incarnation(), size,
                java.util.List.of(base), base, java.util.List.of(base));
        assertEquals(base.index(), accepted.replayThroughIndex(), "the fence ignores the leader's configuration index");

        // A stop inside the removal leaves a shorter log, which the next start accepts and removes.
        int segments = accepted.coveredSegments().size();
        for (int left = segments; left > 0; left--) {
            var again = RatisLogRecovery.verify(copy, cluster.group(), cluster.incarnation(), size,
                    java.util.List.of(base), base, java.util.List.of(base));
            assertEquals(left, again.coveredSegments().size());
            java.nio.file.Files.delete(again.coveredSegments().getFirst());
        }
    }

    private static void refused(String reason, PointFaultCluster cluster, java.nio.file.Path raft,
            java.util.List<PointRecoveryWitness.Position> witnesses, PointRecoveryWitness.Position base) {
        var failure = org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
                () -> RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), SizeInBytes.valueOf("4MB"),
                        witnesses, base, java.util.List.of(base)));
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }

    private static void copyTree(java.nio.file.Path from, java.nio.file.Path to) throws java.io.IOException {
        try (var paths = java.nio.file.Files.walk(from)) {
            for (var path : (Iterable<java.nio.file.Path>) paths::iterator) {
                java.nio.file.Files.copy(path, to.resolve(from.relativize(path).toString()));
            }
        }
    }

    /**
     * M1-35: the configuration that came with the notification names an entry of the leader that never committed. That
     * leader is lost. The restarted voter leads the rest of the group, whose log ends below that index, and serves.
     */
    @Test
    @Timeout(300)
    void aRestartedVoterServesAlthoughTheNotifyingLeadersConfigurationEntryIsLost() throws Exception {
        var cut = java.util.concurrent.ConcurrentHashMap.<RaftPeerId>newKeySet();
        var mute = new java.util.concurrent.atomic.AtomicReference<RaftPeerId>();
        java.util.function.BiPredicate<RaftPeerId, RaftPeerId> open =
                (from, to) -> !cut.contains(from) && !cut.contains(to) && !from.equals(mute.get());
        var hooks = java.util.List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        try (var cluster = PointFaultCluster.start(directory, hooks, java.util.List.of(i -> {}, i -> {}, i -> {}),
                open::test, PointFollowerInstallIT::installing, x -> {});
                var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            int old = cluster.awaitLeader();
            write(cluster, old, 1, 5);
            var follower = cluster.nodes().get(old);
            for (var node : cluster.nodes()) {
                awaitApplied(node, follower.logProgress().committed());
            }
            try (var rpc = cluster.rpc(old)) {
                cut.add(cluster.peerId(old));
                strand(cluster, pool, rpc, 1_000, 80);
            }
            int leader = cluster.awaitLeaderExcluding(old);
            int other = 3 - old - leader;
            var node = cluster.nodes().get(leader);
            var third = cluster.nodes().get(other);
            write(cluster, leader, 100, 12, 3_500);
            await(() -> {
                node.takeCheckpoint(30);
                Thread.sleep(300);
                return node.publishedBase().orElseThrow().getIndex() == lastLogIndex(node)
                        && lastLogIndex(third) == lastLogIndex(node);
            }, "a base at the end of both logs");
            long end = lastLogIndex(node);
            try (var rpc = cluster.rpc(leader)) {
                cut.add(cluster.peerId(other));
                strand(cluster, pool, rpc, 7_000, 20);
            }
            cut.remove(cluster.peerId(old));
            await(() -> follower.health().stopped(), "the voter publishes the base and stops");
            assertEquals(RatisPointStateMachine.INSTALL_DROPS_LOG_TAIL, follower.health().reason());
            follower.close();
            node.close();
            var file = cluster.voterRoot(old).resolve("raft").resolve(cluster.group().getGroupId().getUuid().toString())
                    .resolve("current/raft-meta.conf");
            var named = org.apache.ratis.proto.RaftProtos.LogEntryProto.parseFrom(java.nio.file.Files.readAllBytes(file));
            assertEquals(0, named.getTerm(), "the configuration came with the notification");
            assertTrue(named.getIndex() > end + 10, "it names a lost entry: " + named.getIndex() + " after " + end);

            // The third voter answers but does not campaign until the restarted one leads.
            mute.set(cluster.peerId(other));
            cut.clear();
            try (var again = RatisPointNode.recover(cluster.voterRoot(old), cluster.peerId(old), cluster.group(),
                    cluster.incarnation(), (t, i, c) -> {}, open::test, PointFollowerInstallIT::installing)) {
                await(() -> again.raftStateSummary().contains("role=LEADER"), "the restarted voter leads");
                mute.set(null);
                await(() -> {
                    try (var rpc = new PointFaultCluster.Rpc(again, PointFaultCluster.CLOCK)) {
                        rpc.stub().withDeadlineAfter(2, TimeUnit.SECONDS).put(cluster.put(
                                ByteString.copyFromUtf8("later"), ByteString.copyFromUtf8("v"), 9_000));
                        return true;
                    } catch (io.grpc.StatusRuntimeException notYet) {
                        return false;
                    }
                }, "a write commits: " + again.raftStateSummary());
                assertTrue(again.logProgress().committed() < named.getIndex(), "the group is still below that index");
            }
        }
    }

    /** Sends writes that a cut-off leader appends and never commits, and waits until they have failed. */
    private static void strand(PointFaultCluster cluster, java.util.concurrent.ExecutorService pool,
            PointFaultCluster.Rpc rpc, int from, int count) throws Exception {
        var sent = new java.util.ArrayList<java.util.concurrent.Future<?>>();
        for (int i = 0; i < count; i++) {
            int suffix = from + i;
            sent.add(pool.submit(() -> rpc.stub().withDeadlineAfter(2, TimeUnit.SECONDS).put(cluster.put(
                    ByteString.copyFromUtf8("lost"), ByteString.copyFromUtf8("v"), suffix))));
        }
        for (var one : sent) {
            org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.ExecutionException.class, one::get);
        }
    }

    private record Tail(int old, int leader, long term, long end) {}

    /**
     * Cuts the leader off with 80 entries that never commit. The others go on, publish a base and purge past the last
     * common entry. Their base lies below the end of the tail, or exactly at it with {@code toTheEnd}.
     */
    private Tail strandedTail(PointFaultCluster cluster, boolean toTheEnd) throws Exception {
        int old = cluster.awaitLeader();
        write(cluster, old, 1, 5);
        var stranded = cluster.nodes().get(old);
        long agreed = stranded.logProgress().committed();
        for (var node : cluster.nodes()) {
            awaitApplied(node, agreed);
        }
        isolated.set(old);
        try (var rpc = cluster.rpc(old); var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 80; i++) {
                int suffix = 1_000 + i;
                pool.submit(() -> rpc.stub().withDeadlineAfter(2, TimeUnit.SECONDS).put(cluster.put(
                        ByteString.copyFromUtf8("tail"), ByteString.copyFromUtf8("v"), suffix)));
            }
        }
        int leader = cluster.awaitLeaderExcluding(old);
        var node = cluster.nodes().get(leader);
        write(cluster, leader, 100, 12, 3_500);
        long end = lastLogIndex(stranded);
        assertTrue(end >= agreed + 60, "the cut-off leader appends its tail: " + stranded.raftStateSummary());
        // Ratis adds a metadata entry after most writes, so the last entries are written one by one, each once the log
        // has settled. A log that passes the end all the same needs another try.
        for (int n = 3_000; toTheEnd && settledIndex(node) < end; n++) {
            write(cluster, leader, n, 1, 10);
        }
        if (toTheEnd && node.logProgress().applied() != end) {
            throw new SteadyLeader.Moved("past the end of the tail, " + end + " (the group's log is at "
                    + node.logProgress().applied() + ")");
        }
        node.takeCheckpoint(30).orElseThrow();
        await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > agreed + 1, "the group purges the common entries");
        long term = stranded.logProgress().flushed() == end ? termOfLast(stranded) : -1;
        return new Tail(old, leader, term, end);
    }

    /** The last applied entry, once the log has had no new one for 100 ms and all of it is applied. */
    private static long settledIndex(RatisPointNode node) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        long last = -1;
        int same = 0;
        while (same < 5) {
            assertTrue(System.nanoTime() < until, "the log settles: " + node.raftStateSummary());
            Thread.sleep(20);
            long now = lastLogIndex(node);
            same = now == last && node.logProgress().applied() == now ? same + 1 : 0;
            last = now;
        }
        return last;
    }

    private static long termOfLast(RatisPointNode node) throws java.io.IOException {
        var last = java.util.regex.Pattern.compile("last=\\(t:(\\d+)").matcher(node.raftStateSummary());
        assertTrue(last.find());
        return Long.parseLong(last.group(1));
    }

    private RatisPointNode restart(PointFaultCluster cluster, int slot) throws java.io.IOException {
        return RatisPointNode.recover(cluster.voterRoot(slot), cluster.peerId(slot), cluster.group(),
                cluster.incarnation(), (term, index, command) -> {}, (from, to) -> true,
                PointFollowerInstallIT::installing);
    }

    /**
     * M1-35: the voter knows entries after the offered base to be committed and still applies them. It installs the
     * base, replays the rest from its own log and equals a healthy voter. A leader with a stale view of the voter sends
     * such a notification; here the test sends it in the leader's name.
     */
    @Test
    @Timeout(300)
    void aFollowerWhoseLogIsCommittedPastTheOfferReplaysTheRestAfterTheInstall() throws Exception {
        var adopted = new java.util.concurrent.CountDownLatch(1);
        int behind;
        int healthy;
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            behind = (leader + 1) % PointFaultCluster.VOTERS;
            healthy = (leader + 2) % PointFaultCluster.VOTERS;
            var node = cluster.nodes().get(leader);
            var follower = cluster.nodes().get(behind);
            write(cluster, leader, 1, 5);
            awaitApplied(follower, node.logProgress().committed());
            // Outside the monitor that the install needs, so that the two do not compete for it.
            follower.machine().beforeApply(() -> {
                try {
                    adopted.await(100, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            write(cluster, leader, 100, 12, 3_500);
            long base = node.takeCheckpoint(30).orElseThrow().getIndex();
            write(cluster, leader, 200, 40, 10);
            long committed = node.logProgress().committed();
            await(() -> follower.logProgress().committed() >= committed, "the follower knows the commit index");
            long needed = lowestSegmentStart(cluster.voterRoot(leader));
            var skippedPast = new java.util.concurrent.atomic.AtomicBoolean();
            follower.onInstallStep(step -> {
                if (step == FollowerInstall.Step.PUBLISHED) {
                    // The updater runs past the offer before the answer.
                    adopted.countDown();
                    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    long offered = follower.machine().installTarget().getIndex();
                    while (follower.machine().lastSkipped() <= offered && System.nanoTime() < until) {
                        Thread.sleep(20);
                    }
                    skippedPast.set(follower.machine().lastSkipped() > offered);
                }
            });
            assertTrue(follower.logProgress().applied() < needed - 1, "the follower has not applied what the leader needs");
            follower.machine().repeatInstallNotification(
                    org.apache.ratis.server.protocol.TermIndex.valueOf(1, needed));
            boolean offerAdopted = adopted.await(90, TimeUnit.SECONDS);
            adopted.countDown(); // Lets the updater go in any case, so that a failure can close the cluster.
            assertTrue(offerAdopted, "the voter adopts the offer");
            await(() -> follower.reloadsStarted() > 0 || follower.health().stopped(), "the voter reloads");
            assertTrue(skippedPast.get(), "an entry beyond the offer was skipped");
            assertTrue(base < committed);
            write(cluster, leader, 300, 20, 10);
            long target = node.logProgress().committed();
            for (var voter : cluster.nodes()) {
                awaitApplied(voter, target);
            }
            assertTrue(follower.health().serving(), () -> follower.health().toString());
        }
        var expected = dump(newestGeneration(directory.resolve("point-" + healthy)));
        var actual = dump(newestGeneration(directory.resolve("point-" + behind)));
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        assertEquals(withoutPosition(expected.get("default").get(hex("point-state"))),
                withoutPosition(actual.get("default").get(hex("point-state"))), "watermark and retry counter");
    }

    /** M1-35: the second look at the log, when Ratis consumes the answer, stops the voter before its log moves. */
    @Test
    @Timeout(300)
    void aVoterWhoseLogContradictsTheBaseOnlyWhenRatisConsumesTheAnswerStopsAndRestarts() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int behind = (leader + 1) % PointFaultCluster.VOTERS;
            write(cluster, leader, 1, 5);
            var follower = cluster.nodes().get(behind);
            awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
            isolated.set(behind);
            write(cluster, leader, 100, 12, 3_500);
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > follower.logProgress().flushed() + 1,
                    "the leader purges what the follower needs");
            // The follower's own looks pass. The one from pause() finds another term.
            follower.machine().useDivisionLog(new RatisPointStateMachine.DivisionLog() {
                @Override
                public org.apache.ratis.server.protocol.TermIndex at(long index) {
                    boolean consuming = java.util.Arrays.stream(Thread.currentThread().getStackTrace())
                            .anyMatch(frame -> frame.getMethodName().equals("pause"));
                    return consuming ? org.apache.ratis.server.protocol.TermIndex.valueOf(9, index) : null;
                }

                @Override
                public long committed() {
                    return 0;
                }
            });
            isolated.set(-1);
            await(() -> follower.health().stopped(), "the voter stops");
            assertEquals(RatisPointStateMachine.INSTALL_DROPS_LOG_TAIL, follower.health().reason());
            var stopped = follower.logProgress();
            write(cluster, leader, 200, 10);
            Thread.sleep(2_000);
            assertEquals(stopped, follower.logProgress(), "nothing moves its log");
            assertEquals(0, follower.reloadsStarted());
            follower.close();
            try (var again = restart(cluster, behind)) {
                long target = cluster.nodes().get(leader).logProgress().committed();
                await(() -> again.logProgress().applied() >= target, "the restarted voter follows");
            }
        }
    }

    private static void installing(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        // Several voters share this JVM: a fail stop fences instead of ending the test run.
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 100);
        properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 100);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    }

    private static String withoutPosition(String markerHex) {
        return markerHex.substring(0, 40) + markerHex.substring(72);
    }

    private static String hex(String ascii) {
        return PointStoreInspection.hex(ascii);
    }

    /** The generation that holds the voter's latest state: the newest by name order of creation time. */
    private static Path newestGeneration(Path voterRoot) throws IOException {
        var all = generations(voterRoot);
        Path newest = all.get(0);
        for (Path candidate : all) {
            if (Files.getLastModifiedTime(candidate).compareTo(Files.getLastModifiedTime(newest)) > 0) {
                newest = candidate;
            }
        }
        return newest;
    }

    private static List<Path> generations(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            return entries.filter(path -> path.getFileName().toString().equals("points")
                    || path.getFileName().toString().startsWith("points-replay-")).toList();
        }
    }

    private static Map<String, Map<String, String>> dump(Path generation) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        readStore(generation, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HexFormat.of().formatHex(iterator.key()),
                                HexFormat.of().formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                result.put(names[i], entries);
            }
        });
        return result;
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        write(cluster, leader, first, count, 100);
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count, int valueBytes)
            throws Exception {
        write(cluster, cluster.nodes().get(leader), first, count, valueBytes);
    }

    private static void write(PointFaultCluster cluster, RatisPointNode leader, int first, int count, int valueBytes)
            throws Exception {
        try (var rpc = new PointFaultCluster.Rpc(leader, PointFaultCluster.CLOCK)) {
            for (int i = first; i < first + count; i++) {
                byte[] value = new byte[valueBytes];
                java.util.Arrays.fill(value, (byte) i);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i % 6))
                        .setValue(ByteString.copyFrom(value)).setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
                assertEquals(PutResponse.getDefaultInstance(),
                        rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
            }
        }
    }

    private static void awaitApplied(RatisPointNode node, long index) throws Exception {
        await(() -> node.logProgress().applied() >= index, "a voter applies index " + index);
    }

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        return segmentStarts(voterRoot).getFirst();
    }

    /** The first index of each log segment, in order. */
    private static List<Long> segmentStarts(Path voterRoot) throws IOException {
        Path current;
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            current = groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
        try (Stream<Path> files = Files.list(current)) {
            var starts = files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .map(m -> Long.valueOf(m.group(1) != null ? m.group(1) : m.group(2))).sorted().toList();
            assertFalse(starts.isEmpty(), "the log has a segment");
            return starts;
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
