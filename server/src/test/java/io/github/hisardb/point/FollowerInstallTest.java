package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import org.apache.ratis.proto.RaftProtos.FollowerInfoProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.proto.RaftProtos.ServerRpcProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The attempt bookkeeping of a follower install that has no reachable leader. */
class FollowerInstallTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(HexFormat.of().parseHex(
            "ff009b6fa72149c3a2057812b978887a"));

    @TempDir
    Path temp;

    private RaftGroup group;
    private RatisPointStateMachine machine;
    private CheckpointPublisher publisher;
    private FollowerInstall install;

    @BeforeEach
    void open() throws Exception {
        group = RaftGroup.valueOf(RaftGroupId.randomId(), PointFaultCluster.newPeers());
        var store = RocksPointStore.create(temp.resolve("points"), INCARNATION);
        machine = new RatisPointStateMachine(store, group, INCARNATION);
        publisher = LocalCheckpoints.createPublisher(temp.resolve("checkpoints"), group, INCARNATION, cut -> {});
        install = new FollowerInstall(machine, publisher, group, INCARNATION, RaftPeerId.valueOf("point-1"), temp,
                (term, index, command) -> {}, Duration.ofSeconds(2));
    }

    @AfterEach
    void close() throws Exception {
        install.close();
        // An attempt that still runs would write while the directory of the test is deleted.
        assertTrue(install.awaitEnded(System.nanoTime() + Duration.ofSeconds(10).toNanos()));
        machine.close();
        publisher.close();
    }

    @Test
    void notificationsDuringAnAttemptAttachToItAndAFailingFetchNeverFailsTheFuture() throws Exception {
        var first = install.notified(role("point-0"), TermIndex.valueOf(2, 100));
        var again = install.notified(role("point-0"), TermIndex.valueOf(2, 100));
        var later = install.notified(role("point-2"), TermIndex.valueOf(3, 150));
        assertSame(first, again);
        assertSame(first, later, "a newer offer attaches to the running attempt");
        // Nothing listens on the peer port, so every try fails and the attempt keeps trying.
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (install.lastFailure() == null && System.nanoTime() < until) {
            Thread.sleep(20);
        }
        assertNotNull(install.lastFailure(), "the attempt recorded why it is retrying");
        Thread.sleep(600);
        assertFalse(first.isDone(), "a failing attempt leaves the Ratis future pending instead of failing it");
        assertTrue(machine.appliedTermIndex().getIndex() < 100, "nothing was applied or installed");
    }

    @Test
    void aLeaderOutsideTheGroupIsNeverFetchedFrom() throws Exception {
        var future = install.notified(role("point-9"), TermIndex.valueOf(2, 100));
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (install.lastFailure() == null && System.nanoTime() < until) {
            Thread.sleep(20);
        }
        assertNotNull(install.lastFailure());
        assertTrue(install.lastFailure().getMessage().contains("not a peer of the group"),
                install.lastFailure().getMessage());
        assertFalse(future.isDone());
    }

    @Test
    void aFollowerThatAlreadyAppliedWhatTheLeaderNeedsAnswersWithItsOwnCheckpoint() throws Exception {
        Path root = temp.resolve("own");
        java.nio.file.Files.createDirectories(root);
        var store = RocksPointStore.create(root.resolve("points"), INCARNATION);
        var ownPublisher = LocalCheckpoints.createPublisher(root.resolve("checkpoints"), group, INCARNATION,
                cut -> {});
        var checkpoints = LocalCheckpoints.over(ownPublisher, store, group, INCARNATION);
        try (var own = new RatisPointStateMachine(store, group, INCARNATION, index -> {}, -1, checkpoints);
                var attempt = new FollowerInstall(own, ownPublisher, group, INCARNATION,
                        RaftPeerId.valueOf("point-1"), root, (term, index, command) -> {}, Duration.ofSeconds(2))) {
            own.notifyTermIndexUpdated(1, 0);
            own.applyTransaction(transaction(own, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            own.notifyTermIndexUpdated(1, 2);
            // The leader is outside the group, so any fetch would fail: the answer must come from the own prefix.
            var answer = attempt.notified(role("point-9"), TermIndex.valueOf(1, 3))
                    .get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(TermIndex.valueOf(1, 2), answer);
            assertEquals(2, ownPublisher.current().orElseThrow().index(), "the answer is a published base");
            assertEquals(java.util.List.of(new PointRecoveryWitness.Position(1, 2)), InstallRecord.read(root));
            assertThrows(RatisPointNode.UnavailableException.class, own::ensureReady,
                    "the node waits for the reload like after any install");
        } finally {
            ownPublisher.close();
        }
    }

    /**
     * The group has ended, and the leader does not know how far this follower is. Its image at the last entry of the
     * group answers: no image can cover the entries that it applied after that (ADR 0014 decision 2).
     */
    @Test
    void aFollowerThatAppliedMoreThanTheEndOfItsGroupAnswersWithTheImageAtTheEnd() throws Exception {
        Path root = temp.resolve("own");
        java.nio.file.Files.createDirectories(root);
        var store = RocksPointStore.create(root.resolve("points"), INCARNATION);
        var ownPublisher = LocalCheckpoints.createPublisher(root.resolve("checkpoints"), group, INCARNATION,
                cut -> {});
        var checkpoints = LocalCheckpoints.over(ownPublisher, store, group, INCARNATION);
        var range = new Ownership(1, ByteString.copyFrom(new byte[io.github.hisardb.placement.KeyspaceMap.DIGEST_BYTES]),
                SuccessionTest.GROUP.rangeId(), ByteString.EMPTY, null);
        try (var own = new RatisPointStateMachine(store, group, INCARNATION, index -> {}, -1, checkpoints);
                var attempt = new FollowerInstall(own, ownPublisher, group, INCARNATION,
                        RaftPeerId.valueOf("point-1"), root, (term, index, command) -> {}, Duration.ofSeconds(2))) {
            own.useOwnership(range, SuccessionTest.GROUP);
            own.notifyTermIndexUpdated(1, 0);
            own.applyTransaction(transaction(own, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100), range))).join();
            own.applyTransaction(transaction(own, 1, 2,
                    PointCommandCodec.encode(new PointCommand.Succeed(SuccessionTest.STEP), range))).join();
            own.notifyTermIndexUpdated(1, 3);
            own.notifyTermIndexUpdated(1, 4);
            var answer = attempt.notified(role("point-9"), TermIndex.valueOf(1, 3))
                    .get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(TermIndex.valueOf(1, 2), answer);
            assertEquals(2, ownPublisher.current().orElseThrow().index());
        } finally {
            ownPublisher.close();
        }
    }

    @Test
    void aTermChangeEndsAnAttemptThatPublishedNothing() throws Exception {
        var term = new java.util.concurrent.atomic.AtomicLong(2);
        install.useTerm(term::get);
        var first = install.notified(role("point-0"), TermIndex.valueOf(2, 100));
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (install.lastFailure() == null && System.nanoTime() < until) {
            Thread.sleep(20);
        }
        assertNotNull(install.lastFailure(), "the fetch from the unreachable leader failed");
        assertFalse(first.isDone(), "without a term change the attempt keeps trying");
        term.set(3);
        var ended = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> first.get(10, java.util.concurrent.TimeUnit.SECONDS));
        assertTrue(ended.getCause().getMessage().contains("term moved from 2 to 3"), ended.getCause().getMessage());
        var next = install.notified(role("point-2"), TermIndex.valueOf(3, 100));
        assertFalse(next == first, "the next notification starts a new attempt");
        assertFalse(machine.isFenced(), "nothing was published, so the node is not fenced");
    }

    /** Until the attempt ends this voter takes no entries, and a new leader may need it for a majority. */
    @Test
    void aTermChangeEndsAnAttemptThatWaitsForTheFetchOfAnotherVoter() throws Exception {
        var limits = ProcessLimits.single();
        install.useLimits(limits);
        var term = new java.util.concurrent.atomic.AtomicLong(2);
        install.useTerm(term::get);
        try (var other = limits.fetches().take(() -> false)) {
            var first = install.notified(role("point-0"), TermIndex.valueOf(2, 100));
            while (limits.fetches().waiting() < 1) {
                Thread.sleep(1);
            }
            assertFalse(machine.installTryRunning(), "the voter may capture meanwhile");
            assertFalse(first.isDone());
            term.set(3);
            var ended = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> first.get(10, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(ended.getCause().getMessage().contains("term moved from 2 to 3"), ended.getCause().getMessage());
            assertEquals(0, limits.fetches().waiting());
        }
        assertTrue(limits.idle());
        assertFalse(machine.isFenced());
    }

    /**
     * A follower that applied only what comes before the bootstrap has no base of its own, also when the leader misses
     * nothing more. It asks the leader, and does not look again and again without a pause.
     */
    @Test
    void aFollowerWithoutTheBootstrapFetches() throws Exception {
        for (int index = 0; index <= 5; index++) {
            machine.notifyTermIndexUpdated(1, index);
        }
        var term = new java.util.concurrent.atomic.AtomicLong(2);
        install.useTerm(term::get);
        var first = install.notified(role("point-0"), TermIndex.valueOf(2, 3));
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (install.lastFailure() == null && System.nanoTime() < until) {
            Thread.sleep(5);
        }
        assertNotNull(install.lastFailure(), "it asked");
        assertTrue(install.lastFailure().getMessage().contains("checkpoint transfer"),
                install.lastFailure().getMessage());
        term.set(3);
        assertThrows(java.util.concurrent.ExecutionException.class,
                () -> first.get(10, java.util.concurrent.TimeUnit.SECONDS));
    }

    /** The apply of one voter stands still. The others of its node still fetch. */
    @Test
    void aVoterThatStandsStillDoesNotKeepTheTurnToFetch() throws Exception {
        var limits = ProcessLimits.single();
        install.useLimits(limits);
        var release = new java.util.concurrent.CountDownLatch(1);
        var stands = new java.util.concurrent.CountDownLatch(1);
        try (var other = limits.fetches().take(() -> false)) {
            install.notified(role("point-0"), TermIndex.valueOf(2, 100));
            while (limits.fetches().waiting() < 1) {
                Thread.sleep(1);
            }
            Thread.ofPlatform().daemon().start(() -> {
                try (var _ = machine.holdSnapshotLock()) {
                    stands.countDown();
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            stands.await();
        }
        try {
            // The first in the queue gets the turn, cannot go on, and gives it back.
            var next = new java.util.concurrent.FutureTask<>(() -> {
                limits.fetches().take(() -> false).close();
                return true;
            });
            Thread.ofPlatform().daemon().start(next);
            assertTrue(next.get(10, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    /**
     * The same with a checkpoint that ended while the voter waited: to take its outcome needs the monitor that the apply
     * holds.
     */
    @Test
    void aVoterWithAFinishedCheckpointDoesNotKeepTheTurnEither() throws Exception {
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> {})) {
            var limits = ProcessLimits.single();
            own.machine.useLimits(limits);
            own.attempt.useLimits(limits);
            var release = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.CompletableFuture<TermIndex> attempt;
            try (var other = limits.fetches().take(() -> false)) {
                attempt = own.attempt.notified(role("point-0"), TermIndex.valueOf(2, 100));
                while (limits.fetches().waiting() < 1) {
                    Thread.sleep(1);
                }
                assertTrue(own.machine.requestCheckpoint());
                own.machine.takeSnapshot();
                while (own.publisher.current().isEmpty()) {
                    Thread.sleep(1);
                }
                // The outcome follows the publication at once, and nobody takes it.
                Thread.sleep(200);
                var stands = new java.util.concurrent.CountDownLatch(1);
                Thread.ofPlatform().daemon().start(() -> {
                    synchronized (own.machine) {
                        stands.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });
                stands.await();
            }
            try {
                var next = new java.util.concurrent.FutureTask<>(() -> {
                    limits.fetches().take(() -> false).close();
                    return true;
                });
                Thread.ofPlatform().daemon().start(next);
                assertTrue(next.get(10, java.util.concurrent.TimeUnit.SECONDS));
                assertFalse(attempt.isDone());
            } finally {
                release.countDown();
            }
        }
    }

    /** An attempt of a voter whose apply stands still ends with its term, because it holds the answer that Ratis waits for. */
    @Test
    void anAttemptEndsWithTheTermAlthoughTheApplyStandsStill() throws Exception {
        var limits = ProcessLimits.single();
        install.useLimits(limits);
        var term = new java.util.concurrent.atomic.AtomicLong(2);
        install.useTerm(term::get);
        var release = new java.util.concurrent.CountDownLatch(1);
        var stands = new java.util.concurrent.CountDownLatch(1);
        try (var other = limits.fetches().take(() -> false)) {
            var attempt = install.notified(role("point-0"), TermIndex.valueOf(2, 100));
            while (limits.fetches().waiting() < 1) {
                Thread.sleep(1);
            }
            Thread.ofPlatform().daemon().start(() -> {
                synchronized (machine) {
                    stands.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            stands.await();
            term.set(3);
            var ended = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> attempt.get(10, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(ended.getCause().getMessage().contains("term moved from 2 to 3"), ended.getCause().getMessage());
        } finally {
            release.countDown();
        }
    }

    /** The fetch asks the leader of the last notification, not the one from before the wait. */
    @Test
    void anAttemptThatWaitedFetchesFromTheNewestLeader() throws Exception {
        var limits = ProcessLimits.single();
        install.useLimits(limits);
        try (var other = limits.fetches().take(() -> false)) {
            install.notified(role("point-0"), TermIndex.valueOf(2, 100));
            while (limits.fetches().waiting() < 1) {
                Thread.sleep(1);
            }
            install.notified(role("point-9"), TermIndex.valueOf(2, 100));
        }
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (install.lastFailure() == null && System.nanoTime() < until) {
            Thread.sleep(5);
        }
        assertTrue(install.lastFailure().getMessage().contains("not a peer of the group"),
                install.lastFailure().getMessage());
    }

    @Test
    void anAnswerThatRatisNeverConsumesFailsStop() throws Exception {
        var stops = new java.util.concurrent.LinkedBlockingQueue<String>();
        try (var own = new OwnPrefix(Duration.ofMillis(500), (reason, cause) -> stops.add(reason))) {
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            String reason = stops.poll(10, java.util.concurrent.TimeUnit.SECONDS);
            assertNotNull(reason, "the node failed stop");
            assertTrue(reason.contains("did not consume the install answer"), reason);
            assertTrue(own.machine.isFenced());
        }
    }

    @Test
    void anAnswerThatRatisConsumesDoesNotFailStop() throws Exception {
        var stops = new java.util.concurrent.LinkedBlockingQueue<String>();
        try (var own = new OwnPrefix(Duration.ofMillis(500), (reason, cause) -> stops.add(reason))) {
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            // What the updater does once a later notification consumed the answer.
            own.machine.reinitialize();
            assertEquals(null, stops.poll(1500, java.util.concurrent.TimeUnit.MILLISECONDS),
                    "a consumed answer does not stop the node");
            assertFalse(own.machine.isFenced());
            own.machine.ensureReady();
        }
    }

    @Test
    void aReloadThatFailsAfterTheAnswerFailsStop() throws Exception {
        var stops = new java.util.concurrent.LinkedBlockingQueue<String>();
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> stops.add(reason))) {
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            // The base disappears between the answer and the reload.
            own.publisher.close();
            assertThrows(java.io.IOException.class, own.machine::reinitialize);
            String reason = stops.poll(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals("Reopening from the installed base failed", reason);
            // The retirement waits until Ratis has noted the failure, which it shows by closing the division.
            assertThrows(java.util.concurrent.TimeoutException.class,
                    () -> own.machine.awaitRefusedReload(() -> false, System.nanoTime()));
            own.machine.awaitRefusedReload(() -> true, System.nanoTime());
        }
    }

    @Test
    void aFenceWhileTheAnswerWaitsFailsStop() throws Exception {
        var stops = new java.util.concurrent.LinkedBlockingQueue<String>();
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> stops.add(reason))) {
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            // A failed Raft log fences the node and fails stop by itself (ADR 0005); the waiting answer then stops too.
            own.machine.notifyLogFailed(new java.io.IOException("disk"), null);
            assertEquals("Persistent Raft log failed", stops.poll(10, java.util.concurrent.TimeUnit.SECONDS));
            String reason = stops.poll(10, java.util.concurrent.TimeUnit.SECONDS);
            assertNotNull(reason);
            assertTrue(reason.contains("fenced or closed before Ratis consumed"), reason);
            // An answer that Ratis consumes only now changes nothing: no reload is due.
            assertThrows(IllegalStateException.class, own.machine::pause);
            own.machine.awaitRefusedReload(() -> false, System.nanoTime());
            // A reload that Ratis starts anyway on the fenced node stops it too.
            assertThrows(java.io.IOException.class, own.machine::reinitialize);
            assertEquals("A reload started on a fenced node", stops.poll(10, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    void aCloseByRatisWhileTheAnswerWaitsFailsStopButAnOrderlyCloseDoesNot() throws Exception {
        var stops = new java.util.concurrent.LinkedBlockingQueue<String>();
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> stops.add(reason))) {
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            own.machine.beginOrderlyClose();
            assertEquals(null, stops.poll(1500, java.util.concurrent.TimeUnit.MILLISECONDS),
                    "the node closing itself is not a fail stop");
        }
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> stops.add(reason))) {
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            // What Ratis does when it closes a failed division: it closes the state machine.
            own.machine.close();
            String reason = stops.poll(10, java.util.concurrent.TimeUnit.SECONDS);
            assertNotNull(reason, "a division closed under a pending answer fails stop");
            assertTrue(reason.contains("fenced or closed before Ratis consumed"), reason);
        }
    }

    /**
     * A leader that this follower keeps from a majority leads for about half a second only (M1-32), so the follower must
     * repeat its notification at once and as soon as it hears of a new leader, not at the next interval. Once Ratis has
     * paused the state machine, the answer is consumed and nothing is repeated.
     */
    @Test
    void aNewLeaderIsNamedAtOnceWhileAnAnswerWaits() throws Exception {
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> {})) {
            var reminded = new java.util.concurrent.LinkedBlockingQueue<Long>();
            var waiting = new Thread(() -> {
                try {
                    own.machine.awaitReload(own.machine.reloadsStarted(), TermIndex.valueOf(1, 2),
                            Duration.ofSeconds(60), Duration.ofSeconds(30), () -> reminded.add(System.nanoTime()));
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                }
            });
            waiting.start();
            try {
                assertNotNull(reminded.poll(5, java.util.concurrent.TimeUnit.SECONDS), "a known leader is named at once");
                assertEquals(null, reminded.poll(300, java.util.concurrent.TimeUnit.MILLISECONDS),
                        "nothing to repeat before the interval or a new leader");
                own.machine.notifyLeaderChanged(null, RaftPeerId.valueOf("point-9"));
                assertNotNull(reminded.poll(5, java.util.concurrent.TimeUnit.SECONDS),
                        "a new leader is named long before the interval of 30 seconds");
                assertEquals(null, reminded.poll(300, java.util.concurrent.TimeUnit.MILLISECONDS), "once per leader");
                own.machine.beginInstall(TermIndex.valueOf(1, 5));
                own.machine.adopted(TermIndex.valueOf(1, 5));
                own.machine.pause();
                assertFalse(own.machine.isFenced(), "paused for the reload of a pending install");
                own.machine.notifyLeaderChanged(null, RaftPeerId.valueOf("point-8"));
                assertEquals(null, reminded.poll(300, java.util.concurrent.TimeUnit.MILLISECONDS),
                        "nothing to repeat once Ratis paused for the reload");
            } finally {
                waiting.interrupt();
                waiting.join();
            }
        }
    }

    /**
     * The leader purged past the installed base while this follower still reloads from it, and notifies again (M1-37).
     * The first install is fine, so the next attempt waits instead of failing stop. It waits until the reload has
     * returned to Ratis, also after the new store serves: Ratis would forget a second reload that starts before.
     */
    @Test
    void aNotificationDuringTheReloadWaitsForItsEnd() throws Exception {
        for (var held : List.of(FollowerInstall.Step.RELOADING, FollowerInstall.Step.REOPENED)) {
            try (var reload = new HeldReload(held)) {
                var next = reload.own.attempt.notified(role("point-9"), TermIndex.valueOf(1, 50));
                assertEquals(null, reload.stops.poll(700, java.util.concurrent.TimeUnit.MILLISECONDS),
                        "the unfinished reload belongs to the first install, held at " + held);
                assertFalse(triedAgain(reload.own), "no try before the reload ends, held at " + held);
                reload.finish();
                // The notifying leader is not a peer here, so the second attempt starts, fails and goes on trying.
                for (int waited = 0; !triedAgain(reload.own) && waited < 1_000; waited++) {
                    Thread.sleep(10);
                }
                assertTrue(triedAgain(reload.own), "the second attempt starts once the reload ended");
                assertFalse(next.isDone());
                assertFalse(reload.own.machine.isFenced());
                assertEquals(TermIndex.valueOf(1, 2), reload.own.machine.getLastAppliedTermIndex());
            }
        }
    }

    private static boolean triedAgain(OwnPrefix own) {
        var failure = own.attempt.lastFailure();
        return failure != null && "The notifying leader is not a peer of the group".equals(failure.getMessage());
    }

    /** Ratis refuses the appends of a new leader while an attempt is open, so the waiting attempt ends for it (M1-37). */
    @Test
    void anAttemptThatWaitsForAReloadEndsWhenTheTermMoves() throws Exception {
        try (var reload = new HeldReload(FollowerInstall.Step.RELOADING)) {
            var term = new java.util.concurrent.atomic.AtomicLong(1);
            reload.own.attempt.useTerm(term::get);
            var next = reload.own.attempt.notified(role("point-9"), TermIndex.valueOf(1, 50));
            assertThrows(java.util.concurrent.TimeoutException.class,
                    () -> next.get(300, java.util.concurrent.TimeUnit.MILLISECONDS));
            term.set(2);
            var ended = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> next.get(10, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(ended.getMessage().contains("The term moved from 1 to 2"), ended::getMessage);
            assertTrue(reload.own.machine.isInstalling(), "the reload still runs");
            reload.finish();
            assertFalse(reload.own.machine.isFenced(), "the first install completes");
        }
    }

    /** An answered install whose reload runs on a thread of its own, as in Ratis, and is held at a step. */
    private final class HeldReload implements AutoCloseable {
        final java.util.concurrent.BlockingQueue<String> stops = new java.util.concurrent.LinkedBlockingQueue<>();
        final OwnPrefix own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> stops.add(reason));
        private final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.CompletableFuture<Void> reload;

        HeldReload(FollowerInstall.Step held) throws Exception {
            var reached = new java.util.concurrent.CountDownLatch(1);
            own.attempt.onStep(step -> {
                if (step == held) {
                    reached.countDown();
                    release.await();
                }
            });
            assertEquals(TermIndex.valueOf(1, 2), own.answer());
            own.machine.pause();
            reload = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    own.machine.reinitialize();
                } catch (java.io.IOException failed) {
                    throw new java.io.UncheckedIOException(failed);
                }
            });
            assertTrue(reached.await(10, java.util.concurrent.TimeUnit.SECONDS), "the reload reaches " + held);
        }

        void finish() throws Exception {
            release.countDown();
            reload.get(10, java.util.concurrent.TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            own.close();
        }
    }

    @Test
    void anAbortedAdoptionThatSkippedEntriesFailsStop() throws Exception {
        var stops = new java.util.concurrent.LinkedBlockingQueue<String>();
        try (var own = new OwnPrefix(Duration.ofSeconds(30), (reason, cause) -> stops.add(reason))) {
            own.machine.beginInstall(TermIndex.valueOf(1, 5));
            // The offered base covers this entry, so the store skips it.
            own.machine.notifyTermIndexUpdated(1, 3);
            own.machine.abortInstall();
            assertEquals("Entries were skipped for an install that did not complete",
                    stops.poll(10, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(own.machine.isFenced());
        }
    }

    /** A follower that applied its whole log and answers a notification from a checkpoint of its own prefix. */
    private final class OwnPrefix implements AutoCloseable {
        final RatisPointStateMachine machine;
        final CheckpointPublisher publisher;
        final FollowerInstall attempt;

        OwnPrefix(Duration reloadDeadline, FailStop failStop) throws Exception {
            Path root = temp.resolve("own-" + java.util.UUID.randomUUID());
            java.nio.file.Files.createDirectories(root);
            var store = RocksPointStore.create(root.resolve("points"), INCARNATION);
            publisher = LocalCheckpoints.createPublisher(root.resolve("checkpoints"), group, INCARNATION, cut -> {});
            var checkpoints = LocalCheckpoints.over(publisher, store, group, INCARNATION);
            machine = new RatisPointStateMachine(store, group, INCARNATION, index -> {}, -1, checkpoints);
            machine.useFailStop(failStop);
            attempt = new FollowerInstall(machine, publisher, group,
                    LocalCheckpoints.identity(group, INCARNATION), RaftPeerId.valueOf("point-1"), root,
                    (term, index, command) -> {}, Duration.ofSeconds(2), reloadDeadline);
            machine.useInstall(attempt);
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            machine.notifyTermIndexUpdated(1, 2);
        }

        TermIndex answer() throws Exception {
            return attempt.notified(role("point-9"), TermIndex.valueOf(1, 3)).get(10, java.util.concurrent.TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            try (machine) {
                publisher.close();
            }
        }
    }

    private static org.apache.ratis.statemachine.TransactionContext transaction(RatisPointStateMachine machine,
            long term, long index, ByteString command) {
        var data = org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(command.asReadOnlyByteBuffer());
        var entry = org.apache.ratis.proto.RaftProtos.LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                .setStateMachineLogEntry(org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto.newBuilder()
                        .setLogData(data)).build();
        return org.apache.ratis.statemachine.TransactionContext.newBuilder().setStateMachine(machine)
                .setServerRole(RaftPeerRole.FOLLOWER).setLogEntry(entry).build();
    }

    private RoleInfoProto role(String leader) {
        var peer = group.getPeers().iterator().next().getRaftPeerProto();
        return RoleInfoProto.newBuilder().setSelf(peer).setRole(RaftPeerRole.FOLLOWER)
                .setFollowerInfo(FollowerInfoProto.newBuilder().setLeaderInfo(ServerRpcProto.newBuilder()
                        .setId(org.apache.ratis.proto.RaftProtos.RaftPeerProto.newBuilder()
                                .setId(org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFromUtf8(leader)))))
                .build();
    }
}
