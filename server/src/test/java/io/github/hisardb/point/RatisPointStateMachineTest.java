package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CompletionException;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.statemachine.TransactionContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class RatisPointStateMachineTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);
    private static final RaftPeer VOTER = RaftPeer.newBuilder().setId("voter")
            .setAddress("127.0.0.1:12345").build();
    private static final RaftGroup GROUP = RaftGroup.valueOf(RaftGroupId.randomId(), VOTER);

    @TempDir
    private Path directory;

    @Test
    void unsupportedCommittedVersionFencesLaterDataAndMetadata() throws IOException {
        try (var machine = createMachine()) {
            assertThrows(RatisPointNode.UnavailableException.class, machine::ensureReady);
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            var reply = machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            assertEquals(PointResult.Ack.OK, assertInstanceOf(RatisPointStateMachine.LocalResult.class, reply).result());
            machine.ensureReady();

            byte[] unsupported = PointCommandCodec.encode(new PointCommand.Get(ByteString.copyFromUtf8("key")))
                    .toByteArray();
            unsupported[4] = 3;
            var badEntry = transaction(machine, 1, 2, ByteString.copyFrom(unsupported));
            assertInstanceOf(IOException.class, assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(badEntry).join()).getCause());
            machine.notifyTermIndexUpdated(2, 3);
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 2, 4, bootstrap)).join());
            assertEquals(1, machine.getLastAppliedTermIndex().getIndex());
            assertThrows(IOException.class, machine::ensureReady);
        }
    }

    @Test
    void unexpectedCommittedVoterChangeFencesTheConfigurationIndex() throws IOException {
        try (var machine = createMachine()) {
            machine.notifyTermIndexUpdated(1, 0);
            var different = RaftPeer.newBuilder(VOTER).setAddress("127.0.0.1:23456").build();
            machine.notifyConfigurationChanged(2, 1, RaftConfigurationProto.newBuilder()
                    .addPeers(different.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(2, 1);
            assertEquals(0, machine.getLastAppliedTermIndex().getIndex());
            assertThrows(IOException.class, machine::ensureReady);
            var health = machine.health();
            assertEquals(new RatisPointNode.Health(false, true,
                    "Committed configuration does not match the fixed voter group"), health, "class B fails stop");
        }
    }

    @Test
    void healthReportsServingATransientReasonAndAFailStop() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            assertEquals(new RatisPointNode.Health(false, false, "The committed point bootstrap has not been applied"),
                    machine.health());
            genesis(machine);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            assertEquals(RatisPointNode.Health.SERVING, machine.health());
            machine.notifyGroupRemove();
            assertEquals(java.util.List.of("Unexpected removal of the fixed voter group"), stops);
            assertEquals(new RatisPointNode.Health(false, true, "Unexpected removal of the fixed voter group"),
                    machine.health());
        }
    }

    /** ADR 0003 decision 8: a voter whose switches differ from the committed cluster profile stops. */
    @Test
    void aVoterWhoseSwitchesDifferFromTheCommittedProfileFailsStop() throws IOException {
        var stops = new java.util.ArrayList<String>();
        var off = new ClusterProfile(false, false);
        try (var machine = machine("profile-mismatch", stops)) {
            machine.useProfile(off);
            genesis(machine);
            var reference = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 1, reference)).join());
            assertEquals(java.util.List.of(RatisPointStateMachine.profileMismatch(ClusterProfile.REFERENCE, off)),
                    stops, "the committed bootstrap fixed the other profile");
            assertTrue(machine.health().stopped());
        }
        stops.clear();
        try (var machine = machine("profile-match", stops)) {
            machine.useProfile(off);
            genesis(machine);
            var matching = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100, off));
            machine.applyTransaction(transaction(machine, 1, 1, matching)).join();
            assertEquals(java.util.List.of(), stops);
            assertEquals(RatisPointNode.Health.SERVING, machine.health());
            var refused = assertThrows(IllegalArgumentException.class,
                    () -> machine.checkAdmission(new PointCommand.Bootstrap(INCARNATION, 100)));
            assertEquals("Bootstrap profile must match this voter's switches", refused.getMessage());
        }
    }

    /** ADR 0003 decision 8: a voter without install that the leader purged past stops instead of stalling unseen. */
    @Test
    void anInstallNotificationToAVoterWithoutInstallFailsStop() throws IOException {
        var stops = new java.util.ArrayList<String>();
        try (var machine = machine("install-off", stops)) {
            var answer = machine.notifyInstallSnapshotFromLeader(
                    org.apache.ratis.proto.RaftProtos.RoleInfoProto.getDefaultInstance(),
                    org.apache.ratis.server.protocol.TermIndex.valueOf(1, 100));
            assertEquals(java.util.List.of(RatisPointStateMachine.INSTALL_OFF_PURGED), stops);
            org.junit.jupiter.api.Assertions.assertFalse(answer.isDone(), "Ratis gets no answer; the process ends");
            machine.notifyInstallSnapshotFromLeader(org.apache.ratis.proto.RaftProtos.RoleInfoProto.getDefaultInstance(),
                    org.apache.ratis.server.protocol.TermIndex.valueOf(1, 100));
            assertEquals(1, stops.size(), "a repeated notification does not stop again");
        }
    }

    /** M1-04j: only a close of a running node that the node did not start fails stop. */
    @Test
    void aCloseThatRatisStartsOnARunningNodeFailsStop() throws IOException {
        var stops = new java.util.ArrayList<String>();
        try (var machine = machine("ratis-close", stops)) {
            machine.startedRunning();
            machine.close();
            assertEquals(java.util.List.of(RatisPointStateMachine.RATIS_CLOSED), stops);
            assertTrue(machine.health().stopped());
        }
        stops.clear();
        try (var machine = machine("orderly", stops)) {
            machine.startedRunning();
            machine.beginOrderlyClose();
            machine.close();
            assertEquals(java.util.List.of(), stops, "the node's own close");
        }
        try (var machine = machine("refused-start", stops)) {
            machine.close();
            assertEquals(java.util.List.of(), stops, "a start that never ran");
        }
        try (var machine = machine("closed-while-starting", stops)) {
            machine.beginClose();
            machine.startedRunning();
            assertEquals(java.util.List.of(RatisPointStateMachine.RATIS_CLOSED), stops,
                    "a close before the start finished");
        }
        stops.clear();
        try (var machine = machine("fenced-first", stops)) {
            genesis(machine);
            machine.startedRunning();
            machine.beginClose();
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join());
            assertTrue(machine.isFenced());
            assertEquals(java.util.List.of(), stops, "a closing node refuses the entry without a stop");
            machine.close();
            assertEquals(java.util.List.of(RatisPointStateMachine.RATIS_CLOSED), stops, "a fence is not a stop");
            assertTrue(machine.health().stopped());
        }
    }

    private RatisPointStateMachine machine(String name, java.util.List<String> stops) throws IOException {
        var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve(name), INCARNATION), GROUP,
                INCARNATION);
        machine.useFailStop((reason, cause) -> stops.add(reason));
        return machine;
    }

    @Test
    void takeSnapshotPublishesTheAppliedPrefixAndNothingAfterAFailure() throws IOException {
        var checkpointRoot = directory.resolve("checkpoints");
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(checkpointRoot, store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            assertNull(machine.getLatestSnapshot(), "no snapshot before one is published");
            assertTrue(machine.takeSnapshot() < 1, "nothing is applied yet");
            assertNull(machine.getLatestSnapshot());
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            // M1-08: no base before the bootstrap, where the voter checks the cluster profile.
            assertTrue(machine.takeSnapshot() < 1, "nothing is published before the bootstrap");
            assertNull(machine.getLatestSnapshot());
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            var put = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                    ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, 1), 100));
            machine.applyTransaction(transaction(machine, 1, 2, put)).join();

            assertEquals(2, snapshot(machine));
            assertEquals(1, machine.getLatestSnapshot().getTerm());
            assertEquals(2, machine.getLatestSnapshot().getIndex());
            assertEquals(java.util.List.of(), machine.getLatestSnapshot().getFiles());
            Path image;
            try (var images = java.nio.file.Files.list(checkpointRoot.resolve(CheckpointPublisher.IMAGES))) {
                image = images.findFirst().orElseThrow();
            }
            var staged = CheckpointStage.verify(image, LocalCheckpoints.identity(GROUP, INCARNATION),
                    LocalCheckpoints.MAX_BYTES);
            assertEquals(2, staged.manifest().index());
            // Ratis already has base 2: a repeat within 10 s returns -1, which skips its log line and purge.
            assertEquals(-1, machine.takeSnapshot(), "a repeat at the same position is not returned again at once");
            assertEquals(2, machine.getLatestSnapshot().getIndex(), "the reported base stays");
            assertFalse(machine.publicationPending(), "an idle log captures nothing again");

            byte[] unsupported = PointCommandCodec.encode(new PointCommand.Get(ByteString.copyFromUtf8("k")))
                    .toByteArray();
            unsupported[4] = 3;
            var failed = transaction(machine, 1, 3, ByteString.copyFrom(unsupported));
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            assertThrows(CompletionException.class, () -> machine.applyTransaction(failed).join());
            assertEquals(java.util.List.of("Committed point application failed"), stops, "class B fails stop");
            // The undecodable entry fails stop (ADR 0008). A stopped machine captures nothing and never throws.
            assertTrue(machine.takeSnapshot() <= 2, "a stopped machine publishes nothing");
            assertFalse(machine.publicationPending());
            assertEquals(2, machine.getLatestSnapshot().getIndex(), "no base covers the failed entry");
            assertEquals(2, checkpoints.current().orElseThrow().index());
        }
    }

    @Test
    void anUncertainPublicationReportsNothingAndStopsFurtherSnapshots() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.POINTER_SWITCHED) {
                throw new StorageErrors.CheckFailed("Injected failure after the pointer switch");
            }
        });
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            machine.useCheckpointBackoff(new CheckpointBackoff(java.time.Duration.ofMinutes(1),
                    java.time.Duration.ofMinutes(5), () -> 0));
            var stops = new java.util.concurrent.CopyOnWriteArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            assertEquals(-1, snapshot(machine), "an uncertain publication is not reported to Ratis");
            assertNull(machine.getLatestSnapshot());
            awaitStops(stops, 1);
            assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_UNCERTAIN), stops,
                    "a publisher fenced for good fails stop (ADR 0008)");
            assertEquals(-1, machine.takeSnapshot(), "the stopped machine publishes nothing");
            assertNull(machine.getLatestSnapshot());
            try (var staging = java.nio.file.Files.list(directory.resolve("checkpoints")
                    .resolve(CheckpointPublisher.STAGING))) {
                assertEquals(0, staging.count(), "no stage is left behind");
            }
        }
    }

    @Test
    void aRejectedPublicationRemovesItsStageAndLeavesTheOwnerUsable() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var first = new java.util.concurrent.atomic.AtomicBoolean(true);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED && first.getAndSet(false)) {
                throw new StorageErrors.CheckFailed("Injected rejection before the stage moved");
            }
        });
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            var now = new java.util.concurrent.atomic.AtomicLong();
            machine.useCheckpointBackoff(new CheckpointBackoff(java.time.Duration.ofSeconds(1),
                    java.time.Duration.ofSeconds(1), now::get));
            assertEquals(-1, snapshot(machine));
            assertNull(machine.getLatestSnapshot());
            try (var staging = java.nio.file.Files.list(directory.resolve("checkpoints")
                    .resolve(CheckpointPublisher.STAGING))) {
                assertEquals(0, staging.count(), "the rejected stage is removed at once");
            }
            assertEquals(1, machine.failedPublications());
            now.addAndGet(1_000_000_000);
            assertEquals(1, snapshot(machine), "a failure before the switch does not fence the owner");
        }
    }

    @Test
    void failedAutomaticCheckpointsAreSpacedOutAndASuccessResetsTheSpacing() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var failures = new java.util.concurrent.atomic.AtomicInteger(2);
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED) {
                attempts.incrementAndGet();
                if (failures.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    throw new StorageErrors.CheckFailed("Injected checkpoint failure");
                }
            }
        });
        var now = new java.util.concurrent.atomic.AtomicLong();
        var backoff = new CheckpointBackoff(java.time.Duration.ofSeconds(1), java.time.Duration.ofSeconds(3), now::get);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.useCheckpointBackoff(backoff);
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();

            assertEquals(-1, snapshot(machine));
            assertEquals(1, attempts.get());
            assertEquals(-1, machine.takeSnapshot(), "within the backoff Ratis gets no snapshot");
            now.addAndGet(999_999_999);
            assertEquals(-1, machine.takeSnapshot());
            assertFalse(machine.publicationPending());
            assertEquals(1, attempts.get(), "no attempt ran within the backoff");

            now.addAndGet(1);
            assertEquals(-1, snapshot(machine));
            assertEquals(2, attempts.get());
            assertEquals(java.time.Duration.ofSeconds(2), backoff.delay(), "the spacing doubles");
            now.addAndGet(1_000_000_000);
            assertEquals(-1, machine.takeSnapshot());
            assertFalse(machine.publicationPending());
            now.addAndGet(1_000_000_000);
            assertEquals(1, snapshot(machine));
            assertEquals(3, attempts.get());
            assertEquals(java.time.Duration.ZERO, backoff.delay(), "a success resets the spacing");
            assertEquals(1, machine.getLatestSnapshot().getIndex());
        }
    }

    @Test
    void anInstallOrACheckpointNowTriesWithinTheBackoffAndARequestDoesNot() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var failures = new java.util.concurrent.atomic.AtomicInteger(2);
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED) {
                attempts.incrementAndGet();
                if (failures.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    throw new StorageErrors.CheckFailed("Injected checkpoint failure");
                }
            }
        });
        var now = new java.util.concurrent.atomic.AtomicLong();
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.useCheckpointBackoff(new CheckpointBackoff(java.time.Duration.ofMinutes(1),
                    java.time.Duration.ofMinutes(5), now::get));
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            assertEquals(-1, snapshot(machine));
            assertEquals(-1, machine.takeSnapshot());
            // ADR 0009 decision A5, revised: a one-shot request from the space sampler or the debt mark obeys it.
            assertFalse(machine.requestCheckpoint(), "no request is deposited within the backoff");
            assertEquals(-1, machine.takeSnapshot());
            assertEquals(1, attempts.get());

            assertThrows(IOException.class, machine::publishCheckpoint, "an install tries within the backoff");
            assertEquals(2, attempts.get());
            assertEquals(-1, machine.takeSnapshot());
            machine.checkpointCovering(1, System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30),
                    false);
            assertEquals(3, attempts.get(), "a checkpoint asked for now ignores the backoff");
            assertEquals(1, machine.publishedBase().orElseThrow().getIndex());
            assertEquals(-1, machine.getLatestSnapshot() == null ? -1 : machine.getLatestSnapshot().getIndex(),
                    "Ratis has not taken it yet");
            assertEquals(1, machine.takeSnapshot());
            assertEquals(1, machine.reportedBase().orElseThrow().getIndex());
        }
    }

    @Test
    void anUncheckedPublicationFailureNeverReachesRatis() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED) {
                throw new IllegalStateException("Injected unchecked failure");
            }
        });
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            // Ratis 3.2.1 stops the updater on anything but an IOException, and completes a pending request only on a
            // normal return (ADR 0009 decision A3): the failure is recorded instead.
            assertEquals(-1, snapshot(machine));
            assertEquals(1, machine.failedPublications());
            var failure = assertThrows(IOException.class, machine::publishCheckpoint);
            assertInstanceOf(IllegalStateException.class, failure.getCause());
        }
    }

    @Test
    void theBackoffDoublesUpToItsCap() {
        var now = new java.util.concurrent.atomic.AtomicLong();
        var backoff = new CheckpointBackoff(java.time.Duration.ofSeconds(1), java.time.Duration.ofSeconds(5), now::get);
        assertTrue(backoff.ready());
        long[] expected = {1, 2, 4, 5, 5};
        for (long seconds : expected) {
            backoff.failed();
            assertEquals(java.time.Duration.ofSeconds(seconds), backoff.delay());
            assertTrue(!backoff.ready());
            now.addAndGet(java.time.Duration.ofSeconds(seconds).toNanos());
            assertTrue(backoff.ready());
        }
        assertThrows(IllegalArgumentException.class,
                () -> new CheckpointBackoff(java.time.Duration.ofSeconds(2), java.time.Duration.ofSeconds(1), now::get));
    }

    @Test
    void aMachineOverARestoredBaseIsReadyAndReportsThatBase() throws IOException {
        Path checkpointRoot = directory.resolve("checkpoints");
        var live = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(checkpointRoot, live, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(live, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            assertEquals(1, snapshot(machine));
        }
        Path image;
        try (var images = java.nio.file.Files.list(checkpointRoot.resolve(CheckpointPublisher.IMAGES))) {
            image = images.findFirst().orElseThrow();
        }
        var restored = RocksPointStore.restore(directory.resolve("restored"), image.resolve(CheckpointStage.DATA),
                INCARNATION, 1, 1, (term, index, command) -> {});
        var base = org.apache.ratis.server.protocol.TermIndex.valueOf(1, 1);
        try (var machine = new RatisPointStateMachine(restored, GROUP, INCARNATION, index -> {}, -1, null, base)) {
            machine.ensureReady();
            assertEquals(1, machine.getLatestSnapshot().getIndex());
            assertEquals(base, machine.restoredFrom().orElseThrow());
        }
    }

    @Test
    void aMachineWithoutCheckpointsReportsNoSnapshot() throws IOException {
        try (var machine = createMachine()) {
            assertEquals(-1, machine.takeSnapshot());
            assertNull(machine.getLatestSnapshot());
        }
    }

    @Test
    void anInstallWindowSkipsWhatTheOfferedBaseCoversAndLiftsOnAbortWhenNothingWasSkipped() throws IOException {
        try (var machine = createMachine()) {
            machine.notifyTermIndexUpdated(1, 0);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            assertEquals(1, machine.getLastAppliedTermIndex().getIndex());

            // An offer that is not ahead of the applied prefix is refused and changes nothing.
            assertThrows(IOException.class, () -> machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 1)));
            machine.ensureReady();

            machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 10));
            assertThrows(RatisPointNode.UnavailableException.class, machine::ensureReady);
            machine.abortInstall();
            machine.ensureReady();

            // Entries the base covers are skipped, not applied, and do not fence the node.
            machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 10));
            machine.notifyTermIndexUpdated(1, 2);
            var skipped = machine.applyTransaction(transaction(machine, 1, 3, bootstrap)).join();
            assertEquals(PointResult.Ack.OK, assertInstanceOf(RatisPointStateMachine.LocalResult.class, skipped).result());
            assertEquals(1, machine.getLastAppliedTermIndex().getIndex(), "the store was not advanced");
            // The install cannot be abandoned any more: the store lacks those entries.
            machine.abortInstall();
            assertThrows(IOException.class, machine::ensureReady);
            assertTrue(machine.isFenced(), "the skipped entries fence the node for good");
        }
    }

    /** M1-35: the log can be committed past the offer, so such an entry is skipped like one the base covers. */
    @Test
    void anEntryBeyondTheOfferedBaseIsSkippedAndAnInstallWithoutABaseThenFailsStop() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.notifyTermIndexUpdated(1, 0);
            machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 10));
            machine.notifyTermIndexUpdated(1, 11);
            assertFalse(machine.isFenced(), "the reload would replay it from the log");
            assertEquals(0, machine.getLastAppliedTermIndex().getIndex(), "the store was not advanced");
            machine.abortInstall();
            assertTrue(machine.isFenced());
            assertEquals(java.util.List.of("Entries were skipped for an install that did not complete"), stops);
        }
    }

    /** M1-35: an append queued before the install puts an entry of another term at the base after the last look. */
    @Test
    void anAnswerThatTheLogContradictsWhenRatisConsumesItFailsStopBeforeRatisMovesItsLog() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            var held = new java.util.concurrent.atomic.AtomicReference<org.apache.ratis.server.protocol.TermIndex>();
            machine.useDivisionLog(new RatisPointStateMachine.DivisionLog() {
                @Override
                public org.apache.ratis.server.protocol.TermIndex at(long index) {
                    return index == 10 ? held.get() : null;
                }

                @Override
                public long committed() {
                    return 0;
                }
            });
            machine.notifyTermIndexUpdated(1, 0);
            var base = org.apache.ratis.server.protocol.TermIndex.valueOf(2, 10);
            machine.beginInstall(base);
            machine.adopted(base);
            assertFalse(machine.logContradicts(base));
            // The log's term is the higher one here.
            held.set(org.apache.ratis.server.protocol.TermIndex.valueOf(3, 10));
            assertThrows(IllegalStateException.class, machine::pause);
            assertEquals(java.util.List.of(RatisPointStateMachine.INSTALL_DROPS_LOG_TAIL), stops);
        }
    }

    @Test
    void anUnexpectedSnapshotInstallationOrANoncontiguousApplicationFailsStop() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.pause();
            assertEquals(java.util.List.of("Unexpected snapshot installation in the retained-log profile"), stops);
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("gap"),
                INCARNATION), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            genesis(machine);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 3, bootstrap)).join());
            assertEquals(java.util.List.of("Committed point application failed"), stops, "a gap fails stop");
        }
    }

    @Test
    void noLocalSnapshotIsTakenWhileAnInstallIsPending() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.notifyTermIndexUpdated(1, 0);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            assertEquals(1, snapshot(machine));
            // An offer that is not ahead of the published base is refused and changes nothing.
            assertThrows(IOException.class,
                    () -> machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 1)));
            // So are one below it and one at its index with another term. Both are also not ahead of the applied
            // prefix, so this does not show which of the two guards refused them.
            assertThrows(IOException.class,
                    () -> machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 0)));
            assertThrows(IOException.class,
                    () -> machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(2, 1)));
            machine.ensureReady();
            var put = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                    ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, 1), 100));
            machine.applyTransaction(transaction(machine, 1, 2, put)).join();
            machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 10));
            assertTrue(machine.takeSnapshot() < 0, "Ratis is told that nothing was snapshotted");
            assertEquals(1, checkpoints.current().orElseThrow().index(), "and nothing was published");
            machine.abortInstall();
            assertEquals(2, snapshot(machine), "after the abort snapshots work again");
        }
    }

    /**
     * ADR 0009 acceptance test 3's adoption case. An install attempt waits for a publication that is pending when it
     * begins, and from then on nothing but its own capture may start. A due trigger, a deposited request and an outside
     * {@code checkpointNow} all find no way in, so the adoption that follows never meets a raced capture and finishes
     * without retrying.
     */
    @Test
    void noCaptureStartsBetweenAnInstallAttemptAndItsAdoption() throws Exception {
        var held = heldAfterBaseOne();
        try (var machine = held.machine()) {
            assertTrue(held.reached().await(10, java.util.concurrent.TimeUnit.SECONDS));
            var attempt = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    machine.beginInstallAttempt();
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            Thread.sleep(200);
            assertFalse(attempt.isDone(), "the attempt waits for the pending publication");
            held.release().countDown();
            attempt.get(10, java.util.concurrent.TimeUnit.SECONDS);
            var base = machine.publishedBase().orElseThrow();
            assertEquals(2, base.getIndex(), "the pending publication's outcome was taken");

            machine.useCheckpointTrigger(1);
            for (int index = 3; index <= 5; index++) {
                machine.applyTransaction(transaction(machine, 1, index, PointCommandCodec.encode(new PointCommand.Put(
                        ByteString.copyFromUtf8("k" + index), ByteString.copyFromUtf8("v"), INCARNATION,
                        mutationId(100, index), 100)))).join();
            }
            assertTrue(machine.requestCheckpoint(), "a request is deposited");
            long returned = machine.takeSnapshot();
            assertTrue(returned == 2 || returned < 0, "takeSnapshot reports at most the durable base: " + returned);
            assertFalse(machine.publicationPending(), "neither the trigger nor the request captures");
            var refused = assertThrows(RatisPointNode.UnavailableException.class, () -> machine.checkpointCovering(5,
                    System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5), false));
            assertTrue(refused.getMessage().contains("being installed"), refused::getMessage);
            assertFalse(machine.publicationPending());

            var below = assertThrows(IOException.class, () -> machine.adoptPublished(base));
            assertTrue(below.getMessage().contains("below the applied prefix"), below::getMessage);
            assertFalse(machine.isInstalling(), "a base that would move the store back is not adopted");
            machine.publishCheckpoint();
            var own = machine.publishedBase().orElseThrow();
            assertEquals(5, own.getIndex(), "the attempt's own capture passes");
            java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    machine.adoptPublished(own);
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }).get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(machine.isInstalling(), "the adoption fenced the machine");
            assertTrue(machine.takeSnapshot() < 0, "nothing is reported or captured during the adoption");
            assertFalse(machine.publicationPending());
            assertEquals(5, held.checkpoints().current().orElseThrow().index(), "and nothing more was published");
        }
    }

    /**
     * ADR 0014 decision 2: entries after the last one of the group cannot be covered by an image, so nothing asks for
     * one, and an install is answered with the image at the last entry.
     */
    @Test
    void afterTheEndOfTheGroupNoCheckpointIsDueAndAnInstallAdoptsTheOneAtTheEnd() throws Exception {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        var own = new Ownership(1, ByteString.copyFrom(new byte[io.github.hisardb.placement.KeyspaceMap.DIGEST_BYTES]),
                SuccessionTest.GROUP.rangeId(), ByteString.EMPTY, null);
        var stops = new java.util.concurrent.CopyOnWriteArrayList<String>();
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.useOwnership(own, SuccessionTest.GROUP);
            machine.useCheckpointTrigger(2);
            genesis(machine);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100), own);
            var put = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                    ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, 1), 100), own);
            var step = PointCommandCodec.encode(new PointCommand.Succeed(SuccessionTest.STEP), own);
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            machine.applyTransaction(transaction(machine, 1, 2, put)).join();
            machine.requireNotEnded();
            machine.applyTransaction(transaction(machine, 1, 3, step)).join();
            assertThrows(RatisPointNode.GroupEnded.class, machine::requireNotEnded);
            for (int index = 4; index < 20; index += 2) {
                machine.applyTransaction(transaction(machine, 1, index, put)).join();
                machine.notifyTermIndexUpdated(1, index + 1);
            }
            assertEquals(19, machine.getLastAppliedTermIndex().getIndex(), "Ratis sees every entry applied");
            assertEquals(3, machine.storedIndex());
            assertEquals(3, snapshot(machine), "the checkpoint that was due covers the last entry of the group");
            assertEquals(3, checkpoints.current().orElseThrow().index());
            long published = machine.imagesPublished();
            assertFalse(machine.requestCheckpoint(), "nothing is left to cover");
            assertFalse(machine.requestCheckpointForLogEntries());
            machine.checkpointCovering(machine.storedIndex(), System.nanoTime(), false);
            machine.takeSnapshot();
            assertFalse(machine.publicationPending());
            assertEquals(published, machine.imagesPublished());

            assertThrows(IOException.class,
                    () -> machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 3)));
            machine.beginInstallAttempt();
            assertEquals(3, machine.publishCheckpoint());
            machine.adoptPublished(machine.publishedBase().orElseThrow());
            assertTrue(machine.isInstalling(), "the image at the end answers, although later entries were applied");
            assertEquals(java.util.List.of(), stops);
        }
    }

    /** A machine with base 1 published and a Put applied at 2, whose next publication holds at {@code HASHING}. */
    private record Held(RatisPointStateMachine machine, LocalCheckpoints checkpoints,
            java.util.concurrent.CountDownLatch reached, java.util.concurrent.CountDownLatch release) {}

    private Held heldAfterBaseOne() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints);
        genesis(machine);
        machine.applyTransaction(transaction(machine, 1, 1,
                PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
        assertEquals(1, snapshot(machine));
        machine.applyTransaction(transaction(machine, 1, 2, PointCommandCodec.encode(new PointCommand.Put(
                ByteString.copyFromUtf8("k"), ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, 1), 100))))
                .join();
        var reached = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        machine.onLocalCheckpointCut(cut -> {
            if (cut == LocalCheckpoints.Cut.HASHING && reached.getCount() > 0) {
                reached.countDown();
                try {
                    release.await(30, java.util.concurrent.TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        machine.takeSnapshot();
        return new Held(machine, checkpoints, reached, release);
    }

    /** ADR 0009 acceptance test 5: pause only raises the cancel flag and returns while a publication is held. */
    @Test
    void pauseDuringAPublicationReturnsWithoutWaiting() throws Exception {
        var held = heldAfterBaseOne();
        try (var machine = held.machine()) {
            machine.useFailStop((reason, cause) -> {});
            assertTrue(held.reached().await(10, java.util.concurrent.TimeUnit.SECONDS), "the publication is held");
            long start = System.nanoTime();
            // No pending install: this pause also fences the machine, which must not wait either.
            machine.pause();
            long tookMillis = (System.nanoTime() - start) / 1_000_000;
            assertTrue(tookMillis < 1_000, "pause returned in " + tookMillis + " ms while the publication was held");
            assertTrue(machine.publicationPending(), "the held publication is still running");
            held.release().countDown();
            machine.awaitPublication();
            assertEquals(1, held.checkpoints().current().orElseThrow().index(),
                    "the cancelled publication switched no pointer");
            assertEquals(1, machine.publishedBase().orElseThrow().getIndex());
        } finally {
            held.release().countDown();
        }
    }

    /**
     * ADR 0009 acceptance test 5: an install that begins during a publication cancels it and waits for it, holding no
     * lock, so Ratis can still call takeSnapshot; no base of the cancelled capture is published or reported after it.
     */
    @Test
    void anInstallDuringAPublicationCancelsAndWaitsForItWithoutBlockingTheUpdater() throws Exception {
        var held = heldAfterBaseOne();
        var install = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var machine = held.machine()) {
            assertTrue(held.reached().await(10, java.util.concurrent.TimeUnit.SECONDS), "the publication is held");
            var begun = install.submit(() -> {
                machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 10));
                return null;
            });
            Thread.sleep(300);
            assertFalse(begun.isDone(), "the install waits for the held publication");
            var updater = java.util.concurrent.CompletableFuture.supplyAsync(machine::takeSnapshot);
            assertTrue(updater.get(5, java.util.concurrent.TimeUnit.SECONDS) <= 1,
                    "takeSnapshot answers while the install waits, and reports nothing above base 1");
            held.release().countDown();
            begun.get(30, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(machine.publicationPending());
            assertEquals(1, held.checkpoints().current().orElseThrow().index(), "the capture at 2 was cancelled");
            assertEquals(-1, machine.takeSnapshot(), "nothing is reported while installing");
            assertEquals(1, machine.getLatestSnapshot().getIndex(), "the reported base never moved back");
            machine.abortInstall();
            assertEquals(2, snapshot(machine), "after the abort a new capture covers 2");
        } finally {
            held.release().countDown();
            install.shutdownNow();
        }
    }

    /** ADR 0009 acceptance test 6: a table whose content differs from RocksDB's CRC32C fails stop (decision B4). */
    @Test
    void aDamagedTableFoundByAPublicationFailsStop() throws Exception {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            var stops = new java.util.concurrent.CopyOnWriteArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            // CheckpointSealTest shows that a real mismatch raises Damaged; here the state machine's answer to it.
            machine.onLocalCheckpointCut(cut -> {
                if (cut == LocalCheckpoints.Cut.HASHING) {
                    throw new StorageErrors.Damaged("Injected CRC32C mismatch");
                }
            });
            machine.useCheckpointTrigger(1);
            machine.takeSnapshot();
            machine.awaitPublication();
            // The fail stop runs on a thread of its own; until it does, another snapshot call may capture again.
            awaitStops(stops, 1);
            assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_TABLE_DAMAGED), stops);
            assertEquals(-1, machine.takeSnapshot());
            assertTrue(checkpoints.current().isEmpty(), "nothing was published");
            assertEquals(1, machine.failedPublications());
        }
    }

    /** One background checkpoint as Ratis drives it: a call starts it, and the call after it finished reports it. */
    private static long snapshot(RatisPointStateMachine machine) throws IOException {
        machine.useCheckpointTrigger(1);
        machine.takeSnapshot();
        machine.awaitPublication();
        return machine.takeSnapshot();
    }

    /**
     * ADR 0009 decision E: at the published position, an image is replaced once for each compaction that left it the
     * only holder of tables, never otherwise, and what Ratis was told does not change.
     */
    @Test
    void anImageIsReplacedAtItsPositionOnceForEachCompactionThatOutlivedIt() throws Exception {
        var checkpointRoot = directory.resolve("checkpoints");
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(checkpointRoot, store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            assertFalse(machine.recaptureSuperseded(), "no base yet");
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            var put = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                    ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, 1), 100));
            machine.applyTransaction(transaction(machine, 1, 2, put)).join();
            assertEquals(2, snapshot(machine));
            var base = checkpoints.current().orElseThrow();

            assertEquals(0, checkpoints.supersededTableBytes());
            assertFalse(machine.recaptureSuperseded(), "every table of the image is live");
            assertFalse(machine.requestCheckpoint(), "a request at the published position leaves nothing behind");

            for (int round = 1; round <= 2; round++) {
                PointStoreInspection.compact(store);
                assertTrue(checkpoints.supersededTableBytes() > 0, "the image alone holds the replaced tables");
                machine.beginInstallAttempt();
                assertFalse(machine.recaptureSuperseded(), "not during an install attempt");
                machine.endInstallAttempt();

                assertTrue(machine.recaptureSuperseded());
                awaitRecapture(machine);
                var replaced = checkpoints.current().orElseThrow();
                assertEquals(base.index(), replaced.index());
                assertEquals(base.term(), replaced.term());
                assertFalse(base.imageName().equals(replaced.imageName()), "another image at the same position");
                try (var images = java.nio.file.Files.list(checkpointRoot.resolve(CheckpointPublisher.IMAGES))) {
                    assertEquals(java.util.List.of(replaced.imageName()),
                            images.map(path -> path.getFileName().toString()).toList(), "the old image is gone");
                }
                CheckpointStage.verify(replaced.directory(), LocalCheckpoints.identity(GROUP, INCARNATION),
                        LocalCheckpoints.MAX_BYTES);
                assertEquals(2, machine.getLatestSnapshot().getIndex(), "Ratis keeps the base it knows");
                assertFalse(machine.reportLagging(), "nothing is left to report");
                for (int again = 0; again < 20; again++) {
                    assertFalse(machine.recaptureSuperseded(), "no further image without another compaction");
                }
                assertEquals(round, machine.recaptures());
                base = replaced;
            }

            // With something applied after the base, the ordinary checkpoint covers it and replaces the image.
            PointStoreInspection.compact(store);
            var later = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                    ByteString.copyFromUtf8("w"), INCARNATION, mutationId(100, 2), 100));
            machine.applyTransaction(transaction(machine, 1, 3, later)).join();
            assertFalse(machine.recaptureSuperseded(), "the ordinary checkpoint is due");
            assertTrue(machine.requestCheckpoint());
            assertEquals(3, snapshot(machine));
            assertEquals(2, machine.recaptures());
        }
    }

    /**
     * ADR 0009 decision A7 (M1-40): a capture that would wait for a compaction, with the store held meanwhile, is put
     * off. Entries are applied and read on, and the capture follows once the compaction is done.
     */
    @Test
    @org.junit.jupiter.api.Timeout(60)
    void aCaptureThatWouldWaitForACompactionIsPutOff() throws Exception {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            machine.useCheckpointTrigger(1);
            assertFalse(store.captureWouldWait());
            var forced = new java.util.concurrent.CompletableFuture<Void>();
            try (var held = PointStoreInspection.holdLevel0Tables(store, 19)) {
                assertTrue(store.captureWouldWait(), "the next table would slow writes down");
                assertTrue(machine.requestCheckpoint());
                // Without the check, this call does not return while the compaction is held.
                assertEquals(-1, machine.takeSnapshot());
                assertEquals(-1, machine.takeSnapshot());
                assertFalse(machine.publicationPending());
                assertEquals(1, machine.deferredCaptures(), "one capture, however often it is looked at");
                assertEquals(ValueCompactor.Outcome.BUSY, machine.compactDeletedValues(() -> {
                    throw new AssertionError("no step starts, so no room is read");
                }));

                assertThrows(RatisPointNode.UnavailableException.class, () -> machine.checkpointCovering(1,
                        System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(200), false));
                Thread.ofVirtual().start(() -> {
                    try {
                        machine.checkpointCovering(1, Long.MAX_VALUE, false);
                        forced.complete(null);
                    } catch (Throwable failure) {
                        forced.completeExceptionally(failure);
                    }
                });
                var put = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                        ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, 1), 100));
                machine.applyTransaction(transaction(machine, 1, 2, put)).join();
                assertFalse(forced.isDone(), "it waits, but without the locks");
                assertEquals(1, machine.deferredCaptures(), "the same deferral");
            }
            forced.get(30, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(2, checkpoints.current().orElseThrow().index());

            // A deferral that another capture ended does not run on: the next one counts anew.
            var later = PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k"),
                    ByteString.copyFromUtf8("w"), INCARNATION, mutationId(100, 2), 100));
            machine.applyTransaction(transaction(machine, 1, 3, later)).join();
            try (var held = PointStoreInspection.holdLevel0Tables(store, 19)) {
                machine.takeSnapshot();
                assertEquals(2, machine.deferredCaptures());
            }
        }
    }

    /**
     * A store that starts with little free space does not compact by itself. RocksDB then slows nothing down for the
     * tables that wait, so writes and captures go on far beyond the numbers at which they would stop otherwise.
     */
    @Test
    @org.junit.jupiter.api.Timeout(120)
    void aStoreWithoutItsOwnCompactionsWritesAndCapturesOn() throws Exception {
        org.rocksdb.RocksDB.loadLibrary();
        var root = java.nio.file.Files.createDirectory(directory.resolve("held"));
        try (var cache = new org.rocksdb.LRUCache(8 << 20);
                var store = RocksPointStore.create(root.resolve("points"), root.resolve("staging"), INCARNATION,
                        (term, index, command) -> {}, new StoreMemory(cache, 1 << 20).holdingCompaction())) {
            store.advance(1, 0);
            store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 100));
            var value = ByteString.copyFrom(new byte[600 << 10]);
            for (int i = 0; i < 180; i++) {
                store.apply(1, 2 + i, new PointCommand.Put(ByteString.copyFromUtf8("k" + i % 5), value, INCARNATION,
                        mutationId(100, 1 + i), 100));
            }
            int tables = PointStoreInspection.level0Tables(store);
            assertTrue(tables > 40, tables + " tables: RocksDB stops writes at 36");
            assertFalse(store.captureWouldWait());
            store.checkpointTo(root.resolve("capture"));
            assertTrue(store.compactionHeld());
            assertTrue(store.firstCompactionBytes() > 0);
            store.releaseCompaction();
            assertFalse(store.compactionHeld());
            long until = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
            while (PointStoreInspection.level0Tables(store) >= 4) {
                assertTrue(System.nanoTime() < until, "RocksDB compacts by itself again");
                Thread.sleep(20);
            }
            assertEquals(new PointResult.Found(value), store.apply(1, 182,
                    new PointCommand.Get(ByteString.copyFromUtf8("k4"))));
        }
    }

    /** What the check stands for: RocksDB itself waits at 19 tables, and at 17 a capture passes without a compaction. */
    @Test
    @org.junit.jupiter.api.Timeout(60)
    void aCaptureWaitsForACompactionOnlyFromNineteenTablesOn() throws Exception {
        for (int tables : new int[] {17, 19}) {
            var root = java.nio.file.Files.createDirectory(directory.resolve("tables-" + tables));
            try (var store = RocksPointStore.create(root.resolve("points"), INCARNATION)) {
                store.advance(1, 0);
                store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 100));
                var capture = new java.util.concurrent.CompletableFuture<Void>();
                try (var held = PointStoreInspection.holdLevel0Tables(store, tables)) {
                    assertEquals(tables == 19, store.captureWouldWait());
                    Thread.ofPlatform().daemon().start(() -> {
                        try {
                            store.checkpointTo(root.resolve("capture"));
                            capture.complete(null);
                        } catch (Throwable failure) {
                            capture.completeExceptionally(failure);
                        }
                    });
                    if (tables == 19) {
                        assertThrows(java.util.concurrent.TimeoutException.class,
                                () -> capture.get(2, java.util.concurrent.TimeUnit.SECONDS));
                    } else {
                        capture.get(30, java.util.concurrent.TimeUnit.SECONDS);
                    }
                }
                capture.get(30, java.util.concurrent.TimeUnit.SECONDS);
            }
        }
    }

    /**
     * ADR 0009 decision F: a try of an install waits for a running compaction step without canceling it, and keeps
     * further ones off. A voter whose install waits for free space could otherwise never compact.
     */
    @Test
    void anInstallAttemptWaitsForARunningCompactionStepAndKeepsFurtherOnesOff() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var hook = new RocksPointStore.BeforeWrite() {
            @Override
            public void beforeWrite(long term, long index, PointCommand command) {}

            @Override
            public void beforeCompaction(ValueCompactor.Step step) {
                entered.countDown();
                try {
                    release.await(30, java.util.concurrent.TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION, hook);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            for (int index = 2; index <= 3; index++) {
                // Each snapshot flushes another table with the same key: too few for a compaction of RocksDB's own.
                machine.applyTransaction(transaction(machine, 1, index, PointCommandCodec.encode(new PointCommand.Put(
                        ByteString.copyFromUtf8("k"), ByteString.copyFromUtf8("v" + index), INCARNATION,
                        mutationId(100, index), 100)))).join();
                assertEquals(index, snapshot(machine));
            }
            var step = java.util.concurrent.CompletableFuture.supplyAsync(
                    () -> machine.compactDeletedValues(() -> Long.MAX_VALUE), task -> Thread.ofPlatform().start(task));
            assertTrue(entered.await(30, java.util.concurrent.TimeUnit.SECONDS));
            var attempt = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    machine.beginInstallAttempt();
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }, task -> Thread.ofPlatform().start(task));
            Thread.sleep(200);
            assertFalse(attempt.isDone(), "the attempt waits for the step");
            release.countDown();
            attempt.get(30, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(ValueCompactor.Outcome.COMPACTED, step.get(30, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(1, machine.compactions());
            assertEquals(0, machine.canceledCompactions());
            assertFalse(machine.compactionAllowed());
            assertEquals(ValueCompactor.Outcome.BUSY, machine.compactDeletedValues(() -> Long.MAX_VALUE),
                    "no step during the attempt");
            assertEquals(1, machine.compactions());
        }
    }

    /** M2-01: the voters of a process compact one at a time, and not while an image for one of them arrives. */
    @Test
    void aCompactionStepDoesNotRunBesideThoseAndTheImagesOfOtherVoters() throws Exception {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            var limits = ProcessLimits.single();
            machine.useLimits(limits);
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            for (int index = 2; index <= 3; index++) {
                machine.applyTransaction(transaction(machine, 1, index, PointCommandCodec.encode(new PointCommand.Put(
                        ByteString.copyFromUtf8("k"), ByteString.copyFromUtf8("v" + index), INCARNATION,
                        mutationId(100, index), 100)))).join();
                assertEquals(index, snapshot(machine));
            }
            try (var other = limits.compactions().tryTake()) {
                assertEquals(ValueCompactor.Outcome.BUSY, machine.compactDeletedValues(() -> Long.MAX_VALUE));
            }
            try (var image = limits.claim(() -> 10, now -> 0, 10, () -> false)) {
                assertEquals(ValueCompactor.Outcome.BUSY, machine.compactDeletedValues(() -> Long.MAX_VALUE));
            }
            assertEquals(0, machine.compactions());
            assertEquals(ValueCompactor.Outcome.COMPACTED, machine.compactDeletedValues(() -> Long.MAX_VALUE));
            assertTrue(limits.idle());
        }
    }

    /** ADR 0007: a step that fails on the storage stops the voter, and its outcome does not ask for another try. */
    @Test
    void aCompactionStepThatFailsOnTheStorageEndsTheSeries() throws Exception {
        var hook = new RocksPointStore.BeforeWrite() {
            @Override
            public void beforeWrite(long term, long index, PointCommand command) {}

            @Override
            public void beforeCompaction(ValueCompactor.Step step) throws org.rocksdb.RocksDBException {
                throw new org.rocksdb.RocksDBException("injected", new org.rocksdb.Status(
                        org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None, "injected"));
            }
        };
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION, hook);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION);
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            var stopped = new java.util.concurrent.CountDownLatch(1);
            machine.useFailStop((reason, cause) -> stopped.countDown());
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();
            for (int index = 2; index <= 3; index++) {
                machine.applyTransaction(transaction(machine, 1, index, PointCommandCodec.encode(new PointCommand.Put(
                        ByteString.copyFromUtf8("k"), ByteString.copyFromUtf8("v" + index), INCARNATION,
                        mutationId(100, index), 100)))).join();
                assertEquals(index, snapshot(machine));
            }
            assertEquals(ValueCompactor.Outcome.CANCELED, machine.compactDeletedValues(() -> Long.MAX_VALUE));
            assertTrue(stopped.await(30, java.util.concurrent.TimeUnit.SECONDS), "the voter stops");
        }
    }

    /** A replacement that fails keeps the published image and obeys the backoff like an automatic checkpoint. */
    @Test
    void aFailedReplacementKeepsTheImageAndBacksOff() throws Exception {
        var failing = new java.util.concurrent.atomic.AtomicBoolean();
        var now = new java.util.concurrent.atomic.AtomicLong();
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.IMAGE_SYNCED && failing.get()) {
                throw new StorageErrors.CheckFailed("injected");
            }
        });
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            machine.useCheckpointBackoff(new CheckpointBackoff(java.time.Duration.ofSeconds(1),
                    java.time.Duration.ofSeconds(10), now::get));
            machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                    .addPeers(VOTER.getRaftPeerProto()).build());
            machine.notifyTermIndexUpdated(1, 0);
            var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            assertEquals(1, snapshot(machine));
            var base = checkpoints.current().orElseThrow();
            PointStoreInspection.compact(store);
            failing.set(true);
            assertTrue(machine.recaptureSuperseded());
            assertFalse(machine.requestCheckpoint(), "a request during a replacement leaves nothing behind");
            awaitRecapture(machine);
            assertEquals(base, checkpoints.current().orElseThrow(), "the published image stays");
            assertFalse(machine.recaptureSuperseded(), "within the backoff nothing is captured");
            failing.set(false);
            now.addAndGet(java.time.Duration.ofSeconds(1).toNanos());
            assertTrue(machine.recaptureSuperseded(), "after the backoff it is tried again");
            awaitRecapture(machine);
            assertFalse(base.imageName().equals(checkpoints.current().orElseThrow().imageName()));
        }
    }

    /** What the node's report thread does: takes the outcome without any call from Ratis. */
    private static void awaitRecapture(RatisPointStateMachine machine) throws InterruptedException {
        long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20);
        while (machine.publicationPending()) {
            assertTrue(System.nanoTime() < until, "the replacement finishes");
            machine.takeFinishedRecapture();
            Thread.sleep(5);
        }
    }

    /** A fail stop from the publication thread arrives on a thread of its own. */
    private static void awaitStops(java.util.List<String> stops, int count) {
        long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (stops.size() < count && System.nanoTime() < until) {
            Thread.onSpinWait();
        }
    }

    private static ByteString mutationId(long timestamp, int sequence) {
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(timestamp << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | sequence).array());
    }

    @Test
    void aFailedRaftLogFailsStopUnlessTheNodeIsClosing() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.notifyLogFailed(new IOException("simulated log write failure"), null);
            assertEquals(java.util.List.of("Persistent Raft log failed"), stops);
            assertTrue(machine.isFenced());
            assertThrows(IOException.class, machine::ensureReady);
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("closing"), INCARNATION),
                GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.beginOrderlyClose();
            machine.notifyLogFailed(new IOException("simulated log write failure"), null);
            assertEquals(java.util.List.of(), stops, "the node's own close does not fail stop");
            assertTrue(machine.isFenced());
        }
    }

    @Test
    void aRocksDbFailureInCommittedApplicationFailsStopWithoutRetrying() throws IOException {
        var failure = new java.util.concurrent.atomic.AtomicReference<Exception>();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        RocksPointStore.BeforeWrite hook = (term, index, command) -> {
            writes.incrementAndGet();
            var injected = failure.get();
            if (injected instanceof org.rocksdb.RocksDBException rocks) {
                throw rocks;
            }
            if (injected instanceof IOException io) {
                throw io;
            }
        };
        var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("storage"),
                INCARNATION, hook), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            failure.set(new org.rocksdb.RocksDBException("simulated WAL sync failure"));
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 2, bootstrap)).join());
            assertEquals(java.util.List.of("Point storage failed"), stops);
            assertTrue(machine.isFenced());
            int attempts = writes.get();
            failure.set(null);
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 2, bootstrap)).join());
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 3, bootstrap)).join());
            assertEquals(attempts, writes.get(), "no later entry reaches the store again");
            assertEquals(java.util.List.of("Point storage failed"), stops, "one fail stop");
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("other"),
                INCARNATION, hook), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            failure.set(null);
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            failure.set(new IOException("a failure that is not RocksDB's"));
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 2, bootstrap)).join());
            assertEquals(java.util.List.of("Committed point application failed"), stops,
                    "any other application failure is a permanent fence and fails stop too (ADR 0008)");
            assertTrue(machine.isFenced());
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("closing-storage"),
                INCARNATION, hook), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            failure.set(null);
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            machine.beginOrderlyClose();
            int attempts = writes.get();
            failure.set(new org.rocksdb.RocksDBException("simulated failure during close"));
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 2, bootstrap)).join());
            assertEquals(attempts, writes.get(), "a closing node refuses the entry before the store");
            assertEquals(java.util.List.of(), stops, "so the node's own close never fails stop");
        }
    }

    @Test
    void aStorageIoErrorWhileCheckpointingFailsStopWhileOutOfSpaceBacksOff() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var injected = new java.util.concurrent.atomic.AtomicReference<IOException>();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, GROUP, INCARNATION, cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED) {
                attempts.incrementAndGet();
                var failure = injected.get();
                if (failure != null) {
                    throw failure;
                }
            }
        });
        var now = new java.util.concurrent.atomic.AtomicLong();
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
            var stops = new java.util.concurrent.CopyOnWriteArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.useCheckpointBackoff(new CheckpointBackoff(java.time.Duration.ofSeconds(1),
                    java.time.Duration.ofSeconds(3), now::get));
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();

            injected.set(new java.nio.file.FileSystemException("image", null, "No space left on device"));
            assertEquals(-1, snapshot(machine));
            assertEquals(java.util.List.of(), stops, "out of space is retried after the backoff (ADR 0006)");
            machine.ensureReady();

            now.addAndGet(1_000_000_000);
            injected.set(new java.nio.file.FileSystemException("image", null, "Read-only file system"));
            assertEquals(-1, snapshot(machine));
            awaitStops(stops, 1);
            assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED), stops);
            assertTrue(machine.isFenced());
            assertEquals(2, attempts.get());

            injected.set(null);
            now.addAndGet(60_000_000_000L);
            assertTrue(machine.requestCheckpoint());
            assertEquals(-1, machine.takeSnapshot(), "a stopped node publishes no later checkpoint");
            assertFalse(machine.publicationPending());
            assertEquals(2, attempts.get());
            assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED), stops, "one fail stop");
        }
    }

    @Test
    void aStorageFailureInTheMetadataPathFailsStopAndOtherFailuresFence() throws IOException {
        var failure = new java.util.concurrent.atomic.AtomicReference<Exception>();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        RocksPointStore.BeforeWrite hook = (term, index, command) -> {
            writes.incrementAndGet();
            var injected = failure.get();
            if (injected instanceof org.rocksdb.RocksDBException rocks) {
                throw rocks;
            }
            if (injected instanceof IOException io) {
                throw io;
            }
        };
        var bootstrap = PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("metadata"),
                INCARNATION, hook), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap)).join();
            failure.set(new org.rocksdb.RocksDBException("While fdatasync: 000004.log: " + "Input/output error",
                    new org.rocksdb.Status(org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None,
                            "While fdatasync: 000004.log: " + "Input/output error")));
            machine.notifyTermIndexUpdated(1, 2);
            assertEquals(java.util.List.of("Point storage failed"), stops);
            assertTrue(machine.isFenced());
            assertEquals(1, machine.getLastAppliedTermIndex().getIndex(), "the metadata entry was not applied");
            int attempts = writes.get();
            failure.set(null);
            machine.notifyTermIndexUpdated(1, 2);
            machine.notifyTermIndexUpdated(1, 3);
            assertEquals(attempts, writes.get(), "no later entry reaches the store again");
            assertEquals(java.util.List.of("Point storage failed"), stops, "one fail stop");
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("other"),
                INCARNATION, hook), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            failure.set(null);
            genesis(machine);
            failure.set(new IOException("a failure that is not RocksDB's"));
            machine.notifyTermIndexUpdated(1, 1);
            assertEquals(java.util.List.of("Committed point metadata application failed"), stops,
                    "any other metadata failure is a permanent fence and fails stop too (ADR 0008)");
            assertTrue(machine.isFenced());
        }
    }

    @Test
    void aScanReadFailureFailsStopUnlessItIsTransient() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.scanReadFailed("A scan page read failed", new org.rocksdb.RocksDBException(
                    "While pread offset 0 len 4096: 000012.sst: " + "Input/output error",
                    new org.rocksdb.Status(org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None,
                            "While pread offset 0 len 4096: 000012.sst: " + "Input/output error")));
            assertEquals(java.util.List.of(RatisPointStateMachine.SCAN_STORAGE_FAILED), stops);
            assertTrue(machine.isFenced());
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("corrupt"),
                INCARNATION), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.scanReadFailed("A scan page read failed", new org.rocksdb.RocksDBException("block checksum mismatch",
                    new org.rocksdb.Status(org.rocksdb.Status.Code.Corruption, org.rocksdb.Status.SubCode.None,
                            "block checksum mismatch")));
            assertEquals(java.util.List.of("A scan page read failed"), stops, "a corrupt block fails stop (ADR 0008)");
            assertTrue(machine.isFenced());
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("invariant"),
                INCARNATION), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.scanReadFailed("A scan page read failed", new IllegalStateException("broken invariant"));
            assertEquals(java.util.List.of("A scan page read failed"), stops, "a failed check fails stop");
        }
        try (var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("closing"),
                INCARNATION), GROUP, INCARNATION)) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.scanReadFailed("A scan page read failed", new org.rocksdb.RocksDBException("shutting down",
                    new org.rocksdb.Status(org.rocksdb.Status.Code.ShutdownInProgress, org.rocksdb.Status.SubCode.None,
                            "shutting down")));
            assertEquals(java.util.List.of(), stops, "a closing store fails only the page");
            org.junit.jupiter.api.Assertions.assertFalse(machine.isFenced());
        }
    }

    @Test
    void aFreeSpaceProbeIoErrorFailsStop() throws Exception {
        try (var machine = createMachine()) {
            var stops = new java.util.concurrent.CopyOnWriteArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            var space = new StorageSpace(() -> {
                throw new java.io.UncheckedIOException(new IOException("Input/output error"));
            }, 0, 0, true, java.time.Duration.ofSeconds(1), System::nanoTime);
            space.useActions(new StorageSpace.Actions() {
                @Override
                public void requestCheckpoint() {}

                @Override
                public void releaseViews() {}

                @Override
                public void probeFailed(Throwable failure) {
                    machine.spaceProbeFailed(failure);
                }
            });
            assertEquals(StorageSpace.Level.NORMAL, space.sample(), "the level stays");
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (stops.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(java.util.List.of(RatisPointStateMachine.SPACE_PROBE_FAILED), stops);
            space.close();
        }
    }


    /** ADR 0010 acceptance test 4: the store syncs once when the replay reaches its fence, and a failure fails stop. */
    @Test
    void theStoreSyncsOnceAtTheEndOfTheReplayAndAFailureThereFailsStop() throws IOException {
        var syncs = new java.util.ArrayList<RocksPointStore.SyncPoint>();
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION, recording(syncs, null));
        try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, 2)) {
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1, bootstrap())).join();
            assertEquals(java.util.List.of(RocksPointStore.SyncPoint.OPENED), syncs, "no sync below the fence");
            machine.applyTransaction(transaction(machine, 1, 2, put(2))).join();
            machine.applyTransaction(transaction(machine, 1, 3, put(3))).join();
            assertEquals(java.util.List.of(RocksPointStore.SyncPoint.OPENED, RocksPointStore.SyncPoint.REPLAY_END),
                    syncs, "one sync at the fence, none after it");
            assertEquals(RatisPointNode.Health.SERVING, machine.health());
        }

        var stops = new java.util.ArrayList<String>();
        var failing = RocksPointStore.create(directory.resolve("failing"), INCARNATION,
                recording(new java.util.ArrayList<>(), RocksPointStore.SyncPoint.REPLAY_END));
        try (var machine = new RatisPointStateMachine(failing, GROUP, INCARNATION, index -> {}, 1)) {
            machine.useFailStop((reason, cause) -> stops.add(reason));
            genesis(machine);
            assertThrows(CompletionException.class,
                    () -> machine.applyTransaction(transaction(machine, 1, 1, bootstrap())).join());
            assertEquals(java.util.List.of("Point storage failed"), stops);
            assertEquals(0, machine.getLastAppliedTermIndex().getIndex(), "the fence did not lift");
            assertTrue(machine.health().stopped());
        }
    }

    /**
     * ADR 0010 acceptance test 4: a failed store sync before a checkpoint capture fails stop, whatever the failure: an
     * I/O error, out of space (which a capture otherwise retries after a backoff), corruption or a runtime failure.
     */
    @Test
    void aFailedStoreSyncBeforeACheckpointCaptureFailsStop() throws IOException {
        var failures = java.util.List.<java.util.function.Supplier<Exception>>of(
                () -> rocksFailure(org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None),
                () -> rocksFailure(org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.NoSpace),
                () -> rocksFailure(org.rocksdb.Status.Code.Corruption, org.rocksdb.Status.SubCode.None),
                () -> new IllegalStateException("injected"));
        for (int i = 0; i < failures.size(); i++) {
            var store = RocksPointStore.create(directory.resolve("points-" + i), INCARNATION,
                    recording(new java.util.ArrayList<>(), RocksPointStore.SyncPoint.CAPTURE, failures.get(i)));
            var checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints-" + i), store, GROUP,
                    INCARNATION);
            try (var machine = new RatisPointStateMachine(store, GROUP, INCARNATION, index -> {}, -1, checkpoints)) {
                var stops = new java.util.concurrent.CopyOnWriteArrayList<String>();
                machine.useFailStop((reason, cause) -> stops.add(reason));
                genesis(machine);
                machine.applyTransaction(transaction(machine, 1, 1, bootstrap())).join();
                machine.useCheckpointTrigger(1);
                machine.takeSnapshot();
                awaitStops(stops, 1);
                assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED), stops,
                        "failure " + i);
                assertTrue(checkpoints.current().isEmpty(), "nothing was published");
            }
        }
    }

    /** ADR 0010 acceptance test 4: an orderly close syncs the store, and a failure there fails stop. */
    @Test
    void anOrderlyCloseSyncsTheStoreAndAFailureThereFailsStop() throws IOException {
        var syncs = new java.util.ArrayList<RocksPointStore.SyncPoint>();
        var stops = new java.util.ArrayList<String>();
        var machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("points"), INCARNATION,
                recording(syncs, null)), GROUP, INCARNATION);
        machine.useFailStop((reason, cause) -> stops.add(reason));
        genesis(machine);
        machine.beginOrderlyClose();
        machine.close();
        assertEquals(RocksPointStore.SyncPoint.CLOSE, syncs.getLast());
        assertEquals(java.util.List.of(), stops);

        var failing = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("failing"), INCARNATION,
                recording(new java.util.ArrayList<>(), RocksPointStore.SyncPoint.CLOSE)), GROUP, INCARNATION);
        failing.useFailStop((reason, cause) -> stops.add(reason));
        genesis(failing);
        failing.beginOrderlyClose();
        failing.close();
        assertEquals(java.util.List.of(RatisPointStateMachine.CLOSE_SYNC_FAILED), stops);
    }

    /** Records each store sync and fails the one at {@code failAt}, as an I/O error would. */
    private static RocksPointStore.BeforeWrite recording(java.util.List<RocksPointStore.SyncPoint> syncs,
            RocksPointStore.SyncPoint failAt) {
        return recording(syncs, failAt, () -> rocksFailure(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.None));
    }

    private static RocksPointStore.BeforeWrite recording(java.util.List<RocksPointStore.SyncPoint> syncs,
            RocksPointStore.SyncPoint failAt, java.util.function.Supplier<Exception> failure) {
        return new RocksPointStore.BeforeWrite() {
            @Override
            public void beforeWrite(long term, long index, PointCommand command) {}

            @Override
            public void beforeSync(RocksPointStore.SyncPoint point) throws org.rocksdb.RocksDBException {
                syncs.add(point);
                if (point == failAt) {
                    switch (failure.get()) {
                        case org.rocksdb.RocksDBException rocks -> throw rocks;
                        case RuntimeException runtime -> throw runtime;
                        case Exception other -> throw new IllegalStateException(other);
                    }
                }
            }
        };
    }

    private static org.rocksdb.RocksDBException rocksFailure(org.rocksdb.Status.Code code,
            org.rocksdb.Status.SubCode subCode) {
        return new org.rocksdb.RocksDBException("injected " + code + "/" + subCode,
                new org.rocksdb.Status(code, subCode, "injected"));
    }

    private static ByteString bootstrap() {
        return PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100));
    }

    private static ByteString put(int sequence) {
        return PointCommandCodec.encode(new PointCommand.Put(ByteString.copyFromUtf8("k" + sequence),
                ByteString.copyFromUtf8("v"), INCARNATION, mutationId(100, sequence), 100));
    }

    private static void genesis(RatisPointStateMachine machine) {
        machine.notifyConfigurationChanged(1, 0, RaftConfigurationProto.newBuilder()
                .addPeers(VOTER.getRaftPeerProto()).build());
        machine.notifyTermIndexUpdated(1, 0);
    }

    private RatisPointStateMachine createMachine() throws IOException {
        return new RatisPointStateMachine(RocksPointStore.create(directory.resolve("points"), INCARNATION),
                GROUP, INCARNATION);
    }

    private static TransactionContext transaction(RatisPointStateMachine machine, long term, long index,
            ByteString command) {
        var data = org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(command.asReadOnlyByteBuffer());
        var entry = LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(data)).build();
        return TransactionContext.newBuilder().setStateMachine(machine).setServerRole(RaftPeerRole.FOLLOWER)
                .setLogEntry(entry).build();
    }
}
