package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

            assertEquals(2, machine.takeSnapshot());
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
            assertEquals(2, machine.takeSnapshot(), "a repeat at the same position publishes the same base");

            byte[] unsupported = PointCommandCodec.encode(new PointCommand.Get(ByteString.copyFromUtf8("k")))
                    .toByteArray();
            unsupported[4] = 3;
            var failed = transaction(machine, 1, 3, ByteString.copyFrom(unsupported));
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            assertThrows(CompletionException.class, () -> machine.applyTransaction(failed).join());
            assertEquals(java.util.List.of("Committed point application failed"), stops, "class B fails stop");
            // The undecodable entry fails stop (ADR 0008). A stopped machine refuses to publish or returns at once.
            try {
                assertTrue(machine.takeSnapshot() <= 2, "a stopped machine publishes nothing");
            } catch (IOException refused) {
                // Also nothing published.
            }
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
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            assertThrows(IOException.class, machine::takeSnapshot);
            assertNull(machine.getLatestSnapshot(), "an uncertain publication is not reported to Ratis");
            assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_UNCERTAIN), stops,
                    "a publisher fenced for good fails stop (ADR 0008)");
            try {
                assertTrue(machine.takeSnapshot() < 1, "the stopped machine publishes nothing");
            } catch (IOException refused) {
                // Also nothing published.
            }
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
            assertThrows(IOException.class, machine::takeSnapshot);
            assertNull(machine.getLatestSnapshot());
            try (var staging = java.nio.file.Files.list(directory.resolve("checkpoints")
                    .resolve(CheckpointPublisher.STAGING))) {
                assertEquals(0, staging.count(), "the rejected stage is removed at once");
            }
            assertEquals(1, machine.takeSnapshot(), "a failure before the switch does not fence the owner");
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

            assertThrows(IOException.class, machine::takeSnapshot);
            assertEquals(1, attempts.get());
            assertEquals(-1, machine.takeSnapshot(), "within the backoff Ratis gets no snapshot");
            now.addAndGet(999_999_999);
            assertEquals(-1, machine.takeSnapshot());
            assertEquals(1, attempts.get(), "no attempt ran within the backoff");

            now.addAndGet(1);
            assertThrows(IOException.class, machine::takeSnapshot);
            assertEquals(2, attempts.get());
            assertEquals(java.time.Duration.ofSeconds(2), backoff.delay(), "the spacing doubles");
            now.addAndGet(1_000_000_000);
            assertEquals(-1, machine.takeSnapshot());
            now.addAndGet(1_000_000_000);
            assertEquals(1, machine.takeSnapshot());
            assertEquals(3, attempts.get());
            assertEquals(java.time.Duration.ZERO, backoff.delay(), "a success resets the spacing");
            assertEquals(1, machine.getLatestSnapshot().getIndex());
        }
    }

    @Test
    void aRequestedCheckpointTriesWithinTheBackoff() throws IOException {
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
            assertThrows(IOException.class, machine::takeSnapshot);
            assertEquals(-1, machine.takeSnapshot());

            assertThrows(IOException.class, machine::publishCheckpoint, "an install tries within the backoff");
            assertEquals(2, attempts.get());
            assertEquals(-1, machine.takeSnapshot());
            machine.beginRequestedCheckpoint();
            try {
                assertEquals(1, machine.takeSnapshot(), "a requested checkpoint ignores the backoff");
            } finally {
                machine.endRequestedCheckpoint();
            }
            assertEquals(3, attempts.get());
        }
    }

    @Test
    void anUncheckedCheckpointFailureReachesRatisAsAnIOException() throws IOException {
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
            // Ratis 3.2.1 logs an IOException and retries, but stops the updater and closes the server on anything else.
            var failure = assertThrows(IOException.class, machine::takeSnapshot);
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
            assertEquals(1, machine.takeSnapshot());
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

    @Test
    void anEntryBeyondTheOfferedBaseDuringAnInstallFencesTheNodeForGood() throws IOException {
        try (var machine = createMachine()) {
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.notifyTermIndexUpdated(1, 0);
            machine.beginInstall(org.apache.ratis.server.protocol.TermIndex.valueOf(1, 10));
            machine.notifyTermIndexUpdated(1, 11);
            machine.abortInstall();
            // Lifting the flag does not lift the fence, and the latched failure names the cause.
            var failure = assertThrows(IOException.class, machine::checkActive);
            assertEquals("An entry beyond the offered base arrived during an install", failure.getMessage());
            assertTrue(machine.isFenced());
            assertEquals(java.util.List.of("An entry beyond the offered base arrived during an install"), stops,
                    "class B fails stop");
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
            assertEquals(1, machine.takeSnapshot());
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
            assertEquals(2, machine.takeSnapshot(), "after the abort snapshots work again");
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
            var stops = new java.util.ArrayList<String>();
            machine.useFailStop((reason, cause) -> stops.add(reason));
            machine.useCheckpointBackoff(new CheckpointBackoff(java.time.Duration.ofSeconds(1),
                    java.time.Duration.ofSeconds(3), now::get));
            genesis(machine);
            machine.applyTransaction(transaction(machine, 1, 1,
                    PointCommandCodec.encode(new PointCommand.Bootstrap(INCARNATION, 100)))).join();

            injected.set(new java.nio.file.FileSystemException("image", null, "No space left on device"));
            assertThrows(IOException.class, machine::takeSnapshot);
            assertEquals(java.util.List.of(), stops, "out of space is retried after the backoff (ADR 0006)");
            machine.ensureReady();

            now.addAndGet(1_000_000_000);
            injected.set(new java.nio.file.FileSystemException("image", null, "Read-only file system"));
            assertThrows(IOException.class, machine::takeSnapshot);
            assertEquals(java.util.List.of(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED), stops);
            assertTrue(machine.isFenced());
            assertEquals(2, attempts.get());

            injected.set(null);
            now.addAndGet(60_000_000_000L);
            machine.beginRequestedCheckpoint();
            assertEquals(-1, machine.takeSnapshot(), "a stopped node publishes no later checkpoint");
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
