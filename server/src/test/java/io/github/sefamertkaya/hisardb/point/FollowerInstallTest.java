package io.github.sefamertkaya.hisardb.point;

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
        // No Ratis division here: the follower's log is empty.
        install.useLogEnd(() -> -1);
    }

    @AfterEach
    void close() throws Exception {
        install.close();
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
            // An unapplied entry at the end of the log: the own prefix does not reach it, so no answer from it.
            var logEnd = new java.util.concurrent.atomic.AtomicLong(3);
            attempt.useLogEnd(logEnd::get);
            var pending = attempt.notified(role("point-9"), TermIndex.valueOf(1, 3));
            long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (attempt.lastFailure() == null && System.nanoTime() < until) {
                Thread.sleep(20);
            }
            assertTrue(attempt.lastFailure().getMessage().contains("not a peer of the group"),
                    "it went on to fetch, from a leader outside the group: " + attempt.lastFailure());
            assertFalse(pending.isDone());
            assertTrue(ownPublisher.current().isEmpty(), "and published nothing");

            // Once the log ends at the applied prefix the attempt answers with a checkpoint of it. The leader is
            // outside the group, so any fetch would fail: the answer must come from the own prefix.
            logEnd.set(2);
            var answer = pending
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
