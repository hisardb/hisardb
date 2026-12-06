package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
            unsupported[4] = 2;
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
            var failure = assertThrows(IOException.class, machine::ensureReady);
            assertEquals("Committed configuration does not match the fixed voter group", failure.getMessage());
        }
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
