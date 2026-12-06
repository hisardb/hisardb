package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.LongConsumer;
import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.ReplicationLevel;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.RaftProtos.StartLeaderElectionRequestProto;
import org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.AlreadyClosedException;
import org.apache.ratis.protocol.exceptions.LeaderNotReadyException;
import org.apache.ratis.protocol.exceptions.LeaderSteppingDownException;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.protocol.exceptions.NotReplicatedException;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.protocol.exceptions.ServerNotReadyException;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.util.SizeInBytes;

/**
 * Fixed-group reference node for a trusted local test environment.
 * Recovery replays a retained log from genesis into a new point store.
 */
final class RatisPointNode implements AutoCloseable {
    private static final String LOOPBACK = "127.0.0.1";
    private static final SizeInBytes LOG_BATCH_BYTES = SizeInBytes.valueOf("4MB");
    private static final SizeInBytes RPC_MESSAGE_BYTES = SizeInBytes.valueOf("8MB");
    private static final SizeInBytes LOG_WRITE_BUFFER_BYTES = SizeInBytes.valueOf("8MB");
    private static final SizeInBytes LOG_QUEUE_BYTES = SizeInBytes.valueOf("32MB");
    private static final long SUBMISSION_TIMEOUT_SECONDS = 5;

    private final RaftServer server;
    private final RaftGroupId groupId;
    private final ByteString incarnation;
    private final ClientId clientId = ClientId.randomId();
    private final RatisPointStateMachine stateMachine;
    private final VoterGenesis voterOwner;
    private boolean closed;

    private RatisPointNode(RaftServer server, RaftGroupId groupId, ByteString incarnation,
            RatisPointStateMachine stateMachine, VoterGenesis voterOwner) {
        this.server = server;
        this.groupId = groupId;
        this.incarnation = incarnation;
        this.stateMachine = stateMachine;
        this.voterOwner = voterOwner;
    }

    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return start(directory, localId, group, incarnation, index -> {}, (term, index, command) -> {});
    }

    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite)
            throws IOException {
        return start(directory, localId, group, incarnation, beforeLogFlush, beforeWrite, (sender, receiver) -> true);
    }

    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) throws IOException {
        return launch(directory, localId, group, incarnation, beforeLogFlush, beforeWrite, allowPeerMessage,
                StartupOption.FORMAT);
    }

    static RatisPointNode recover(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return recover(directory, localId, group, incarnation, index -> {}, (term, index, command) -> {},
                (sender, receiver) -> true);
    }

    static RatisPointNode recover(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) throws IOException {
        return launch(directory, localId, group, incarnation, beforeLogFlush, beforeWrite, allowPeerMessage,
                StartupOption.RECOVER);
    }

    private static RatisPointNode launch(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, StartupOption option)
            throws IOException {
        Objects.requireNonNull(directory, "directory");
        Objects.requireNonNull(localId, "localId");
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(incarnation, "incarnation");
        Objects.requireNonNull(beforeLogFlush, "beforeLogFlush");
        Objects.requireNonNull(beforeWrite, "beforeWrite");
        Objects.requireNonNull(allowPeerMessage, "allowPeerMessage");
        if (incarnation.size() != PointCommand.IDENTITY_BYTES || group.getPeer(localId) == null) {
            throw new IllegalArgumentException("A 16-byte incarnation and a local voter in the group are required");
        }
        var ports = new HashSet<Integer>();
        for (RaftPeer peer : group.getPeers()) {
            if (peer.getStartupRole() != RaftPeerRole.FOLLOWER || !ports.add(loopbackPort(peer))) {
                throw new IllegalArgumentException("Every voter must have a distinct local peer port");
            }
        }
        boolean recovering = option == StartupOption.RECOVER;
        VoterGenesis owner = recovering ? VoterGenesis.open(directory, localId, group, incarnation)
                : VoterGenesis.create(directory, localId, group, incarnation);
        RaftServer started = null;
        RocksPointStore store = null;
        try {
            Path log = directory.resolve("raft");
            long replayThroughIndex = -1;
            if (recovering) {
                var witnesses = PointRecoveryWitness.load(directory, incarnation);
                replayThroughIndex = RatisLogRecovery.verify(log, group, incarnation, LOG_BATCH_BYTES, witnesses);
            } else {
                Files.createDirectory(log);
            }
            String pointGeneration = recovering ? "points-replay-" + UUID.randomUUID() : "points";
            store = RocksPointStore.create(directory.resolve(pointGeneration), incarnation, beforeWrite);
            var machine = new RatisPointStateMachine(store, group, incarnation, beforeLogFlush, replayThroughIndex);
            var parameters = new Parameters();
            GrpcConfigKeys.Server.setServicesCustomizer(parameters,
                    (builder, services) -> builder.intercept(new PeerProtocolOnly(localId, allowPeerMessage)));
            started = RaftServer.newBuilder()
                    .setServerId(localId)
                    .setGroup(group)
                    .setStateMachineRegistry(id -> group.getGroupId().equals(id) ? machine : null)
                    .setOption(option)
                    .setProperties(properties(log, loopbackPort(group.getPeer(localId))))
                    .setParameters(parameters)
                    .build();
            started.start();
            started.getDivision(group.getGroupId());
            return new RatisPointNode(started, group.getGroupId(), incarnation, machine, owner);
        } catch (IOException | RuntimeException | Error failure) {
            closeAfterFailure(started, failure);
            closeAfterFailure(store, failure);
            closeAfterFailure(owner, failure);
            if (recovering && failure instanceof CompletionException) {
                throw new IOException("Ratis could not recover the retained voter log", failure);
            }
            throw failure;
        }
    }

    ByteString incarnation() {
        return incarnation;
    }

    boolean isLeader() throws IOException {
        return server.getDivision(groupId).getInfo().isLeader();
    }

    record LogProgress(long flushed, long committed, long applied) {}

    /** Samples the three indexes independently without waiting for point application. */
    LogProgress logProgress() throws IOException {
        var log = server.getDivision(groupId).getRaftLog();
        return new LogProgress(log.getFlushIndex(), log.getLastCommittedIndex(),
                stateMachine.getLastAppliedTermIndex().getIndex());
    }

    Optional<PointCommand> commandAt(long index) throws IOException {
        var entry = server.getDivision(groupId).getRaftLog().get(index);
        if (entry != null && entry.hasStateMachineLogEntry()) {
            return Optional.of(RatisPointStateMachine.decodeCommand(entry));
        }
        return Optional.empty();
    }

    /** Serialize the point RPC response with changes to the serving fence. */
    void replyWhileHealthy(Runnable reply) throws IOException {
        stateMachine.replyWhileReady(reply);
    }

    CompletableFuture<PointResult> submit(PointCommand command) {
        try {
            stateMachine.checkAdmission(command);
            var request = RaftClientRequest.newBuilder()
                    .setClientId(clientId)
                    .setServerId(server.getId())
                    .setGroupId(groupId)
                    .setCallId(CallId.getAndIncrement())
                    .setType(RaftClientRequest.writeRequestType(ReplicationLevel.MAJORITY))
                    .setMessage(new RatisPointStateMachine.LocalCommand(PointCommandCodec.encode(command)))
                    .build();
            return server.submitClientRequestAsync(request)
                    .handle((reply, failure) -> complete(reply, failure, command))
                    .orTimeout(SUBMISSION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (IOException | RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private PointResult complete(RaftClientReply reply, Throwable failure, PointCommand command) {
        try {
            if (failure != null) {
                Throwable cause = failure instanceof CompletionException completion ? completion.getCause() : failure;
                throw classify(cause);
            }
            if (!reply.isSuccess()) {
                throw classify(reply.getException());
            }
            stateMachine.checkAdmission(command);
            if (reply.getMessage() instanceof RatisPointStateMachine.LocalResult applied) {
                return applied.result();
            }
            throw new IOException("Unexpected reply from the local point state machine");
        } catch (IOException e) {
            throw new CompletionException(e);
        }
    }

    private static IOException classify(Throwable cause) {
        return switch (cause) {
            case UnavailableException unavailable -> unavailable;
            case NotLeaderException _ -> new UnavailableException("The local node is not the leader", cause);
            case LeaderNotReadyException _, LeaderSteppingDownException _, ServerNotReadyException _,
                    AlreadyClosedException _, ResourceUnavailableException _, NotReplicatedException _,
                    TimeoutIOException _ -> new UnavailableException("The local node cannot commit a point request", cause);
            case null, default -> new IOException("Point consensus or application failed", cause);
        };
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        stateMachine.beginClose();
        try (voterOwner; stateMachine; server) {
            // Drain Ratis callbacks and close the point store before releasing directory ownership.
        }
    }

    private static RaftProperties properties(Path log, int port) {
        var properties = new RaftProperties();
        RaftConfigKeys.Rpc.setType(properties, SupportedRpcType.GRPC);
        GrpcConfigKeys.Server.setHost(properties, LOOPBACK);
        GrpcConfigKeys.Server.setPort(properties, port);
        GrpcConfigKeys.setMessageSizeMax(properties, RPC_MESSAGE_BYTES);
        RaftServerConfigKeys.setStorageDir(properties, List.of(log.toFile()));
        RaftServerConfigKeys.Log.setUseMemory(properties, false);
        RaftServerConfigKeys.Log.setUnsafeFlushEnabled(properties, false);
        RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, false);
        RaftServerConfigKeys.Log.setForceSyncNum(properties, 1);
        RaftServerConfigKeys.Log.setCorruptionPolicy(properties, RaftServerConfigKeys.Log.CorruptionPolicy.EXCEPTION);
        RaftServerConfigKeys.Log.setQueueByteLimit(properties, LOG_QUEUE_BYTES);
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, LOG_WRITE_BUFFER_BYTES);
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, LOG_BATCH_BYTES);
        RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, false);
        RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, false);
        RaftServerConfigKeys.Snapshot.setTriggerWhenStopEnabled(properties, false);
        RaftServerConfigKeys.Snapshot.setTriggerWhenRemoveEnabled(properties, false);
        return properties;
    }

    private static int loopbackPort(RaftPeer peer) {
        String address = peer.getAddress();
        if (address == null || !address.matches("127\\.0\\.0\\.1:[0-9]{1,5}")
                || peer.getAdminAddress() != null || peer.getClientAddress() != null
                || peer.getDataStreamAddress() != null) {
            throw new IllegalArgumentException("The reference profile requires a numeric loopback peer address only");
        }
        int port = Integer.parseInt(address.substring(LOOPBACK.length() + 1));
        if (port == 0 || port > 65_535) {
            throw new IllegalArgumentException("Invalid loopback peer port");
        }
        return port;
    }

    private static void closeAfterFailure(AutoCloseable resource, Throwable failure) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
    }

    static final class UnavailableException extends IOException {
        UnavailableException(String message) {
            super(message);
        }

        UnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static final class PeerProtocolOnly implements ServerInterceptor {
        private static final Set<String> METHODS = Set.of(
                RaftServerProtocolServiceGrpc.getRequestVoteMethod().getFullMethodName(),
                RaftServerProtocolServiceGrpc.getStartLeaderElectionMethod().getFullMethodName(),
                RaftServerProtocolServiceGrpc.getAppendEntriesMethod().getFullMethodName());

        private final RaftPeerId localId;
        private final BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage;

        private PeerProtocolOnly(RaftPeerId localId, BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) {
            this.localId = localId;
            this.allowPeerMessage = allowPeerMessage;
        }

        @Override
        public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
                Metadata headers, ServerCallHandler<Req, Resp> next) {
            if (!METHODS.contains(call.getMethodDescriptor().getFullMethodName())) {
                call.close(Status.UNIMPLEMENTED.withDescription("Only voting and log replication are enabled"),
                        new Metadata());
                return new ServerCall.Listener<>() {};
            }
            return new SimpleForwardingServerCallListener<Req>(next.startCall(call, headers)) {
                private boolean rejected;

                @Override
                public void onMessage(Req message) {
                    if (rejected) {
                        return;
                    }
                    var request = requestHeader(message);
                    if (request == null || request.getRequestorId().isEmpty()) {
                        reject(Status.INVALID_ARGUMENT.withDescription("Missing Raft sender"));
                    } else if (!allowPeerMessage.test(RaftPeerId.valueOf(request.getRequestorId()), localId)) {
                        reject(Status.UNAVAILABLE.withDescription("Raft peer path is unavailable"));
                    } else {
                        super.onMessage(message);
                    }
                }

                @Override
                public void onHalfClose() {
                    if (!rejected) {
                        super.onHalfClose();
                    }
                }

                private void reject(Status status) {
                    rejected = true;
                    call.close(status, new Metadata());
                }
            };
        }

        private static RaftRpcRequestProto requestHeader(Object message) {
            // The listener sees each message, including appends on a previously opened stream.
            return switch (message) {
                case RequestVoteRequestProto vote -> vote.getServerRequest();
                case StartLeaderElectionRequestProto election -> election.getServerRequest();
                case AppendEntriesRequestProto append -> append.getServerRequest();
                case null, default -> null;
            };
        }
    }
}
