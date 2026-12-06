package io.github.sefamertkaya.hisardb.point;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

final class RatisPointStateMachine extends BaseStateMachine {
    private final RocksPointStore store;
    private final Set<RaftPeerProto> voters;
    private final com.google.protobuf.ByteString incarnation;
    private final LongConsumer beforeLogFlush;
    private final long replayThroughIndex;
    private IOException failure;
    private boolean bootstrapped;
    private boolean closing;
    private boolean closed;

    RatisPointStateMachine(RocksPointStore store, RaftGroup group, com.google.protobuf.ByteString incarnation) {
        this(store, group, incarnation, index -> {}, -1);
    }

    RatisPointStateMachine(RocksPointStore store, RaftGroup group, com.google.protobuf.ByteString incarnation,
            LongConsumer beforeLogFlush, long replayThroughIndex) {
        this.store = store;
        this.incarnation = incarnation;
        this.beforeLogFlush = beforeLogFlush;
        this.replayThroughIndex = replayThroughIndex;
        this.voters = group.getPeers().stream().map(RaftPeer::getRaftPeerProto).collect(Collectors.toUnmodifiableSet());
    }

    @Override
    public CompletableFuture<Void> flush(long index) {
        // Ratis 3.2.1 invokes DataApi.flush on the log worker before flushing its output stream.
        beforeLogFlush.accept(index);
        return super.flush(index);
    }

    synchronized void ensureReady() throws IOException {
        ensureActive();
        if (!bootstrapped) {
            throw new RatisPointNode.UnavailableException("The committed point bootstrap has not been applied");
        }
        if (getLastAppliedTermIndex().getIndex() < replayThroughIndex) {
            throw new RatisPointNode.UnavailableException("The retained committed prefix is still replaying");
        }
    }

    synchronized void replyWhileReady(Runnable reply) throws IOException {
        ensureReady();
        reply.run();
    }

    synchronized void checkAdmission(PointCommand command) throws IOException {
        if (command instanceof PointCommand.Bootstrap bootstrap) {
            if (replayThroughIndex >= 0) {
                ensureReady();
            } else {
                ensureActive();
            }
            if (!incarnation.equals(bootstrap.incarnation())) {
                throw new IllegalArgumentException("Bootstrap incarnation must match the local group");
            }
        } else {
            ensureReady();
        }
    }

    private void ensureActive() throws IOException {
        if (closing) {
            throw new RatisPointNode.UnavailableException("The point node is closing");
        }
        if (failure != null) {
            throw failure;
        }
        store.ensureHealthy();
    }

    @Override
    public synchronized TransactionContext startTransaction(RaftClientRequest request) throws IOException {
        ensureActive();
        if (!(request.getMessage() instanceof LocalCommand)) {
            throw new IOException("Point commands require the local admission path");
        }
        return super.startTransaction(request);
    }

    @Override
    public synchronized CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        try {
            ensureActive();
            var entry = transaction.getLogEntry();
            PointCommand command = decodeCommand(entry);
            PointResult result = store.apply(entry.getTerm(), entry.getIndex(), command);
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            if (command instanceof PointCommand.Bootstrap && result == PointResult.Ack.OK) {
                bootstrapped = true;
            }
            return CompletableFuture.completedFuture(new LocalResult(result));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(fence("Committed point application failed", e));
        }
    }

    static PointCommand decodeCommand(LogEntryProto entry) throws IOException {
        ByteString bytes = entry.getStateMachineLogEntry().getLogData();
        if (bytes.size() > PointCommand.MAX_MESSAGE_BYTES) {
            throw new IOException("Persisted point command exceeds its size limit");
        }
        return PointCommandCodec.decode(com.google.protobuf.ByteString.copyFrom(bytes.asReadOnlyByteBuffer()));
    }

    @Override
    public synchronized void notifyConfigurationChanged(long term, long index, RaftConfigurationProto configuration) {
        if (!RatisLogRecovery.matchesFixedVoters(configuration, voters)) {
            fence("Committed configuration does not match the fixed voter group", null);
        }
        // Ratis 3.2.1 calls notifyTermIndexUpdated for the same configuration entry.
    }

    @Override
    public synchronized void notifyTermIndexUpdated(long term, long index) {
        try {
            ensureActive();
            store.advance(term, index);
            updateLastAppliedTermIndex(term, index);
        } catch (IOException | RuntimeException e) {
            fence("Committed point metadata application failed", e);
        }
    }

    @Override
    public synchronized void notifyLogFailed(Throwable cause, LogEntryProto entry) {
        fence("Persistent Raft log failed", cause);
    }

    @Override
    public synchronized void notifyGroupRemove() {
        fence("Unexpected removal of the fixed voter group", null);
    }

    @Override
    public CompletableFuture<Message> query(Message message) {
        return CompletableFuture.failedFuture(new IOException("Point reads require committed markers"));
    }

    @Override
    public CompletableFuture<Message> queryStale(Message message, long index) {
        return query(message);
    }

    @Override
    public synchronized void pause() {
        fence("Unexpected snapshot installation in the retained-log profile", null);
    }

    @Override
    public synchronized void reinitialize() throws IOException {
        throw fence("Snapshot installation is disabled in the retained-log profile", null);
    }

    synchronized void beginClose() {
        closing = true;
    }

    @Override
    public synchronized void close() throws IOException {
        beginClose();
        if (!closed) {
            closed = true;
            store.close();
        }
    }

    private IOException fence(String reason, Throwable cause) {
        if (failure == null) {
            failure = new IOException(reason, cause);
        }
        return failure;
    }

    record LocalCommand(ByteString getContent) implements Message {
        LocalCommand(com.google.protobuf.ByteString command) {
            this(ByteString.copyFrom(command.asReadOnlyByteBuffer()));
        }

        @Override
        public String toString() {
            return "Local point command (" + getContent.size() + " bytes)";
        }
    }

    // Local submissions receive the result directly. Peer RPCs carry only log entries.
    record LocalResult(PointResult result) implements Message {
        @Override
        public ByteString getContent() {
            return ByteString.EMPTY;
        }

        @Override
        public String toString() {
            return "Local point result";
        }
    }
}
