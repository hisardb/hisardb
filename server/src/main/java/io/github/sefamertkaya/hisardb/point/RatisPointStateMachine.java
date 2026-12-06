package io.github.sefamertkaya.hisardb.point;

import java.io.IOException;
import java.util.List;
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
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

final class RatisPointStateMachine extends BaseStateMachine {
    private final RocksPointStore store;
    private final Set<RaftPeerProto> voters;
    private final com.google.protobuf.ByteString incarnation;
    private final LongConsumer beforeLogFlush;
    private final long replayThroughIndex;
    private final LocalCheckpoints checkpoints;
    private final TermIndex restoredBase;
    private volatile SnapshotInfo published;
    private volatile InstallObserver installObserver;
    private IOException failure;
    private boolean bootstrapped;
    private boolean closing;
    private boolean closed;

    RatisPointStateMachine(RocksPointStore store, RaftGroup group, com.google.protobuf.ByteString incarnation) {
        this(store, group, incarnation, index -> {}, -1);
    }

    RatisPointStateMachine(RocksPointStore store, RaftGroup group, com.google.protobuf.ByteString incarnation,
            LongConsumer beforeLogFlush, long replayThroughIndex) {
        this(store, group, incarnation, beforeLogFlush, replayThroughIndex, null);
    }

    /** A null {@code checkpoints} disables snapshots: Ratis then sees no snapshot and never purges. */
    RatisPointStateMachine(RocksPointStore store, RaftGroup group, com.google.protobuf.ByteString incarnation,
            LongConsumer beforeLogFlush, long replayThroughIndex, LocalCheckpoints checkpoints) {
        this(store, group, incarnation, beforeLogFlush, replayThroughIndex, checkpoints, null);
    }

    /**
     * A non-null {@code restoredBase} says the store was restored from that published base. Ratis then replays only
     * the entries after it, so the machine reports it as the latest snapshot and as its applied position.
     */
    RatisPointStateMachine(RocksPointStore store, RaftGroup group, com.google.protobuf.ByteString incarnation,
            LongConsumer beforeLogFlush, long replayThroughIndex, LocalCheckpoints checkpoints,
            TermIndex restoredBase) {
        this.restoredBase = restoredBase;
        if (restoredBase != null) {
            this.published = new PublishedSnapshot(restoredBase);
            this.bootstrapped = store.isBootstrapped();
        }
        this.checkpoints = checkpoints;
        this.store = store;
        this.incarnation = incarnation;
        this.beforeLogFlush = beforeLogFlush;
        this.replayThroughIndex = replayThroughIndex;
        this.voters = group.getPeers().stream().map(RaftPeer::getRaftPeerProto).collect(Collectors.toUnmodifiableSet());
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage) throws IOException {
        super.initialize(server, groupId, raftStorage);
        if (restoredBase != null) {
            // Ratis does not seed this from the snapshot, and it replays from the snapshot index plus one.
            setLastAppliedTermIndex(restoredBase);
        }
    }

    /** The base the store was restored from, if restart used one. */
    java.util.Optional<TermIndex> restoredFrom() {
        return java.util.Optional.ofNullable(restoredBase);
    }

    @Override
    public CompletableFuture<Void> flush(long index) {
        // Ratis 3.2.1 invokes DataApi.flush on the log worker before flushing its output stream.
        beforeLogFlush.accept(index);
        return super.flush(index);
    }

    /**
     * Runs on the Ratis updater thread after every dispatched apply has finished and before the next one starts, so
     * the store holds a contiguous applied prefix. A positive result means that the checkpoint of exactly that prefix
     * is durably published. Any failure throws, and Ratis then records no snapshot and purges nothing.
     */
    @Override
    public long takeSnapshot() throws IOException {
        if (checkpoints == null) {
            return super.takeSnapshot();
        }
        checkActive();
        var base = checkpoints.checkpoint();
        checkActive();
        published = new PublishedSnapshot(TermIndex.valueOf(base.term(), base.index()));
        return base.index();
    }

    /**
     * Reports the base this store was restored from at start and any base published since. Ratis replays from the
     * entry after the reported index, so a base is reported only together with a store that already holds it.
     */
    @Override
    public SnapshotInfo getLatestSnapshot() {
        return published;
    }

    /** Fails when the machine is closing or fenced. Safe to call from any thread. */
    synchronized void checkActive() throws IOException {
        ensureActive();
    }

    /** The newest base: the one restart restored from or this process published, if any. */
    java.util.Optional<TermIndex> publishedBase() {
        var snapshot = published;
        return snapshot == null ? java.util.Optional.empty() : java.util.Optional.of(snapshot.getTermIndex());
    }

    private record PublishedSnapshot(TermIndex termIndex) implements SnapshotInfo {
        @Override
        public TermIndex getTermIndex() {
            return termIndex;
        }

        @Override
        public List<FileInfo> getFiles() {
            // The leader-to-follower file transfer is disabled, so Ratis never reads the file list.
            return List.of();
        }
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

    /**
     * Lets a test see the follower installation callbacks that Ratis makes. The node does not install a snapshot,
     * so the observer decides what the notification answers and the node still fences on pause and reinitialize.
     */
    interface InstallObserver {
        CompletableFuture<TermIndex> notified(org.apache.ratis.proto.RaftProtos.RoleInfoProto role,
                TermIndex firstTermIndexInLog);

        default void paused() {}

        default void reinitialized() {}
    }

    void observeInstall(InstallObserver observer) {
        this.installObserver = observer;
    }

    @Override
    public CompletableFuture<TermIndex> notifyInstallSnapshotFromLeader(
            org.apache.ratis.proto.RaftProtos.RoleInfoProto role, TermIndex firstTermIndexInLog) {
        var observer = installObserver;
        return observer == null ? super.notifyInstallSnapshotFromLeader(role, firstTermIndexInLog)
                : observer.notified(role, firstTermIndexInLog);
    }

    @Override
    public synchronized void pause() {
        var observer = installObserver;
        if (observer != null) {
            observer.paused();
        }
        fence("Unexpected snapshot installation in the retained-log profile", null);
    }

    @Override
    public synchronized void reinitialize() throws IOException {
        var observer = installObserver;
        if (observer != null) {
            observer.reinitialized();
        }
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
            try {
                store.close();
            } finally {
                if (checkpoints != null) {
                    checkpoints.close();
                }
            }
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
