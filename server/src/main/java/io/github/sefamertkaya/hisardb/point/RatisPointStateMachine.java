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
    private volatile RocksPointStore store;
    private final Set<RaftPeerProto> voters;
    private final com.google.protobuf.ByteString incarnation;
    private final LongConsumer beforeLogFlush;
    private volatile long replayThroughIndex;
    private final LocalCheckpoints checkpoints;
    private final TermIndex restoredBase;
    private volatile SnapshotInfo published;
    private volatile InstallObserver installObserver;
    private volatile FollowerInstall install;
    /** This voter's own switches (ADR 0003 decision 8); every voter of the cluster must run the committed ones. */
    private ClusterProfile profile = ClusterProfile.REFERENCE;
    /** True from adoption until the reload has finished: nothing may apply, checkpoint or serve in between. */
    private volatile boolean installing;
    private volatile TermIndex pendingInstall;
    private volatile TermIndex installTarget;
    private boolean skippedDuringInstall;
    private IOException failure;
    private boolean bootstrapped;
    private boolean closing;
    /** Set when the node closes itself, as opposed to Ratis closing a failed division. */
    private boolean orderlyClose;
    /** Set once the node has started: from then on a close that the node did not start fails stop (M1-04j). */
    private boolean running;
    private boolean closed;

    private final Object snapshotLock = new Object();

    /** Fail-stop reasons of the local storage I/O errors of ADR 0007, apart from committed application. */
    static final String CHECKPOINT_STORAGE_FAILED = "Point storage failed while checkpointing";
    static final String SCAN_STORAGE_FAILED = "Point storage failed while reading a scan page";
    static final String TRANSFER_STORAGE_FAILED = "Point storage failed while serving a checkpoint";
    static final String INSTALL_STORAGE_FAILED = "Point storage failed during an install";
    static final String SPACE_PROBE_FAILED = "Point storage failed while reading its free space";
    static final String CHECKPOINT_UNCERTAIN = "Point checkpoint publication is uncertain";
    /** ADR 0009 decision B4: a table differs from the checksum RocksDB recorded when it wrote it (ADR 0008 class A). */
    static final String CHECKPOINT_TABLE_DAMAGED = "A point table differs from its recorded checksum";
    static final String RATIS_CLOSED = "Ratis closed the point state machine by itself";
    static final String INSTALL_OFF_PURGED = "The leader purged past this voter, whose follower install is off";
    private volatile CheckpointBackoff checkpointBackoff;
    private final java.util.concurrent.atomic.AtomicInteger requestedCheckpoints =
            new java.util.concurrent.atomic.AtomicInteger();
    private volatile long recordBase = -1;
    private java.nio.file.Path recordRoot;
    private volatile FailStop failStopAction = FailStop.FENCE;
    /** How many times Ratis has started a reload, which is when it consumed an install answer. */
    private long reloadsStarted;
    private boolean stopped;
    private volatile ScanRegistry scans;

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
        // Ratis asserts that the machine is PAUSED before it calls reinitialize, and nothing else drives this state.
        getLifeCycle().startAndTransition(() -> {});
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
     * is durably published. Any failure throws an {@link IOException}, and Ratis then logs it, records no snapshot,
     * purges nothing and tries again after a later apply batch. A runtime exception would make the Ratis updater stop
     * and close the server, so it is rethrown as an {@link IOException}. An I/O error of the local storage is not
     * retried: it fails stop first (ADR 0007). Out of space is retried (ADR 0006).
     *
     * <p>With a backoff set ({@link #useCheckpointBackoff}), an automatic attempt that falls within the backoff after
     * a failure returns -1 without checkpointing: Ratis then records nothing and asks again after a later apply batch.
     * A requested checkpoint ({@link #beginRequestedCheckpoint}) always tries.
     */
    @Override
    public long takeSnapshot() throws IOException {
        return takeSnapshot(true);
    }

    /** Publishes a checkpoint of the applied prefix now, outside the backoff. See {@link #takeSnapshot()}. */
    long publishCheckpoint() throws IOException {
        return takeSnapshot(false);
    }

    private long takeSnapshot(boolean automatic) throws IOException {
        // Ratis calls this on the updater thread and an install attempt may call it on its own. The lock keeps the
        // install check, the publication and the reported base together, and orders them against an install start.
        synchronized (snapshotLock) {
            if (checkpoints == null || installing) {
                return super.takeSnapshot();
            }
            var backoff = checkpointBackoff;
            // Read the request mark under the lock: an install's own checkpoint may have held it for long.
            if (automatic && requestedCheckpoints.get() == 0 && backoff != null && !backoff.ready()) {
                return super.takeSnapshot();
            }
            try {
                checkActive();
                if (!bootstrapApplied()) {
                    // ADR 0003 decision 8: a voter checks the cluster profile when it applies the bootstrap. A base below
                    // the bootstrap would let a voter with unchecked switches purge, so none is published before it.
                    return super.takeSnapshot();
                }
                var base = checkpoints.checkpoint();
                checkActive();
                published = new PublishedSnapshot(TermIndex.valueOf(base.term(), base.index()));
                if (backoff != null) {
                    backoff.succeeded();
                }
                return base.index();
            } catch (IOException | RuntimeException e) {
                if (StorageErrors.isIoError(e)) {
                    // ADR 0007: an I/O error of the local storage is not retried. Other failures, out of space
                    // included (ADR 0006), are retried after the backoff.
                    failStop(CHECKPOINT_STORAGE_FAILED, e);
                } else if (StorageErrors.isDamaged(e)) {
                    failStop(CHECKPOINT_TABLE_DAMAGED, e);
                } else if (checkpoints.publisherFenced()) {
                    // ADR 0008: a publication whose outcome is uncertain fences the publisher for good, so no base
                    // and no purge would follow. The restart validates whichever pointer survived.
                    failStop(CHECKPOINT_UNCERTAIN, e);
                }
                if (backoff != null) {
                    backoff.failed();
                }
                throw e instanceof IOException io ? io : new IOException("Taking a checkpoint failed", e);
            }
        }
    }

    /** Spaces out automatic checkpoint attempts after failures, so a persistent failure does not repeat per batch. */
    void useCheckpointBackoff(CheckpointBackoff backoff) {
        this.checkpointBackoff = java.util.Objects.requireNonNull(backoff, "backoff");
    }

    /** Marks a requested checkpoint as pending, so the next Ratis attempt ignores the backoff. */
    void beginRequestedCheckpoint() {
        requestedCheckpoints.incrementAndGet();
    }

    void endRequestedCheckpoint() {
        requestedCheckpoints.decrementAndGet();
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

    /**
     * Whether this node serves requests and, if not, why (ADR 0008 decision 3): a transient refusal, such as an install
     * or a close, or the reason of a fail stop that left the process running, as in-process tests do.
     */
    synchronized RatisPointNode.Health health() {
        if (failure != null) {
            // A fail stop also marks an install as running, to block reloads: report the failure, not that.
            return new RatisPointNode.Health(false, stopped, failure.getMessage());
        }
        try {
            ensureReady();
            return RatisPointNode.Health.SERVING;
        } catch (IOException refused) {
            return new RatisPointNode.Health(false, stopped, refused.getMessage());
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
            if (!profile.equals(bootstrap.profile())) {
                throw new IllegalArgumentException("Bootstrap profile must match this voter's switches");
            }
        } else {
            ensureReady();
        }
    }

    private void ensureActive() throws IOException {
        if (installing) {
            throw new RatisPointNode.UnavailableException("A checkpoint is being installed");
        }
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
            throw new StorageErrors.CheckFailed("Point commands require the local admission path");
        }
        return super.startTransaction(request);
    }

    @Override
    public synchronized CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        try {
            var entry = transaction.getLogEntry();
            if (installing && transaction.getServerRole() == org.apache.ratis.proto.RaftProtos.RaftPeerRole.LEADER) {
                // A skipped apply would give a waiting client a made-up result.
                return CompletableFuture.failedFuture(fenceForGood("A leader cannot apply while an install is pending", null));
            }
            if (coveredByInstall(entry.getIndex())) {
                // The base being installed already holds this entry. No client waits on a follower's apply.
                return CompletableFuture.completedFuture(new LocalResult(PointResult.Ack.OK));
            }
            ensureActive();
            PointCommand command = decodeCommand(entry);
            var applying = store;
            var registry = scans;
            boolean leader = transaction.getServerRole() == org.apache.ratis.proto.RaftProtos.RaftPeerRole.LEADER;
            // Capture runs inside the store's apply, after the marker's progress is durable (ADR 0004 decision 3).
            PointResult result = applying.apply(entry.getTerm(), entry.getIndex(), command, registry == null ? null
                    : (term, marker) -> registry.capture(marker.scanId(), term, leader, applying.generation(),
                            applying.pins()));
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            retireInstallRecord(entry.getIndex());
            if (command instanceof PointCommand.Bootstrap && result == PointResult.Ack.OK) {
                bootstrapped = true;
                if (profileMismatchStops()) {
                    // Class B (ADR 0008): this voter cannot run the cluster's switches.
                    return CompletableFuture.failedFuture(failure);
                }
            }
            return CompletableFuture.completedFuture(new LocalResult(result));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(applyFailed("Committed point application failed", e));
        }
    }

    static PointCommand decodeCommand(LogEntryProto entry) throws IOException {
        ByteString bytes = entry.getStateMachineLogEntry().getLogData();
        if (bytes.size() > PointCommand.MAX_MESSAGE_BYTES) {
            throw new StorageErrors.CheckFailed("Persisted point command exceeds its size limit");
        }
        return PointCommandCodec.decode(com.google.protobuf.ByteString.copyFrom(bytes.asReadOnlyByteBuffer()));
    }

    @Override
    public synchronized void notifyConfigurationChanged(long term, long index, RaftConfigurationProto configuration) {
        if (!RatisLogRecovery.matchesFixedVoters(configuration, voters)) {
            fenceForGood("Committed configuration does not match the fixed voter group", null);
        }
        // Ratis 3.2.1 calls notifyTermIndexUpdated for the same configuration entry.
    }

    @Override
    public synchronized void notifyTermIndexUpdated(long term, long index) {
        try {
            if (coveredByInstall(index)) {
                return;
            }
            ensureActive();
            store.advance(term, index);
            updateLastAppliedTermIndex(term, index);
            retireInstallRecord(index);
        } catch (IOException | RuntimeException e) {
            applyFailed("Committed point metadata application failed", e);
        }
    }

    /**
     * A RocksDB failure in committed application fails stop: after a failed sync the page cache cannot be trusted, so
     * the node neither retries the write nor serves from that store (maintainer decision, December 8, 2026; ADR 0006
     * decision 6). Every other application failure is a permanent fence and fails stop too (ADR 0008), unless the node
     * closes or already stopped: then the entry is refused and replayed from the retained log at the next start. A
     * closing node refuses entries before they reach the store, so its own close never fails stop here. Callers hold
     * the monitor.
     */
    private IOException applyFailed(String reason, Exception failure) {
        if (failure instanceof RocksPointStore.StorageFailure) {
            failStop("Point storage failed", failure);
            return this.failure;
        }
        if (StorageErrors.classify(failure) == StorageErrors.Kind.STATE) {
            // A closing or installing node, or a closed store generation, refused the entry: no evidence of damage.
            return fence(reason, failure);
        }
        return fenceForGood(reason, failure);
    }

    /**
     * Ratis 3.2.1 keeps the division running after a log write fails: its log worker fails that task and every later
     * one, so the log never accepts another entry, while the follower still answers heartbeats. The node therefore
     * fails stop, as an ambiguous install does, and the restart recovers through the verified path (ADR 0005). During
     * the node's own close it only fences.
     */
    @Override
    public synchronized void notifyLogFailed(Throwable cause, LogEntryProto entry) {
        if (orderlyClose) {
            fence("Persistent Raft log failed", cause);
        } else {
            failStop("Persistent Raft log failed", cause);
        }
    }

    /**
     * Ratis 3.2.1 calls this when this node learns of a new leader, itself included, but not when the leader it knows
     * becomes none ({@code ServerState.setLeader}); a step-down of this node reaches {@link #notifyNotLeader}. A view
     * is bound to the term of its marker, so every view of this process ends.
     */
    @Override
    public void notifyLeaderChanged(org.apache.ratis.protocol.RaftGroupMemberId member,
            org.apache.ratis.protocol.RaftPeerId newLeader) {
        endAllViews();
    }

    /**
     * Ratis 3.2.1 calls this from {@code LeaderStateImpl.stop} whenever this node stops leading. That includes a leader
     * that loses its majority and steps down within its term, which does not change the leader it knows and so does
     * not call {@link #notifyLeaderChanged}.
     */
    @Override
    public void notifyNotLeader(java.util.Collection<TransactionContext> pending) throws IOException {
        endAllViews();
        super.notifyNotLeader(pending);
    }

    private void endAllViews() {
        var registry = scans;
        if (registry != null) {
            registry.releaseAll();
        }
    }

    /** Lets this process capture scan views when it applies its own markers as leader. */
    void useScans(ScanRegistry registry) {
        this.scans = java.util.Objects.requireNonNull(registry, "registry");
    }

    /** The generation of the store that applies now. */
    com.google.protobuf.ByteString storeGeneration() {
        return store.generation();
    }

    /** RocksDB's count of the snapshots the current store holds. */
    long liveSnapshots() throws IOException {
        return store.liveSnapshots();
    }

    @Override
    public synchronized void notifyGroupRemove() {
        fenceForGood("Unexpected removal of the fixed voter group", null);
    }

    @Override
    public CompletableFuture<Message> query(Message message) {
        return CompletableFuture.failedFuture(new StorageErrors.CheckFailed("Point reads require committed markers"));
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

    /** Routes the follower installation to the attempt of {@link FollowerInstall}. Without one the node installs nothing. */
    synchronized ClusterProfile profile() {
        return profile;
    }

    private synchronized boolean bootstrapApplied() {
        return bootstrapped;
    }

    /** Sets this voter's own switches. The start compares them with the store's committed profile. */
    synchronized void useProfile(ClusterProfile profile) {
        this.profile = java.util.Objects.requireNonNull(profile, "profile");
    }

    /** The reason a voter refuses or stops when its switches differ from the committed cluster profile. */
    static String profileMismatch(ClusterProfile committed, ClusterProfile local) {
        return "The committed cluster profile (" + committed + ") differs from this voter's (" + local + ")";
    }

    /** Fails stop if the store holds a committed profile that differs from this voter's. Callers hold the monitor. */
    private boolean profileMismatchStops() {
        var committed = store.committedProfile().orElse(null);
        if (committed == null || committed.equals(profile)) {
            return false;
        }
        failStop(profileMismatch(committed, profile), null);
        return true;
    }

    void useInstall(FollowerInstall install) {
        this.install = install;
    }

    java.util.Optional<FollowerInstall> install() {
        return java.util.Optional.ofNullable(install);
    }

    @Override
    public CompletableFuture<TermIndex> notifyInstallSnapshotFromLeader(
            org.apache.ratis.proto.RaftProtos.RoleInfoProto role, TermIndex firstTermIndexInLog) {
        var observer = installObserver;
        if (observer != null) {
            return observer.notified(role, firstTermIndexInLog);
        }
        var attempt = install;
        if (attempt == null) {
            // The leader purged an entry this voter still needs, and without install it would stall for good: the
            // switches differ across voters (ADR 0003 decision 8), for example on a voter that never applied the
            // committed bootstrap. Fail stop so that the mismatch is seen.
            synchronized (this) {
                if (!stopped) {
                    failStop(INSTALL_OFF_PURGED, null);
                }
            }
            return new CompletableFuture<>();
        }
        return attempt.notified(role, firstTermIndexInLog);
    }

    java.util.Optional<Throwable> installFailure() {
        var attempt = install;
        return attempt == null ? java.util.Optional.empty() : java.util.Optional.ofNullable(attempt.lastFailure());
    }

    /** The applied position, which only moves forward until an install replaces the store. */
    TermIndex appliedTermIndex() {
        return getLastAppliedTermIndex();
    }

    /**
     * Fences serving and the apply sequence for an adoption of {@code offered}. Holding the monitor means no apply is
     * running, and later ones fail. Rejects an offer that is not ahead of the applied prefix, so nothing rolls back.
     */
    void beginInstall(TermIndex offered) throws IOException {
        synchronized (snapshotLock) {
            synchronized (this) {
                beginInstallLocked(offered);
            }
        }
    }

    private void beginInstallLocked(TermIndex offered) throws IOException {
        ensureActive();
        var base = published;
        if (base != null && offered.getIndex() <= base.getIndex()) {
            throw new StorageErrors.CheckFailed(
                    "The offered position " + offered + " is not ahead of the published base "
                    + base.getTermIndex());
        }
        // The attempt fetches only offers at or beyond the log end, which is at or beyond the applied prefix. This is
        // the local guard that an answer never moves the store back.
        if (offered.getIndex() <= getLastAppliedTermIndex().getIndex()) {
            throw new StorageErrors.CheckFailed(
                    "The offered position " + offered + " is not ahead of the applied prefix "
                    + getLastAppliedTermIndex());
        }
        installTarget = offered;
        skippedDuringInstall = false;
        installing = true;
    }

    /**
     * Answers a notification whose need this follower's own published base already covers. Nothing is fetched or
     * published: the node fences and Ratis reloads it from that base, replaying the retained log after it.
     */
    void adoptPublished(TermIndex base) throws IOException {
        synchronized (snapshotLock) {
            synchronized (this) {
                adoptPublishedLocked(base);
            }
        }
    }

    private void adoptPublishedLocked(TermIndex base) throws IOException {
        ensureActive();
        var current = published;
        if (current == null || !current.getTermIndex().equals(base)) {
            throw new StorageErrors.CheckFailed("The base " + base + " is not the one this follower reports");
        }
        installTarget = base;
        skippedDuringInstall = false;
        installing = true;
        pendingInstall = base;
    }

    /**
     * While an install is pending, an entry at or below the offered position needs no apply: the base covers it. Once
     * the answer is given, no entry needs one: the reload resets the applied position to the base and Ratis replays
     * the log after it. An entry beyond the offer before the answer is unexpected and fences the node.
     */
    private boolean coveredByInstall(long index) {
        if (!installing) {
            return false;
        }
        var target = installTarget;
        if (failure == null && target != null && (index <= target.getIndex() || pendingInstall != null)) {
            skippedDuringInstall = true;
            return true;
        }
        fenceForGood("An entry beyond the offered base arrived during an install", null);
        return false;
    }

    /**
     * Ends an adoption that never published, so the node serves again. If an apply was skipped for it, the store is
     * missing that entry and the node stays fenced.
     */
    synchronized void abortInstall() {
        if (pendingInstall != null) {
            return;
        }
        if (skippedDuringInstall) {
            // The store misses entries that only the restart path replays from the retained log.
            failStop("Entries were skipped for an install that did not complete", null);
            return;
        }
        installTarget = null;
        installing = false;
    }

    /** The division's current Raft term, which Ratis persists before it acts on a leader's notification. */
    /**
     * The index of the last entry in the division's Raft log. An install must never answer below it: Ratis 3.2.1
     * then resets the log writer to the answered index while the entries after it stay in the log, and the next
     * append fails the writer's index check and closes the division.
     */
    long lastLogIndex() throws IOException {
        try {
            var log = getServer().getNow(null).getDivision(getGroupId()).getRaftLog();
            return log.getNextIndex() - 1;
        } catch (NullPointerException | IOException missing) {
            throw new StorageErrors.Inactive("The Raft division is not available", missing);
        }
    }

    long currentTerm() throws IOException {
        try {
            return getServer().getNow(null).getDivision(getGroupId()).getInfo().getCurrentTerm();
        } catch (NullPointerException | IOException missing) {
            throw new StorageErrors.Inactive("The Raft division is not available", missing);
        }
    }

    /**
     * Handles a failed scan page read (ADR 0004 decision 7). An I/O error of the local storage fails stop (ADR 0007),
     * and so does any other storage or invariant failure, such as a checksum mismatch, as a permanent fence of class A
     * (ADR 0008). A closed or busy component fails only the page. The caller holds no borrowed iterator.
     */
    synchronized void scanReadFailed(String reason, Throwable cause) {
        switch (StorageErrors.classify(cause)) {
            case IO_ERROR -> failStop(SCAN_STORAGE_FAILED, cause);
            // A closed or busy component, or a full volume (ADR 0006), is transient: only this page fails (ADR 0008
            // decision 2).
            case STATE, OUT_OF_SPACE -> { }
            default -> fenceForGood(reason, cause);
        }
    }

    synchronized boolean isFenced() {
        return failure != null;
    }

    /** Whether an adoption is under way: begun or answered and not yet reloaded or aborted. */
    synchronized boolean isInstalling() {
        return installing;
    }

    /** The base is published. From here the node either reloads from it or stays fenced. */
    synchronized void adopted(TermIndex base) {
        pendingInstall = base;
    }

    /** Sets what a fail stop does after fencing. The node launch sets it; the default only fences. */
    void useFailStop(FailStop action) {
        this.failStopAction = java.util.Objects.requireNonNull(action, "action");
    }

    /**
     * Fences the node for good and hands it to the fail-stop action: an install became ambiguous after its base was
     * published or left the store missing entries (ADR 0003), the persistent Raft log failed, the local storage reported
     * an I/O error (ADR 0007), or a permanent fence of class A or B was met (ADR 0008). Only a fresh instance recovers
     * it.
     */
    synchronized void failStop(String reason, Throwable cause) {
        var fenced = fence(reason, cause);
        stopped = true;
        installing = true;
        failStopAction.stop(reason, fenced);
    }

    /**
     * Fails stop from a new thread, for a caller that holds a lock that must not be held while taking this monitor, or
     * that runs on a foreign thread. Nothing happens if the node already failed stop or closes itself (ADR 0007
     * decision 3).
     */
    void failStopLater(String reason, Throwable cause) {
        Thread.ofPlatform().daemon().name("hisardb-fail-stop").start(() -> {
            synchronized (this) {
                if (!stopped && !orderlyClose) {
                    failStop(reason, cause);
                }
            }
        });
    }

    /** Reading the volume's free space failed. An I/O error fails stop (ADR 0007). Called from the sampler thread. */
    void spaceProbeFailed(Throwable failure) {
        if (StorageErrors.isIoError(failure)) {
            failStopLater(SPACE_PROBE_FAILED, failure);
        }
    }

    synchronized long reloadsStarted() {
        return reloadsStarted;
    }

    /**
     * Waits until Ratis consumes an answered install, which it shows by starting a reload. Ratis 3.2.1 consumes an
     * answer only on the next notification from a leader and refuses appends until then. After a leader change, a new
     * leader that still holds the follower's next entry sends appends instead, so the answer can stay unconsumed for
     * good, and so can a leader whose first entry is below the one that started the install (Ratis then fails a
     * precondition on its notification). Then, and if the node was fenced or Ratis closed the division while it waited,
     * the install is ambiguous after publication: fail stop. Returns early only when the node itself closes.
     */
    synchronized void awaitReload(long startedBefore, TermIndex answered, java.time.Duration deadline)
            throws InterruptedException {
        long until = System.nanoTime() + deadline.toNanos();
        try {
            while (reloadsStarted <= startedBefore && !closing && failure == null) {
                long left = until - System.nanoTime();
                if (left <= 0) {
                    failStop("Ratis did not consume the install answer " + answered + " within " + deadline, null);
                    return;
                }
                java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this, left);
            }
        } finally {
            // Also when the wait is interrupted: a close by Ratis interrupts the install thread.
            if (reloadsStarted <= startedBefore && (closing || failure != null) && !orderlyClose) {
                failStop("The node was fenced or closed before Ratis consumed the install answer " + answered,
                        failure);
            }
        }
    }

    @Override
    public synchronized void pause() {
        var observer = installObserver;
        if (observer != null) {
            observer.paused();
        }
        if (pendingInstall != null && observer == null) {
            // Ratis may call this again for the same answer. Pausing is idempotent.
            if (getLifeCycleState() == org.apache.ratis.util.LifeCycle.State.RUNNING) {
                getLifeCycle().transition(org.apache.ratis.util.LifeCycle.State.PAUSING);
                getLifeCycle().transition(org.apache.ratis.util.LifeCycle.State.PAUSED);
            }
            return;
        }
        fenceForGood("Unexpected snapshot installation in the retained-log profile", null);
    }

    /**
     * Runs on the Ratis updater thread. Builds a new store generation from exactly the base that was published, outside
     * the monitor because that can take long, and swaps it in under the monitor. Every step that can fail comes before
     * the swap, so a failure leaves the old store to be closed by {@link #close()} and the node fenced.
     */
    @Override
    public void reinitialize() throws IOException {
        TermIndex base;
        FollowerInstall attempt;
        synchronized (this) {
            reloadsStarted++;
            notifyAll();
            var observer = installObserver;
            if (observer != null) {
                observer.reinitialized();
            }
            base = pendingInstall;
            attempt = install;
            if (base == null || attempt == null || observer != null) {
                // Ratis has already moved its log to a snapshot that this node did not install.
                failStop("Snapshot installation is disabled in the retained-log profile", null);
                throw failure;
            }
            if (failure != null) {
                // Fenced after the base was published and the answer consumed: the reload cannot be trusted.
                failStop("A reload started on a fenced node", failure);
                throw failure;
            }
        }
        RocksPointStore replacement = null;
        java.nio.file.Path replaced = null;
        try {
            try {
                attempt.at(FollowerInstall.Step.RELOADING);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted before the reload", interrupted);
            }
            replacement = attempt.reopen(base);
            // End the old generation's views outside the monitor: the wait for open iterators must not block under
            // it. No marker applies to the old store any more while the install is pending.
            endViews(store);
            synchronized (this) {
                if (failure != null) {
                    throw failure;
                }
                var installed = replacement.committedProfile().orElse(null);
                if (installed != null && !installed.equals(profile)) {
                    // ADR 0003 decision 8: the installed base carries the profile that the cluster's bootstrap fixed.
                    // Stop before adopting it.
                    failStop(profileMismatch(installed, profile), null);
                    throw failure;
                }
                checkpoints.useStore(replacement);
                // The base is published on disk already. Expose it before the applied position moves, so a reader that
                // sees the follower applied up to the base also sees the base (publishedBase reads without this lock).
                published = new PublishedSnapshot(base);
                setLastAppliedTermIndex(base);
                getLifeCycle().startAndTransition(() -> {});
                var old = store;
                store = replacement;
                bootstrapped = replacement.isBootstrapped();
                replayThroughIndex = Math.max(replayThroughIndex, base.getIndex());
                pendingInstall = null;
                installTarget = null;
                installing = false;
                keepInstallRecordUntilBeyond(base.getIndex(), attempt.voterRoot());
                try {
                    old.close();
                    if (!closed) {
                        // A close that finished meanwhile may be releasing the voter directory: leave the old
                        // generation to the next restart.
                        replaced = old.directory();
                    }
                } catch (RuntimeException closeFailure) {
                    // The replacement is already serving. The old generation is only evidence on disk.
                    attempt.recordFailure(closeFailure);
                }
                if (closed) {
                    // A close finished while this reload ran: it closed the store it saw, so close the replacement
                    // too. Ratis 3.2.1 waits for this thread without interrupting it, and an exception here would
                    // make the updater close the server again from inside that wait. The replacement has never
                    // applied an entry, so it has no view and the close does not wait for a borrower.
                    replacement.close();
                }
            }
        } catch (IOException | RuntimeException | Error failure) {
            if (replacement != null) {
                try {
                    replacement.close();
                } catch (RuntimeException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            synchronized (this) {
                // Ratis has moved its log to the base, so the old instance cannot continue.
                if (!stopped) {
                    failStop("Reopening from the installed base failed", failure);
                }
                throw this.failure;
            }
        }
        if (replaced != null) {
            // Outside the monitor: deleting the old generation may take a while.
            attempt.retireReplaced(replaced, base);
        }
        try {
            attempt.at(FollowerInstall.Step.REOPENED);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * While the log does not yet hold an entry after an installed base, restart needs the {@code install-base} record
     * to accept that base. Once an entry after it is applied and flushed, the record is deleted, so that a voter that
     * later loses its whole log refuses to start instead of starting from the base.
     */
    synchronized void keepInstallRecordUntilBeyond(long base, java.nio.file.Path voterRoot) {
        recordRoot = voterRoot;
        recordBase = recordBase < 0 ? base : Math.min(recordBase, base);
    }

    private void retireInstallRecord(long index) {
        long base = recordBase;
        if (base < 0 || index <= base || installing) {
            return;
        }
        try {
            var server = getServer().getNow(null);
            long flushed = server == null ? -1 : server.getDivision(getGroupId()).getRaftLog().getFlushIndex();
            if (flushed <= base) {
                return;
            }
            // Positions below both the applied entry and the flush index are passed by the log for good.
            recordBase = InstallRecord.retireBelow(recordRoot, Math.min(index, flushed));
        } catch (IOException | RuntimeException failure) {
            if (StorageErrors.isIoError(failure)) {
                // ADR 0007. Callers hold the monitor.
                failStop(INSTALL_STORAGE_FAILED, failure);
                return;
            }
            // Tried again with the next entry. Only the detection of a lost log waits for it.
            var attempt = install;
            if (attempt != null) {
                attempt.recordFailure(failure);
            }
        }
    }

    /** The node closes itself: an install that waits for its reload ends without a fail stop. */
    synchronized void beginOrderlyClose() {
        orderlyClose = true;
        beginClose();
    }

    /**
     * The node finished starting. Ratis may have closed the division meanwhile: then the node fails stop now, as
     * {@link #close()} would have once running.
     */
    synchronized void startedRunning() {
        running = true;
        if (closing) {
            closedByRatis();
        }
    }

    /**
     * A close of a running node that the node did not start: Ratis closed the division by itself, for example after an
     * {@code Error} reached its state machine updater. The process would stay up without serving, so it fails stop (M1-04j).
     * A group removal already failed stop. A JVM pause beyond the Ratis close threshold closes the division too, so it
     * fails stop as well. Callers hold the monitor.
     */
    private void closedByRatis() {
        if (running && !orderlyClose && !stopped) {
            // Also when a transient failure fenced the node: the closed division would never serve again.
            failStop(RATIS_CLOSED, failure);
        }
    }

    synchronized boolean orderlyCloseStarted() {
        return orderlyClose;
    }

    synchronized void beginClose() {
        closing = true;
        notifyAll();
        var attempt = install;
        if (attempt != null) {
            attempt.close();
        }
    }

    /**
     * Closes the store. Its views end first, outside the monitor, so that waiting for open iterators never blocks
     * under it (ADR 0004 decision 8). A store swapped in meanwhile still ends its views inside its own close.
     */
    @Override
    public void close() throws IOException {
        synchronized (this) {
            // One section: a start that completes in between would otherwise see neither the close nor the stop.
            closedByRatis();
            beginClose();
        }
        RocksPointStore ended;
        do {
            ended = store;
            endViews(ended);
            // A reload that swapped in a new store before it saw the close: end that one's views too.
        } while (ended != store);
        closeLocked();
    }



    private void endViews(RocksPointStore generation) {
        var registry = scans;
        if (registry != null) {
            registry.releaseGeneration(generation.generation());
        }
        generation.closeViews();
    }

    private synchronized void closeLocked() throws IOException {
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

    /**
     * A permanent fence of class A or B (ADR 0008): the node fails stop on every role. During the node's own orderly
     * close, or once a failure already fenced it, it only fences. A close that Ratis starts, such as a group removal,
     * is not the node's own. Callers hold the monitor.
     */
    private IOException fenceForGood(String reason, Throwable cause) {
        if (orderlyClose || failure != null) {
            return fence(reason, cause);
        }
        failStop(reason, cause);
        return failure;
    }

    /** Callers hold the monitor. */
    private IOException fence(String reason, Throwable cause) {
        if (failure == null) {
            failure = new StorageErrors.Inactive(reason, cause);
            notifyAll();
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
