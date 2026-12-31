package io.github.hisardb.point;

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
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

final class RatisPointStateMachine extends BaseStateMachine
        implements org.apache.ratis.server.impl.UnappliedLimit {
    private volatile RocksPointStore store;
    private final Set<RaftPeerProto> voters;
    private final com.google.protobuf.ByteString incarnation;
    /** What the group owns, or null in a cluster without a keyspace map. Set once, before the division starts. */
    private volatile Ownership ownership;
    /** Who is in the group, or null as above. All voters hold the same, so all decide alike on a {@link Succession}. */
    private volatile Membership membership;
    private final LongConsumer beforeLogFlush;
    private volatile long replayThroughIndex;
    /** Whether the store synced its WAL once the restart replay reached {@link #replayThroughIndex} (ADR 0010). */
    private boolean replaySynced;
    private final LocalCheckpoints checkpoints;
    private final TermIndex restoredBase;
    /** The durable base: restored, installed or published by this process (ADR 0009 decision A4). */
    private volatile SnapshotInfo published;
    /** The base last returned to Ratis, or the restored or installed one; never above {@link #published}. */
    private volatile SnapshotInfo reported;
    /** The publication captured and not yet taken. Written under the snapshot lock. */
    private volatile Publication pending;
    /** Set while a follower install attempt runs: only its own capture may start. Under the snapshot lock. */
    private boolean installAttempt;
    /** Set from an install's first try until its last, the waits between them included. Written under the snapshot lock. */
    private volatile boolean installUnanswered;
    private final java.util.concurrent.atomic.AtomicBoolean requested = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile long triggerEntries = 400_000;
    private final java.util.concurrent.ExecutorService publications;
    private volatile Runnable reportRequest = () -> {};
    private final Object reportSignal = new Object();
    private final java.util.concurrent.atomic.AtomicLong failedPublications = new java.util.concurrent.atomic.AtomicLong();
    private static final System.Logger LOG = System.getLogger(RatisPointStateMachine.class.getName());
    private volatile InstallObserver installObserver;
    private volatile FollowerInstall install;
    /** This voter's own switches (ADR 0003 decision 8); every voter of the cluster must run the committed ones. */
    private volatile ClusterProfile profile = ClusterProfile.REFERENCE;
    /** True from adoption until the reload has finished: nothing may apply, checkpoint or serve in between. */
    private volatile boolean installing;
    private volatile TermIndex pendingInstall;
    private volatile TermIndex installTarget;
    private volatile Runnable beforeApply = () -> {};
    /** The last entry whose apply was skipped for the present install, or -1. */
    private long lastSkipped = -1;
    // Written under the monitor. Requests read these without it, because an apply holds it for its whole length
    // (M1-39).
    private volatile IOException failure;
    private volatile boolean bootstrapped;
    private volatile boolean closing;
    /** Set when the node closes itself, as opposed to Ratis closing a failed division. */
    private boolean orderlyClose;
    /** Set once the node has started: from then on a close that the node did not start fails stop (M1-04j). */
    private boolean running;
    private boolean closed;

    private final SnapshotLock snapshotLock = new SnapshotLock();

    /** Fail-stop reasons of the local storage I/O errors of ADR 0007, apart from committed application. */
    static final String CHECKPOINT_STORAGE_FAILED = "Point storage failed while checkpointing";
    static final String SCAN_STORAGE_FAILED = "Point storage failed while reading a scan page";
    static final String TRANSFER_STORAGE_FAILED = "Point storage failed while serving a checkpoint";
    static final String SYNC_PROBE_FAILED = "Point storage failed while measuring its syncs";
    static final String CLOSE_SYNC_FAILED = "Point storage failed to sync at an orderly close";
    static final String INSTALL_STORAGE_FAILED = "Point storage failed during an install";
    /** The volume was mounted anew with other options, or fast commits showed only now (ADR 0006, M2-10). */
    static final String VOLUME_UNSAFE = "The volume of the voter can lose synced writes";

    static final String SPACE_PROBE_FAILED = "Point storage failed while reading its free space";
    /** A compaction step failed to read or write its tables. */
    static final String COMPACTION_FAILED = "Point storage failed while compacting deleted values";
    static final String DEBT_SAMPLE_FAILED = "Raft log storage failed while sampling the replay debt";
    static final String CHECKPOINT_UNCERTAIN = "Point checkpoint publication is uncertain";
    /** ADR 0009 decision B4: a table differs from the checksum RocksDB recorded when it wrote it (ADR 0008 class A). */
    static final String CHECKPOINT_TABLE_DAMAGED = "A point table differs from its recorded checksum";
    static final String CHECKPOINT_UNRECOVERABLE = "A checkpoint hit an unrecoverable error";
    static final String RATIS_CLOSED = "Ratis closed the point state machine by itself";
    static final String INSTALL_DROPS_LOG_TAIL =
            "The log holds uncommitted entries that contradict the installed base; the restart drops them";
    static final String INSTALL_CONTRADICTS_COMMITTED =
            "The leader's base contradicts an entry that this voter knows to be committed";
    static final String INSTALL_OFF_PURGED = "The leader purged past this voter, whose follower install is off";
    private volatile CheckpointBackoff checkpointBackoff;
    private volatile long recordBase = -1;
    private java.nio.file.Path recordRoot;
    private volatile FailStop failStopAction = FailStop.FENCE;
    /** How many times Ratis has started a reload, which is when it consumed an install answer. */
    private long reloadsStarted;
    /** Ratis paused this machine and has not started the reload yet. */
    private volatile boolean reloadDue;
    /** {@link #reinitialize} has not returned yet. */
    private boolean reloadRuns;
    /** The last {@link #reinitialize} threw. Ratis's updater then stops applying and closes the division. */
    private boolean reloadRefused;
    private volatile boolean stopped;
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
            this.reported = this.published;
            this.bootstrapped = store.isBootstrapped();
        }
        this.checkpoints = checkpoints;
        // Named like Ratis's own threads of this division, so that a thread dump and a test hook can tell the voters apart.
        this.publications = checkpoints == null ? null : java.util.concurrent.Executors.newSingleThreadExecutor(
                task -> Thread.ofPlatform().daemon().name(getId() + "@" + getGroupId() + "-checkpoint").unstarted(task));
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
     * Runs on the Ratis updater thread after every dispatched apply has finished and before the next one starts, and
     * returns at once (ADR 0009 decision A). It takes the outcome of a finished background publication, may capture the
     * applied prefix and hand it to the publication thread, and returns the index of the latest durably published base,
     * or -1 before the first one. It never returns a captured or staged position, so durable publication still precedes
     * purge, and it never throws: Ratis completes a pending snapshot request only on a normal return. Failures are
     * recorded, logged and handled by the publication; an I/O error of the local storage fails stop (ADR 0007).
     */
    @Override
    public long takeSnapshot() {
        try (var _ = snapshotLock.hold()) {
            if (checkpoints == null || installing) {
                return RaftLog.INVALID_LOG_INDEX;
            }
            try {
                takeOutcomeLocked();
                if (captureDueLocked()) {
                    startLocked(false, false);
                }
            } catch (IOException | RuntimeException | Error failure) {
                // Handled where it was met (captureFailed). Nothing reaches Ratis.
                LOG.log(System.Logger.Level.DEBUG, "No checkpoint was started", failure);
            }
            var base = published;
            reported = base;
            synchronized (reportSignal) {
                reportSignal.notifyAll();
            }
            long index = base == null ? RaftLog.INVALID_LOG_INDEX : base.getIndex();
            if (index >= 0 && !coveredLogMayGo.test(index)) {
                // A follower still needs some of that log (ADR 0003 decision 7). The voter's report thread removes the
                // rest. An index below the base would do too, but Ratis closes the voter if one is below the last.
                if (index != lastKept) {
                    lastKept = index;
                    reportRequest.run();
                }
                return RaftLog.INVALID_LOG_INDEX;
            }
            long now = System.nanoTime();
            if (index >= 0 && index == lastReturned && now - lastReturnedNanos < REPEAT_NANOS) {
                // Ratis already has this base. While a publication is pending, its entry trigger stays true and it
                // calls on every apply batch; -1 completes a pending request but skips its log line and purge. The
                // base is still repeated every REPEAT_NANOS, so the purge follows followers that catch up.
                return RaftLog.INVALID_LOG_INDEX;
            }
            lastReturned = index;
            lastReturnedNanos = now;
            return index;
        }
    }

    private volatile java.util.function.LongPredicate coveredLogMayGo = base -> true;

    /** Asks whether Ratis may remove the log up to a base. Called on the updater thread, so it must not block. */
    void useKeptLog(java.util.function.LongPredicate coveredLogMayGo) {
        this.coveredLogMayGo = java.util.Objects.requireNonNull(coveredLogMayGo, "coveredLogMayGo");
    }

    /** How often an unchanged base is returned to Ratis again, so that it purges past followers that caught up. */
    private static final long REPEAT_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(10);

    /** The index takeSnapshot last returned to Ratis, and when. Under the snapshot lock. */
    private long lastReturned = RaftLog.INVALID_LOG_INDEX;
    private long lastReturnedNanos;
    /** The last base that was kept from Ratis. Under the snapshot lock. */
    private long lastKept = RaftLog.INVALID_LOG_INDEX;

    /**
     * Publishes a checkpoint that covers the applied index now, outside the backoff, for an install attempt of this
     * voter (ADR 0009 decision A6). Waits on the calling thread, never under a lock. Returns the published index.
     */
    long publishCheckpoint() throws IOException {
        return publishCheckpoint(() -> false);
    }

    /** Like {@link #publishCheckpoint()}, but fails once {@code givenUp} says that the attempt has ended. */
    long publishCheckpoint(java.util.function.BooleanSupplier givenUp) throws IOException {
        checkpointCovering(storedIndex(), Long.MAX_VALUE, true, givenUp);
        var base = published;
        return base == null ? RaftLog.INVALID_LOG_INDEX : base.getIndex();
    }

    /**
     * Makes sure that a published base covers {@code applied}, capturing one outside the backoff if needed, and waits for
     * it until {@code deadlineNanos} ({@link System#nanoTime}, or {@link Long#MAX_VALUE} for none). A pending
     * publication of an older capture is awaited first and followed by a new capture. Fails with the failure of the
     * publication this call started. Returns without a base before the bootstrap is applied or without checkpoints.
     */
    void checkpointCovering(long applied, long deadlineNanos, boolean ownInstall) throws IOException {
        checkpointCovering(applied, deadlineNanos, ownInstall, () -> false);
    }

    private void checkpointCovering(long applied, long deadlineNanos, boolean ownInstall,
            java.util.function.BooleanSupplier givenUp) throws IOException {
        while (true) {
            Publication publication;
            boolean mine = false;
            boolean later = false;
            try (var _ = snapshotLock.hold()) {
                takeOutcomeLocked();
                if (checkpoints == null) {
                    return;
                }
                var base = published;
                if (base != null && base.getIndex() >= applied) {
                    return;
                }
                checkActive();
                if (installAttempt && !ownInstall) {
                    throw new RatisPointNode.UnavailableException("A checkpoint is being installed");
                }
                if (!bootstrapApplied()) {
                    return;
                }
                publication = pending;
                if (publication == null) {
                    later = deferCaptureLocked();
                    if (!later) {
                        publication = startLocked(true, false);
                        mine = true;
                    }
                }
            }
            if (later) {
                if (givenUp.getAsBoolean()) {
                    throw new RatisPointNode.UnavailableException("The wait for a compaction was given up");
                }
                awaitCompaction(deadlineNanos);
                continue;
            }
            var outcome = await(publication, deadlineNanos, givenUp);
            if (mine && outcome.failure() != null) {
                throw outcome.failure() instanceof IOException io ? io
                        : new IOException("The checkpoint publication failed", outcome.failure());
            }
        }
    }

    /** Waits a little, without a lock, for the compaction that a capture would otherwise wait for under them. */
    private static void awaitCompaction(long deadlineNanos) throws IOException {
        if (deadlineNanos != Long.MAX_VALUE && deadlineNanos - System.nanoTime() <= 0) {
            throw new RatisPointNode.UnavailableException("The store is still compacting, so no checkpoint was captured");
        }
        try {
            java.util.concurrent.TimeUnit.MILLISECONDS.sleep(20);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a compaction before a checkpoint", interrupted);
        }
    }

    /** Waits until Ratis has taken the base published now, so that it may purge up to it (ADR 0009 decision A4). */
    void awaitReported(long deadlineNanos) throws IOException {
        var target = published;
        if (target == null || checkpoints == null) {
            return;
        }
        while (reportedIndex() < target.getIndex()) {
            if (installing) {
                // The reload resets Ratis to the installed base, which lies above this one; an aborted install
                // leaves the report thread to catch up.
                return;
            }
            // Outside reportSignal: takeSnapshot takes it on the updater, and must not wait behind this monitor.
            checkActive();
            reportRequest.run();
            long left = deadlineNanos - System.nanoTime();
            if (left <= 0) {
                // Not a storage error: the caller may retry (ADR 0007 classifies a plain IOException as one).
                throw new RatisPointNode.UnavailableException("Ratis did not take the published base "
                        + target.getTermIndex() + " in time");
            }
            synchronized (reportSignal) {
                if (reportedIndex() >= target.getIndex()) {
                    return;
                }
                try {
                    java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(reportSignal,
                            Math.min(left, java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(100)));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting for Ratis to take the base", interrupted);
                }
            }
        }
    }

    private long reportedIndex() {
        var base = reported;
        return base == null ? RaftLog.INVALID_LOG_INDEX : base.getIndex();
    }

    /**
     * Whether Ratis has not yet taken a finished publication: one is done but not taken, or the durable base is above
     * the reported one. The node's report thread then asks Ratis for a snapshot (ADR 0009 decision A4).
     */
    boolean reportLagging() {
        // Ratis refuses the request while an install is unanswered. The next try takes a finished publication itself.
        if (checkpoints == null || installUnanswered) {
            return false;
        }
        var publication = pending;
        var base = published;
        return (publication != null && publication.done().isDone())
                || (base != null && reportedIndex() < base.getIndex());
    }

    /** Runs when a publication finishes. The node sets it to wake its report thread; it must not block. */
    void useReportRequest(Runnable request) {
        this.reportRequest = java.util.Objects.requireNonNull(request, "request");
    }

    /** The number of entries since the published base that starts a checkpoint (Ratis's auto-trigger threshold). */
    void useCheckpointTrigger(long entries) {
        if (entries <= 0) {
            throw new IllegalArgumentException("The checkpoint trigger must be positive");
        }
        this.triggerEntries = entries;
    }

    /**
     * Deposits a one-shot checkpoint request if the backoff is ready (ADR 0009 decision A5, revised). The space sampler
     * and the replay debt mark call this. Returns whether a request was deposited, so the caller then asks Ratis. With
     * nothing applied after the published base, none is: Ratis would answer without calling {@link #takeSnapshot}, and
     * the request would stay behind and start a needless capture after the next applied entry.
     */
    boolean requestCheckpoint() {
        return requestCheckpoint(false);
    }

    /** As above. With {@code replacing}, a pending publication is waited for first: it may already replace the image. */
    boolean requestCheckpoint(boolean replacing) {
        try (var _ = snapshotLock.hold()) {
            if (replacing && pending != null) {
                return false;
            }
            var backoff = checkpointBackoff;
            if (checkpoints == null || (backoff != null && !backoff.ready())) {
                return false;
            }
            var base = published;
            var publication = pending;
            // A pending replacement covers the same position as the base.
            if ((publication == null || publication.replaceEqual()) && base != null
                    && storedIndex() <= base.getIndex()) {
                return false;
            }
            requested.set(true);
            return true;
        }
    }

    /** How many background publications failed, cancellations excluded. Exported as a metric. */
    long failedPublications() {
        return failedPublications.get();
    }

    /** The base last returned to Ratis, or the restored or installed one. */
    java.util.Optional<TermIndex> reportedBase() {
        var base = reported;
        return base == null ? java.util.Optional.empty() : java.util.Optional.of(base.getTermIndex());
    }

    /** Whether a background publication is pending: captured and not yet taken. */
    boolean publicationPending() {
        return pending != null;
    }

    /**
     * Stops every capture except the install's own until {@link #endInstallAttempt}, then waits for a pending
     * publication and takes its outcome (ADR 0009 decision A6). Holds no lock while it waits.
     */
    void beginInstallAttempt() throws IOException {
        beginInstallAttempt(() -> false);
    }

    /**
     * Like {@link #beginInstallAttempt()}, but fails once {@code givenUp} says that the attempt has ended: the pending
     * publication may wait for those of other voters, and this voter takes no entries meanwhile.
     */
    void beginInstallAttempt(java.util.function.BooleanSupplier givenUp) throws IOException {
        try (var _ = holdUnless(givenUp)) {
            installAttempt = true;
            installUnanswered = true;
            // The install checks the free space, which a step must not take meanwhile. No further one starts, and a
            // running one ends: canceling it would keep a voter that waits for space from ever compacting.
            while (compactionStepRuns) {
                if (givenUp.getAsBoolean()) {
                    throw new RatisPointNode.UnavailableException("The wait for a compaction step was given up");
                }
                try {
                    snapshotLock.await(50);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting for a compaction step", interrupted);
                }
            }
        }
        awaitNoPublication(false, givenUp);
    }

    /** Takes the snapshot lock, which a capture keeps while the apply stands still, or fails once {@code givenUp}. */
    private SnapshotLock.Held holdUnless(java.util.function.BooleanSupplier givenUp) throws IOException {
        try {
            while (true) {
                var held = snapshotLock.tryHold(50);
                if (held != null) {
                    return held;
                }
                if (givenUp.getAsBoolean()) {
                    throw new RatisPointNode.UnavailableException("The wait for a capture was given up");
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a capture", interrupted);
        }
    }

    /**
     * Lets captures run between two tries of an install. Ratis still counts the install as in progress and refuses its
     * own snapshot requests, so only the node's report thread can start one ({@link #captureBetweenInstallTries}).
     */
    void pauseInstallAttempt() {
        try (var _ = snapshotLock.hold()) {
            installAttempt = false;
        }
    }

    /**
     * Turns captures off again after {@link #pauseInstallAttempt}. Returns false if a publication, its outcome, a
     * capture or a compaction step is still under way, which {@link #beginInstallAttempt} then waits for. This does not wait for
     * them, because its caller has a turn that other voters want: a capture holds the lock while an apply stands still.
     */
    boolean resumeInstallAttempt() throws InterruptedException {
        try (var held = snapshotLock.tryHold(50)) {
            if (held == null) {
                return false;
            }
            installAttempt = true;
            // The outcome of a finished publication counts as pending. To take it needs the monitor of this machine.
            return pending == null && !compactionStepRuns;
        }
    }

    /** For tests: what a capture that waits for the apply does. */
    SnapshotLock.Held holdSnapshotLock() {
        return snapshotLock.hold();
    }

    /** Whether a try of an install keeps captures off. */
    boolean installTryRunning() {
        try (var _ = snapshotLock.hold()) {
            return installAttempt;
        }
    }

    void endInstallAttempt() {
        try (var _ = snapshotLock.hold()) {
            endDeferralLocked();
            installAttempt = false;
            installUnanswered = false;
        }
    }

    /** Test hook: runs at the local checkpoint cuts before the publisher's own. */
    void onLocalCheckpointCut(LocalCheckpoints.Hook hook) {
        checkpoints.onCut(hook);
    }

    /** Waits until no publication is pending and takes the last outcome. For tests. */
    void awaitPublication() throws IOException {
        awaitNoPublication(false);
    }

    /** Waits, without a lock, until no publication is pending, cancelling it first if asked. */
    private void awaitNoPublication(boolean cancel) throws IOException {
        awaitNoPublication(cancel, () -> false);
    }

    private void awaitNoPublication(boolean cancel, java.util.function.BooleanSupplier givenUp) throws IOException {
        while (true) {
            Publication publication;
            try (var _ = holdUnless(givenUp)) {
                takeOutcomeLocked();
                publication = pending;
                if (publication == null) {
                    return;
                }
            }
            if (cancel) {
                publication.cancelled().set(true);
            }
            await(publication, Long.MAX_VALUE, givenUp);
        }
    }

    private static final long LOOK_AGAIN_NANOS = java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(50);

    private static Outcome await(Publication publication, long deadlineNanos,
            java.util.function.BooleanSupplier givenUp) throws IOException {
        try {
            while (true) {
                long left = deadlineNanos == Long.MAX_VALUE ? LOOK_AGAIN_NANOS
                        : Math.min(LOOK_AGAIN_NANOS, Math.max(0, deadlineNanos - System.nanoTime()));
                try {
                    return publication.done().get(left, java.util.concurrent.TimeUnit.NANOSECONDS);
                } catch (java.util.concurrent.TimeoutException waiting) {
                    if (deadlineNanos != Long.MAX_VALUE && deadlineNanos - System.nanoTime() <= 0) {
                        throw waiting;
                    }
                    if (givenUp.getAsBoolean()) {
                        throw new RatisPointNode.UnavailableException(
                                "The wait for a checkpoint publication was given up");
                    }
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a checkpoint publication", interrupted);
        } catch (java.util.concurrent.TimeoutException late) {
            throw new IOException("The checkpoint publication did not complete in time", late);
        } catch (java.util.concurrent.ExecutionException impossible) {
            throw new IllegalStateException("A publication completes only normally", impossible);
        }
    }

    /** Whether a capture should start now. Callers hold the snapshot lock. */
    private boolean captureDueLocked() throws IOException {
        if (pending != null || installAttempt || !bootstrapApplied()) {
            return false;
        }
        synchronized (this) {
            if (closing || failure != null) {
                return false;
            }
        }
        var base = published;
        long baseIndex = base == null ? 0 : base.getIndex();
        long applied = storedIndex();
        if (applied <= baseIndex) {
            endDeferralLocked();
            // An idle log never captures again here; recaptureSuperseded is the one exception. A request deposited
            // meanwhile has no reason left: the base already covers what was applied.
            requested.set(false);
            return false;
        }
        var backoff = checkpointBackoff;
        if (backoff != null && !backoff.ready()) {
            return false;
        }
        if (!requested.get() && applied - baseIndex < triggerEntries) {
            endDeferralLocked();
            return false;
        }
        if (deferCaptureLocked()) {
            // Entries are applied on, and the request stays. If the replay debt reaches its limit first, the leader
            // refuses writes, which also ends what the compaction has to catch up with.
            return false;
        }
        requested.set(false);
        return true;
    }

    /** Whether a capture that is due has to be put off now. Counts the deferral, and logs it once if it lasts. */
    private boolean deferCaptureLocked() throws IOException {
        if (!store.captureWouldWait()) {
            return false;
        }
        long now = System.nanoTime();
        if (!deferring) {
            deferring = true;
            deferredSince = now;
            deferredCaptures.incrementAndGet();
        } else if (!deferralLogged && now - deferredSince > DEFERRAL_WARNING_NANOS) {
            deferralLogged = true;
            LOG.log(System.Logger.Level.WARNING, "No checkpoint was captured for a minute because RocksDB does not"
                    + " keep up with compacting the store; the Raft log grows meanwhile");
        }
        return true;
    }

    /** A capture starts, or none is due any more. */
    private void endDeferralLocked() {
        deferring = false;
        deferralLogged = false;
    }

    private static final long DEFERRAL_WARNING_NANOS = java.util.concurrent.TimeUnit.MINUTES.toNanos(1);
    /** Whether a due capture is put off, since when, and whether that was logged. Under the snapshot lock. */
    private boolean deferring;
    private long deferredSince;
    private boolean deferralLogged;

    private final java.util.concurrent.atomic.AtomicLong deferredCaptures =
            new java.util.concurrent.atomic.AtomicLong();

    /** How many due captures were put off, each counted once, they would have waited for a compaction (ADR 0009 decision A7). */
    long deferredCaptures() {
        return deferredCaptures.get();
    }

    /**
     * Replaces the published image with a new one at the same position, if nothing was applied after it and a compaction
     * left it the only holder of tables (ADR 0009 decision E). Otherwise an idle voter below Normal would keep that space
     * for good: Ratis answers a snapshot request at the reported index without calling {@link #takeSnapshot}, so nothing
     * else captures again. The node's report thread calls this when the space sampler asks for a checkpoint. Returns
     * whether a capture started. It never throws: failures are handled as for an automatic checkpoint.
     *
     * <p>It cannot loop. A new image holds exactly the live tables, so the next one is due only after another compaction
     * finished, and an idle store runs out of compactions. The compaction may be a small one that the flushes of
     * earlier captures caused.
     */
    boolean recaptureSuperseded() {
        if (checkpoints == null) {
            return false;
        }
        try {
            TermIndex position;
            com.google.protobuf.ByteString generation;
            try (var _ = snapshotLock.hold()) {
                takeOutcomeLocked();
                if (!recaptureAllowedLocked()) {
                    return false;
                }
                position = published.getTermIndex();
                generation = store.generation();
            }
            // Without the snapshot lock, on which the updater waits: this waits for the publisher monitor, which a
            // publication can hold for long (ADR 0009 decision A3).
            long superseded;
            try {
                superseded = checkpoints.supersededTableBytes();
            } catch (IOException failure) {
                // A closed or fenced publisher leaves nothing to replace.
                if (StorageErrors.isIoError(failure)) {
                    failStopLater(CHECKPOINT_STORAGE_FAILED, failure);
                }
                return false;
            }
            if (superseded == 0) {
                return false;
            }
            try (var _ = snapshotLock.hold()) {
                takeOutcomeLocked();
                // A reload meanwhile retires the directory that was compared.
                if (!recaptureAllowedLocked() || !published.getTermIndex().equals(position)
                        || !store.generation().equals(generation) || store.captureWouldWait()) {
                    return false;
                }
                LOG.log(System.Logger.Level.INFO, "Replacing the checkpoint image at " + position
                        + ": it alone holds " + superseded + " table bytes");
                startLocked(false, true);
                recaptures.incrementAndGet();
                return true;
            }
        } catch (IOException | RuntimeException | Error failure) {
            // A failed capture was handled where it was met (captureFailed).
            LOG.log(System.Logger.Level.DEBUG, "No checkpoint image was replaced", failure);
            return false;
        }
    }

    /**
     * Starts the ordinary checkpoint that is due while an install waits for its next try (ADR 0009 decision E). Ratis
     * asks for none then, although the image it would replace may hold the very space the install is refused for. The
     * node's report thread calls this when the space sampler asks for a checkpoint. Returns whether a capture started.
     * It never throws: failures are handled as for an automatic checkpoint.
     */
    boolean captureBetweenInstallTries() {
        if (checkpoints == null || !installUnanswered) {
            return false;
        }
        try {
            try (var _ = snapshotLock.hold()) {
                takeOutcomeLocked();
                if (!installUnanswered || isInstalling() || !captureDueLocked()) {
                    return false;
                }
                startLocked(false, false);
                return true;
            }
        } catch (IOException | RuntimeException | Error failure) {
            // A failed capture was handled where it was met (captureFailed).
            LOG.log(System.Logger.Level.DEBUG, "No checkpoint started between two install tries", failure);
            return false;
        }
    }

    /**
     * Takes the outcome of a finished replacement. Ratis does not call {@link #takeSnapshot} for it, because the
     * position it knows did not change, and an outcome left behind would keep the report thread asking Ratis. The
     * report thread calls this.
     */
    void takeFinishedRecapture() {
        var publication = pending;
        if (publication == null || !publication.replaceEqual() || !publication.done().isDone()) {
            return;
        }
        try (var _ = snapshotLock.hold()) {
            takeOutcomeLocked();
        }
    }

    private volatile ValueCompactor.Result lastCompaction;
    private final java.util.concurrent.atomic.AtomicLong compactions = new java.util.concurrent.atomic.AtomicLong();

    /** How many compaction steps ran to their end. */
    long compactions() {
        return compactions.get();
    }

    private final java.util.concurrent.atomic.AtomicLong canceledCompactions =
            new java.util.concurrent.atomic.AtomicLong();

    /** How many compaction steps were canceled, by a close, a reload or free space below the reserve. */
    long canceledCompactions() {
        return canceledCompactions.get();
    }

    /** What the last look for a compaction step came to, if there was one. */
    java.util.Optional<ValueCompactor.Result> lastCompaction() {
        return java.util.Optional.ofNullable(lastCompaction);
    }

    /**
     * Whether a compaction step may start now (ADR 0009 decision F): no publication is pending, no install or reload
     * runs, and the published image holds no table that the live store lacks. While it does, replacing the image frees
     * space for nothing, and the output of a further step would only add to what the image holds back. It never throws.
     */
    boolean compactionAllowed() {
        try {
            return checkpoints != null && compactionAllowedNow();
        } catch (RuntimeException unavailable) {
            LOG.log(System.Logger.Level.DEBUG, "Could not look for a compaction step", unavailable);
            return false;
        }
    }

    /** Whether no publication, install, reload or close keeps compaction steps off. */
    private boolean compactionUnobstructed() {
        try (var _ = snapshotLock.hold()) {
            takeOutcomeLocked();
            if (pending != null || installAttempt || published == null || !bootstrapApplied()) {
                return false;
            }
            synchronized (this) {
                return !closing && !installing && failure == null;
            }
        }
    }

    private boolean compactionAllowedNow() {
        return compactionUnobstructed() && supersededTableBytes() == 0;
    }

    /** Whether replacing the published image now would give back the space of tables that only it holds. */
    boolean imageHoldsReplacedTables() {
        return checkpoints != null && compactionUnobstructed() && supersededTableBytes() > 0;
    }

    /** The bytes of the tables that only the published image holds, or -1 if they cannot be told now. */
    private long supersededTableBytes() {
        try {
            return checkpoints.supersededTableBytes();
        } catch (IOException | RuntimeException unavailable) {
            if (StorageErrors.isIoError(unavailable)) {
                failStopLater(CHECKPOINT_STORAGE_FAILED, unavailable);
            } else {
                LOG.log(System.Logger.Level.DEBUG, "Could not compare the image with the store", unavailable);
            }
            return -1;
        }
    }

    /**
     * Runs compaction steps on the calling thread and without a lock, each only if it fits into {@code room} as read
     * right before it. The published image holds the tables that a step replaced, so each step leaves less room for the
     * next, and further steps leave half of the first room to everything else. A close or a reload cancels a step.
     * Returns {@code COMPACTED} if a step ran to its end, so that the image should be replaced, {@code BUSY} if none
     * could run now, and otherwise what the look for a step came to. It never throws.
     */
    ValueCompactor.Outcome compactDeletedValues(java.util.function.LongSupplier room) {
        // Before the turn, which other voters want: both wait for an apply of this voter that stands still.
        if (!compactionAllowed() || stepWouldWait()) {
            return ValueCompactor.Outcome.BUSY;
        }
        // Without a wait: this thread also reports checkpoints. The next request asks again.
        try (var turn = limits.compactions().tryTake()) {
            return turn == null ? ValueCompactor.Outcome.BUSY : compactInTurn(room);
        }
    }

    private ValueCompactor.Outcome compactInTurn(java.util.function.LongSupplier room) {
        var first = new java.util.concurrent.atomic.AtomicLong();
        var outcome = compactUnobstructed(() -> first.updateAndGet(any -> room.getAsLong()), false);
        var last = outcome;
        while (last == ValueCompactor.Outcome.COMPACTED && !stepWouldWait()) {
            last = compactUnobstructed(() -> Math.max(0, room.getAsLong() - first.get() / 2), true);
        }
        return outcome;
    }

    /**
     * Whether the flush of a step would wait for RocksDB's own compaction, as a capture's does. It would wait on after a
     * cancel, and a close waits for the step. Asked before the room is read, because it can wait for a running capture.
     */
    private boolean stepWouldWait() {
        try {
            return store.captureWouldWait();
        } catch (IOException unavailable) {
            // The step meets the same store and classifies it.
            return false;
        }
    }

    /** Whether the start kept RocksDB from compacting by itself, and still does. */
    boolean compactionHeld() {
        return store.compactionHeld();
    }

    /**
     * Lets RocksDB compact again once the replay of the start has ended and {@code allowed} takes the bytes that its first
     * compactions may write.
     */
    void releaseCompaction(java.util.function.LongPredicate allowed) {
        var held = store;
        if (!held.compactionHeld() || getLastAppliedTermIndex().getIndex() < replayThroughIndex) {
            return;
        }
        try {
            if (allowed.test(held.firstCompactionBytes())) {
                held.releaseCompaction();
            }
        } catch (IOException | RuntimeException failed) {
            // A store that was closed or replaced meanwhile needs no release.
            if (StorageErrors.classify(failed) != StorageErrors.Kind.STATE) {
                failStopLater(COMPACTION_FAILED, failed);
            }
        }
    }

    /** Guarded by the snapshot lock, so that an install either keeps a step off or waits for its end. */
    private boolean compactionStepRuns;

    private ValueCompactor.Outcome compactUnobstructed(java.util.function.LongSupplier room, boolean further) {
        try (var _ = snapshotLock.hold()) {
            if (!compactionUnobstructed()) {
                return ValueCompactor.Outcome.BUSY;
            }
            compactionStepRuns = true;
        }
        try {
            // Last, because an image for another voter waits for the end: nothing of this voter may hold the step up.
            if (!limits.beginStep()) {
                return ValueCompactor.Outcome.BUSY;
            }
            try {
                return compactOnce(room.getAsLong(), further);
            } finally {
                limits.endStep();
            }
        } finally {
            try (var _ = snapshotLock.hold()) {
                compactionStepRuns = false;
                snapshotLock.changed();
            }
        }
    }

    /**
     * Runs one step. After a step of the same round, finding none is no news: the next round has the room that the new
     * image gives back. A closed or busy store counts as {@code BUSY}. A failure that stops the voter counts as
     * {@code CANCELED}, which ends the series: a failed operation is never retried (ADR 0007).
     */
    private ValueCompactor.Outcome compactOnce(long room, boolean further) {
        ValueCompactor.Result result;
        try {
            result = store.compactStep(room);
        } catch (IOException | RuntimeException | Error stepFailure) {
            var kind = StorageErrors.classify(stepFailure);
            if (kind == StorageErrors.Kind.STATE) {
                // The generation was closed, or RocksDB was busy.
                LOG.log(System.Logger.Level.DEBUG, "No compaction step ran", stepFailure);
                return ValueCompactor.Outcome.BUSY;
            } else {
                // A failed write or read of the local storage, out of space included (ADR 0006 decision 6, ADR 0007),
                // or damaged tables. Any other failure is a defect that would repeat.
                LOG.log(System.Logger.Level.WARNING, "Compacting deleted values failed", stepFailure);
                failStopLater(COMPACTION_FAILED, stepFailure);
                return ValueCompactor.Outcome.CANCELED;
            }
        }
        if (further && (result.outcome() == ValueCompactor.Outcome.NO_ROOM
                || result.outcome() == ValueCompactor.Outcome.NOTHING_LEFT)) {
            return result.outcome();
        }
        var before = lastCompaction;
        lastCompaction = result;
        boolean changed = before == null || before.outcome() != result.outcome();
        switch (result.outcome()) {
            case COMPACTED -> {
                compactions.incrementAndGet();
                LOG.log(System.Logger.Level.INFO, "Compacted deleted or overwritten values in a step of at most "
                        + result.bytes() + " bytes");
            }
            case NO_ROOM -> {
                if (changed) {
                    LOG.log(System.Logger.Level.WARNING, "Storage space is low and the store still holds deleted or "
                            + "overwritten values, but compacting them needs " + result.bytes()
                            + " bytes above the storage reserve and only " + room + " are free. Free space on the "
                            + "volume or enlarge it.");
                }
            }
            case NOTHING_LEFT -> {
                if (changed) {
                    LOG.log(System.Logger.Level.WARNING, "Storage space is low and compacting the values frees no more: "
                            + "delete data or enlarge the volume.");
                }
            }
            case CANCELED -> {
                canceledCompactions.incrementAndGet();
                LOG.log(System.Logger.Level.INFO, "A compaction step was canceled");
            }
            case BUSY -> {
                // RocksDB compacts by itself; the next request looks again.
            }
        }
        return result.outcome();
    }

    /** Asks a running compaction step to stop. Called from the space sampler below the reserve. */
    void cancelCompaction() {
        store.cancelCompaction();
    }

    /** Whether nothing was applied after the published base and a capture may start. Callers hold the snapshot lock. */
    private boolean recaptureAllowedLocked() {
        var base = published;
        var backoff = checkpointBackoff;
        if (pending != null || installAttempt || base == null || !bootstrapApplied()
                || storedIndex() > base.getIndex() || (backoff != null && !backoff.ready())) {
            return false;
        }
        synchronized (this) {
            return !closing && !installing && failure == null;
        }
    }

    private final java.util.concurrent.atomic.AtomicLong recaptures = new java.util.concurrent.atomic.AtomicLong();

    /** How many captures were started to replace an image at its own position. */
    long recaptures() {
        return recaptures.get();
    }

    /**
     * Captures the applied prefix on the calling thread and hands it to the publication thread. The store monitor makes
     * the capture atomic with application. With {@code replaceEqual}, the image may replace the published one at the same
     * position. Callers hold the snapshot lock.
     */
    private Publication startLocked(boolean forced, boolean replaceEqual) throws IOException {
        var generation = store.generation();
        CheckpointStage.Captured captured;
        try {
            endDeferralLocked();
            captured = checkpoints.capture();
        } catch (IOException | RuntimeException | Error failure) {
            captureFailed(failure, forced);
            throw failure;
        }
        var publication = new Publication(captured, generation, forced, replaceEqual,
                new java.util.concurrent.atomic.AtomicBoolean(), new CompletableFuture<>());
        try {
            publications.execute(() -> publish(publication));
        } catch (java.util.concurrent.RejectedExecutionException closingDown) {
            try {
                CheckpointStage.deleteTree(captured.directory());
            } catch (IOException cleanup) {
                closingDown.addSuppressed(cleanup);
            }
            throw new StorageErrors.Inactive("The checkpoint publication thread has stopped", closingDown);
        }
        pending = publication;
        return publication;
    }

    private static boolean hasStorageFailure(Throwable failure) {
        var seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<Throwable, Boolean>());
        for (Throwable link = failure; link != null && seen.add(link); link = link.getCause()) {
            if (link instanceof RocksPointStore.StorageFailure) {
                return true;
            }
        }
        return false;
    }

    private void captureFailed(Throwable failure, boolean forced) {
        LOG.log(System.Logger.Level.WARNING, "Capturing a checkpoint failed", failure);
        failedPublications.incrementAndGet();
        if (StorageErrors.isIoError(failure) || hasStorageFailure(failure)) {
            // ADR 0007: not retried. A failed WAL sync before the capture fenced the store whatever its status, out of
            // space included (ADR 0010 decision 2). The lock order allows the monitor here.
            failStop(CHECKPOINT_STORAGE_FAILED, failure);
        } else if (failure instanceof Error) {
            failStop(CHECKPOINT_UNRECOVERABLE, failure);
        } else if (!forced && checkpointBackoff != null) {
            // Out of space included (ADR 0006): retried after the backoff.
            checkpointBackoff.failed();
        }
    }

    /** How much one memtable of the values may hold before the store flushes it. */
    long memtableLimitBytes() throws IOException {
        return store.memtableLimitBytes();
    }

    private static final long LONG_WAIT_MILLIS = 30_000;
    private final java.util.concurrent.atomic.AtomicLong longestCheckpointWaitMillis =
            new java.util.concurrent.atomic.AtomicLong();

    /** The longest time that a captured checkpoint waited for those of other voters, one that still waits included. */
    long longestCheckpointWaitMillis() {
        return longestCheckpointWaitMillis.get();
    }

    private Turns.Turn checkpointTurn(Publication publication) {
        long asked = System.nanoTime();
        var logged = new java.util.concurrent.atomic.AtomicBoolean();
        try {
            // Asked again and again while it waits, so that a wait without an end is seen too.
            return limits.checkpoints().take(() -> {
                long waited = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - asked);
                longestCheckpointWaitMillis.accumulateAndGet(waited, Math::max);
                if (waited > LONG_WAIT_MILLIS && !logged.getAndSet(true)) {
                    LOG.log(System.Logger.Level.WARNING, "A checkpoint has waited " + waited + " ms for those of other"
                            + " voters. The volume is slow or " + ProcessLimits.CHECKPOINTS_KEY + " is too low.");
                }
                return publication.cancelled().get();
            });
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            publication.cancelled().set(true);
            return null;
        }
    }

    /**
     * Runs on the publication thread: hashes, seals and publishes a captured stage (ADR 0009 decisions A2 and B). It
     * takes no snapshot lock, no state machine or store monitor and no Ratis lock. A failure that ends the node fails
     * stop from a new thread.
     */
    private void publish(Publication publication) {
        Outcome outcome = null;
        // Without a turn the publication was canceled meanwhile, and the call below only removes the stage.
        try (var turn = checkpointTurn(publication)) {
            outcome = new Outcome(checkpoints.publishCaptured(publication.captured(),
                    turn == null ? () -> true : publication.cancelled()::get, publication.replaceEqual()), null);
        } catch (IOException | RuntimeException | Error failure) {
            outcome = new Outcome(null, failure);
            boolean cancelled = publication.cancelled().get() && failure instanceof CheckpointStage.Cancelled;
            if (!cancelled) {
                LOG.log(System.Logger.Level.WARNING, "Publishing a checkpoint failed", failure);
                failedPublications.incrementAndGet();
                if (StorageErrors.isIoError(failure)) {
                    failStopLater(CHECKPOINT_STORAGE_FAILED, failure);
                } else if (StorageErrors.isDamaged(failure)) {
                    // ADR 0009 decision B4: damage to the local store (ADR 0008 class A).
                    failStopLater(CHECKPOINT_TABLE_DAMAGED, failure);
                } else if (checkpoints.publisherFenced()) {
                    // ADR 0008: an uncertain publication fences the publisher for good.
                    failStopLater(CHECKPOINT_UNCERTAIN, failure);
                } else if (failure instanceof Error) {
                    failStopLater(CHECKPOINT_UNRECOVERABLE, failure);
                }
            }
        } finally {
            // Completed on every path, so that no waiter on {@code done} is left behind by a failure while failing stop.
            publication.done().complete(outcome != null ? outcome
                    : new Outcome(null, new IllegalStateException("The checkpoint publication ended abnormally")));
            reportRequest.run();
        }
    }

    /**
     * Takes a finished publication's outcome (ADR 0009 decision A4). A success raises the published base only if it
     * belongs to the current store generation and lies above the current base, so the base never moves back. Callers
     * hold the snapshot lock.
     */
    private void takeOutcomeLocked() {
        var publication = pending;
        if (publication == null || !publication.done().isDone()) {
            return;
        }
        pending = null;
        var outcome = publication.done().join();
        var backoff = checkpointBackoff;
        if (outcome.base() != null) {
            imagesPublished++;
            var position = TermIndex.valueOf(outcome.base().term(), outcome.base().index());
            boolean adopted;
            synchronized (this) {
                var base = published;
                adopted = publication.generation().equals(store.generation());
                if (adopted && (base == null || position.getIndex() > base.getIndex())) {
                    published = new PublishedSnapshot(position);
                }
            }
            // An outcome of a replaced store generation says nothing about this one.
            if (adopted && backoff != null) {
                backoff.succeeded();
            }
        } else if (!publication.cancelled().get() && !publication.forced() && backoff != null) {
            // As for a capture (captureFailed), a forced attempt does not move the automatic backoff.
            backoff.failed();
        }
    }

    /** Raises the cancel flag of a pending publication. Never waits and takes no lock: Ratis may hold its own. */
    private void cancelPublication() {
        var publication = pending;
        if (publication != null) {
            publication.cancelled().set(true);
        }
    }

    /** How many images this process has published. Written under the snapshot lock. */
    private volatile long imagesPublished;

    long imagesPublished() {
        return imagesPublished;
    }

    private record Publication(CheckpointStage.Captured captured, com.google.protobuf.ByteString generation,
            boolean forced, boolean replaceEqual, java.util.concurrent.atomic.AtomicBoolean cancelled,
            CompletableFuture<Outcome> done) {}

    private record Outcome(CheckpointPublisher.Published base, Throwable failure) {}

    /** Spaces out automatic checkpoint attempts after failures, so a persistent failure does not repeat per batch. */
    void useCheckpointBackoff(CheckpointBackoff backoff) {
        this.checkpointBackoff = java.util.Objects.requireNonNull(backoff, "backoff");
    }

    /**
     * Reports the base last returned to Ratis, which is the base this store was restored or installed from at first.
     * Ratis replays from the entry after it and compares it with the applied index before it asks for a snapshot, so it
     * is kept apart from the durable base (ADR 0009 decision A4, revised).
     */
    @Override
    public SnapshotInfo getLatestSnapshot() {
        return reported;
    }

    /** Fails when the machine is closing or fenced. Safe to call from any thread. */
    void checkActive() throws IOException {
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

    /**
     * Fails unless this voter serves. Without the monitor, so that a request never waits for a running apply: the
     * answer can be out of date as soon as it is given, as it could once the monitor was released. A request that
     * passes and then meets a fence ends through its proposal, or was applied before.
     */
    void ensureReady() throws IOException {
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
    RatisPointNode.Health health() {
        var failed = failure;
        if (failed != null) {
            // A fail stop also marks an install as running, to block reloads: report the failure, not that.
            return new RatisPointNode.Health(false, stopped, failed.getMessage());
        }
        try {
            ensureReady();
            requireNotEnded();
            return RatisPointNode.Health.SERVING;
        } catch (IOException refused) {
            return new RatisPointNode.Health(false, stopped, refused.getMessage());
        }
    }

    /**
     * Runs {@code reply} if this voter serves. A fence that comes at the same time does not make the reply wrong: what
     * it says was committed and applied before.
     */
    void replyWhileReady(Runnable reply) throws IOException {
        ensureReady();
        reply.run();
    }

    void checkAdmission(PointCommand command) throws IOException {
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
            if (ownership != null && !ownership.holds(command)) {
                throw ownership.refusal("A key");
            }
            if (ownership != null && ownership.numbered()) {
                // Every voter checks the same again when it applies the command, at a position where it knows no less.
                String objection = switch (command) {
                    case PointCommand.Get get -> store.definitions().objection(get.key());
                    case PointCommand.Mutation mutation -> store.definitions().objection(mutation.key());
                    default -> null;
                };
                if (objection != null) {
                    throw new Ownership.NotOwned(objection);
                }
            }
        }
    }

    /** Refuses a scan of keys that this group does not hold (ADR 0012). */
    void requireOwned(ScanQuery query) throws IOException {
        if (ownership != null && !ownership.holds(query)) {
            throw ownership.refusal("A scan");
        }
        if (ownership != null && ownership.numbered()) {
            String objection = store.definitions().objection(query, ownership.group());
            if (objection != null) {
                throw new Ownership.NotOwned(objection);
            }
        }
    }

    /** Why a scan over several groups must not read the interval here, or null. */
    String objectionToView(ScanQuery query) {
        if (ownership == null) {
            return null;
        }
        return !ownership.holds(query) ? "A scan leaves the range of the group"
                : ownership.numbered() ? store.definitions().objectionToView(query, ownership.group()) : null;
    }

    /** The collections that this voter knows. */
    Definitions definitions() {
        return store.definitions();
    }

    Ownership ownership() {
        return ownership;
    }

    Membership membership() {
        return membership;
    }

    private void ensureActive() throws IOException {
        while (true) {
            if (installing) {
                throw new RatisPointNode.UnavailableException("A checkpoint is being installed");
            }
            if (closing) {
                throw new RatisPointNode.UnavailableException("The point node is closing");
            }
            var failed = failure;
            if (failed != null) {
                throw failed;
            }
            var checked = store;
            try {
                checked.ensureHealthy();
                return;
            } catch (IOException unhealthy) {
                if (checked == store && !installing && !closing && failure == null) {
                    throw unhealthy;
                }
                // An install replaced this store, or the reason for its end is known by now: look again.
            }
        }
    }

    @Override
    public TransactionContext startTransaction(RaftClientRequest request) throws IOException {
        ensureActive();
        if (!(request.getMessage() instanceof LocalCommand)) {
            throw new StorageErrors.CheckFailed("Point commands require the local admission path");
        }
        return super.startTransaction(request);
    }

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        beforeApply.run();
        return applyLocked(transaction);
    }

    /** A seam for tests that hold the next apply without holding this monitor. */
    void beforeApply(Runnable hook) {
        beforeApply = hook;
    }

    private synchronized CompletableFuture<Message> applyLocked(TransactionContext transaction) {
        try {
            var entry = transaction.getLogEntry();
            if (installing && transaction.getClientRequest() != null) {
                // A skipped apply would give the waiting client a made-up result. The role does not tell: a leader also
                // applies entries that it took as a follower.
                return CompletableFuture.failedFuture(fenceForGood("A leader cannot apply while an install is pending", null));
            }
            if (coveredByInstall(entry.getIndex())) {
                // The base being installed already holds this entry. No client waits on a follower's apply.
                return CompletableFuture.completedFuture(new LocalResult(entry.getIndex(), PointResult.Ack.OK));
            }
            ensureActive();
            PointCommand command = decodeCommand(entry, ownership);
            var applying = store;
            var registry = scans;
            boolean leader = transaction.getServerRole() == org.apache.ratis.proto.RaftProtos.RaftPeerRole.LEADER;
            // Capture runs inside the store's apply, after the marker's progress is durable (ADR 0004 decision 3).
            PointResult result = applying.apply(entry.getTerm(), entry.getIndex(), command, registry == null ? null
                    : (term, marker) -> registry.capture(marker.scanId(), term, entry.getIndex(), leader,
                            applying.generation(), applying.pins()), membership,
                    ownership != null && ownership.numbered());
            syncAtReplayEnd(applying, entry.getIndex());
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            retireInstallRecord(entry.getIndex());
            if (command instanceof PointCommand.Succeed && result == PointResult.Ack.OK) {
                // No marker of this group can prove a page or a round any more.
                endAllViews();
                noticeEnd();
            }
            if (command instanceof PointCommand.Bootstrap && result == PointResult.Ack.OK) {
                if (profileMismatchStops()) {
                    // Class B (ADR 0008): this voter cannot run the cluster's switches.
                    return CompletableFuture.failedFuture(failure);
                }
                // Last: requests read it without the monitor, and none may pass before the profile is checked.
                bootstrapped = true;
            }
            return CompletableFuture.completedFuture(new LocalResult(entry.getIndex(), result));
        } catch (Definitions.Mismatch mismatch) {
            return CompletableFuture.failedFuture(staysDown(transaction.getLogEntry(), mismatch));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(applyFailed("Committed point application failed", e));
        }
    }

    /**
     * Syncs the store's WAL once, when the restart replay reaches its serving fence, before the applied index moves
     * there and reads are served (ADR 0010 decision 2). The replay itself writes without a sync. A failure fences the
     * store, and the caller's failure path fails stop. Callers hold the monitor.
     */
    private void syncAtReplayEnd(RocksPointStore applying, long index) throws IOException {
        if (!replaySynced && index >= replayThroughIndex) {
            applying.syncWal(RocksPointStore.SyncPoint.REPLAY_END);
            replaySynced = true;
        }
    }

    /** The command of an entry, which must be one for {@code ownership}. A failure is a broken invariant (ADR 0012). */
    static PointCommand decodeCommand(LogEntryProto entry, Ownership ownership) throws IOException {
        ByteString bytes = entry.getStateMachineLogEntry().getLogData();
        if (bytes.size() > PointCommand.MAX_MESSAGE_BYTES) {
            throw new StorageErrors.CheckFailed("Persisted point command exceeds its size limit");
        }
        try {
            return PointCommandCodec.decode(com.google.protobuf.ByteString.copyFrom(bytes.asReadOnlyByteBuffer()),
                    ownership);
        } catch (IllegalArgumentException refused) {
            throw new StorageErrors.CheckFailed("The entry at index " + entry.getIndex() + " is not a command of this"
                    + " group: " + refused.getMessage(), refused);
        }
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
            syncAtReplayEnd(store, index);
            updateLastAppliedTermIndex(term, index);
            retireInstallRecord(index);
        } catch (IOException | RuntimeException e) {
            applyFailed("Committed point metadata application failed", e);
        }
    }

    /**
     * ADR 0016 decision 6, the only exception from ADR 0008 decision 1: this voter alone stops, and the mark on the disk
     * keeps it down. Callers hold the monitor.
     */
    private IOException staysDown(LogEntryProto entry, Definitions.Mismatch mismatch) {
        String reason = "A committed command does not fit the definition of its collection";
        if (keepDown == null) {
            return fenceForGood(reason, mismatch);
        }
        try {
            // Before anything of this instance ends.
            keepDown.at(membership.number(), entry.getTerm(), entry.getIndex(), mismatch.getMessage());
        } catch (IOException | RuntimeException failed) {
            if (StorageErrors.isIoError(failed)) {
                failStop("The mark that keeps a voter down could not be written", failed);
                return failure;
            }
            // The host keeps it down in this process. The next one meets the command again.
            LOG.log(System.Logger.Level.WARNING, "The mark that keeps the voter of " + getGroupId()
                    + " down could not be written", failed);
        }
        if (orderlyClose) {
            return fence(reason, mismatch);
        }
        failStopDivision(reason, mismatch);
        return failure;
    }

    private RatisPointNode.KeepDown keepDown;

    synchronized void onMismatch(RatisPointNode.KeepDown action) {
        keepDown = action;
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
        if (orderlyClose || retiring && !concernsProcess(cause)) {
            // While the division retires, its log may end under a queued write.
            fence("Persistent Raft log failed", cause);
        } else {
            failStop("Persistent Raft log failed", cause);
        }
    }

    /**
     * Ratis 3.2.1 calls this when this node learns of a new leader, itself included, but not when the leader it knows
     * becomes none ({@code ServerState.setLeader}); a step-down of this node reaches {@link #notifyNotLeader}. A view
     * is bound to the term of its marker, so every view of this process ends, and with the pin of a round its hold.
     */
    @Override
    public void notifyLeaderChanged(org.apache.ratis.protocol.RaftGroupMemberId member,
            org.apache.ratis.protocol.RaftPeerId newLeader) {
        // Ratis holds the server's monitor here: count only, without this object's monitor.
        leaderChanges.incrementAndGet();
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
        // The node closes the group itself, or retires it after it failed stop. Any other removal is unexpected.
        if (!orderlyClose && !stopped) {
            fenceForGood("Unexpected removal of the fixed voter group", null);
        }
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

    boolean bootstrapApplied() {
        return bootstrapped;
    }

    /** What this voter shares with the others of its process. Set once, before the division starts. */
    private volatile ProcessLimits limits = ProcessLimits.single();

    /** Test seam: what this voter shares with the others of its process. */
    ProcessLimits limits() {
        return limits;
    }

    void useLimits(ProcessLimits limits) {
        this.limits = limits;
    }

    /**
     * Notes the entries that a checkpoint would cover, and deposits a request as {@link #requestCheckpoint} does if the
     * process needs one of this voter (M1-52).
     */
    boolean requestCheckpointForLogEntries() {
        if (!logEntriesNeedCheckpoint()) {
            return false;
        }
        // Again under the lock: a checkpoint can have started or ended meanwhile, and one more would cover little.
        try (var _ = snapshotLock.hold()) {
            return logEntriesNeedCheckpoint() && requestCheckpoint(true);
        }
    }

    private boolean logEntriesNeedCheckpoint() {
        // The applied entry before the base: an install moves both, and a count that is too high would ask others.
        long applied = storedIndex();
        var base = published;
        long covered = base == null ? 0 : base.getIndex();
        long entries = Math.max(0, applied - covered);
        return limits.logEntries().hold(this, covered, entries) && pending == null;
    }

    /** The last entry that this voter knew to be committed when a leader last sent it entries. */
    private final java.util.concurrent.atomic.AtomicLong committedSeen = new java.util.concurrent.atomic.AtomicLong();
    private volatile boolean unappliedReleased;

    /** Ratis asks before a follower's log takes entries (M1-66), under the monitor of its server. Takes no lock here. */
    @Override
    public boolean takesEntries(long committed) {
        committedSeen.accumulateAndGet(committed, Math::max);
        boolean takes = limits.unapplied().takes(this, this::unapplied);
        if (unappliedReleased) {
            // Ratis may still ask while the voter ends.
            limits.unapplied().release(this);
        }
        return takes;
    }

    /** Not {@link #storedIndex}, which stands still once the group has ended. */
    private long unapplied() {
        return Math.max(0, committedSeen.get() - getLastAppliedTermIndex().getIndex());
    }

    void releaseUnapplied() {
        unappliedReleased = true;
        limits.unapplied().release(this);
    }

    /** The voter has ended, so its log takes no memory any more. */
    void releaseLogEntries() {
        limits.logEntries().release(this);
    }

    /** Sets what the group owns in the keyspace map and who is in it, or null without a map. */
    private volatile java.util.function.Consumer<Succession> endListener = step -> {};

    void useOwnership(Ownership ownership, Membership membership) {
        this.ownership = ownership;
        this.membership = membership;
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
     * The last entry that the store holds, and so the highest one that an image can cover: the applied one, or the last
     * one of a group that has ended (ADR 0014 decision 2). Whatever asks for a checkpoint compares with this: it would
     * wait for ever for an image of a later entry. Takes no lock.
     */
    long storedIndex() {
        // In this order: an applied entry after the end was applied by a store that had ended.
        long applied = getLastAppliedTermIndex().getIndex();
        return store.ended().map(end -> Math.min(applied, end.index())).orElse(applied);
    }

    /** Refuses what can have no effect any more, because the group has ended (ADR 0014 decision 2). */
    void requireNotEnded() throws RatisPointNode.GroupEnded {
        var end = store.ended().orElse(null);
        if (end != null) {
            throw new RatisPointNode.GroupEnded(end.succession());
        }
    }

    /**
     * Fences serving and the apply sequence for an adoption of {@code offered}. Holding the monitor means no apply is
     * running, and later ones fail. Rejects an offer that is not ahead of the applied prefix, so nothing rolls back.
     */
    void beginInstall(TermIndex offered) throws IOException {
        // ADR 0009 decision A6: cancel and wait for a pending publication without holding a lock. The install attempt
        // flag keeps a new capture from starting meanwhile.
        while (true) {
            awaitNoPublication(true);
            try (var _ = snapshotLock.hold()) {
                takeOutcomeLocked();
                if (pending != null) {
                    continue;
                }
                synchronized (this) {
                    beginInstallLocked(offered);
                }
                return;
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
        // The guard that an answer never moves the store back: entries may have been applied since the fetch began.
        if (offered.getIndex() <= storedIndex()) {
            throw new StorageErrors.CheckFailed(
                    "The offered position " + offered + " is not ahead of the applied prefix, whose last entry is "
                    + storedIndex());
        }
        installTarget = offered;
        lastSkipped = -1;
        installing = true;
    }

    /**
     * Answers a notification whose need this follower's own published base already covers. Nothing is fetched or
     * published: the node fences and Ratis reloads it from that base, replaying the retained log after it.
     */
    void adoptPublished(TermIndex base) throws IOException {
        while (true) {
            awaitNoPublication(true);
            try (var _ = snapshotLock.hold()) {
                takeOutcomeLocked();
                if (pending != null) {
                    continue;
                }
                synchronized (this) {
                    adoptPublishedLocked(base);
                }
                return;
            }
        }
    }

    private void adoptPublishedLocked(TermIndex base) throws IOException {
        ensureActive();
        var current = published;
        if (current == null || !current.getTermIndex().equals(base)) {
            throw new StorageErrors.CheckFailed("The base " + base + " is not the one this follower reports");
        }
        if (storedIndex() > base.getIndex()) {
            // Entries of the log after the base were applied meanwhile. The next try answers with a later base.
            throw new StorageErrors.CheckFailed("The base " + base + " lies below the applied prefix, whose last entry is "
                    + storedIndex());
        }
        installTarget = base;
        lastSkipped = -1;
        installing = true;
        pendingInstall = base;
    }

    /**
     * While an install is pending, an entry at or below the offered position needs no apply: the base covers it. Once
     * the answer is given, no entry needs one: the reload resets the applied position to the base and Ratis replays
     * the log after it. The same holds for an entry beyond the offer before the answer: the log can be committed past
     * the offer (M1-35). If the install then ends without a base, {@link #abortInstall} fails stop, because the store
     * misses what was skipped.
     */
    private boolean coveredByInstall(long index) {
        if (!installing) {
            return false;
        }
        if (failure == null && installTarget != null) {
            lastSkipped = index;
            return true;
        }
        fenceForGood("Entry " + index + " arrived while the node was stopped for an install", null);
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
        if (lastSkipped >= 0) {
            // The store misses entries that only the restart path replays from the retained log.
            failStopDivision("Entries were skipped for an install that did not complete", null);
            return;
        }
        installTarget = null;
        installing = false;
    }

    /** The division's Raft log. A seam so that unit tests without a Ratis division can supply it. */
    interface DivisionLog {
        /** The entry's position, or null if the log does not hold the index. */
        TermIndex at(long index) throws IOException;

        long committed() throws IOException;
    }

    private volatile DivisionLog divisionLog = new DivisionLog() {
        @Override
        public TermIndex at(long index) throws IOException {
            var server = getServer().getNow(null);
            return server == null ? null : server.getDivision(getGroupId()).getRaftLog().getTermIndex(index);
        }

        @Override
        public long committed() throws IOException {
            var server = getServer().getNow(null);
            return server == null ? -1 : server.getDivision(getGroupId()).getRaftLog().getLastCommittedIndex();
        }
    };

    void useDivisionLog(DivisionLog log) {
        this.divisionLog = log;
    }

    /**
     * Whether the division's log holds an entry of another term at {@code base}, a committed position. That entry and
     * every later one are then uncommitted.
     */
    boolean logContradicts(TermIndex base) throws IOException {
        var own = divisionLog.at(base.getIndex());
        return own != null && own.getTerm() != base.getTerm();
    }

    /** Whether {@link #logContradicts} holds at an index that this voter knows to be committed: two histories. */
    boolean committedEntryContradicts(TermIndex base) throws IOException {
        return logContradicts(base) && divisionLog.committed() >= base.getIndex();
    }

    /** The division's current Raft term, which Ratis persists before it acts on a leader's notification. */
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

    /** Takes no lock: a voter whose apply stands still must be able to give up its place in a queue. */
    boolean isFenced() {
        return failure != null;
    }

    /**
     * Whether an adoption is under way: begun or answered and not yet reloaded or aborted. Takes no lock, as
     * {@link #isFenced}: an attempt asks before it ends. Only its own thread begins an adoption.
     */
    boolean isInstalling() {
        return installing;
    }

    /** Test hook. */
    synchronized long lastSkipped() {
        return lastSkipped;
    }

    /** Test hook: the base of the install under way, or null. */
    synchronized TermIndex installTarget() {
        return installTarget;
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
        cancelPublication();
        var fenced = fence(reason, cause);
        stopped = true;
        retiring = false;
        installing = true;
        failStopAction.stop(reason, fenced);
    }

    /** Stopped for this voter alone: the process goes on, so a failure that concerns it still has to stop it. */
    private boolean retiring;

    /**
     * Fences the node for good because its own state is in doubt after an install (ADR 0003 decision 6). In a process
     * with several voters only this one restarts (M2-00). An I/O error of the local storage or an {@code Error} behind
     * it concerns the whole process, which then fails stop (ADR 0007).
     */
    synchronized void failStopDivision(String reason, Throwable cause) {
        if (concernsProcess(cause) || stopped && !retiring) {
            // Also when the process stops already: this voter must not restart in it.
            failStop(reason, cause);
            return;
        }
        cancelPublication();
        var fenced = fence(reason, cause);
        retiring = true;
        stopped = true;
        installing = true;
        failStopAction.retire(reason, fenced);
    }

    private static boolean concernsProcess(Throwable cause) {
        for (Throwable link = cause; link != null; link = link.getCause()) {
            if (link instanceof Error) {
                return true;
            }
        }
        return cause != null && StorageErrors.isIoError(cause);
    }

    /** The host retires this voter: the close that follows is expected. Its waits end, as in an orderly close. */
    /**
     * The host ends this instance, which failed stop or whose group has ended. From here only a failure that concerns
     * the process still stops anything.
     */
    synchronized void beginRetire() {
        if (!stopped) {
            stopped = true;
            retiring = true;
        }
        beginClose();
    }

    /** Whether the store and the publisher closed without an error. */
    synchronized boolean closedCompletely() {
        return closedCompletely;
    }

    /**
     * Fails stop from a new thread, for a caller that holds a lock that must not be held while taking this monitor, or
     * that runs on a foreign thread. Nothing happens if the node already failed stop or closes itself (ADR 0007
     * decision 3).
     */
    void failStopLater(String reason, Throwable cause) {
        Thread.ofPlatform().daemon().name("hisardb-fail-stop").start(() -> {
            synchronized (this) {
                if (!orderlyClose && (!stopped || retiring && concernsProcess(cause))) {
                    failStop(reason, cause);
                }
            }
        });
    }

    /**
     * Fails stop because this leader makes no progress (ADR 0007, the M1-40 amendment). It takes no lock before the
     * action ends the process: the stalled work may hold this monitor for good. Where the action does not end the
     * process, as in tests, the node is fenced as soon as the monitor is free.
     */
    void progressStalled(String reason) {
        failStopAction.stop(reason, null);
        failStopLater(reason, null);
    }

    /** Takes and releases the lock that every apply takes. */
    synchronized void passMonitor() {}

    /** ext4 may lose the next synced write of this voter without an error. Called from the sampler thread. */
    void volumeUnsafe(VolumeCheck.UnsafeVolume failure) {
        failStopLater(VOLUME_UNSAFE, failure);
    }

    /** Reading the volume's free space failed. An I/O error fails stop (ADR 0007). Called from the sampler thread. */
    void spaceProbeFailed(Throwable failure) {
        if (StorageErrors.isIoError(failure)) {
            failStopLater(SPACE_PROBE_FAILED, failure);
        }
    }

    /** How soon {@link #awaitReload} sees a new leader. Ratis's thread does not wait for this monitor to report one. */
    private static final long LEADER_CHECK_NANOS = java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(5);
    private final java.util.concurrent.atomic.AtomicLong leaderChanges = new java.util.concurrent.atomic.AtomicLong();

    synchronized long reloadsStarted() {
        return reloadsStarted;
    }

    /**
     * Waits until Ratis consumes an answered install, which it shows by starting a reload. Ratis 3.2.1 consumes an
     * answer only on the next notification from a leader and refuses appends until then. A new leader sends none when
     * it still holds the entry that the follower names (M1-32). Since M1-41 the leader that started the install keeps
     * notifying, or starts again after the next refused append. {@code remind} then runs at once, at every {@code
     * interval} without a reload, and as soon as Ratis names a new leader. A leader that needs this voter for its
     * majority loses the leadership within a few election timeouts, because its appender waits about a second between
     * requests after ten refusals in a row, and about five after thirty, unless a reply arrives. After Ratis paused
     * this machine it has consumed the answer, and a further reminder would only look like a heartbeat of a leader that
     * may be dead, so no further one starts. If the deadline passes, or the node was fenced or Ratis closed the
     * division while it waited, the install is ambiguous after publication: fail stop. Returns early only when the node
     * itself closes.
     */
    void awaitReload(long startedBefore, TermIndex answered, java.time.Duration deadline, java.time.Duration interval,
            Runnable remind) throws InterruptedException {
        long until = System.nanoTime() + deadline.toNanos();
        long leadersSeen;
        try {
            while (true) {
                // Read before the reminder, so that a leader named while it runs is not missed.
                leadersSeen = leaderChanges.get();
                if (!reloadDue) {
                    remind.run();
                }
                long next = Math.min(until - System.nanoTime(), interval.toNanos()) + System.nanoTime();
                synchronized (this) {
                    while (reloadsStarted <= startedBefore && !closing && failure == null
                            && leaderChanges.get() == leadersSeen && next - System.nanoTime() > 0) {
                        java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this,
                                Math.min(next - System.nanoTime(), LEADER_CHECK_NANOS));
                    }
                    if (reloadsStarted > startedBefore || closing || failure != null) {
                        return;
                    }
                    if (until - System.nanoTime() <= 0) {
                        failStopDivision("Ratis did not consume the install answer " + answered + " within " + deadline, null);
                        return;
                    }
                }
            }
        } finally {
            // Also when the wait is interrupted: a close by Ratis interrupts the install thread.
            synchronized (this) {
                if (reloadsStarted <= startedBefore && (closing || failure != null) && !orderlyClose) {
                    failStopDivision("The node was fenced or closed before Ratis consumed the install answer "
                            + answered, failure);
                }
            }
        }
    }

    /**
     * Waits until no install is unfinished and no reload runs. The install thread calls it before a new attempt, when
     * only the reload of an earlier answer can be unfinished: every other end of an attempt aborts its install or fences
     * the node, or the node is closing. The new store serves before the reload ends, but Ratis would then forget a
     * second reload: its updater marks itself as running when {@link #reinitialize} returns. Returns false if
     * {@code obsolete} holds before the reload ends. Returns early if the node is fenced, which a failed reload does,
     * or closes.
     */
    boolean awaitReloaded(java.util.function.BooleanSupplier obsolete) throws InterruptedException {
        while (true) {
            synchronized (this) {
                if (!installing && !reloadRuns || closing || failure != null) {
                    return true;
                }
                wait(20);
            }
            // Asks Ratis, so without this monitor.
            if (obsolete.getAsBoolean()) {
                return false;
            }
        }
    }

    /**
     * Waits until Ratis has dealt with a reload that fails because this voter is fenced. The retirement calls it before
     * it removes the division. Ratis 3.2.1 moves the commit index to the installed base when the reload begins. A close
     * that starts before the reload has failed waits until the updater has applied up to there, which an updater whose
     * reload failed never does. A failed reload makes the updater close the division itself, and only after it has
     * noted the failure: from then on a close ends. No reload can begin meanwhile, because a fenced voter refuses the
     * pause before it.
     *
     * @param divisionCloses whether Ratis has started to close the division
     */
    void awaitRefusedReload(java.util.function.BooleanSupplier divisionCloses, long until)
            throws InterruptedException, java.util.concurrent.TimeoutException {
        while (true) {
            synchronized (this) {
                if (!reloadDue && !reloadRuns && !reloadRefused) {
                    return;
                }
            }
            // Asks Ratis, so without this monitor.
            if (divisionCloses.getAsBoolean()) {
                return;
            }
            if (System.nanoTime() - until >= 0) {
                throw new java.util.concurrent.TimeoutException("The reload of an installed base still runs");
            }
            java.util.concurrent.TimeUnit.MILLISECONDS.sleep(5);
        }
    }

    /**
     * Gives this voter's own Ratis division the install notification for {@code first} again, in the name of the leader
     * the division follows now (M1-32). To Ratis it is a repeated message of that leader, which Raft allows at any time:
     * it is refused if the term has moved on, consumes a waiting answer, and otherwise changes nothing. The caller must
     * not hold this monitor, because Ratis takes the server's monitor first. Does nothing while no leader is known.
     */
    void repeatInstallNotification(TermIndex first) throws IOException {
        var server = getServer().getNow(null);
        if (server == null) {
            throw new StorageErrors.Inactive("The Raft server is not available", null);
        }
        var division = server.getDivision(getGroupId());
        long term;
        org.apache.ratis.protocol.RaftPeerId leader;
        // Ratis changes the term and the leader in one hold of this monitor. Read apart, the old leader could be paired
        // with the new term, and the division would then refuse the real leader of that term.
        synchronized (division) {
            term = division.getInfo().getCurrentTerm();
            leader = division.getInfo().getLeaderId();
        }
        if (leader == null || leader.equals(division.getId())) {
            return;
        }
        server.installSnapshot(org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto.newBuilder()
                .setServerRequest(org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto.newBuilder()
                        .setRequestorId(leader.toByteString())
                        .setReplyId(division.getId().toByteString())
                        .setRaftGroupId(org.apache.ratis.util.ProtoUtils.toRaftGroupIdProtoBuilder(getGroupId())))
                .setLeaderTerm(term)
                .setNotification(org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto.NotificationProto
                        .newBuilder().setFirstAvailableTermIndex(first.toProto()))
                .build());
    }

    @Override
    public void pause() {
        refuseContradictedAnswer();
        pauseLocked();
    }

    /**
     * Ratis is about to move its log to the answered base. An append that was queued before the install can have put an
     * entry of another term at the base after {@link FollowerInstall} looked (M1-35). Ratis would keep it. Ratis holds
     * the server's monitor here and in every write of a follower's log, and once the base is its snapshot, such a write
     * refuses an entry that contradicts it (M1-36). Throwing leaves Ratis's log as it is, and the restart drops it.
     */
    private void refuseContradictedAnswer() {
        TermIndex base;
        synchronized (this) {
            base = installObserver == null ? pendingInstall : null;
        }
        // Reading the log takes its lock, so this monitor is not held.
        try {
            if (base == null || !logContradicts(base)) {
                return;
            }
        } catch (IOException unavailable) {
            failStopDivision("The log could not be compared with the installed base", unavailable);
            throw new java.io.UncheckedIOException(unavailable);
        }
        failStopDivision(INSTALL_DROPS_LOG_TAIL, null);
        throw new IllegalStateException(INSTALL_DROPS_LOG_TAIL);
    }

    private synchronized void pauseLocked() {
        // ADR 0009 decision A6: Ratis calls this under its server monitor, so it only raises the cancel flag.
        cancelPublication();
        var observer = installObserver;
        if (observer != null) {
            observer.paused();
        }
        if (pendingInstall != null && observer == null) {
            if (failure != null) {
                // The answer came too late: the voter is fenced and may be retiring. Throwing leaves Ratis's log and its
                // updater as they are. A reload would fail, and if it fails while Ratis closes the division, that close
                // never ends (awaitRefusedReload).
                throw new IllegalStateException("A fenced voter does not reload an installed base", failure);
            }
            reloadDue = true;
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
        boolean reloaded = false;
        try {
            reload();
            reloaded = true;
        } finally {
            synchronized (this) {
                reloadRefused = !reloaded;
                reloadRuns = false;
                notifyAll();
            }
        }
    }

    private void reload() throws IOException {
        TermIndex base;
        FollowerInstall attempt;
        synchronized (this) {
            reloadsStarted++;
            reloadDue = false;
            reloadRuns = true;
            notifyAll();
            var observer = installObserver;
            if (observer != null) {
                observer.reinitialized();
            }
            base = pendingInstall;
            attempt = install;
            if (base == null || attempt == null || observer != null) {
                // Ratis has already moved its log to a snapshot that this node did not install.
                failStopDivision("Snapshot installation is disabled in the retained-log profile", null);
                throw failure;
            }
            if (failure != null) {
                // Fenced after the base was published and the answer consumed: the reload cannot be trusted.
                failStopDivision("A reload started on a fenced node", failure);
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
                // Ratis reads the reported base right after this returns and resets its snapshot index to it.
                reported = published;
                getLifeCycle().startAndTransition(() -> {});
                // The same holds for the store: a reader that sees the new position must not find the old generation.
                var old = store;
                store = replacement;
                setLastAppliedTermIndex(base);
                bootstrapped = replacement.isBootstrapped();
                noticeEnd();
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
                if (!stopped || retiring && concernsProcess(failure)) {
                    failStopDivision("Reopening from the installed base failed", failure);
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
        noticeEnd();
    }

    /** {@code listener} hears of the end of the group once the node runs. It may hear it again, and must not block. */
    void onEnd(java.util.function.Consumer<Succession> listener) {
        this.endListener = listener;
    }

    /** Callers hold the monitor. */
    private void noticeEnd() {
        var end = store.ended();
        if (running && end.isPresent()) {
            endListener.accept(end.get().succession());
        }
    }

    interface ImageUse {
        void use(SuccessorDirectory.Image image) throws IOException;
    }

    /**
     * Hands over an image that holds the last entry of the group that ended, and keeps it in place meanwhile. Waits for
     * its checkpoint until {@code deadline} or until {@code givenUp}.
     */
    void withImageAtTheEnd(long deadline, java.util.function.BooleanSupplier givenUp, ImageUse use)
            throws IOException {
        var end = store.ended().orElseThrow();
        checkpointCovering(end.index(), deadline, false, givenUp);
        try (var pin = checkpoints.pin()) {
            if (pin == null || pin.published().index() != end.index()) {
                throw new RatisPointNode.UnavailableException("No image holds the end of the group yet");
            }
            use.use(new SuccessorDirectory.Image(pin.published(), checkpoints.identity()));
        }
    }

    /**
     * Reads the base if the start did not do it, before the older copies of the state go. If it is damaged, this voter
     * alone restarts and gets another one from a peer. Returns whether the base is whole, false also if given up.
     */
    boolean baseIsWhole(java.util.function.BooleanSupplier givenUp) throws IOException {
        try {
            checkpoints.readUnread(givenUp);
            return true;
        } catch (RatisPointNode.UnavailableException notWanted) {
            return false;
        } catch (StorageErrors.BaseDamaged | StorageErrors.CheckFailed damaged) {
            failStopDivision("The base with which the voter went on is damaged", damaged);
            return false;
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
        stopPublications();
        RocksPointStore ended;
        do {
            ended = store;
            endViews(ended);
            // A reload that swapped in a new store before it saw the close: end that one's views too.
        } while (ended != store);
        closeLocked();
    }



    /**
     * Cancels a pending publication and waits for the publication thread to end, outside every lock (ADR 0009 decision
     * A6). Ratis calls {@link #close()} after its server has stopped. The store and the publisher close only after this,
     * so the publication never meets a closed store and its pin never closes after the publisher.
     */
    private void stopPublications() {
        if (publications == null) {
            return;
        }
        cancelPublication();
        publications.shutdown();
        boolean interrupted = false;
        while (true) {
            try {
                if (publications.awaitTermination(1, java.util.concurrent.TimeUnit.MINUTES)) {
                    break;
                }
                LOG.log(System.Logger.Level.WARNING, "Still waiting for a checkpoint publication to end");
            } catch (InterruptedException e) {
                // Ratis waits for this thread without interrupting it; keep waiting and restore the flag after.
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void endViews(RocksPointStore generation) {
        var registry = scans;
        if (registry != null) {
            registry.releaseGeneration(generation.generation());
        }
        generation.closeViews();
    }

    private boolean closedCompletely;

    private synchronized void closeLocked() throws IOException {
        if (!closed) {
            closed = true;
            try {
                if (orderlyClose && failure == null) {
                    // ADR 0010 decision 2: an orderly close leaves the store's WAL synced. A failure fails stop, so the
                    // process ends with the fail-stop status instead of a clean exit.
                    try {
                        store.syncWal(RocksPointStore.SyncPoint.CLOSE);
                    } catch (IOException syncFailed) {
                        failStop(CLOSE_SYNC_FAILED, syncFailed);
                    }
                }
                store.close();
            } finally {
                if (checkpoints != null) {
                    checkpoints.close();
                }
            }
            closedCompletely = true;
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

    // Local submissions receive the result directly. Peer RPCs carry only log entries. The index tells whether the
    // answer belongs behind a running hold (ADR 0013).
    record LocalResult(long index, PointResult result) implements Message {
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
