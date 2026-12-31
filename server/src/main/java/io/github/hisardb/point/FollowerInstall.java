package io.github.hisardb.point;

import io.github.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.protocol.TermIndex;

/**
 * The install attempt of a lagging follower (ADR 0003). Ratis notifies the follower that the leader purged a prefix it
 * needs. One attempt fetches the leader's published base, adopts it and only then answers Ratis, so the answer, which
 * moves the follower's log, is never ahead of a durable base. A failing fetch retries inside the attempt: a failed
 * answer would be retried by Ratis about 400 times per second. The future fails only when the term moves before
 * anything is published, so that the next leader can be heard (M1-02e6d).
 */
final class FollowerInstall implements AutoCloseable {
    private static final long MAX_BACKOFF_MILLIS = 2_000;
    private static final String GENERATION_PREFIX = StoreGenerations.REPLAY_PREFIX;
    private static final String RESTORE_PREFIX = "restore-";

    private final RatisPointStateMachine machine;
    private final CheckpointPublisher publisher;
    private final Identity identity;
    private final RaftGroup group;
    private final RaftPeerId localId;
    private final Path voterRoot;
    private final RocksPointStore.BeforeWrite beforeWrite;
    private final Duration fetchDeadline;
    private final Duration reloadDeadline;
    private final ExecutorService executor;
    private Attempt current;
    /** Used by the install thread only. */
    private Thread reminder;
    private volatile String leader;
    private volatile long needIndex;
    private volatile Throwable lastFailure;
    private volatile boolean closed;

    /** An outcome after which retrying would be wrong: the node is fenced and only a restart recovers it. */
    private static final class Fatal extends IOException {
        Fatal(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Test seam: the steps of an install at which a test may stop the node. */
    enum Step {
        /** The base is published and the Ratis answer is not yet given. */
        PUBLISHED,
        /** Ratis has consumed the answer and the updater is about to reopen the store. */
        RELOADING,
        /**
         * The store is reopened from the base. Ratis purges the log below the base on another thread at the same
         * time, so the purge may or may not have finished.
         */
        REOPENED
    }

    @FunctionalInterface
    interface Hook {
        void at(Step step) throws IOException, InterruptedException;
    }

    private volatile Hook hook = step -> {};

    /** The division's current term. A seam so that unit tests without a Ratis division can supply it. */
    @FunctionalInterface
    interface Term {
        long get() throws IOException;
    }

    private volatile Term term;

    void useTerm(Term term) {
        this.term = term;
    }

    /** The current term, or {@link Long#MAX_VALUE} when no division can tell it, so that no change is seen. */
    private long termOrUnknown() {
        try {
            return term.get();
        } catch (IOException | RuntimeException unknown) {
            return Long.MAX_VALUE;
        }
    }

    void onStep(Hook hook) {
        this.hook = hook;
    }

    void at(Step step) throws IOException, InterruptedException {
        hook.at(step);
    }

    private static final class Attempt {
        final CompletableFuture<TermIndex> future = new CompletableFuture<>();
        /** The term when Ratis handed over the notification, which it persists before the call. */
        final long term;
        /** The leader's first entry in the notification that started the attempt. Ratis takes no lower one until its end. */
        final TermIndex first;

        Attempt(long term, TermIndex first) {
            this.term = term;
            this.first = first;
        }
    }

    FollowerInstall(RatisPointStateMachine machine, CheckpointPublisher publisher, RaftGroup group,
            com.google.protobuf.ByteString incarnation, RaftPeerId localId, Path voterRoot,
            RocksPointStore.BeforeWrite beforeWrite, Duration fetchDeadline) {
        this(machine, publisher, group, LocalCheckpoints.identity(group, incarnation), localId, voterRoot, beforeWrite,
                fetchDeadline, Duration.ofMillis(RatisPointNode.DEFAULT_INSTALL_RELOAD_DEADLINE_MILLIS));
    }

    /**
     * {@code reloadDeadline} bounds the wait for Ratis to consume an answer: after it the node fails stop, because
     * Ratis refuses appends until it consumes the answer.
     */
    FollowerInstall(RatisPointStateMachine machine, CheckpointPublisher publisher, RaftGroup group,
            CheckpointManifest.Identity identity, RaftPeerId localId, Path voterRoot,
            RocksPointStore.BeforeWrite beforeWrite, Duration fetchDeadline, Duration reloadDeadline) {
        this.reloadDeadline = reloadDeadline;
        this.term = machine::currentTerm;
        this.machine = machine;
        this.publisher = publisher;
        this.group = group;
        this.identity = identity;
        this.localId = localId;
        this.voterRoot = voterRoot;
        this.beforeWrite = beforeWrite;
        this.fetchDeadline = fetchDeadline;
        this.executor = Executors.newSingleThreadExecutor(task -> {
            var thread = new Thread(task, "point-install-" + localId);
            thread.setDaemon(true);
            return thread;
        });
    }

    private volatile java.util.function.LongUnaryOperator left = free -> 0;

    /** ADR 0006 decision 8: a fetched image must leave at least {@code left} of what is free now. */
    void useRoom(java.util.function.LongUnaryOperator left, java.util.function.BooleanSupplier mayCompact) {
        this.left = left;
        this.mayCompact = mayCompact;
    }

    /** Whether the new store may compact by itself at once: not on a node below its reserve ({@link RestartRoom}). */
    private volatile java.util.function.BooleanSupplier mayCompact = () -> true;

    private volatile ProcessLimits limits = ProcessLimits.single();

    /** What this voter shares with the others of its process: the memory of the stores and the turns to fetch. */
    void useLimits(ProcessLimits limits) {
        this.limits = limits;
    }

    Path voterRoot() {
        return voterRoot;
    }

    /** What the last failed step of an attempt was, for diagnosis. Null until one failed. */
    Throwable lastFailure() {
        return lastFailure;
    }

    void recordFailure(Throwable failure) {
        lastFailure = failure;
    }

    /**
     * Ratis calls this on a gRPC thread, and again after each failed answer. The returned future completes with a
     * base that is published, or fails when the term moves before anything is published. A notification that arrives
     * while an attempt runs attaches to it.
     */
    synchronized CompletableFuture<TermIndex> notified(RoleInfoProto role, TermIndex first) {
        if (role.hasFollowerInfo()) {
            leader = role.getFollowerInfo().getLeaderInfo().getId().getId().toStringUtf8();
        }
        long need = first.getIndex() - 1;
        if (closed) {
            return new CompletableFuture<>();
        }
        // Ratis pauses and reloads for every completed answer, so an old answer is never handed out again. A
        // notification after a finished attempt starts a new one, which answers from the published base if that
        // already covers the need.
        if (current != null && !current.future.isDone()) {
            needIndex = Math.max(needIndex, need);
            return current.future;
        }
        needIndex = need;
        var attempt = current = new Attempt(termOrUnknown(), first);
        try {
            executor.execute(() -> run(attempt));
        } catch (java.util.concurrent.RejectedExecutionException closing) {
            // close() won the race. The division is going away, so the answer never comes.
        }
        return attempt.future;
    }

    private void run(Attempt attempt) {
        try {
            // The leader may have purged past the last base while this follower still reloads from it (M1-37). This
            // attempt has published nothing, so it ends if the term moves, as in runAttempt.
            if (machine.awaitReloaded(() -> termMoved(attempt))) {
                runAttempt(attempt);
            } else {
                endForNewTerm(attempt, null);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            // ADR 0009 decision A6: captures resume. An adoption, if any, keeps them off through its install flag.
            machine.endInstallAttempt();
        }
    }

    private boolean termMoved(Attempt attempt) {
        long now = termOrUnknown();
        return now != Long.MAX_VALUE && now > attempt.term;
    }

    private void endForNewTerm(Attempt attempt, Throwable cause) {
        attempt.future.completeExceptionally(new IOException("The term moved from " + attempt.term + " to "
                + termOrUnknown() + " before the install published anything", cause));
    }

    private void runAttempt(Attempt attempt) {
        long backoff = 100;
        while (!closed && !machine.isFenced() && !attempt.future.isDone()) {
            try {
                var base = once(attempt);
                long reloads = machine.reloadsStarted();
                attempt.future.complete(base);
                // The answer is the point of no return. Ratis consumes it on a later notification. A leader that holds
                // this follower's next entry sends none, so the follower then repeats the one it had.
                machine.awaitReload(reloads, base, reloadDeadline, reminderInterval(), () -> remind(attempt));
                return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (Fatal fatal) {
                lastFailure = fatal;
                return;
            } catch (Error error) {
                lastFailure = error;
                machine.failStop("The install attempt hit an unrecoverable error", error);
                throw error;
            } catch (IOException | RuntimeException failure) {
                lastFailure = failure;
                if (StorageErrors.isIoError(failure)) {
                    // ADR 0007: an I/O error of the local storage, met while staging, recording or publishing, is not
                    // retried. A failed transfer is: its failure came through gRPC.
                    machine.failStop(RatisPointStateMachine.INSTALL_STORAGE_FAILED, failure);
                    return;
                }
                if (machine.isInstalling()) {
                    // The adoption was neither published and answered nor aborted, for instance because the cleanup
                    // of a failed record write failed too. Neither retrying nor a failed answer is safe from here.
                    machine.failStopDivision("An install attempt failed with an unfinished adoption", failure);
                    return;
                }
                // Nothing is published. While the attempt runs, Ratis 3.2.1 hands no notification to the state
                // machine, so a new leader could never redirect it, and a dead leader would hold it for good. After a
                // term change, end it: Ratis then accepts appends from the new leader or notifies again, which
                // starts a new attempt. A failed answer is retried at once only by a leader that still needs it.
                if (termMoved(attempt)) {
                    endForNewTerm(attempt, failure);
                    return;
                }
                // Captures may run between two tries (ADR 0009 decision A6): once() turns them off again and waits for
                // one that started. Below Normal this lets the voter drop an image that alone holds compacted tables
                // (decision E), which may be the space the fetch is refused for.
                machine.pauseInstallAttempt();
                try {
                    TimeUnit.MILLISECONDS.sleep(backoff);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
                backoff = Math.min(MAX_BACKOFF_MILLIS, backoff * 2);
            }
        }
    }

    /**
     * A third of the shortest election timeout. A leader that no longer notifies can lose its leadership in a few
     * election timeouts, because this follower refuses its appends, and then nobody is there to name.
     */
    private Duration reminderInterval() {
        var quarter = reloadDeadline.dividedBy(4);
        var third = Duration.ofNanos(RatisPointNode.ELECTION_TIMEOUT_MIN.toLong(TimeUnit.NANOSECONDS) / 3);
        return quarter.compareTo(third) < 0 ? quarter : third;
    }

    /**
     * Repeats the notification of an answered attempt. On a thread of its own, because the call waits for the server's
     * monitor and for the log's queue, and the reload deadline must hold meanwhile. One at a time.
     */
    private void remind(Attempt attempt) {
        if (reminder != null && reminder.isAlive()) {
            return;
        }
        reminder = new Thread(() -> {
            try {
                machine.repeatInstallNotification(attempt.first);
            } catch (IOException | RuntimeException failure) {
                // Tried again until the deadline, which then fails stop.
                lastFailure = failure;
            }
        }, "point-install-reminder-" + localId);
        reminder.setDaemon(true);
        reminder.start();
    }

    /**
     * Whether waiting for other voters of the process has no use any more. A later term ends the attempt: until then
     * this voter takes no entries, so a new leader may need it for a majority.
     */
    private boolean givenUp(Attempt attempt) {
        return closed || machine.isFenced() || termMoved(attempt);
    }

    /** One try: fetch, verify, fence, publish. Returns the position that is now this follower's published base. */
    private TermIndex once(Attempt attempt) throws IOException, InterruptedException {
        boolean waited = false;
        while (true) {
            if (givenUp(attempt)) {
                throw new RatisPointNode.UnavailableException("The attempt ended before its fetch");
            }
            var own = ownBase(attempt);
            if (own != null) {
                return own;
            }
            var turn = limits.fetches().tryTake();
            if (turn == null) {
                if (!waited) {
                    // Captures may run meanwhile, as between two tries.
                    machine.pauseInstallAttempt();
                }
                // A closing voter interrupts this thread.
                turn = limits.fetches().take(() -> givenUp(attempt));
            }
            if (turn == null) {
                throw new RatisPointNode.UnavailableException("The attempt ended while other voters fetched");
            }
            CheckpointStage.Staged staged;
            try (var held = turn) {
                // A capture that began meanwhile may wait for those of other voters. Not with the turn in hand: this
                // voter then queues again, once and without another capture.
                // Without the bootstrap it has no base of its own, whatever it applied.
                if (!machine.resumeInstallAttempt() || (machine.bootstrapApplied()
                        && machine.storedIndex() >= needIndex)) {
                    waited = true;
                    continue;
                }
                staged = fetchFromLeader(attempt);
            }
            return publishFetched(staged);
        }
    }

    /** What an answer must cover. Only grows while an attempt runs. */
    private long need() {
        return Math.max(needIndex, machine.storedIndex());
    }

    /**
     * Turns captures off and answers with this voter's own base if it covers what the leader no longer has. Returns
     * null if a base has to be fetched.
     */
    private TermIndex ownBase(Attempt attempt) throws IOException {
        // An answer must cover what the leader no longer has and must not move the store back. It may lie below the end
        // of this follower's log: the patched log worker keeps the entries after it (M1-30). Asking for a base at the
        // log's end instead can wait for good: the tail of a leader that was cut off can end above everything the group
        // has, and this follower takes no entries meanwhile (M1-35).
        long need = need();
        // ADR 0009 decision A6: stop other captures, then wait for a pending publication and take its outcome, so that
        // no background pointer switch lands between this read and the install record.
        machine.beginInstallAttempt(() -> givenUp(attempt));
        var own = publisher.current();
        if ((own.isEmpty() || own.get().index() < need) && machine.storedIndex() >= need) {
            // The follower already applied what the leader no longer has: the leader's view of it was stale. A fetched
            // offer could be refused as not ahead of the applied prefix, so publish a checkpoint of the own prefix and
            // answer with that instead.
            machine.publishCheckpoint(() -> givenUp(attempt));
            own = publisher.current();
        }
        if (own.isPresent() && own.get().index() >= need) {
            // This follower's published base covers what the leader no longer has and its applied prefix. After a
            // restart Ratis answers such a notification itself from the reported snapshot. Answer with the base: Ratis
            // reloads from it.
            var base = TermIndex.valueOf(own.get().term(), own.get().index());
            InstallRecord.write(voterRoot, base.getTerm(), base.getIndex());
            try {
                machine.adoptPublished(base);
            } catch (IOException | RuntimeException failure) {
                // The record may be on disk: retire it once the log passes it.
                machine.keepInstallRecordUntilBeyond(base.getIndex(), voterRoot);
                throw failure;
            }
            return base;
        }
        return null;
    }

    /** From the leader that notified last, which may be another one than when this voter began to wait. */
    private CheckpointStage.Staged fetchFromLeader(Attempt attempt) throws IOException {
        var peer = leader == null ? null : group.getPeer(RaftPeerId.valueOf(leader));
        if (peer == null || localId.equals(peer.getId())) {
            throw new StorageErrors.CheckFailed("The notifying leader is not a peer of the group");
        }
        Path stage = publisher.stagingDirectory().resolve("install-" + UUID.randomUUID());
        var staged = CheckpointFetcher.fetch(peer.getAddress(), identity, localId.toString(), need(), stage,
                publisher.maxBytes(), fetchDeadline, left, limits, () -> givenUp(attempt));
        try {
            PointRecoveryWitness.requireDefinitions(staged.directory().resolve(CheckpointStage.DATA), machine.ownership());
        } catch (IOException | RuntimeException refused) {
            CheckpointStage.deleteTree(staged.directory());
            throw refused;
        }
        return staged;
    }

    private TermIndex publishFetched(CheckpointStage.Staged staged) throws IOException, InterruptedException {
        var offered = TermIndex.valueOf(staged.manifest().term(), staged.manifest().index());
        try {
            // Restart accepts a base beyond the log only up to the persisted Raft term. Ratis persisted the notifying
            // leader's term, but the peer serves its current base, which may carry a later term: retry until this
            // follower has seen that term.
            long term = machine.currentTerm();
            if (offered.getTerm() > term) {
                throw new StorageErrors.CheckFailed(
                        "The offered base term " + offered.getTerm() + " is above the local term " + term);
            }
            if (machine.committedEntryContradicts(offered)) {
                machine.failStop(RatisPointStateMachine.INSTALL_CONTRADICTS_COMMITTED, null);
                throw new Fatal("A committed entry of the log contradicts the offered base " + offered, null);
            }
            machine.beginInstall(offered);
        } catch (IOException | RuntimeException refused) {
            CheckpointStage.deleteTree(staged.directory());
            throw refused;
        }
        try {
            // Restart may then accept this base even if it lies beyond the retained log.
            InstallRecord.write(voterRoot, offered.getTerm(), offered.getIndex());
        } catch (IOException | RuntimeException failure) {
            try {
                CheckpointStage.deleteTree(staged.directory());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            machine.abortInstall();
            // The write may have reached the disk: retire the position once the log passes it.
            machine.keepInstallRecordUntilBeyond(offered.getIndex(), voterRoot);
            throw failure;
        }
        CheckpointPublisher.Published published;
        try {
            var ticket = publisher.begin();
            published = publisher.publish(ticket, staged);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                CheckpointStage.deleteTree(staged.directory());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            // A rejection before the pointer switch changes nothing. Any other failure may have switched it: if the
            // pointer now names the offer or the publisher fenced itself, the durable base is ahead of this store.
            boolean unchanged = failure instanceof CheckpointPublisher.PublicationRejectedException;
            if (!unchanged) {
                try {
                    unchanged = publisher.current().map(b -> b.index() < offered.getIndex()).orElse(true)
                            && !(failure instanceof Error);
                } catch (IOException fenced) {
                    failure.addSuppressed(fenced);
                    unchanged = false;
                }
            }
            if (unchanged) {
                machine.abortInstall();
                machine.keepInstallRecordUntilBeyond(offered.getIndex(), voterRoot);
                throw failure;
            }
            machine.failStopDivision("The publication of the installed base is uncertain", failure);
            throw new Fatal("The publication of the installed base is uncertain", failure);
        }
        var base = TermIndex.valueOf(published.term(), published.index());
        if (!base.equals(offered)) {
            machine.failStopDivision("The published base differs from the verified offer", null);
            throw new Fatal("The published base " + base + " differs from the offer " + offered, null);
        }
        machine.adopted(base);
        hook.at(Step.PUBLISHED);
        if (machine.logContradicts(base)) {
            // Entries that never committed follow the base in the log. Ratis offers no safe way to cut them from here:
            // a truncation that meets an append still in its queue would fail that append and every later one. The
            // restart drops them (RatisLogRecovery.verify), and it needs no other voter for that.
            machine.failStopDivision(RatisPointStateMachine.INSTALL_DROPS_LOG_TAIL, null);
            throw new Fatal("The log holds uncommitted entries that contradict the installed base " + base, null);
        }
        return base;
    }

    /**
     * Builds the new store generation from the published base. It is called on the updater thread by the state machine
     * and must see exactly the position that the attempt answered.
     */
    RocksPointStore reopen(TermIndex expected) throws IOException {
        var current = publisher.current().orElseThrow(() -> new StorageErrors.CheckFailed(
                "No published base to reopen from"));
        if (current.term() != expected.getTerm() || current.index() != expected.getIndex()) {
            throw new StorageErrors.CheckFailed("The published base " + current.term() + ":" + current.index()
                    + " is not the installed position " + expected);
        }
        var reopened = CheckpointRestore.restore(publisher, voterRoot.resolve(GENERATION_PREFIX + UUID.randomUUID()),
                voterRoot.resolve(RESTORE_PREFIX + UUID.randomUUID()), identity, publisher.maxBytes(),
                beforeWrite, mayCompact.getAsBoolean() ? limits.memory() : limits.memory().holdingCompaction());
        try {
            reopened.requireDefinitions(machine.ownership());
            return reopened;
        } catch (IOException | RuntimeException refused) {
            reopened.close();
            throw refused;
        }
    }

    /**
     * Retires the generation an install reload replaced (ADR 0006 decision 2). The caller has closed its store without
     * error, and the installed base is durably published: by this process, which syncs the pointer switch, or by an
     * earlier one, whose restart synced it. The replaced generation applied nothing beyond that base, because an
     * install answers only with a base that covers the applied prefix. The ledger first records the base, so the
     * voter directory never lacks both its ledger and its genesis. A failure is recorded, not fatal: the generation
     * then stays a witness until the next restart retires it. An I/O error of the local storage fails stop (ADR 0007).
     */
    void retireReplaced(Path generation, TermIndex base) {
        try {
            var ledger = new java.util.ArrayList<>(
                    WitnessLedger.read(voterRoot, identity.incarnation()).orElse(List.of()));
            ledger.add(new PointRecoveryWitness.Position(base.getTerm(), base.getIndex()));
            WitnessLedger.write(voterRoot, identity.incarnation(), ledger);
            StoreGenerations.retire(voterRoot, generation);
        } catch (IOException | RuntimeException failure) {
            lastFailure = failure;
            if (StorageErrors.isIoError(failure)) {
                machine.failStop(RatisPointStateMachine.INSTALL_STORAGE_FAILED, failure);
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
    }

    /**
     * Waits until the attempt and its reminder have ended after {@link #close()}. The reminder hands the division a
     * message as a peer does, but not through the peer endpoint. Returns false at {@code until}.
     */
    boolean awaitEnded(long until) throws InterruptedException {
        if (!executor.awaitTermination(Math.max(0, until - System.nanoTime()), TimeUnit.NANOSECONDS)) {
            return false;
        }
        // Only the attempt's thread starts one, and it has ended.
        var last = reminder;
        return last == null || last.join(Duration.ofNanos(Math.max(1, until - System.nanoTime())));
    }
}
