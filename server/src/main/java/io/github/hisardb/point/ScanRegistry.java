package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The scans of one serving process (ADR 0004 decisions 2, 3 and 8). A scan starts as a reservation, made before its
 * marker is submitted, which charges the pin budget. The marker's apply moves it once to captured, with a pinned
 * snapshot, or the reservation is released. Every release returns the budget and the pin.
 *
 * <p>A round of a snapshot over several groups reserves a pin in the same way (ADR 0013). Its capture also begins the
 * {@link AnswerHold} of the group, and whatever takes the pin away before the round released the group ends that hold.
 *
 * <p>The monitor sits between the store monitor and the monitors of {@link PinnedSnapshots} and {@link AnswerHold} in
 * the lock order: capture takes it inside ordered apply, and it calls only into these two while held. It never takes
 * the state-machine or store monitor and never waits.
 */
final class ScanRegistry implements AutoCloseable {
    static final int MAX_PINS = 64;
    /** Views of the group. The scans of one round share a pin, so there can be more views than pins. */
    static final int MAX_VIEWS = 4_096;
    /** How long a view stays after its reservation and after each sign of its client. */
    static final Duration LEASE = Duration.ofSeconds(30);
    /** No sign keeps a view longer than this from its reservation. */
    static final Duration MAX_AGE = Duration.ofMinutes(10);
    static final Duration SWEEP = Duration.ofSeconds(1);
    /** The attempts that are remembered as over, the last ones. A round has one attempt at a time in each group. */
    static final int OVER = 1_024;
    /** The views whose end is remembered with its reason, the last ones. */
    static final int ENDED = 1_024;

    /** Why the registry ended a view that its client may still need. */
    enum End { NO_SIGN, MAX_AGE, WRITTEN_BYTES, LOW_SPACE, SNAPSHOT_LIMIT }

    /** The oldest view that is kept longer than {@link #LEASE}: its age and the bytes written since its pin. */
    record Extended(long age, long written, Object snapshot) {}

    /** How long a view stays without another sign, and with any number of them. */
    record Left(Duration withoutSign, Duration atMost) {}

    /**
     * How long a view stays after its terminal continuation page: long enough to replay a lost terminal response after
     * a client deadline of a few seconds (twice the 5 s submission timeout), never longer than the lease. Such a view
     * also gives way to a new scan when the pins are full.
     */
    static final Duration TERMINAL_HOLD = Duration.ofSeconds(10);

    private final LongSupplier nanos;
    private final int maxPins;
    private final long leaseNanos;
    private final long terminalHoldNanos;
    private final SecureRandom random = new SecureRandom();
    private final Map<ByteString, View> views = new HashMap<>();
    private final AnswerHold hold;
    /** Attempts that are over, also those whose request for a pin has not arrived. No round uses an ID again. */
    private final LinkedHashSet<ByteString> over = new LinkedHashSet<>();
    private final Map<ByteString, End> ended = new java.util.LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<ByteString, End> eldest) {
            return size() > ENDED;
        }
    };
    private long captures;
    private long maxAgeNanos;
    /** Runs with each sweep, outside the monitor. */
    private Runnable sweeps = () -> {};
    private long releaseFailures;
    private ScheduledExecutorService sweeper;
    private boolean closed;

    /** The registry is full: the scan is refused before anything is submitted. */
    static final class CapacityExhausted extends IOException implements StorageErrors.Classified {
        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }

        CapacityExhausted() {
            super("All " + MAX_PINS + " scan pins of this process are in use");
        }
    }

    /** A round pins the whole range of the group. */
    private static final ScanQuery WHOLE_GROUP = new ScanQuery(null, null, ScanQuery.MAX_ROWS);

    /** What a captured view is bound to (ADR 0004 decision 4). */
    record Captured(ByteString scanId, ScanQuery query, long term, ByteString generation) {}

    /** One pinned snapshot, or the budget for one. The last view that uses it releases it. */
    private static final class Shared {
        PinnedSnapshots pins;
        PinnedSnapshots.Pin pin;
        /** Counts the captures of this registry. The lower one is the older one. */
        long order;
        int users = 1;
    }

    private static final class View {
        final ByteString scanId;
        final ScanQuery query;
        final long term;
        final ByteString generation;
        /** The round that the pin belongs to and when it was asked for, or null for a scan of one group. */
        final RoundOrder round;
        final long received;
        /** Set once the round released the group in time: the one confirmation that all its releases wait for. */
        CompletableFuture<Captured> confirmed;
        long deadline;
        /** Its terminal continuation page was read; the view only waits for a replay. */
        boolean finished;
        final Shared snapshot;

        View(ByteString scanId, ScanQuery query, long term, ByteString generation, RoundOrder round, long received,
                long deadline, Shared snapshot) {
            this.snapshot = snapshot;
            this.scanId = scanId;
            this.query = query;
            this.term = term;
            this.generation = generation;
            this.round = round;
            this.received = received;
            this.deadline = deadline;
        }

        boolean captured() {
            return snapshot.pin != null;
        }

        Captured describe() {
            return new Captured(scanId, query, term, generation);
        }
    }

    ScanRegistry() {
        this(System::nanoTime, MAX_PINS, LEASE, TERMINAL_HOLD);
    }

    ScanRegistry(LongSupplier nanos, int maxPins, Duration lease) {
        this(nanos, maxPins, lease, TERMINAL_HOLD);
    }

    ScanRegistry(LongSupplier nanos, int maxPins, Duration lease, Duration terminalHold) {
        this(nanos, maxPins, lease, terminalHold, new AnswerHold(new HeldBytes(HeldBytes.MAX)));
    }

    ScanRegistry(LongSupplier nanos, int maxPins, Duration lease, Duration terminalHold, AnswerHold hold) {
        if (maxPins < 1 || lease.isNegative() || lease.isZero() || terminalHold.isNegative()) {
            throw new IllegalArgumentException("Invalid scan registry limits");
        }
        this.nanos = Objects.requireNonNull(nanos, "nanos");
        this.maxPins = maxPins;
        this.leaseNanos = lease.toNanos();
        this.terminalHoldNanos = terminalHold.toNanos();
        this.maxAgeNanos = Math.max(leaseNanos, MAX_AGE.toNanos());
        this.hold = Objects.requireNonNull(hold, "hold");
    }

    /** Before the first reservation. {@code sweeps} runs about once a second and holds no lock of this registry. */
    synchronized void useLimits(Duration maxAge, Runnable sweeps) {
        if (maxAge.toNanos() < leaseNanos) {
            throw new IllegalArgumentException("The greatest age of a scan view is shorter than its lease");
        }
        this.maxAgeNanos = maxAge.toNanos();
        this.sweeps = Objects.requireNonNull(sweeps, "sweeps");
    }

    /** What keeps the answers of this group back during a round. */
    AnswerHold hold() {
        return hold;
    }

    /** Expires leases on a timer as well as on access. Stopped by {@link #close()}. */
    synchronized void startSweeper() {
        if (sweeper != null || closed) {
            return;
        }
        sweeper = Executors.newSingleThreadScheduledExecutor(task -> {
            var thread = new Thread(task, "point-scan-sweeper");
            thread.setDaemon(true);
            return thread;
        });
        // An exception would cancel a periodic task for good, so the sweep never lets one escape.
        sweeper.scheduleWithFixedDelay(() -> {
            try {
                expire();
                sweeps.run();
            } catch (RuntimeException unexpected) {
                countReleaseFailure();
            }
        }, SWEEP.toNanos(), SWEEP.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Reserves a pin for a scan that the caller is about to submit as leader of {@code term} on the store
     * {@code generation}. The lease starts now. Returns the new random scan ID.
     */
    synchronized ByteString reserve(ScanQuery query, long term, ByteString generation) throws IOException {
        Objects.requireNonNull(query, "query");
        requireRoom(false);
        ByteString scanId;
        do {
            byte[] bytes = new byte[PointCommand.IDENTITY_BYTES];
            random.nextBytes(bytes);
            scanId = ByteString.copyFrom(bytes);
        } while (views.containsKey(scanId));
        put(scanId, query, term, generation, null);
        return scanId;
    }

    /**
     * Reserves the pin of a round, like {@link #reserve}. The coordinator chooses the ID of the attempt, so that it can
     * cancel it before it has an answer.
     */
    synchronized void reserveRound(ByteString attempt, RoundOrder round, long term, ByteString generation)
            throws IOException {
        if (attempt.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("The ID of an attempt holds " + PointCommand.IDENTITY_BYTES + " bytes");
        }
        Objects.requireNonNull(round, "round");
        if (over.contains(attempt)) {
            throw new RatisPointNode.ScanRestartRequired("This attempt of the round is over");
        }
        if (views.containsKey(attempt)) {
            throw new IllegalArgumentException("The attempt has a pin already");
        }
        requireRoom(true);
        put(attempt, WHOLE_GROUP, term, generation, round);
    }

    /** Whether a reservation would find room now. It takes none. */
    synchronized boolean hasRoom() {
        expireLocked();
        return !full(true) || pins() >= maxPins && oldestFinished() != null && unfinished() < MAX_VIEWS
                || youngestThatGivesWay(true) != null;
    }

    private boolean full(boolean views) {
        return pins() >= maxPins || views && unfinished() >= MAX_VIEWS;
    }

    /** @param views whether the caller also needs room for the views of its scans */
    private void requireRoom(boolean views) throws IOException {
        if (closed) {
            throw new RatisPointNode.UnavailableException("The point node is closing");
        }
        expireLocked();
        if (views && !hasRoom()) {
            // Before anything gives way.
            throw new CapacityExhausted();
        }
        while (full(views)) {
            if (pins() >= maxPins && evictFinished()) {
                continue;
            }
            var youngest = youngestThatGivesWay(views);
            if (youngest == null) {
                throw new CapacityExhausted();
            }
            endWhere(view -> view.snapshot == youngest, End.SNAPSHOT_LIMIT);
        }
    }

    /**
     * The snapshot that a new scan may take the place of: the youngest one that has outlived the first lease. The older
     * half of the places never gives way. If the oldest snapshot went instead, more long scans than places would end
     * each other shortly before their end, start again, and none would ever finish. A snapshot of the older half stays
     * in it, because every new one is younger.
     *
     * <p>This also holds for scans over several groups, although each group decides for itself. Take the time at which
     * the last pin of a scan is known. No group of the scan is released before it. So a snapshot that is older than that
     * of the scan in one of its groups belongs to a scan with an earlier such time, and the scans with the earliest times
     * are in the older half of each of their groups. A scan of one group needs no hold. If it is captured while a round
     * holds the group, it can be one place further back.
     *
     * @param forViews whether the views have to fit too. If they would not, whatever gives way, then nothing does
     */
    private Shared youngestThatGivesWay(boolean forViews) {
        long now = nanos.getAsLong();
        long staying = unfinished();
        var inOrder = views.values().stream().filter(view -> view.captured() && !view.finished)
                .sorted(java.util.Comparator.comparingLong(view -> view.snapshot.order)).toList();
        Shared youngest = null;
        Shared last = null;
        int older = 0;
        for (var view : inOrder) {
            if (view.snapshot != last) {
                last = view.snapshot;
                older++;
            }
            if (older > maxPins / 2 && extended(view, now)) {
                youngest = view.snapshot;
                staying--;
            }
        }
        return forViews && staying >= MAX_VIEWS ? null : youngest;
    }

    /** The views that count against {@link #MAX_VIEWS}. One whose last page was read gives way. */
    private long unfinished() {
        return views.values().stream().filter(view -> !view.finished).count();
    }

    /** Snapshots that are pinned or reserved. */
    private long pins() {
        return views.values().stream().map(view -> view.snapshot).distinct().count();
    }

    private void put(ByteString id, ScanQuery query, long term, ByteString generation, RoundOrder round) {
        long now = nanos.getAsLong();
        views.put(id, new View(id, query, term, Objects.requireNonNull(generation, "generation"), round, now,
                now + leaseNanos, new Shared()));
    }

    /** What one scan reads of a round's snapshot. The coordinator chose the ID, so that it can end the view. */
    record Part(ByteString id, ScanQuery query) {}

    /**
     * Replaces the view of a confirmed round by one for each of its scans. They share its snapshot and its lease, and
     * each one ends by itself. Fails if the view has ended meanwhile, and then there are none. Where the limit of views
     * leaves too little room, the first parts have a view and the others are null.
     */
    synchronized List<Captured> split(ByteString attempt, List<Part> parts) throws IOException {
        var round = live(attempt);
        if (round == null || !round.captured() || round.confirmed == null || !round.confirmed.isDone()
                || round.confirmed.isCompletedExceptionally()) {
            throw new RatisPointNode.ScanRestartRequired("The view of the round has ended");
        }
        var ids = new java.util.HashSet<ByteString>();
        for (var part : parts) {
            if (part.id().size() != PointCommand.IDENTITY_BYTES || views.containsKey(part.id()) || !ids.add(part.id())) {
                throw new IllegalArgumentException(
                        "A view needs a new ID of " + PointCommand.IDENTITY_BYTES + " bytes");
            }
        }
        var made = new ArrayList<Captured>();
        // The view of the round leaves, and as many of those whose last page was read as needed.
        int tooMany = views.size() - 1 + parts.size() - MAX_VIEWS;
        if (tooMany > 0) {
            views.values().stream().filter(view -> view.finished)
                    .sorted((one, other) -> Long.signum(one.deadline - other.deadline)).limit(tooMany).toList()
                    .forEach(this::releaseLocked);
        }
        int room = MAX_VIEWS - (views.size() - 1);
        for (var part : parts) {
            if (made.size() >= room) {
                made.add(null);
                continue;
            }
            var view = new View(part.id(), part.query(), round.term, round.generation, null, round.received,
                    round.deadline, round.snapshot);
            round.snapshot.users++;
            views.put(part.id(), view);
            made.add(view.describe());
        }
        releaseLocked(round);
        return made;
    }

    /** A round that was released in time. The caller that finds it {@code first} completes the confirmation. */
    record Release(Captured view, CompletableFuture<Captured> confirmed, boolean first) {}

    /**
     * The round lets the group go. If its hold ran until now, the hold ends and the pin stays for the scans of the
     * round. Otherwise the pin goes too, and this returns nothing. A repeated call shares the confirmation of the first.
     */
    synchronized Optional<Release> releaseRound(ByteString attempt) {
        var view = views.get(attempt);
        if (view != null && view.confirmed != null) {
            return Optional.of(new Release(view.describe(), view.confirmed, false));
        }
        if (view == null || view.round == null || !view.captured() || !hold.release(attempt, true)) {
            cancelRound(attempt);
            return Optional.empty();
        }
        view.confirmed = new CompletableFuture<>();
        return Optional.of(new Release(view.describe(), view.confirmed, true));
    }

    /**
     * The round gives up the attempt, wherever it is. A marker that applies later pins and holds nothing, and neither
     * does a request that this overtook on its way.
     */
    synchronized void cancelRound(ByteString attempt) {
        var view = views.get(attempt);
        if (view == null) {
            remember(attempt);
        } else if (view.round != null) {
            releaseLocked(view);
        }
    }

    private void remember(ByteString attempt) {
        over.add(attempt);
        if (over.size() > OVER) {
            over.removeFirst();
        }
    }

    /**
     * Runs inside ordered apply, under the store monitor, after the marker's progress is persisted. Pins a snapshot
     * only for a live reservation of this process whose term equals the marker entry's term and whose generation is
     * the applying store's, and only while this node applies as leader. A reservation that fails any of these checks
     * is released. Never throws: a failed capture fails only its scan, never the apply.
     *
     * <p>For a round the hold begins in this step too, for the entries after {@code index}. If the group cannot hold for
     * it now, the round gets no pin.
     */
    synchronized boolean capture(ByteString scanId, long entryTerm, long index, boolean leader, ByteString generation,
            PinnedSnapshots pins) {
        var view = views.get(scanId);
        if (view == null || view.captured()) {
            return false;
        }
        if (closed || !leader || view.term != entryTerm || !view.generation.equals(generation)
                || expired(view, nanos.getAsLong())) {
            releaseLocked(view);
            return false;
        }
        try {
            if (view.round != null && !hold.begin(scanId, view.round, view.received, index)) {
                releaseLocked(view);
                return false;
            }
            view.snapshot.pin = pins.pin();
            view.snapshot.pins = pins;
            view.snapshot.order = captures++;
            return true;
        } catch (IOException | RuntimeException | LinkageError failure) {
            releaseLocked(view);
            return false;
        }
    }

    /** The captured, unexpired view of a scan, if there is one. */
    synchronized Optional<Captured> captured(ByteString scanId) {
        var view = live(scanId);
        return view == null || !view.captured() ? Optional.empty() : Optional.of(view.describe());
    }

    /**
     * Lends the pinned snapshot of a captured, unexpired view. The caller copies rows out, holds no state-machine or
     * node lock meanwhile, and closes the borrow before it replies.
     */
    synchronized PinnedSnapshots.Borrow borrow(ByteString scanId) throws IOException {
        var view = live(scanId);
        if (view == null || !view.captured()) {
            throw new StorageErrors.CheckFailed("No captured view for this scan");
        }
        return view.snapshot.pins.borrow(view.snapshot.pin);
    }

    /**
     * The client of a captured view needs it still: it stays for another lease, but not beyond its greatest age. A
     * view whose last page was read keeps its end. Returns nothing if there is no such view.
     */
    synchronized Optional<Left> sign(ByteString scanId) {
        var view = live(scanId);
        if (view == null || !view.captured()) {
            return Optional.empty();
        }
        long now = nanos.getAsLong();
        long atMost = view.received + maxAgeNanos - now;
        if (!view.finished) {
            view.deadline = now + Math.min(leaseNanos, atMost);
        }
        return Optional.of(new Left(Duration.ofNanos(view.deadline - now),
                Duration.ofNanos(view.finished ? view.deadline - now : atMost)));
    }

    /** Why this registry ended the view, if it did and still knows. */
    synchronized Optional<End> ended(ByteString scanId) {
        return Optional.ofNullable(ended.get(scanId));
    }

    /** Whether a captured view stays that was reserved at {@code nanoTime} or before. */
    synchronized boolean hasViewFrom(long nanoTime) {
        expireLocked();
        return views.values().stream().anyMatch(view -> view.captured() && view.received - nanoTime <= 0);
    }

    /** The oldest captured view that has outlived the first lease. */
    synchronized Optional<Extended> oldestExtended() {
        expireLocked();
        long now = nanos.getAsLong();
        View oldest = null;
        for (var view : views.values()) {
            if (extended(view, now) && (oldest == null || view.received - oldest.received < 0)) {
                oldest = view;
            }
        }
        return Optional.ofNullable(oldest).map(view -> new Extended(now - view.received,
                view.snapshot.pins.writtenSince(view.snapshot.pin), view.snapshot));
    }

    private boolean extended(View view, long now) {
        return view.captured() && now - view.received > leaseNanos;
    }

    /** Ends the views of this snapshot because of the bytes written since its pin. */
    synchronized void end(Extended oldest) {
        endWhere(view -> view.snapshot == oldest.snapshot(), End.WRITTEN_BYTES);
    }

    /** Ends the views that have outlived the first lease, because space is low. */
    synchronized void endExtended() {
        long now = nanos.getAsLong();
        endWhere(view -> extended(view, now), End.LOW_SPACE);
    }

    /** Ends everything because space is below the reserve. */
    synchronized void endAll() {
        endWhere(view -> true, End.LOW_SPACE);
    }

    private void endWhere(java.util.function.Predicate<View> condition, End reason) {
        releaseWhere(view -> {
            boolean ends = condition.test(view);
            if (ends) {
                ended.put(view.scanId, reason);
            }
            return ends;
        });
    }

    /**
     * Records that the terminal continuation page of a captured view was read. The view then stays only for
     * {@link #TERMINAL_HOLD}, within its lease, so that the same token can replay a lost terminal response, and it is
     * the first to go when a new scan finds every pin in use. A replay calls this again; it never extends the hold.
     */
    synchronized void finish(ByteString scanId) {
        var view = views.get(scanId);
        if (view == null || !view.captured()) {
            return;
        }
        view.finished = true;
        long holdEnds = nanos.getAsLong() + terminalHoldNanos;
        if (holdEnds - view.deadline < 0) {
            view.deadline = holdEnds;
        }
    }

    /** Releases a reservation or view. Idempotent; an unknown ID is ignored. */
    synchronized void release(ByteString scanId) {
        var view = views.get(scanId);
        if (view != null) {
            releaseLocked(view);
        }
    }

    /** Releases every view of a store generation, before that generation closes or is replaced. */
    synchronized int releaseGeneration(ByteString generation) {
        return releaseWhere(view -> view.generation.equals(generation));
    }

    /** Releases everything: on a leadership or term change and at shutdown. */
    synchronized int releaseAll() {
        return releaseWhere(view -> true);
    }

    /** Releases every view whose lease has run out. Runs on the sweeper and on access. */
    synchronized int expire() {
        return expireLocked();
    }

    /** Native releases that threw. Each one leaves a snapshot that only the generation's close releases. */
    synchronized long releaseFailures() {
        return releaseFailures;
    }

    private synchronized void countReleaseFailure() {
        releaseFailures++;
    }

    /** Reservations and views that hold the budget. */
    synchronized int size() {
        return views.size();
    }

    @Override
    public void close() {
        ScheduledExecutorService stopping;
        synchronized (this) {
            closed = true;
            releaseAll();
            stopping = sweeper;
            sweeper = null;
        }
        if (stopping != null) {
            stopping.shutdownNow();
        }
    }

    synchronized boolean isClosed() {
        return closed;
    }

    private View live(ByteString scanId) {
        var view = views.get(scanId);
        if (view != null && expired(view, nanos.getAsLong())) {
            expireOne(view);
            return null;
        }
        return view;
    }

    /** Releases the snapshot of finished views whose hold ends first, if there is one. */
    private boolean evictFinished() {
        var oldest = oldestFinished();
        return oldest != null && releaseWhere(view -> view.snapshot == oldest) > 0;
    }

    /** The snapshot that only finished views use and that ends first, or null. */
    private Shared oldestFinished() {
        var ends = new HashMap<Shared, Long>();
        views.values().stream().filter(view -> view.finished).forEach(view -> ends.merge(view.snapshot, view.deadline,
                (one, other) -> one - other > 0 ? one : other));
        views.values().stream().filter(view -> !view.finished).forEach(view -> ends.remove(view.snapshot));
        return ends.entrySet().stream().min((one, other) -> Long.signum(one.getValue() - other.getValue()))
                .map(Map.Entry::getKey).orElse(null);
    }

    private int expireLocked() {
        long now = nanos.getAsLong();
        var expired = views.values().stream().filter(view -> expired(view, now)).toList();
        expired.forEach(this::expireOne);
        return expired.size();
    }

    private void expireOne(View view) {
        if (view.captured() && !view.finished) {
            ended.put(view.scanId, view.deadline - view.received >= maxAgeNanos ? End.MAX_AGE : End.NO_SIGN);
        }
        releaseLocked(view);
    }

    private boolean expired(View view, long now) {
        return now - view.deadline >= 0;
    }

    private int releaseWhere(java.util.function.Predicate<View> condition) {
        List<View> matching = new ArrayList<>();
        for (View view : views.values()) {
            if (condition.test(view)) {
                matching.add(view);
            }
        }
        matching.forEach(this::releaseLocked);
        return matching.size();
    }

    private void releaseLocked(View view) {
        if (!views.remove(view.scanId, view)) {
            return;
        }
        if (view.round != null) {
            remember(view.scanId);
            if (view.confirmed == null) {
                // The scans of the round have failed, so nobody needs the hold any more.
                hold.release(view.scanId, false);
            }
        }
        if (--view.snapshot.users == 0 && view.captured()) {
            try {
                view.snapshot.pins.release(view.snapshot.pin);
            } catch (RuntimeException failure) {
                // The budget is returned anyway; the generation's close still releases the snapshot.
                releaseFailures++;
            }
        }
    }
}
