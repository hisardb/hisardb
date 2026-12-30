package io.github.hisardb.point;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

/**
 * Hands the leadership to another voter, for one of three reasons. The first is a leader that cannot work: it goes to a
 * voter with a low replay debt when this leader has held proposals at its debt bound for too
 * long (ADR 0009, the M1-15 amendment). A leader whose checkpoints fail or hang keeps its role and would otherwise
 * hold the group for good.
 *
 * <p>The second is the keyspace map, which names a preferred leader for each group, so that the leaders of a cluster
 * spread over its nodes (ADR 0012, M2-01f). A healthy leader hands over to that voter only if the voter is as healthy.
 * Each time makes the wait before the next one twice as long, so a leadership that keeps coming back does not move
 * without end.
 *
 * <p>The third is an I/O error in the leader's published image (ADR 0007, exception of M2B-07). Such a leader would stop
 * at the next read of the bad place, and it cannot give its image to a voter that lags behind. So it hands over to any
 * voter that qualifies and has no such error.
 *
 * <p>A handover ends the scan views of the group. The one to the preferred leader is not urgent, so it waits for the
 * scans that run when it is first possible (ADR 0013, "How long a client may read", rule 6). Scans that follow each
 * other must not put it off for ever: no later view counts, the wait has a fixed end, and there is one in each term and
 * none after a return that failed.
 *
 * <p>The transfer is Ratis's own: the target starts an election and wins it only with a log that holds every committed
 * entry. The leader holds every proposal first, because an entry that reaches the other voters after the target was
 * asked costs the target their votes.
 *
 * <p>A candidate waits a random time between the two election timeouts for votes, and a voter makes its vote durable
 * before it answers. While the syncs of a majority take longer than the longest election timeout, no candidate can win,
 * and a transfer would leave the group without a leader. The leader therefore stays until the target and enough voters
 * for a majority sync faster than that. Between the two timeouts an election can take several rounds.
 */
final class LeaderHandover {
    /** How long proposals are held at the bound, without a new base, before the leader looks for another voter. */
    static final Duration DEFAULT_AFTER = Duration.ofSeconds(60);
    static final Duration QUIET_LIMIT = Duration.ofSeconds(2);
    static final Duration TRANSFER_TIMEOUT = Duration.ofSeconds(5);
    /** The answers of the voters are asked for again when the turn to hand over came later than this. */
    static final Duration ANSWER_AGE = Duration.ofSeconds(1);

    /** How long a voter leads before it looks whether the preferred leader can take over. */
    static final Duration DEFAULT_PREFERRED_AFTER = Duration.ofSeconds(60);
    /** The longest wait between two handovers to the preferred leader. After it the wait starts small again. */
    static final Duration PREFERRED_MAX = Duration.ofHours(1);
    /** The preferred leader gets the role only with syncs below this, or at most twice as slow as the leader's. */
    static final Duration PREFERRED_SYNC = Duration.ofMillis(30);

    /**
     * The voter that should lead.
     *
     * @param after how long this voter leads first, and the least time between two looks
     * @param syncLimit the shortest election timeout: a vote that takes longer can come too late
     * @param turns one voter of a process hands over at a time, since the proposals of its group wait meanwhile
     * @param scans the longest wait for the scans that run when the handover is first possible
     */
    record Preference(String voter, Duration after, Duration syncLimit, Turns turns, Duration scans) {}

    /**
     * What a voter answered. {@code debt} is negative when it does not bound its debt. {@code unknownNodes} are those of
     * a next group that its configuration does not name.
     */
    record Voter(String id, boolean serving, long debt, long applied, boolean spaceNormal, long syncNanos,
            boolean roomForNextGroup, boolean imageReadable, java.util.List<String> unknownNodes) {
        Voter(String id, boolean serving, long debt, long applied, boolean spaceNormal, long syncNanos,
                boolean roomForNextGroup, boolean imageReadable) {
            this(id, serving, debt, applied, spaceNormal, syncNanos, roomForNextGroup, imageReadable, java.util.List.of());
        }

        Voter(String id, boolean serving, long debt, long applied, boolean spaceNormal, long syncNanos) {
            this(id, serving, debt, applied, spaceNormal, syncNanos, true, true);
        }
    }

    enum Outcome {
        /** Not a leader, or not held for long enough. */
        NOT_DUE,
        /** No voter is better off. */
        NO_VOTER,
        /** The log did not come to rest within the limit. */
        NOT_QUIET,
        /** The named voter leads. */
        HANDED_OVER,
        /** The transfer failed, and this voter still leads. */
        STILL_LEADS,
        /** The transfer failed, and this voter no longer leads: the group elects a leader. */
        LOST,
        /** The preferred leader took over from a healthy one. */
        PREFERRED,
        /** The preferred leader can take over, but scans that began before still run. */
        WAITS_FOR_SCANS
    }

    /** The least time between two looks for a voter that can lead instead of one whose image met an I/O error. */
    static final Duration UNREADABLE_LOOK = Duration.ofSeconds(5);
    /** The most, after several voters did not take over: each try stops the writes for some seconds. */
    static final Duration MAX_UNREADABLE_LOOK = Duration.ofMinutes(5);

    /** Points at which a test can hold a handover. */
    enum Step { HELD, TRANSFERRED }

    /** The leader's node, apart so that tests can replace it. */
    interface Node {
        /** Since when proposals of the current leadership are held at the bound without a new base, or -1. */
        long heldNanos() throws IOException;

        boolean leads() throws IOException;

        long term() throws IOException;

        /** Whether a read of the published image met an I/O error. */
        default boolean imageUnreadable() {
            return false;
        }

        /** Whether a scan view stays that was reserved at {@code nanoTime} or before. */
        boolean scansFrom(long nanoTime);

        long committed() throws IOException;

        /** The longest of a few durable writes, or {@link SyncProbe#TOO_SLOW}. Does not wait for a stalled volume. */
        long syncNanos() throws IOException, InterruptedException;

        /** Asks every other voter. One that does not answer in time is missing. */
        List<Voter> ask(long committed) throws IOException, InterruptedException;

        /** While on, every proposal is rejected before it is proposed. */
        void hold(boolean on);

        /** Turns {@link #hold} on for the move to the preferred leader, so that clients hear why. */
        default void holdForPreferred() {
            hold(true);
        }

        /** Whether no proposal is in flight and the log is committed, within {@code limit}. */
        boolean awaitQuiet(Duration limit) throws IOException, InterruptedException;

        boolean transfer(String voter, Duration timeout) throws IOException, InterruptedException;
    }

    private static final System.Logger LOG = System.getLogger(LeaderHandover.class.getName());

    private final Node node;
    private final long afterNanos;
    private final long markBytes;
    private final long syncLimitNanos;
    private final LongSupplier nanoTime;
    private final String self;
    private final int voters;
    private final Thread thread;
    private volatile boolean closed;
    private volatile Consumer<Step> onStep = step -> {};
    private volatile long handovers;
    private volatile Outcome lastAttempt;
    /** Held while proposals wait for a move, so that no move lets the proposals of another one go on. */
    private final java.util.concurrent.locks.ReentrantLock moves = new java.util.concurrent.locks.ReentrantLock();
    /** When a move was last asked for, or null. Guarded by {@link #moves}. */
    private Long askedAt;
    /** When {@link #whileQuiet} last let the proposals go on, or null. Guarded by {@link #moves}. */
    private Long quietAt;
    private boolean attempted;
    private boolean lookedForReadable;
    private long lookedForReadableAt;
    /** The wait before the next look because of the image. It grows while a voter was chosen and did not take over. */
    private long lookNanos = UNREADABLE_LOOK.toNanos();
    /** Since when a voter with such an image does not lead, or null. */
    private Long unreadableAwaySince;
    /** How often a voter was chosen on request and did not take over, for which the leader held its proposals. */
    private volatile int notTakenOver;
    private long attemptedAt;
    /** Null when this voter is the preferred leader itself, or without a map. */
    private final Preference preference;
    private volatile long returns;
    /** Whether this voter led at the last look, and since when. The rest is about the preferred leader too. */
    private boolean led;
    private long ledSince;
    private boolean looked;
    private long lookedAt;
    private boolean returned;
    private long returnedAt;
    private long returnWaitNanos;
    /** The last term in which the handover to the preferred leader was possible. */
    private long possibleIn = -1;
    /** When it was for the first time in that term. Scans that began later do not count. */
    private long scansUntil;
    /** The wait for scans in that term is over. */
    private boolean waited;
    /**
     * When the handover was possible for the first time in this leadership, or null. No wait for scans goes on for
     * longer than {@link Preference#scans} after it. An election that this voter wins again does not start a new
     * leadership, or elections and scans together could put the return off for ever.
     */
    private Long possibleAt;
    /** Since when this voter does not lead, or null. */
    private Long awaySince;

    /**
     * @param voters how many voters the group has, this one included
     * @param after how long the hold lasts before the first attempt, and the least time between attempts
     * @param markBytes a voter qualifies below this debt
     * @param syncLimit the longest election timeout: a vote that takes longer to be durable never counts
     */
    LeaderHandover(String self, int voters, Node node, Duration after, long markBytes, Duration syncLimit,
            LongSupplier nanoTime) {
        this(self, voters, node, after, markBytes, syncLimit, nanoTime, null);
    }

    LeaderHandover(String self, int voters, Node node, Duration after, long markBytes, Duration syncLimit,
            LongSupplier nanoTime, Preference preference) {
        this.preference = preference == null || preference.voter().equals(self) ? null : preference;
        this.self = self;
        this.voters = voters;
        this.node = node;
        this.afterNanos = after.toNanos();
        this.markBytes = markBytes;
        this.syncLimitNanos = syncLimit.toNanos();
        this.nanoTime = nanoTime;
        this.thread = Thread.ofPlatform().daemon().name("hisardb-leader-handover").unstarted(this::run);
    }

    void start() {
        thread.start();
    }

    Thread thread() {
        return thread;
    }

    /** How often this voter handed its leadership over since it started. */
    long handovers() {
        return handovers;
    }

    /** How often the preferred leader took over from this voter since it started. Exported as a metric. */
    long returns() {
        return returns;
    }

    /** What the last attempt ended with, or null before the first one. */
    Outcome lastAttempt() {
        return lastAttempt;
    }

    /** Test seam: runs at each step on the handover's thread. */
    void onStep(Consumer<Step> hook) {
        this.onStep = hook;
    }

    /** Ends an attempt under way and waits for the thread, for a bounded time. */
    void close() {
        closed = true;
        thread.interrupt();
        try {
            if (thread.isAlive() && Thread.currentThread() != thread && !thread.join(Duration.ofSeconds(10))) {
                LOG.log(System.Logger.Level.WARNING, "The leader handover thread still runs after the close");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        long shortest = preference == null ? afterNanos : Math.min(afterNanos, preference.after().toNanos());
        long pause = Math.clamp(shortest / 4, TimeUnit.MILLISECONDS.toNanos(10), TimeUnit.SECONDS.toNanos(1));
        while (!closed) {
            try {
                TimeUnit.NANOSECONDS.sleep(pause);
                step();
            } catch (InterruptedException interrupted) {
                // Only close() interrupts this thread.
                return;
            } catch (IOException | RuntimeException | Error failure) {
                // An Error too, such as no memory for a thread: this thread must go on to try again.
                if (!closed) {
                    LOG.log(System.Logger.Level.WARNING, self + ": the leader handover failed and is tried again later",
                            failure);
                }
            }
        }
    }

    /** One look at the image, the hold and then the preference, and one attempt if it is due. */
    Outcome step() throws IOException, InterruptedException {
        if (stepOnImage()) {
            return lastAttempt = Outcome.HANDED_OVER;
        }
        var outcome = stepOnHold();
        return outcome == Outcome.NOT_DUE && preference != null ? stepOnPreference() : outcome;
    }

    private boolean stepOnImage() throws IOException, InterruptedException {
        if (!node.imageUnreadable()) {
            // The next error begins with the short wait.
            lookedForReadable = false;
            lookNanos = UNREADABLE_LOOK.toNanos();
            unreadableAwaySince = null;
            return false;
        }
        long now = nanoTime.getAsLong();
        if (!leads()) {
            if (unreadableAwaySince == null) {
                unreadableAwaySince = now;
            }
            return false;
        }
        if (unreadableAwaySince != null && now - unreadableAwaySince >= lookNanos) {
            // Another voter led meanwhile. A shorter time may only be the election after a transfer that failed.
            lookedForReadable = false;
            lookNanos = UNREADABLE_LOOK.toNanos();
        }
        unreadableAwaySince = null;
        if (lookedForReadable && now - lookedForReadableAt < lookNanos) {
            return false;
        }
        boolean first = !lookedForReadable;
        lookedForReadable = true;
        lookedForReadableAt = now;
        int before = notTakenOver;
        var stays = handTo(null);
        if (stays != null) {
            if (notTakenOver != before) {
                lookNanos = Math.min(2 * lookNanos, MAX_UNREADABLE_LOOK.toNanos());
            }
            LOG.log(first ? System.Logger.Level.WARNING : System.Logger.Level.DEBUG, self
                    + ": its image met an I/O error, and it still leads: " + stays.why());
            return false;
        }
        lookNanos = UNREADABLE_LOOK.toNanos();
        handovers++;
        LOG.log(System.Logger.Level.WARNING, self + ": its image met an I/O error, so another voter leads now");
        return true;
    }

    private Outcome stepOnPreference() throws IOException, InterruptedException {
        long now = nanoTime.getAsLong();
        long after = preference.after().toNanos();
        if (!leads()) {
            led = false;
            if (awaySince == null) {
                awaySince = now;
            }
            return Outcome.NOT_DUE;
        }
        // Before the hold, which is no time away.
        if (awaySince != null && now - awaySince >= after) {
            // Another voter led meanwhile.
            possibleAt = null;
            possibleIn = -1;
        }
        awaySince = null;
        if (!leadsUnheld()) {
            led = false;
            return Outcome.NOT_DUE;
        }
        long term = node.term();
        boolean wasPossible = possibleIn == term;
        if (wasPossible && !waited) {
            if (now - possibleAt < preference.scans().toNanos() && node.scansFrom(scansUntil)) {
                return Outcome.WAITS_FOR_SCANS;
            }
            waited = true;
            // At once, or the time between two looks would come on top of the longest wait.
            looked = false;
        }
        if (!led) {
            led = true;
            ledSince = now;
        }
        // A hold at the debt bound starts the first time again, but not after the handover was possible in this term.
        if (!wasPossible && now - ledSince < after || looked && now - lookedAt < after
                || returned && now - returnedAt < returnWaitNanos) {
            return Outcome.NOT_DUE;
        }
        looked = true;
        lookedAt = now;
        // Asked without the turn: a node that hangs would otherwise hold up the other groups that prefer it.
        var target = askPreferred();
        if (target.isEmpty()) {
            return lastAttempt = Outcome.NO_VOTER;
        }
        long asked = nanoTime.getAsLong();
        if (!wasPossible) {
            long first = possibleAt == null ? asked : possibleAt;
            boolean waits = asked - first < preference.scans().toNanos() && node.scansFrom(asked);
            possibleIn = term;
            possibleAt = first;
            scansUntil = asked;
            waited = !waits;
            if (!waited) {
                LOG.log(System.Logger.Level.INFO, self + ": the preferred leader " + preference.voter()
                        + " can take over. It waits for the scans that run now, at most "
                        + preference.scans().minusNanos(asked - first));
                return lastAttempt = Outcome.WAITS_FOR_SCANS;
            }
        }
        try (var turn = preference.turns().take(() -> closed || !leadsUnheld())) {
            if (turn == null) {
                return Outcome.NOT_DUE;
            }
            if (nanoTime.getAsLong() - asked > ANSWER_AGE.toNanos()) {
                target = askPreferred();
                if (target.isEmpty()) {
                    return lastAttempt = Outcome.NO_VOTER;
                }
            }
            if (!leadsUnheld()) {
                return Outcome.NOT_DUE;
            }
            return lastAttempt = movePreferred(now, target.get());
        }
    }

    /** Whether this voter leads and is not held at its debt bound. Such a leader looks for any voter instead. */
    private boolean leadsUnheld() {
        try {
            return node.leads() && node.heldNanos() < 0;
        } catch (IOException | RuntimeException unavailable) {
            return false;
        }
    }

    private boolean leads() {
        try {
            return node.leads();
        } catch (IOException | RuntimeException unavailable) {
            return false;
        }
    }

    /** The preferred leader if it can take over now. */
    private Optional<Voter> askPreferred() throws IOException, InterruptedException {
        // Its own sync first: the answers must not grow old meanwhile.
        long ownSync = node.syncNanos();
        long committed = node.committed();
        var others = node.ask(committed);
        var target = preferred(others, ownSync, committed);
        if (target.isEmpty()) {
            LOG.log(System.Logger.Level.DEBUG, self + ": the preferred leader " + preference.voter()
                    + " cannot take over now, answers " + others);
        }
        return target;
    }

    private Outcome movePreferred(long now, Voter target) throws IOException, InterruptedException {
        boolean moved = false;
        if (!moves.tryLock()) {
            // After a wait the answers would be old.
            return Outcome.NOT_DUE;
        }
        try {
            node.holdForPreferred();
            if (!node.awaitQuiet(QUIET_LIMIT)) {
                return Outcome.NOT_QUIET;
            }
            onStep.accept(Step.HELD);
            if (!node.leads()) {
                return Outcome.LOST;
            }
            moved = node.transfer(preference.voter(), TRANSFER_TIMEOUT);
            onStep.accept(Step.TRANSFERRED);
        } finally {
            node.hold(false);
            moves.unlock();
            // Whatever came of it: the group refused every request for a moment.
            long max = PREFERRED_MAX.toNanos();
            boolean fresh = !returned || now - returnedAt > 2 * max;
            returnWaitNanos = Math.min(max, 2 * (fresh ? preference.after().toNanos() : returnWaitNanos));
            returned = true;
            returnedAt = now;
        }
        if (moved) {
            returns++;
            possibleAt = null;
            LOG.log(System.Logger.Level.INFO, self + ": handed the leadership to " + target
                    + ", which the keyspace map prefers");
            return Outcome.PREFERRED;
        }
        return node.leads() ? Outcome.STILL_LEADS : Outcome.LOST;
    }

    /**
     * The preferred leader if it qualifies as any other voter does and its disk is no slower than this leader's. This
     * leader is healthy and nothing presses, so the target's image must not have met an I/O error, and the votes must also fit into the shortest election timeout. Between the
     * two timeouts the target may need several rounds, and the group would have no leader meanwhile.
     */
    Optional<Voter> preferred(List<Voter> others, long ownSync, long committed) {
        long slowest = Math.max(PREFERRED_SYNC.toNanos(), ownSync > syncLimitNanos ? 0 : 2 * ownSync);
        return qualified(others, ownSync, committed, preference.syncLimit().toNanos()).filter(voter -> voter.id().equals(preference.voter())
                && voter.imageReadable() && voter.syncNanos() <= slowest).findFirst();
    }

    /** One look at the hold, and one attempt if it is due. */
    private Outcome stepOnHold() throws IOException, InterruptedException {
        long now = nanoTime.getAsLong();
        if (attempted && now - attemptedAt < afterNanos) {
            return Outcome.NOT_DUE;
        }
        try {
            if (!due()) {
                return Outcome.NOT_DUE;
            }
        } catch (IOException | RuntimeException unavailable) {
            // The division is starting or closing, so this voter leads nothing. Looked at again soon.
            return Outcome.NOT_DUE;
        }
        // Before the attempt, so that one that throws is spaced as well.
        attempted = true;
        attemptedAt = now;
        var outcome = attempt();
        lastAttempt = outcome;
        return outcome;
    }

    private boolean due() throws IOException {
        return node.leads() && node.heldNanos() >= afterNanos;
    }

    private Outcome attempt() throws IOException, InterruptedException {
        long committed = node.committed();
        var others = node.ask(committed);
        long ownSync = node.syncNanos();
        var target = choose(others, ownSync, committed);
        if (target.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, self + ": proposals are held at the replay debt bound and no checkpoint"
                    + " publishes, but no other voter can take over; asking again in "
                    + TimeUnit.NANOSECONDS.toSeconds(afterNanos) + " s. Own sync "
                    + (ownSync == SyncProbe.TOO_SLOW ? "not measured in time" : millis(ownSync) + " ms")
                    + ", committed " + committed + ", answers " + others);
            return Outcome.NO_VOTER;
        }
        String voter = target.get().id();
        boolean moved;
        moves.lockInterruptibly();
        try {
            node.hold(true);
            if (!node.awaitQuiet(QUIET_LIMIT)) {
                LOG.log(System.Logger.Level.WARNING, self + ": the log did not come to rest within "
                        + QUIET_LIMIT.toSeconds() + " s; the leadership stays");
                return Outcome.NOT_QUIET;
            }
            onStep.accept(Step.HELD);
            if (!due()) {
                // A checkpoint published, or the leadership moved, while the voters were asked.
                return Outcome.NOT_DUE;
            }
            LOG.log(System.Logger.Level.WARNING, self + ": proposals are held at the replay debt bound and no checkpoint"
                    + " publishes; handing the leadership to " + target.get() + ". This voter keeps its log until its"
                    + " checkpoints publish again: find out why they do not");
            moved = node.transfer(voter, TRANSFER_TIMEOUT);
            onStep.accept(Step.TRANSFERRED);
        } finally {
            node.hold(false);
            moves.unlock();
        }
        if (moved) {
            handovers++;
            LOG.log(System.Logger.Level.WARNING, self + ": handed the leadership to " + voter + "; handovers since the"
                    + " start: " + handovers);
            return Outcome.HANDED_OVER;
        }
        var failed = node.leads() ? Outcome.STILL_LEADS : Outcome.LOST;
        LOG.log(System.Logger.Level.WARNING, self + ": the leadership did not go to " + voter + " in time: " + failed);
        return failed;
    }

    /** The least time between two moves that are asked for: the group refuses every request for some seconds. */
    static final Duration ASKED_SPACING = Duration.ofSeconds(10);

    /** Why this voter still leads. {@code passing}: another try soon may succeed. Otherwise no voter qualifies. */
    record Stays(String why, boolean passing) {}

    /**
     * Hands the leadership over because this voter has to restart or may stop: to the voter {@code first}, or if that one
     * does not qualify or is null, to another one. It must have no I/O error in its image. Returns null if another voter
     * leads now, and otherwise why not.
     */
    Stays handTo(String first) throws IOException, InterruptedException {
        return hand(ASKED_SPACING, (others, ownSync, committed) -> qualified(others, ownSync, committed, syncLimitNanos)
                .filter(Voter::imageReadable)
                .min(Comparator.comparing((Voter voter) -> !voter.id().equals(first)).thenComparingLong(Voter::debt)
                        .thenComparing(Voter::id)));
    }

    /** The least time between two moves while the process is about to stop. The next try may find a voter that is ready. */
    static final Duration LEAVING_SPACING = Duration.ofSeconds(1);

    /** Hands the leadership to the voter that suits best, because this process is about to stop. As {@link #handTo}. */
    Stays handAway() throws IOException, InterruptedException {
        return hand(LEAVING_SPACING, this::choose);
    }

    private interface Choice {
        Optional<Voter> of(List<Voter> others, long ownSync, long committed);
    }

    private Stays hand(Duration spacing, Choice choice) throws IOException, InterruptedException {
        if (!moves.tryLock()) {
            return new Stays("another handover is under way", true);
        }
        try {
            long now = nanoTime.getAsLong();
            if (askedAt != null && now - askedAt < spacing.toNanos()) {
                return new Stays("the last try was a moment ago", true);
            }
            long committed = node.committed();
            var others = node.ask(committed);
            var target = choice.of(others, node.syncNanos(), committed);
            if (target.isEmpty()) {
                return new Stays("no other one can take over now: " + others, false);
            }
            askedAt = now;
            node.hold(true);
            try {
                if (!node.awaitQuiet(QUIET_LIMIT)) {
                    notTakenOver++;
                    return new Stays("the log did not come to rest", true);
                }
                if (!node.transfer(target.get().id(), TRANSFER_TIMEOUT)) {
                    notTakenOver++;
                    return new Stays("the voter on " + target.get().id() + " did not take over in time", true);
                }
                return null;
            } finally {
                node.hold(false);
            }
        } finally {
            moves.unlock();
        }
    }

    @FunctionalInterface
    interface Work<T> {
        T run() throws IOException, InterruptedException;
    }

    /**
     * Runs {@code work} while the leader holds its proposals and all of its log is committed, so that what it knows to be
     * committed does not change meanwhile. The work must be short. Returns null without running it if a move is under way or
     * was asked for a moment ago, if the last such work was a moment ago, or if the log does not come to rest. It does not
     * put off a move that is asked for next: that one may be needed for the same repair.
     */
    <T> T whileQuiet(Work<T> work) throws IOException, InterruptedException {
        if (!moves.tryLock()) {
            return null;
        }
        try {
            long now = nanoTime.getAsLong();
            if (askedAt != null && now - askedAt < ASKED_SPACING.toNanos()
                    || quietAt != null && now - quietAt < ASKED_SPACING.toNanos()) {
                return null;
            }
            node.hold(true);
            try {
                return node.awaitQuiet(QUIET_LIMIT) ? work.run() : null;
            } finally {
                node.hold(false);
                quietAt = nanoTime.getAsLong();
            }
        } finally {
            moves.unlock();
        }
    }

    /**
     * The voter to hand over to: serving, with a debt below the mark, enough space, everything the leader had committed
     * applied, and a fast sync. Enough voters must sync fast to elect it, this leader included. One whose image met an I/O
     * error comes last: it stops at the next one, but this leader cannot work at all.
     */
    Optional<Voter> choose(List<Voter> others, long ownSync, long committed) {
        return qualified(others, ownSync, committed, syncLimitNanos).min(Comparator.comparing((Voter voter) -> !voter.imageReadable())
                .thenComparingLong(Voter::debt).thenComparing(Voter::id));
    }

    private Stream<Voter> qualified(List<Voter> others, long ownSync, long committed, long limit) {
        var syncs = new ArrayList<Long>();
        syncs.add(ownSync);
        others.forEach(voter -> syncs.add(voter.syncNanos()));
        // Of the whole group: a voter that did not answer cannot be counted on for a vote.
        int majority = voters / 2 + 1;
        long fast = syncs.stream().filter(sync -> sync < limit).count();
        if (fast < majority) {
            return Stream.empty();
        }
        return others.stream()
                .filter(voter -> voter.serving() && voter.debt() >= 0 && voter.debt() < markBytes && voter.spaceNormal()
                        && voter.applied() >= committed && voter.syncNanos() < limit);
    }

    private static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }
}
