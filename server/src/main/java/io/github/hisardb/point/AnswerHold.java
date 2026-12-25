package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;

/**
 * Keeps back the answers of one group while a round takes a snapshot of several groups (ADR 0013 decisions 2, 4, 5).
 *
 * <p>A hold begins in the apply step that pins the snapshot. From then on the answer to every later entry waits, until
 * the round releases the group, loses its pin or reaches the limit. A group holds for one round at a time and no round
 * ends the hold of another one. Whether the limit or the release came first is decided here, in one step.
 *
 * <p>The group also keeps a place for the lowest round that asked for it and was not served, so that two coordinators
 * cannot keep each other from finishing. After a hold it takes no pin for three times as long as the hold lasted.
 *
 * <p>The monitor is a leaf lock. The apply step and Ratis's callbacks take it, so nothing waits or calls another
 * component under it. Held answers leave on a thread of their own, one for each hold.
 */
final class AnswerHold {
    /** The longest hold. */
    static final Duration LIMIT = Duration.ofMillis(250);
    /** How long a coordinator waits for a pin. The leader takes none for a request that is older. */
    static final Duration PIN_WAIT = Duration.ofMillis(150);
    /** How long a place is kept after the last request for it. */
    static final Duration PLACE = Duration.ofSeconds(1);
    /** When to ask again while the group holds or keeps its place for another round. */
    static final Duration ASK_AGAIN = Duration.ofMillis(10);
    /**
     * The pause after a hold, in lengths of that hold: the group holds at most a quarter of the time. A hold that
     * outlasts its limit does so because the whole process stood still, so the pause grows no further then.
     */
    static final int PAUSE = 3;
    /** {@link #waits()} counts in steps of 10 ms. The last step has everything from 400 ms. */
    static final int WAIT_STEPS = 41;
    /** What a held answer uses besides its value, about. */
    static final long ANSWER_BYTES = 512;

    /** What a group says to a round: whether it could pin now, and if not, when to ask again and why. */
    record Standing(long waitNanos, RoundOrder keptFor, long highestNumber) {
        boolean free() {
            return waitNanos == 0;
        }
    }

    /** What happened so far. The nanoseconds count ended holds only. */
    record Counters(long holds, long ranOut, long answers, long heldNanos) {}

    private record Held(Runnable leave, long since) {}

    /** One hold, with the answers that wait for its end. */
    final class Hold {
        private final ByteString attempt;
        private final long index;
        private final long began;
        private final RoundOrder order;
        private final List<Held> answers = new ArrayList<>();
        private long bytes;
        private boolean ended;

        private Hold(ByteString attempt, RoundOrder order, long index, long began) {
            this.attempt = attempt;
            this.order = order;
            this.index = index;
            this.began = began;
        }

        /** Waits until the hold has ended and ends it at the limit. */
        private void awaitEnd() {
            synchronized (AnswerHold.this) {
                while (!ended && !expire()) {
                    long left = limitNanos - (nanos.getAsLong() - began);
                    try {
                        // At least one, because 0 would wait without an end.
                        AnswerHold.this.wait(Math.max(1, left / 1_000_000));
                    } catch (InterruptedException nobodyInterruptsThisThread) {
                        end(true);
                    }
                }
            }
        }

        /** Ends the hold if its time is over. */
        boolean expire() {
            synchronized (AnswerHold.this) {
                if (!ended && nanos.getAsLong() - began >= limitNanos) {
                    end(true);
                }
                return ended;
            }
        }

        /** Lets the answers go. Only after the end, since then nothing is added any more. */
        void deliver() {
            synchronized (AnswerHold.this) {
                if (!ended) {
                    throw new IllegalStateException("The hold has not ended");
                }
            }
            try {
                for (var answer : answers) {
                    long waited = nanos.getAsLong() - answer.since();
                    waits.incrementAndGet((int) Math.clamp(waited / 10_000_000, 0, WAIT_STEPS - 1));
                    answer.leave().run();
                }
            } finally {
                held.giveBack(bytes);
            }
        }

        /** Callers hold the monitor. */
        private void end(boolean ranOut) {
            long now = nanos.getAsLong();
            ended = true;
            running = null;
            freeAt = now + PAUSE * Math.min(now - began, limitNanos);
            paused = true;
            holds++;
            heldNanos += now - began;
            if (ranOut) {
                holdsRanOut++;
            }
            AnswerHold.this.notifyAll();
        }
    }

    private final LongSupplier nanos;
    private final HeldBytes held;
    private final Consumer<Hold> keeper;
    private long limitNanos = LIMIT.toNanos();
    private Hold running;
    private boolean paused;
    private long freeAt;
    private RoundOrder place;
    private long placeUntil;
    private long highestNumber;
    private long holds;
    private long holdsRanOut;
    private long heldAnswers;
    private long heldNanos;
    private final AtomicLongArray waits = new AtomicLongArray(WAIT_STEPS);

    AnswerHold(HeldBytes held) {
        this(System::nanoTime, held, null);
    }

    /** Tests give a clock and, as {@code keeper}, what ends a hold at its limit and delivers its answers. */
    AnswerHold(LongSupplier nanos, HeldBytes held, Consumer<Hold> keeper) {
        this.nanos = Objects.requireNonNull(nanos, "nanos");
        this.held = Objects.requireNonNull(held, "held");
        this.keeper = keeper != null ? keeper : hold -> Thread.ofVirtual().name("point-answer-hold").start(() -> {
            hold.awaitEnd();
            hold.deliver();
        });
    }

    /** Tests choose the longest hold. */
    synchronized void useLimit(Duration limit) {
        limitNanos = limit.toNanos();
    }

    /** A round asks for this group, with a question or with a request for a pin. Keeps its place if none is lower. */
    synchronized Standing ask(RoundOrder order) {
        highestNumber = Math.max(highestNumber, order.number());
        if (!placeIsKept() || order.compareTo(place) <= 0) {
            place = order;
            placeUntil = nanos.getAsLong() + PLACE.toNanos();
        }
        return standing(order);
    }

    /** What the group says to a round now, without keeping a place for it. */
    synchronized Standing standing(RoundOrder order) {
        long wait = pauseLeft();
        boolean kept = placeIsKept() && !place.equals(order);
        if (running != null || kept) {
            wait = Math.max(wait, ASK_AGAIN.toNanos());
        }
        return new Standing(wait, running != null && !running.order.equals(order) ? running.order : kept ? place : null,
                highestNumber);
    }

    /** The round ended or has another order now, so the group need not keep this place any more. */
    synchronized void giveBack(RoundOrder order) {
        if (order.equals(place)) {
            place = null;
        }
    }

    /**
     * Begins a hold in the apply step of the marker at {@code index}, before a later entry can be applied. Refuses if
     * the group holds or pauses, if it keeps its place for a lower round, or if the request came longer ago than its
     * coordinator waits: nobody would end such a hold before the limit.
     */
    synchronized boolean begin(ByteString attempt, RoundOrder order, long received, long index) {
        long now = nanos.getAsLong();
        if (running != null || pauseLeft() > 0 || now - received > PIN_WAIT.toNanos()
                || placeIsKept() && place.compareTo(order) < 0) {
            return false;
        }
        var hold = new Hold(attempt, order, index, now);
        // First, so that a hold never runs without a thread that ends it. The thread waits for this monitor.
        running = hold;
        try {
            keeper.accept(hold);
        } catch (RuntimeException | Error failed) {
            running = null;
            throw failed;
        }
        return true;
    }

    /**
     * Ends the hold of an attempt. Returns false if it does not run any more or never began; then the scans of the
     * round that read this group fail. {@code served} says that a scan of the round has all its pins.
     */
    synchronized boolean release(ByteString attempt, boolean served) {
        var hold = running;
        if (hold == null || !hold.attempt.equals(attempt) || hold.expire()) {
            return false;
        }
        hold.end(false);
        if (served) {
            giveBack(hold.order);
        }
        return true;
    }

    /**
     * Passes the answer to the entry at {@code index}. Without a hold that began before this entry it leaves at once,
     * on this thread. Otherwise it waits, and {@code onHeld} runs. If the process keeps too much back already, the hold
     * ends as at its limit.
     */
    void answer(long index, long bytes, Runnable onHeld, Runnable leave) {
        boolean waits;
        synchronized (this) {
            var hold = running;
            // After the limit the round can no longer succeed, whether or not its thread has noticed.
            waits = hold != null && index > hold.index && !hold.expire();
            if (waits) {
                hold.answers.add(new Held(leave, nanos.getAsLong()));
                heldAnswers++;
                if (held.tryTake(bytes)) {
                    hold.bytes += bytes;
                } else {
                    hold.end(true);
                }
            }
        }
        if (waits) {
            onHeld.run();
        } else {
            leave.run();
        }
    }

    /** How long the group still takes no pin after its last hold, or when to ask again if it holds by now. */
    synchronized long pauseNanos() {
        return Math.max(pauseLeft(), running != null ? ASK_AGAIN.toNanos() : 0);
    }

    synchronized boolean holds() {
        return running != null;
    }

    synchronized Counters counters() {
        return new Counters(holds, holdsRanOut, heldAnswers, heldNanos);
    }

    /** How many answers a hold has kept back for how long, in steps of 10 ms. */
    long[] waits() {
        return IntStream.range(0, WAIT_STEPS).mapToLong(waits::get).toArray();
    }

    private long pauseLeft() {
        long left = paused ? freeAt - nanos.getAsLong() : 0;
        paused = left > 0;
        return Math.max(0, left);
    }

    private boolean placeIsKept() {
        if (place != null && placeUntil - nanos.getAsLong() < 0) {
            place = null;
        }
        return place != null;
    }
}
