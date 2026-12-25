package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The rules of a hold in one group (ADR 0013 decisions 2, 4 and 5), with a controlled clock. */
@Timeout(30)
class AnswerHoldTest {
    private static final Runnable NOT_HELD = () -> {};
    private static final long MILLI = 1_000_000;

    private final AtomicLong now = new AtomicLong(Long.MAX_VALUE - 5 * MILLI); // System.nanoTime may overflow
    private final List<AnswerHold.Hold> holds = new ArrayList<>();
    private final List<String> left = new ArrayList<>();
    private final HeldBytes bytes = new HeldBytes(10_000);
    private final AnswerHold hold = new AnswerHold(now::get, bytes, holds::add);

    @Test
    void onlyAnswersToEntriesAfterTheMarkerWaitForTheRelease() {
        assertTrue(begin("a", 1, 10));
        answer(9);
        answer(10);
        assertEquals(List.of("9", "10"), left, "what was applied before the pin leaves at once");
        answer(11);
        answer(12);
        assertEquals(List.of("9", "10"), left);
        assertEquals(200, bytes.used());

        assertTrue(hold.release(id("a"), true));
        assertFalse(hold.holds());
        answer(13);
        assertEquals(List.of("9", "10", "13"), left, "held answers leave on a thread of their own, not on this one");
        holds.getFirst().deliver();
        assertEquals(List.of("9", "10", "13", "11", "12"), left);
        assertEquals(0, bytes.used());
        assertEquals(new AnswerHold.Counters(1, 0, 2, 0), hold.counters());
        assertEquals(2, hold.waits()[0]);
    }

    @Test
    void countsHowLongEachAnswerWaited() {
        assertTrue(begin("a", 1, 10));
        answer(11);
        now.addAndGet(25 * MILLI);
        answer(12);
        now.addAndGet(14 * MILLI);
        assertTrue(hold.release(id("a"), true));
        now.addAndGet(MILLI);
        holds.getFirst().deliver();
        var waits = hold.waits();
        assertEquals(1, waits[4], "40 ms until it left");
        assertEquals(1, waits[1], "15 ms");
        assertEquals(2, java.util.Arrays.stream(waits).sum());
    }

    @Test
    void noRoundBeginsOrEndsDuringTheHoldOfAnother() {
        assertTrue(begin("a", 2, 10));
        assertFalse(begin("b", 1, 11), "a lower round does not end a running hold");
        assertFalse(hold.release(id("b"), true));
        assertTrue(hold.holds());
        assertTrue(hold.release(id("a"), true));
        assertFalse(hold.release(id("a"), true), "a release counts once");
        assertTrue(begin("b", 1, 12), "a hold without length has no pause");
    }

    @Test
    void theLimitOrTheReleaseComesFirstButNeverBoth() {
        assertTrue(begin("a", 1, 10));
        answer(11);
        advance(AnswerHold.LIMIT.toMillis() - 1);
        assertFalse(holds.getFirst().expire());
        assertTrue(hold.release(id("a"), true), "in time by a millisecond");

        advance(3 * AnswerHold.LIMIT.toMillis());
        assertTrue(begin("b", 2, 12));
        advance(AnswerHold.LIMIT.toMillis());
        // The thread that ends the hold has not run yet: the release still comes too late.
        assertFalse(hold.release(id("b"), true));
        assertFalse(hold.holds());
        assertTrue(holds.getLast().expire());
        assertEquals(1, hold.counters().ranOut());
    }

    @Test
    void anAnswerAfterTheLimitDoesNotWaitForTheThreadThatEndsTheHold() {
        assertTrue(begin("a", 1, 10));
        answer(11);
        advance(AnswerHold.LIMIT.toMillis());
        answer(12);
        assertEquals(List.of("12"), left);
        assertFalse(hold.release(id("a"), true));
    }

    @Test
    void aGroupHoldsAtMostAQuarterOfTheTime() {
        assertTrue(begin("a", 1, 10));
        advance(20);
        assertTrue(hold.release(id("a"), true));
        assertEquals(60 * MILLI, hold.standing(order(2)).waitNanos());
        advance(59);
        assertFalse(begin("b", 2, 11), "also the lowest round waits for the pause");
        advance(1);
        assertTrue(hold.standing(order(2)).free());
        assertTrue(begin("b", 2, 12));

        // Rounds without a break, for longer than ten seconds.
        long began = now.get();
        long held = hold.counters().heldNanos();
        hold.release(id("b"), true);
        for (int round = 3; now.get() - began < 12_000 * MILLI; ) {
            if (begin("r" + round, round, 10 + round)) {
                advance(7);
                assertTrue(hold.release(id("r" + round), true));
                round++;
            }
            advance(1);
        }
        assertTrue(hold.counters().heldNanos() - held <= 12_000 * MILLI / 4 + 7 * MILLI, hold.counters().toString());
    }

    @Test
    void aProcessThatStoodStillDoesNotPauseForAsLong() {
        assertTrue(begin("a", 1, 10));
        advance(3_000);
        assertFalse(hold.release(id("a"), true));
        assertEquals(3 * AnswerHold.LIMIT.toNanos(), hold.pauseNanos());
        advance(3 * AnswerHold.LIMIT.toMillis());
        assertEquals(0, hold.pauseNanos());
        assertTrue(begin("b", 2, 20));
        assertEquals(AnswerHold.ASK_AGAIN.toNanos(), hold.pauseNanos(), "another round holds by now");
    }

    @Test
    void aLateRequestDoesNotBeginAHold() {
        long received = now.get();
        advance(AnswerHold.PIN_WAIT.toMillis());
        assertTrue(hold.begin(id("a"), order(1), received, 10));
        hold.release(id("a"), false);
        advance(1);
        assertFalse(hold.begin(id("b"), order(1), received, 11));
        assertFalse(hold.holds());
    }

    @Test
    void theGroupKeepsItsPlaceForTheLowestRoundThatAsked() {
        assertTrue(hold.ask(order(5)).free());
        var refused = hold.ask(order(7));
        assertEquals(AnswerHold.ASK_AGAIN.toNanos(), refused.waitNanos());
        assertEquals(order(5), refused.keptFor());
        assertEquals(7, refused.highestNumber());
        assertFalse(begin("late", 7, 10));
        assertTrue(hold.ask(order(3)).free(), "a lower round takes the place");
        assertEquals(order(3), hold.ask(order(5)).keptFor());

        hold.giveBack(order(5));
        assertEquals(order(3), hold.standing(order(5)).keptFor(), "only the round itself gives its place back");
        hold.giveBack(order(3));
        assertTrue(hold.ask(order(5)).free());

        // Not served: the place stays for the next attempt. Served: it is free.
        assertTrue(begin("first", 5, 11));
        assertTrue(hold.release(id("first"), false));
        assertFalse(begin("other", 7, 12));
        assertTrue(begin("second", 5, 13));
        assertTrue(hold.release(id("second"), true));
        assertTrue(begin("other", 7, 14));
    }

    @Test
    void aPlaceEndsASecondAfterTheLastRequest() {
        hold.ask(order(1));
        advance(900);
        hold.ask(order(1));
        advance(AnswerHold.PLACE.toMillis());
        assertFalse(hold.standing(order(2)).free());
        advance(1);
        assertTrue(hold.standing(order(2)).free());
        assertNull(hold.standing(order(2)).keptFor());
    }

    @Test
    void aStandingNamesTheRoundThatHolds() {
        assertTrue(begin("a", 4, 10));
        var standing = hold.ask(order(2));
        assertEquals(order(4), standing.keptFor());
        assertEquals(AnswerHold.ASK_AGAIN.toNanos(), standing.waitNanos());
    }

    @Test
    void roundsHaveOneOrder() {
        var first = new RoundOrder(1, "n2", "n3", 9);
        assertTrue(first.compareTo(new RoundOrder(2, "n1", "n1", 1)) < 0);
        assertTrue(first.compareTo(new RoundOrder(1, "n3", "n1", 1)) < 0);
        assertTrue(first.compareTo(new RoundOrder(1, "n2", "n4", 1)) < 0);
        assertTrue(first.compareTo(new RoundOrder(1, "n2", "n3", 10)) < 0);
        assertEquals(0, first.compareTo(new RoundOrder(1, "n2", "n3", 9)));
    }

    @Test
    void tooManyBytesEndTheHoldAndLeaveNoAnswerBehind() {
        var other = new AnswerHold(now::get, bytes, holds::add);
        assertTrue(other.begin(id("x"), order(1), now.get(), 1));
        other.answer(2, 9_950, NOT_HELD, () -> left.add("other"));
        assertTrue(begin("a", 1, 10));
        answer(11);
        assertFalse(hold.holds(), "the groups of a process share the limit");
        assertTrue(other.holds());
        assertFalse(hold.release(id("a"), true), "the round lost this group");
        holds.getLast().deliver();
        assertEquals(List.of("11"), left);
        assertEquals(9_950, bytes.used());
        other.release(id("x"), true);
        holds.getFirst().deliver();
        assertEquals(0, bytes.used());
    }

    @Test
    void aHoldThatCannotGetItsThreadNeverBegins() {
        var failing = new AnswerHold(now::get, bytes, ignored -> {
            throw new IllegalStateException("no thread");
        });
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> failing.begin(id("a"), order(1), now.get(), 1));
        assertFalse(failing.holds());
    }

    @Test
    void theThreadOfAHoldEndsItAtTheLimitAndDeliversOffTheCaller() throws Exception {
        var real = new AnswerHold(new HeldBytes(1_000));
        var arrived = new CountDownLatch(2);
        var threads = java.util.concurrent.ConcurrentHashMap.<Thread>newKeySet();
        Runnable leave = () -> {
            threads.add(Thread.currentThread());
            arrived.countDown();
        };
        long began = System.nanoTime();
        assertTrue(real.begin(id("a"), order(1), System.nanoTime(), 1));
        real.answer(2, 1, NOT_HELD, leave);
        real.answer(3, 1, NOT_HELD, leave);
        assertTrue(arrived.await(20, TimeUnit.SECONDS));
        assertTrue(System.nanoTime() - began >= AnswerHold.LIMIT.toNanos());
        assertFalse(threads.contains(Thread.currentThread()));
        assertFalse(real.release(id("a"), true));

        real.useLimit(Duration.ofSeconds(20));
        var second = new CountDownLatch(1);
        while (!real.standing(order(2)).free()) {
            Thread.sleep(5);
        }
        assertTrue(real.begin(id("b"), order(2), System.nanoTime(), 4));
        real.answer(5, 1, NOT_HELD, second::countDown);
        assertFalse(second.await(50, TimeUnit.MILLISECONDS));
        assertTrue(real.release(id("b"), true));
        assertTrue(second.await(5, TimeUnit.SECONDS), "a release wakes the thread");
    }

    private boolean begin(String attempt, long number, long index) {
        return hold.begin(id(attempt), order(number), now.get(), index);
    }

    private void answer(long index) {
        hold.answer(index, 100, NOT_HELD, () -> left.add(Long.toString(index)));
    }

    private void advance(long millis) {
        now.addAndGet(millis * MILLI);
    }

    private static RoundOrder order(long number) {
        return new RoundOrder(number, "n1", "n1", 1);
    }

    private static ByteString id(String name) {
        return ByteString.copyFromUtf8(name);
    }
}
