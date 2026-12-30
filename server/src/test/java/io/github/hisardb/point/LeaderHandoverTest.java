package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.point.LeaderHandover.Outcome;
import io.github.hisardb.point.LeaderHandover.Voter;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** ADR 0009, the M1-15 amendment: when a leader hands over, to whom, and what it does when that fails. */
class LeaderHandoverTest {
    private static final long MARK = 1_000;
    private static final long FAST = TimeUnit.MILLISECONDS.toNanos(5);
    private static final long SLOW =
            RatisPointNode.ELECTION_TIMEOUT_MAX.toLong(TimeUnit.NANOSECONDS);
    /** Every vote that is faster arrives in time. */
    private static final long SURE = RatisPointNode.ELECTION_TIMEOUT_MIN.toLong(TimeUnit.NANOSECONDS);

    private final Fake node = new Fake();
    private volatile long now;
    private final LeaderHandover handover = new LeaderHandover("a", 3, node, Duration.ofSeconds(60), MARK,
            Duration.ofNanos(SLOW), () -> now);

    @Test
    void handsOverToTheVoterWithTheLowestDebtOnceHeldLongEnough() throws Exception {
        node.held = seconds(60) - 1;
        assertEquals(Outcome.NOT_DUE, handover.step());
        node.held = seconds(60);
        assertEquals(Outcome.HANDED_OVER, handover.step());
        assertEquals(List.of("ask 100", "hold true", "quiet", "transfer c", "hold false"), node.calls);
        assertEquals(1, handover.handovers());
    }

    @Test
    void aFollowerAsksNobody() throws Exception {
        node.leads = false;
        assertEquals(Outcome.NOT_DUE, handover.step());
        assertEquals(List.of(), node.calls);
    }

    @Test
    void asksAgainOnlyAfterTheSameTimeWhenNoVoterQualifies() throws Exception {
        node.answers = List.of(voter("b", MARK, 100, FAST));
        assertEquals(Outcome.NO_VOTER, handover.step());
        now += seconds(60) - 1;
        assertEquals(Outcome.NOT_DUE, handover.step());
        now += 1;
        assertEquals(Outcome.NO_VOTER, handover.step());
        assertEquals(List.of("ask 100", "ask 100"), node.calls, "nothing was held");
    }

    @Test
    void aVoterQualifiesOnlyIfItCanTakeOver() {
        var third = voter("c", MARK, 100, FAST);
        assertEquals(Optional.of("b"), chosen(voter("b", MARK - 1, 100, FAST), third));
        assertEquals(Optional.empty(), chosen(voter("b", MARK, 100, FAST), third), "its debt is at the mark");
        assertEquals(Optional.empty(), chosen(voter("b", -1, 100, FAST), third), "it does not bound its debt");
        assertEquals(Optional.empty(), chosen(voter("b", 0, 99, FAST), third), "it lacks a committed entry");
        assertEquals(Optional.empty(), chosen(voter("b", 0, 100, SLOW), third), "its votes take too long");
        assertEquals(Optional.empty(), chosen(new Voter("b", false, 0, 100, true, FAST), third), "it does not serve");
        assertEquals(Optional.empty(), chosen(new Voter("b", true, 0, 100, false, FAST), third), "it is low on space");
        var unreadable = new Voter("b", true, 0, 100, true, FAST, true, false);
        assertEquals(Optional.of("c"), chosen(unreadable, voter("c", 1, 100, FAST)), "an I/O error in its image: the last one");
        assertEquals(Optional.of("b"), chosen(unreadable, third), "but better than a leader that cannot work");
    }

    /** A leader that nothing holds gives its role up for an I/O error in its image, but not to another one with an error. */
    @Test
    void aLeaderWithAnIoErrorInItsImageHandsOver() throws Exception {
        node.held = -1;
        assertEquals(Outcome.NOT_DUE, handover.step());
        node.unreadable = true;
        node.answers = List.of(new Voter("b", true, 0, 100, true, FAST, true, false), voter("c", 0, 99, FAST));
        assertEquals(Outcome.NOT_DUE, handover.step(), "one has an error too, and one lacks an entry");
        node.answers = List.of(new Voter("b", true, 0, 100, true, FAST, true, false), voter("c", 0, 100, FAST));
        assertEquals(Outcome.NOT_DUE, handover.step(), "it does not ask all the time");
        now += LeaderHandover.UNREADABLE_LOOK.toNanos();
        assertEquals(Outcome.HANDED_OVER, handover.step());
        assertTrue(node.calls.stream().anyMatch(call -> call.contains("transfer c")), node.calls.toString());
        assertEquals(1, handover.handovers());
    }

    /** Each try holds the proposals of a leader that still serves, so it must not go on at the same pace. */
    @Test
    void triesLessOftenWhileNobodyTakesOverForAnIoErrorInTheImage() throws Exception {
        node.held = -1;
        node.unreadable = true;
        node.moves = false;
        node.leadsAfterTransfer = true;
        node.answers = List.of(voter("b", 0, 100, FAST));
        var tries = new java.util.ArrayList<Long>();
        long began = now;
        for (int second = 0; second <= 1_800; second++) {
            int before = node.calls.size();
            handover.step();
            if (node.calls.stream().skip(before).anyMatch(call -> call.contains("transfer"))) {
                tries.add((now - began) / 1_000_000_000);
            }
            now += 1_000_000_000L;
        }
        assertTrue(tries.size() >= 8 && tries.size() <= 12, "tries at " + tries);
        assertTrue(tries.getLast() - tries.get(tries.size() - 2) >= LeaderHandover.MAX_UNREADABLE_LOOK.toSeconds(),
                "tries at " + tries);
    }

    /** After a transfer that failed there is an election, and this voter may win it. */
    @Test
    void onlyALongerTimeWithoutTheRoleMakesTheWaitForAReadableVoterShortAgain() throws Exception {
        node.held = -1;
        node.unreadable = true;
        node.moves = false;
        node.leadsAfterTransfer = true;
        node.answers = List.of(voter("b", 0, 100, FAST));
        for (int second = 0; second < 1_200; second++) {
            handover.step();
            now += 1_000_000_000L;
        }
        node.leads = false;
        handover.step();
        now += 2_000_000_000L;
        node.leads = true;
        assertTrue(transfersWithin(60) <= 1, "the wait stays long");
        node.leads = false;
        handover.step();
        now += LeaderHandover.MAX_UNREADABLE_LOOK.toNanos();
        node.leads = true;
        assertTrue(transfersWithin(60) >= 2, "another leadership begins with the short wait");
    }

    @Test
    void anotherErrorAfterAReadableImageBeginsWithTheShortWait() throws Exception {
        node.held = -1;
        node.unreadable = true;
        node.moves = false;
        node.leadsAfterTransfer = true;
        node.answers = List.of(voter("b", 0, 100, FAST));
        for (int second = 0; second < 1_200; second++) {
            handover.step();
            now += 1_000_000_000L;
        }
        assertTrue(transfersWithin(60) <= 1, "the wait is long");
        node.unreadable = false;
        assertEquals(0, transfersWithin(60));
        node.unreadable = true;
        assertTrue(transfersWithin(60) >= 2, "the error before is over");
    }

    private long transfersWithin(int seconds) throws Exception {
        int before = node.calls.size();
        for (int second = 0; second < seconds; second++) {
            handover.step();
            now += 1_000_000_000L;
        }
        return node.calls.stream().skip(before).filter(call -> call.contains("transfer")).count();
    }

    /** Writes wait meanwhile, so it always lets go again and does not follow itself at once. */
    @Test
    void holdsTheProposalsOnlyDuringTheWorkAndNotAllTheTime() throws Exception {
        assertEquals("done", handover.whileQuiet(() -> {
            assertEquals("hold true", node.calls.stream().filter(call -> call.startsWith("hold")).toList().getLast());
            return "done";
        }));
        assertEquals("hold false", node.calls.getLast());
        int before = node.calls.size();
        org.junit.jupiter.api.Assertions.assertNull(handover.whileQuiet(() -> "too soon"));
        assertEquals(before, node.calls.size(), "nothing was held");
        // A move that is needed does not wait for that.
        node.answers = List.of(voter("b", 0, 100, FAST));
        org.junit.jupiter.api.Assertions.assertNull(handover.handTo(null));
        now += LeaderHandover.ASKED_SPACING.toNanos();
        assertThrows(IOException.class, () -> handover.whileQuiet(() -> {
            throw new IOException("no answer");
        }));
        assertEquals("hold false", node.calls.getLast());
    }

    /** The cause of the handover that timed out: no candidate wins while the votes take longer than an election. */
    @Test
    void staysWhileAMajorityCannotVoteInTime() {
        var target = voter("b", 0, 100, FAST);
        var slow = voter("c", 0, 100, SLOW);
        assertEquals(Optional.of("b"), handover.choose(List.of(target, slow), FAST, 100).map(Voter::id),
                "the leader itself votes in time");
        assertEquals(Optional.empty(), handover.choose(List.of(target, slow), SLOW, 100).map(Voter::id));
        assertEquals(Optional.empty(), handover.choose(List.of(target), SLOW, 100).map(Voter::id),
                "a voter that did not answer is not counted on");
        assertEquals(Optional.of("b"), handover.choose(List.of(target), FAST, 100).map(Voter::id));
    }

    @Test
    void theHoldEndsWhateverHappens() throws Exception {
        node.quiet = false;
        assertEquals(Outcome.NOT_QUIET, handover.step());
        assertFalse(node.holding);
        assertFalse(node.calls.contains("transfer c"));

        now += seconds(60);
        node.quiet = true;
        node.moves = false;
        assertEquals(Outcome.STILL_LEADS, handover.step());
        assertFalse(node.holding);

        now += seconds(60);
        node.leadsAfterTransfer = false;
        assertEquals(Outcome.LOST, handover.step());
        assertFalse(node.holding);

        now += seconds(60);
        node.leads = true;
        node.failure = new IOException("no answer");
        assertThrows(IOException.class, handover::step);
        assertFalse(node.holding);
        assertEquals(Outcome.NOT_DUE, handover.step(), "a failed attempt is spaced as well");
        assertEquals(0, handover.handovers());
    }

    @Test
    void doesNotTransferIfACheckpointPublishedMeanwhile() throws Exception {
        node.publishesWhileQuieting = true;
        assertEquals(Outcome.NOT_DUE, handover.step());
        assertFalse(node.holding);
        assertFalse(node.calls.contains("transfer c"));
    }

    /** The leader's own volume stalls: its vote is not needed when both others are fast. */
    @Test
    void handsOverWithoutItsOwnVoteWhenTheOthersAreFast() throws Exception {
        node.ownSync = SyncProbe.TOO_SLOW;
        assertEquals(Outcome.HANDED_OVER, handover.step());
    }

    @Test
    void anErrorDoesNotEndTheThread() throws Exception {
        node.error = new OutOfMemoryError("no thread");
        var quick = new LeaderHandover("a", 3, node, Duration.ofMillis(20), MARK, Duration.ofNanos(SLOW),
                System::nanoTime);
        quick.start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (node.calls.size() < 2 && System.nanoTime() < until) {
                Thread.sleep(5);
            }
            assertTrue(node.calls.size() >= 2, "it asked again after the error");
        } finally {
            quick.close();
        }
    }

    private LeaderHandover preferring(String voter) {
        return preferring(voter, new Turns(1));
    }

    private LeaderHandover preferring(String voter, Turns turns) {
        node.held = -1;
        return new LeaderHandover("a", 3, node, Duration.ofSeconds(60), MARK, Duration.ofNanos(SLOW), () -> now,
                new LeaderHandover.Preference(voter, Duration.ofSeconds(60),
                        Duration.ofNanos(SURE), turns, Duration.ofMinutes(10)));
    }

    @Test
    void aHealthyLeaderHandsOverToThePreferredOneAfterAWhile() throws Exception {
        var preferring = preferring("b");
        assertEquals(Outcome.NOT_DUE, preferring.step());
        now += seconds(60) - 1;
        assertEquals(Outcome.NOT_DUE, preferring.step());
        now += 1;
        assertEquals(Outcome.PREFERRED, preferring.step());
        assertEquals(List.of("ask 100", "hold true", "quiet", "transfer b", "hold false"), node.calls,
                "to b, although c has a lower debt");
        assertEquals(1, preferring.returns());
        assertEquals(0, preferring.handovers());
    }

    @Test
    void thePreferredLeaderItselfStays() throws Exception {
        var preferring = preferring("a");
        for (int i = 0; i < 100; i++) {
            assertEquals(Outcome.NOT_DUE, preferring.step());
            now += seconds(60);
        }
        assertEquals(List.of(), node.calls);
    }

    /** A leader that is held at its bound takes any voter that can work, and the preferred one gets no precedence. */
    @Test
    void theHoldComesBeforeThePreference() throws Exception {
        var preferring = preferring("b");
        preferring.step();
        now += seconds(60);
        node.held = seconds(1);
        assertEquals(Outcome.NOT_DUE, preferring.step());
        node.held = seconds(60);
        assertEquals(Outcome.HANDED_OVER, preferring.step());
        assertTrue(node.calls.contains("transfer c"));
    }

    /** The first handover after the preferred one was due must not wait for the handovers of other groups. */
    @Test
    void aLeaderThatReachesItsBoundLeavesTheQueue() throws Exception {
        var turns = new Turns(1);
        var preferring = preferring("b", turns);
        preferring.step();
        now += seconds(60);
        try (var other = turns.take(() -> false)) {
            var step = async(preferring);
            while (turns.waiting() < 1) {
                Thread.sleep(1);
            }
            node.held = seconds(60);
            assertEquals(Outcome.NOT_DUE, step.get(10, TimeUnit.SECONDS));
            assertEquals(Outcome.HANDED_OVER, preferring.step());
            assertTrue(node.calls.contains("transfer c"));
        }
    }

    @Test
    void theAnswersAreAskedForAgainAfterALongWaitForTheTurn() throws Exception {
        var turns = new Turns(1);
        var preferring = preferring("b", turns);
        preferring.step();
        now += seconds(60);
        java.util.concurrent.Future<Outcome> step;
        try (var other = turns.take(() -> false)) {
            step = async(preferring);
            while (turns.waiting() < 1) {
                Thread.sleep(1);
            }
            assertEquals(List.of("ask 100"), node.calls, "asked before the turn");
            node.answers = List.of(voter("b", MARK, 100, FAST), voter("c", 0, 100, FAST));
            now += LeaderHandover.ANSWER_AGE.toNanos() + 1;
        }
        assertEquals(Outcome.NO_VOTER, step.get(10, TimeUnit.SECONDS));
        assertEquals(List.of("ask 100", "ask 100"), node.calls, "nothing was held");
        assertTrue(turns.idle());
    }

    /** A hold that ends without a transfer refused requests too, so it is not repeated each time. */
    @Test
    void aGroupThatDoesNotGetQuietIsHeldLessAndLessOften() throws Exception {
        node.quiet = false;
        var preferring = preferring("b");
        var at = new ArrayList<Long>();
        long start = now;
        for (int second = 0; second <= 1_000; second++) {
            node.calls.clear();
            if (preferring.step() == Outcome.NOT_QUIET) {
                at.add(TimeUnit.NANOSECONDS.toSeconds(now - start));
            }
            assertFalse(node.holding);
            now += seconds(1);
        }
        assertEquals(List.of(60L, 180L, 420L, 900L), at);
    }

    private static java.util.concurrent.Future<Outcome> async(LeaderHandover handover) {
        var step = new java.util.concurrent.FutureTask<>(handover::step);
        Thread.ofPlatform().daemon().start(step);
        return step;
    }

    @Test
    void healthComesBeforeThePreference() throws Exception {
        long slow = TimeUnit.MILLISECONDS.toNanos(31);
        var c = voter("c", 0, 100, FAST);
        for (var b : List.of(voter("b", MARK, 100, FAST), voter("b", 0, 99, FAST), voter("b", 0, 100, slow),
                new Voter("b", false, 0, 100, true, FAST), new Voter("b", true, 0, 100, false, FAST))) {
            node.answers = List.of(b, c);
            var preferring = preferring("b");
            preferring.step();
            now += seconds(60);
            assertEquals(Outcome.NO_VOTER, preferring.step(), b.toString());
            now += seconds(60);
            node.answers = List.of(voter("b", 0, 100, FAST), c);
            assertEquals(Outcome.PREFERRED, preferring.step(), "and it takes over once it is healthy");
            node.leads = true;
        }
        node.answers = List.of(voter("b", 0, 100, slow), c);
        node.ownSync = slow;
        var preferring = preferring("b");
        preferring.step();
        now += seconds(60);
        assertEquals(Outcome.PREFERRED, preferring.step(), "it is no slower than this leader");
    }

    /** Between the two election timeouts a vote may come too late, which only a leader at its debt bound risks. */
    @Test
    void thePreferredLeaderNeedsVotesThatSurelyArriveInTime() throws Exception {
        var c = voter("c", 0, 100, SURE);
        node.ownSync = SURE - 1;
        node.answers = List.of(voter("b", 0, 100, SURE), c);
        var preferring = preferring("b");
        preferring.step();
        now += seconds(60);
        assertEquals(Outcome.NO_VOTER, preferring.step(), "no slower than twice this leader, but too slow to be sure");
        node.answers = List.of(voter("b", 0, 100, SURE - 1), c);
        node.ownSync = SURE;
        now += seconds(60);
        assertEquals(Outcome.NO_VOTER, preferring.step(), "one sure vote is no majority");
        node.ownSync = SURE - 1;
        now += seconds(60);
        assertEquals(Outcome.PREFERRED, preferring.step());
        assertEquals(Optional.of("b"), handover.choose(List.of(voter("b", 0, 100, SURE)), SURE, 100).map(Voter::id),
                "at the debt bound it would do");
    }

    /** The leadership comes back at once each time, for a whole day. */
    @Test
    void aLeadershipThatKeepsComingBackMovesLessAndLessOften() throws Exception {
        for (boolean moves : new boolean[] {true, false}) {
            node.moves = moves;
            var preferring = preferring("b");
            var at = new ArrayList<Long>();
            long start = now;
            for (int second = 0; second < 24 * 3_600; second++) {
                node.leads = true;
                node.calls.clear();
                preferring.step();
                if (node.calls.contains("transfer b")) {
                    at.add(TimeUnit.NANOSECONDS.toSeconds(now - start));
                }
                now += seconds(1);
            }
            assertEquals(List.of(60L, 180L, 420L, 900L), at.subList(0, 4), "each wait is twice the one before");
            assertTrue(at.size() <= 30, "at most one an hour in the end: " + at);
            assertEquals(3_600, at.getLast() - at.get(at.size() - 2));
        }
    }

    /**
     * The maintainer's condition for ADR 0013, rule 6: scans follow each other without a gap, and each one lasts as long
     * as it may. The return waits for the first of them and for no other.
     */
    @Test
    void theReturnWaitsForTheScansThatRunAndNotForLaterOnes() throws Exception {
        var preferring = preferring("b");
        preferring.step();
        now += seconds(30);
        long first = now;
        node.views.add(first);
        now += seconds(30);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        for (int second = 1; second < 40; second++) {
            now += seconds(1);
            node.views.add(now);
            assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        }
        assertEquals(List.of("ask 100"), node.calls, "the others are not asked while it waits");
        now += 1;
        node.views.remove(first);
        assertEquals(Outcome.PREFERRED, preferring.step(), "at once, and 39 later scans still run");
    }

    /**
     * Nothing moves the end of the wait: no view that never ends, no preferred voter that does not qualify for a while
     * and no hold at the debt bound.
     */
    @Test
    void theWaitForScansHasAFixedEnd() throws Exception {
        for (var trouble : List.of("none", "not qualified", "held", "held until after the end")) {
            node.leads = true;
            node.term++;
            node.views.clear();
            var preferring = preferring("b");
            preferring.step();
            node.views.add(now);
            now += seconds(60);
            assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step(), trouble);
            var answers = node.answers;
            for (int second = 1; second < 600; second++) {
                now += seconds(1);
                // For longer than a voter needs to be away before its leadership is a new one.
                if (second == 500) {
                    node.answers = trouble.equals("not qualified") ? List.of() : answers;
                    // Too short for a handover to any voter.
                    node.held = trouble.startsWith("held") ? seconds(1) : -1;
                } else if (second == 590) {
                    node.answers = answers;
                    node.held = trouble.endsWith("the end") ? seconds(2) : -1;
                }
                var outcome = preferring.step();
                assertEquals(node.held >= 0 ? Outcome.NOT_DUE : Outcome.WAITS_FOR_SCANS, outcome,
                        trouble + " after " + second + " s");
            }
            now += seconds(1);
            if (trouble.endsWith("the end")) {
                assertEquals(Outcome.NOT_DUE, preferring.step());
                node.held = -1;
                now += 1;
            }
            assertEquals(Outcome.PREFERRED, preferring.step(), trouble);
        }
    }

    /** A return that fails is tried again without another wait. */
    @Test
    void thereIsOneWaitForScansInATerm() throws Exception {
        node.moves = false;
        var preferring = preferring("b");
        preferring.step();
        node.views.add(now);
        now += seconds(60);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        now += seconds(600);
        assertEquals(Outcome.STILL_LEADS, preferring.step());
        now += seconds(120);
        assertEquals(Outcome.STILL_LEADS, preferring.step());
        // The preferred voter cannot take over at the end of a wait, and does later.
        node.term++;
        preferring = preferring("b");
        preferring.step();
        now += seconds(60);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        var answers = node.answers;
        node.answers = List.of();
        now += seconds(600);
        assertEquals(Outcome.NO_VOTER, preferring.step());
        node.answers = answers;
        node.moves = true;
        now += seconds(60) - 1;
        assertEquals(Outcome.NOT_DUE, preferring.step(), "the voters are not asked at each look");
        now += 1;
        assertEquals(Outcome.PREFERRED, preferring.step());
    }

    /**
     * Elections that this voter wins again end all views, and new scans start in the new term. The wait goes on, for
     * them, but its end stays. With an election every nine minutes the return would else never come.
     */
    @Test
    void anElectionThatTheSameVoterWinsDoesNotMoveTheEndOfTheWait() throws Exception {
        var preferring = preferring("b");
        preferring.step();
        now += seconds(60);
        node.views.add(now);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        long possible = now;
        now += seconds(400);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        node.leads = false;
        assertEquals(Outcome.NOT_DUE, preferring.step());
        now += seconds(10);
        node.leads = true;
        node.term += 2;
        node.views.clear();
        // Held at the debt bound at once, for longer than a voter is away before its leadership is a new one.
        node.held = seconds(1);
        assertEquals(Outcome.NOT_DUE, preferring.step());
        now += seconds(61);
        node.held = -1;
        assertEquals(Outcome.NOT_DUE, preferring.step());
        now += seconds(60);
        node.views.add(now);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step(), "the new scans count too");
        now = possible + seconds(600) - 1;
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        now += 1;
        assertEquals(Outcome.PREFERRED, preferring.step());
    }

    /** A transfer can be reported as failed although the target leads. What this voter leads later is something new. */
    @Test
    void aLeadershipAfterThatOfAnotherVoterWaitsForItsOwnScans() throws Exception {
        for (long away : List.of(59L, 60L)) {
            node.leads = true;
            node.term++;
            node.moves = false;
            node.views.clear();
            var preferring = preferring("b");
            preferring.step();
            node.views.add(now);
            now += seconds(60);
            assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
            now += seconds(600);
            assertEquals(Outcome.STILL_LEADS, preferring.step());
            node.leads = false;
            preferring.step();
            now += seconds(away);
            node.leads = true;
            node.term += 2;
            preferring.step();
            now += seconds(240);
            node.views.add(now);
            node.moves = true;
            assertEquals(away < 60 ? Outcome.PREFERRED : Outcome.WAITS_FOR_SCANS, preferring.step(), away + " s away");
        }
    }

    /** A target that asks for votes raises the term, and the old leader can win the next election. */
    @Test
    void aReturnThatFailedAndRaisedTheTermDoesNotWaitAgain() throws Exception {
        node.moves = false;
        var preferring = preferring("b");
        preferring.step();
        node.views.add(now);
        now += seconds(60);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        now += seconds(600);
        assertEquals(Outcome.STILL_LEADS, preferring.step());
        node.term++;
        now += seconds(120);
        assertEquals(Outcome.STILL_LEADS, preferring.step(), "the first scan still runs");
        node.term++;
        node.moves = true;
        now += seconds(240);
        assertEquals(Outcome.PREFERRED, preferring.step());
        // The next time this voter leads, scans count again.
        assertEquals(Outcome.NOT_DUE, preferring.step());
        node.leads = true;
        node.term += 2;
        preferring.step();
        now += seconds(480);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
    }

    /** At the debt bound the group accepts nothing, so no scan keeps its leader. */
    @Test
    void aHandoverAtTheDebtBoundDoesNotWaitForScans() throws Exception {
        var preferring = preferring("b");
        preferring.step();
        node.views.add(now);
        now += seconds(60);
        assertEquals(Outcome.WAITS_FOR_SCANS, preferring.step());
        node.held = seconds(60);
        assertEquals(Outcome.HANDED_OVER, preferring.step());
    }

    @Test
    void closeEndsTheThread() throws Exception {
        handover.start();
        long started = System.nanoTime();
        handover.close();
        assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(5));
    }

    private Optional<String> chosen(Voter... others) {
        return handover.choose(List.of(others), FAST, 100).map(Voter::id);
    }

    private static Voter voter(String id, long debt, long applied, long sync) {
        return new Voter(id, true, debt, applied, true, sync);
    }

    private static long seconds(long seconds) {
        return TimeUnit.SECONDS.toNanos(seconds);
    }

    private static final class Fake implements LeaderHandover.Node {
        final List<String> calls = java.util.Collections.synchronizedList(new ArrayList<>());
        volatile long held = seconds(60);
        boolean leads = true;
        long term = 7;
        /** When each scan view was pinned. */
        final java.util.Set<Long> views = new java.util.HashSet<>();
        boolean leadsAfterTransfer = true;
        boolean quiet = true;
        boolean moves = true;
        boolean holding;
        boolean publishesWhileQuieting;
        IOException failure;
        Error error;
        long ownSync = FAST;
        boolean unreadable;
        List<Voter> answers = List.of(voter("b", 500, 100, FAST), voter("c", 400, 100, FAST));

        @Override
        public long heldNanos() {
            return held;
        }

        @Override
        public boolean imageUnreadable() {
            return unreadable;
        }

        @Override
        public boolean leads() {
            return leads;
        }

        @Override
        public long term() {
            return term;
        }

        @Override
        public boolean scansFrom(long nanoTime) {
            return views.stream().anyMatch(pinned -> pinned - nanoTime <= 0);
        }

        @Override
        public long committed() {
            return 100;
        }

        @Override
        public long syncNanos() {
            if (error != null) {
                throw error;
            }
            return ownSync;
        }

        @Override
        public List<Voter> ask(long committed) {
            calls.add("ask " + committed);
            return answers;
        }

        @Override
        public void hold(boolean on) {
            holding = on;
            calls.add("hold " + on);
        }

        @Override
        public boolean awaitQuiet(Duration limit) {
            calls.add("quiet");
            if (publishesWhileQuieting) {
                held = -1;
            }
            return quiet;
        }

        @Override
        public boolean transfer(String voter, Duration timeout) throws IOException {
            calls.add("transfer " + voter);
            if (failure != null) {
                throw failure;
            }
            leads = moves ? false : leadsAfterTransfer;
            return moves;
        }
    }
}
