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
    private static final long SLOW = TimeUnit.MILLISECONDS.toNanos(150);

    private final Fake node = new Fake();
    private long now;
    private final LeaderHandover handover = new LeaderHandover("a", 3, node, Duration.ofSeconds(60), MARK,
            Duration.ofMillis(150), () -> now);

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
        final List<String> calls = new ArrayList<>();
        long held = seconds(60);
        boolean leads = true;
        boolean leadsAfterTransfer = true;
        boolean quiet = true;
        boolean moves = true;
        boolean holding;
        boolean publishesWhileQuieting;
        IOException failure;
        List<Voter> answers = List.of(voter("b", 500, 100, FAST), voter("c", 400, 100, FAST));

        @Override
        public long heldNanos() {
            return held;
        }

        @Override
        public boolean leads() {
            return leads;
        }

        @Override
        public long committed() {
            return 100;
        }

        @Override
        public long syncNanos() {
            return FAST;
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
