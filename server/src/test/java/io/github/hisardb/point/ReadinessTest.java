package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** When a node counts as ready (ADR 0015 decision 8). */
class ReadinessTest {
    private static final UUID RANGE = UUID.randomUUID();
    private static final UUID OTHER = UUID.randomUUID();
    private final Map<UUID, RangePlaces.Place> places = new HashMap<>(Map.of(RANGE, at(1, "a", "b", "c")));

    private static RangePlaces.Place at(long number, String... nodes) {
        return new RangePlaces.Place(number, List.of(nodes), nodes[0]);
    }

    private Readiness readiness(String node) {
        return new Readiness(node, places.keySet(), places::get);
    }

    private static Readiness.Voter voter(UUID range, long group, long applied) {
        return new Readiness.Voter(range, group, true, false, applied, applied, "serves", "");
    }

    private static Readiness.Voter leader(UUID range, long group, long committed) {
        return new Readiness.Voter(range, group, true, true, committed, committed, "serves", "");
    }

    private static Readiness.Voter down(UUID range, long group) {
        return new Readiness.Voter(range, group, false, false, 0, 0, "recovering", "a secret path");
    }

    private static List<Readiness.Own> own(Object instance, Readiness.Voter voter) {
        return List.of(new Readiness.Own(voter, instance));
    }

    @Test
    void aVoterHasToApplyWhatWasCommittedWhenItStarted() {
        var readiness = readiness("a");
        var instance = new Object();
        var behind = own(instance, voter(RANGE, 1, 10));
        assertTrue(readiness.mustAsk(behind));
        assertFalse(readiness.missing(behind).isEmpty(), "nobody was heard");
        readiness.hear(behind, Map.of("b", List.of(leader(RANGE, 1, 100)), "c", List.of(voter(RANGE, 1, 90))));
        assertEquals(List.of("range " + RANGE + ": the voter has applied 10 of 100"), readiness.missing(behind));
        assertFalse(readiness.mustAsk(behind), "the goal stays the same, or a voter under load would never reach it");
        readiness.hear(behind, Map.of("b", List.of(leader(RANGE, 1, 200))));
        assertEquals(List.of(), readiness.missing(own(instance, voter(RANGE, 1, 100))));
    }

    @Test
    void aLeaderThatWasCutOffDoesNotHideWhatAnotherVoterKnows() {
        var readiness = readiness("a");
        var mine = own(new Object(), voter(RANGE, 1, 50));
        readiness.hear(mine, Map.of("b", List.of(leader(RANGE, 1, 50)), "c", List.of(leader(RANGE, 1, 80))));
        assertEquals(List.of("range " + RANGE + ": the voter has applied 50 of 80"), readiness.missing(mine));
    }

    @Test
    void itStaysReadyWithoutTheOthersButNotAfterAnotherStart() {
        var readiness = readiness("a");
        var first = own(new Object(), voter(RANGE, 1, 100));
        readiness.hear(first, Map.of("b", List.of(leader(RANGE, 1, 100))));
        assertEquals(List.of(), readiness.missing(first));
        assertFalse(readiness.mustAsk(first));
        readiness.hear(first, Map.of());
        assertEquals(List.of(), readiness.missing(first), "the others are gone");

        assertEquals(1, readiness.missing(own(new Object(), down(RANGE, 1))).size());
        var again = own(new Object(), voter(RANGE, 1, 100));
        assertEquals(List.of("range " + RANGE + ": no leader has said what is committed"), readiness.missing(again));
        assertTrue(readiness.mustAsk(again));
        readiness.hear(again, Map.of("b", List.of(leader(RANGE, 1, 120))));
        assertFalse(readiness.missing(again).isEmpty());
    }

    @Test
    void aLeaderThatIsReadyNeedsNobodyToTellItWhatIsCommitted() {
        var readiness = readiness("a");
        var leads = own(new Object(), leader(RANGE, 1, 7));
        assertFalse(readiness.missing(leads).isEmpty(), "one voter alone does not know where the range is");
        readiness.hear(leads, Map.of("c", List.of(voter(RANGE, 1, 3))));
        assertEquals(List.of(), readiness.missing(leads));
    }

    @Test
    void aVoterThatDoesNotServeOrIsInAnOlderGroupIsNoWitness() {
        places.put(RANGE, at(2, "a", "b", "d"));
        var readiness = readiness("a");
        var mine = own(new Object(), voter(RANGE, 2, 5));
        readiness.hear(mine, Map.of("b", List.of(down(RANGE, 2)), "d", List.of(leader(RANGE, 1, 5)),
                "c", List.of(leader(RANGE, 2, 5))));
        assertEquals(List.of("range " + RANGE + ": no leader has said what is committed"), readiness.missing(mine),
                "c is not in the group, b does not serve and d speaks of an older group");
        readiness.hear(mine, Map.of("d", List.of(leader(RANGE, 2, 5))));
        assertEquals(List.of(), readiness.missing(mine));
    }

    @Test
    void aVoterThatWasReplacedOrOnlyPreparedDoesNotCount() {
        places.put(RANGE, at(2, "a", "b", "d"));
        var both = Map.of("a", List.of(voter(RANGE, 2, 5)), "b", List.of(leader(RANGE, 2, 5)));
        var replaced = readiness("c");
        var ended = own(new Object(), down(RANGE, 1));
        replaced.hear(ended, both);
        assertEquals(List.of(), replaced.missing(ended));

        var prepared = readiness("e");
        var waits = own(new Object(), down(RANGE, 0));
        assertFalse(prepared.missing(waits).isEmpty(), "it may not know a later group that names it");
        prepared.hear(waits, both);
        assertEquals(List.of(), prepared.missing(waits));
    }

    @Test
    void aNodeThatLostItsDiskIsNotReadyWhileARangeNamesIt() {
        var readiness = readiness("a");
        var others = Map.of("b", List.of(leader(RANGE, 1, 5)), "c", List.of(voter(RANGE, 1, 5)));
        readiness.hear(List.of(), others);
        assertEquals(List.of("range " + RANGE + ": this node has no voter of it"), readiness.missing(List.of()));
        places.put(RANGE, at(2, "b", "c", "d"));
        assertEquals(List.of(), readiness.missing(List.of()), "another node took its place");
    }

    @Test
    void aLaterGroupThatNamesTheNodeMakesItUnreadyUntilItServesThere() {
        places.put(RANGE, at(1, "b", "c", "d"));
        var readiness = readiness("a");
        readiness.hear(List.of(), Map.of("b", List.of(leader(RANGE, 1, 5)), "c", List.of(voter(RANGE, 1, 5))));
        assertEquals(List.of(), readiness.missing(List.of()));
        places.put(RANGE, at(2, "a", "b", "c"));
        assertFalse(readiness.missing(own(new Object(), down(RANGE, 0))).isEmpty());
        var joined = own(new Object(), voter(RANGE, 2, 6));
        assertTrue(readiness.mustAsk(joined));
        readiness.hear(joined, Map.of("b", List.of(leader(RANGE, 2, 6))));
        assertEquals(List.of(), readiness.missing(joined));
    }

    @Test
    void everyRangeCounts() {
        places.put(OTHER, at(1, "b", "c", "d"));
        var readiness = readiness("a");
        var mine = own(new Object(), leader(RANGE, 1, 1));
        readiness.hear(mine, Map.of("b", List.of(voter(RANGE, 1, 1), down(OTHER, 1)), "c", List.of(voter(OTHER, 1, 1))));
        assertEquals(List.of("range " + OTHER + ": fewer than two voters have said where it is now"),
                readiness.missing(mine));
        assertTrue(readiness.mustAsk(mine));
        readiness.hear(mine, Map.of("d", List.of(voter(OTHER, 1, 1)), "c", List.of(voter(OTHER, 1, 1))));
        assertEquals(List.of(), readiness.missing(mine));
    }
}
