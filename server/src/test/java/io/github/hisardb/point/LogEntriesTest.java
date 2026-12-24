package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Random;
import org.junit.jupiter.api.Test;

/** M1-52: which voters of a process take a checkpoint because its logs hold too many entries. */
class LogEntriesTest {
    @Test
    void aBusyVoterUsesWhatIdleOnesLeave() {
        var entries = new LogEntries(1_000);
        assertFalse(entries.hold("busy", 1_000), "the whole limit, while nobody else holds anything");
        assertFalse(entries.hold("small", 99), "above the limit, but the checkpoint of the busy one is enough");
        assertTrue(entries.hold("busy", 1_000));
        assertFalse(entries.hold("busy", 50), "after its checkpoint");
        assertEquals(149, entries.total());
        entries.release("busy");
        entries.release("busy");
        assertEquals(99, entries.total(), "a voter that ended holds nothing");
    }

    /** Twelve groups with the same load: 60 checkpoints would come in bursts of twelve if all were asked together. */
    @Test
    void groupsWithTheSameLoadTakeTurns() {
        var entries = new LogEntries(12_000);
        var held = new long[12];
        var due = new long[12]; // when a running checkpoint ends
        int most = 0;
        long largest = 0;
        for (int second = 1; second < 600; second++) {
            int running = 0;
            for (int voter = 0; voter < 12; voter++) {
                held[voter] += 100;
                if (due[voter] == second) {
                    held[voter] = 300; // written while it ran
                }
                if (entries.hold(voter, held[voter]) && due[voter] <= second) {
                    due[voter] = second + 3;
                }
                running += due[voter] > second ? 1 : 0;
            }
            if (second > 200) { // They start in step and need some rounds to spread.
                most = Math.max(most, running);
                largest = Math.max(largest, entries.total());
            }
        }
        assertTrue(most <= 6, most + " checkpoints at once");
        assertTrue(largest <= 18_000, largest + " entries");
    }

    /** A voter that cannot take a checkpoint does not make the others give up the room that is theirs. */
    @Test
    void aVoterThatKeepsFailingLeavesTheOthersTheLimit() {
        var entries = new LogEntries(1_000);
        assertTrue(entries.hold("failing", 50_000));
        assertFalse(entries.hold("other", 900));
        assertTrue(entries.hold("other", 1_001));
        assertTrue(entries.hold("failing", 50_000));
    }

    /** Above the limit there is always a voter to ask, so the logs cannot stay above it. */
    @Test
    void someVoterIsAskedWheneverTheLimitIsPassed() {
        var random = new Random(52);
        for (int round = 0; round < 20_000; round++) {
            int voters = 1 + random.nextInt(48);
            long limit = 1 + random.nextInt(500);
            var entries = new LogEntries(limit);
            var held = new long[voters];
            for (int voter = 0; voter < voters; voter++) {
                held[voter] = random.nextInt(40);
                entries.hold(voter, held[voter]);
            }
            boolean asked = false;
            for (int voter = 0; voter < voters; voter++) {
                asked |= entries.hold(voter, held[voter]);
            }
            assertEquals(entries.total() > limit, asked, limit + " for " + voters);
        }
    }
}
