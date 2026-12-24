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
        var entries = new LogEntries(1_000, 10);
        assertFalse(entries.hold("busy", 1_000), "the whole limit, while nobody else holds anything");
        assertFalse(entries.hold("small", 99), "above the limit, but the voter holds less than its share");
        assertTrue(entries.hold("busy", 1_000));
        assertFalse(entries.hold("busy", 50), "after its checkpoint");
        assertEquals(149, entries.total());
        entries.release("busy");
        entries.release("busy");
        assertEquals(99, entries.total(), "a voter that ended holds nothing");
    }

    /** Above the limit there is always a voter to ask, so the logs cannot stay above it. */
    @Test
    void someVoterIsAskedWheneverTheLimitIsPassed() {
        var random = new Random(52);
        for (int round = 0; round < 20_000; round++) {
            int voters = 1 + random.nextInt(48);
            long limit = 1 + random.nextInt(500);
            var entries = new LogEntries(limit, voters);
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
