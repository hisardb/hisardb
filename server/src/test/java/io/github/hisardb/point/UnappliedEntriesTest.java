package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class UnappliedEntriesTest {
    @Test
    void allVotersShareTheLimitAndOneThatIsNearlyUpToDateIsNeverRefused() {
        var entries = new UnappliedEntries(1_000_000);
        var behind = new AtomicLong(900_000);
        var healthy = new AtomicLong(100);
        assertTrue(entries.takes("behind", behind::get));
        assertTrue(entries.takes("healthy", healthy::get));
        behind.set(1_000_000);
        assertFalse(entries.takes("behind", behind::get), "both together are over the limit");
        assertTrue(entries.takes("healthy", healthy::get));
        healthy.set(UnappliedEntries.FEW + 1);
        assertFalse(entries.takes("healthy", healthy::get));
        behind.set(10);
        assertTrue(entries.takes("healthy", healthy::get), "the other one has applied");
    }

    @Test
    void aVoterThatHasEndedDoesNotCount() {
        var entries = new UnappliedEntries(1_000_000);
        entries.takes("ended", () -> 2_000_000);
        assertEquals(2_000_000, entries.total());
        entries.release("ended");
        assertEquals(0, entries.total());
        assertTrue(entries.takes("other", () -> 900_000));
    }
}
