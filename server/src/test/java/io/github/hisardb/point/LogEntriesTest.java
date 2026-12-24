package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** M1-52: which voters of a process take a checkpoint because its logs hold too many entries. */
class LogEntriesTest {
    private long now = 1;

    private LogEntries entries(long limit) {
        return new LogEntries(limit, () -> now);
    }

    @Test
    void aBusyVoterUsesWhatIdleOnesLeave() {
        var entries = entries(1_000);
        assertFalse(entries.hold("busy", 0, 1_000), "the whole limit, while nobody else holds anything");
        assertFalse(entries.hold("small", 0, 99), "above the limit, but the checkpoint of the busy one is enough");
        assertTrue(entries.hold("busy", 0, 1_000));
        assertFalse(entries.hold("busy", 950, 50), "after its checkpoint");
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
            var entries = entries(limit);
            var held = new long[voters];
            for (int voter = 0; voter < voters; voter++) {
                held[voter] = random.nextInt(40);
                entries.hold(voter, 0, held[voter]);
                now += random.nextInt(3) * TimeUnit.SECONDS.toNanos(10);
            }
            boolean asked = false;
            for (int voter = 0; voter < voters; voter++) {
                asked |= entries.hold(voter, 0, held[voter]);
            }
            assertEquals(entries.total() > limit, asked, limit + " for " + voters);
        }
    }

    /** Voters that write at a rate each. Every one looks once a second, and a checkpoint takes some seconds. */
    private final class Process {
        final LogEntries entries;
        final long[] applied;
        final long[] base;
        final long[] due;
        final long[] covers;
        final List<List<Long>> spacings = new ArrayList<>();
        int mostAtOnce;
        long mostEntries;

        Process(long limit, int voters) {
            entries = entries(limit);
            applied = new long[voters];
            base = new long[voters];
            due = new long[voters];
            covers = new long[voters];
            for (int voter = 0; voter < voters; voter++) {
                spacings.add(new ArrayList<>());
            }
        }

        void run(int seconds, int length, long... rates) {
            mostAtOnce = 0;
            mostEntries = 0;
            spacings.forEach(List::clear);
            for (int second = 0; second < seconds; second++) {
                now += TimeUnit.SECONDS.toNanos(1);
                int running = 0;
                for (int voter = 0; voter < applied.length; voter++) {
                    applied[voter] += rates[voter];
                    if (due[voter] != 0 && now >= due[voter]) {
                        spacings.get(voter).add(covers[voter] - base[voter]);
                        base[voter] = covers[voter];
                        due[voter] = 0;
                    }
                    if (entries.hold(voter, base[voter], applied[voter] - base[voter]) && due[voter] == 0) {
                        due[voter] = now + TimeUnit.SECONDS.toNanos(length);
                        covers[voter] = applied[voter];
                    }
                    running += due[voter] != 0 ? 1 : 0;
                }
                mostAtOnce = Math.max(mostAtOnce, running);
                mostEntries = Math.max(mostEntries, entries.total());
            }
        }
    }

    @Test
    void groupsWithTheSameLoadTakeTurns() {
        var process = new Process(12_000, 12);
        var rates = new long[12];
        java.util.Arrays.fill(rates, 100);
        process.run(300, 3, rates); // They start in step and need some rounds to spread.
        process.run(600, 3, rates);
        assertTrue(process.mostAtOnce <= 6, process.mostAtOnce + " checkpoints at once");
        assertTrue(process.mostEntries <= 18_000, process.mostEntries + " entries");
    }

    /**
     * What idle groups held when they went idle comes back to the busy one (found by the review). It then takes no more
     * checkpoints than the trigger of 400,000 entries for each group asks for.
     */
    @Test
    void idleGroupsGiveTheirRoomBack() {
        for (int voters : new int[] {12, 48}) {
            var process = new Process(1_000_000, voters);
            var rates = new long[voters];
            java.util.Arrays.fill(rates, 4_000 / voters);
            process.run(3_000, 3, rates);
            java.util.Arrays.fill(rates, 0);
            rates[0] = 4_000;
            process.run(3_000, 3, rates);
            process.run(3_000, 3, rates);
            var spacing = process.spacings.getFirst();
            assertTrue(spacing.stream().allMatch(entries -> entries > 400_000), voters + ": " + spacing);
            assertTrue(process.mostEntries < 1_050_000, process.mostEntries + " entries");
        }
    }

    @Test
    void aVoterThatHeldNothingHasNoOldClaim() {
        var entries = entries(1_000);
        entries.hold("idle", 5, 0);
        now += TimeUnit.HOURS.toNanos(8);
        entries.hold("busy", 0, 990);
        now += TimeUnit.SECONDS.toNanos(60);
        entries.hold("idle", 5, 1);
        now += TimeUnit.SECONDS.toNanos(10);
        assertFalse(entries.hold("idle", 5, 20), "it began to write a moment ago");
        assertTrue(entries.hold("busy", 0, 990));
    }

    /** A voter that cannot take a checkpoint does not make the others give up the room that is theirs. */
    @Test
    void aVoterThatKeepsFailingLeavesTheOthersTheLimit() {
        var entries = entries(1_000);
        assertTrue(entries.hold("failing", 0, 50_000));
        now += TimeUnit.MINUTES.toNanos(10);
        assertFalse(entries.hold("other", 0, 900));
        assertTrue(entries.hold("other", 0, 1_001));
        assertTrue(entries.hold("failing", 0, 50_000));
    }
}
