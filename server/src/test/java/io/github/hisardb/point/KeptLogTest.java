package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.point.KeptLog.Follower;
import io.github.hisardb.point.KeptLog.Plan;
import io.github.hisardb.point.KeptLog.Segment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KeptLogTest {
    private static final long SILENCE = TimeUnit.MINUTES.toMillis(10);
    /** Four files of ten entries and 100 bytes, all below the base 40. */
    private static final List<Segment> COVERED = List.of(new Segment(1, 10, 100), new Segment(11, 20, 100),
            new Segment(21, 30, 100), new Segment(31, 40, 100));
    private static final KeptLog.Limit ANY = (bytes, entries) -> true;

    private final AtomicLong clock = new AtomicLong();
    private final KeptLog kept = new KeptLog(1_000, clock::get);

    private static Follower answering(long match) {
        return new Follower(match, match + 1, 100);
    }

    private static Plan plan(KeptLog.Limit limit, long logStart, Follower... followers) {
        return KeptLog.plan(COVERED, 40, List.of(followers), logStart, SILENCE, limit);
    }

    @Test
    void theFollowerFurthestBehindDecides() {
        assertEquals(new Plan(40, 0, 0), plan(ANY, 1, answering(41), answering(70)));
        assertEquals(new Plan(24, 200, 20), plan(ANY, 1, answering(70), answering(25)));
        assertEquals(new Plan(40, 0, 0), plan(ANY, 1), "without followers, as for a voter that does not lead");
    }

    /** Ratis has to name the term of the entry before the next one, and it has no other place for it. */
    @Test
    void theLastEntryThatAFollowerConfirmedStays() {
        assertEquals(new Plan(19, 300, 30), plan(ANY, 1, answering(20)));
        assertEquals(new Plan(20, 200, 20), plan(ANY, 1, answering(21)));
        assertEquals(39, KeptLog.notNeeded(List.of(answering(40)), 1, SILENCE));
        assertEquals(new Plan(39, 100, 10), plan(ANY, 1, answering(40)));
    }

    @Test
    void aFollowerThatTheLeaderKnowsNothingOfNeedsEverything() {
        assertEquals(new Plan(-1, 400, 40), plan(ANY, 1, answering(70), new Follower(-1, 71, 0)));
    }

    @Test
    void aSilentFollowerCountsForTenMinutes() {
        assertEquals(400, plan(ANY, 1, new Follower(5, 6, SILENCE - 1)).bytes());
        assertEquals(new Plan(40, 0, 0), plan(ANY, 1, new Follower(5, 6, SILENCE)));
        assertEquals(Long.MAX_VALUE, KeptLog.notNeeded(List.of(new Follower(5, 6, SILENCE)), 1, SILENCE));
    }

    /** It takes an image first, so older log does not help it. While it answers, the log after that image does. */
    @Test
    void aFollowerThatNeedsAnImageCountsOnlyWhileItAnswers() {
        assertEquals(300, plan(ANY, 11, new Follower(5, 6, 9_999)).bytes() - 100, "the first file is about to go");
        assertEquals(new Plan(40, 0, 0), plan(ANY, 11, new Follower(5, 6, 10_000)));
    }

    @Test
    void theFollowerFurthestBehindGoesFirst() {
        assertEquals(new Plan(24, 200, 20), plan((bytes, entries) -> bytes <= 200, 1, answering(5), answering(25)));
        assertEquals(new Plan(24, 200, 20), plan((bytes, entries) -> entries <= 20, 1, answering(5), answering(25)));
        assertEquals(new Plan(40, 0, 0), plan((bytes, entries) -> false, 1, answering(5), answering(25)));
    }

    @Test
    void theVoterThatKeepsTheMostLetsGo() {
        for (var voter : List.of("a", "b", "c")) {
            kept.join(voter, () -> {});
        }
        kept.hold("a", 100, 10);
        kept.hold("b", 300, 10);
        kept.hold("c", 300, 10);
        long room = 1_000;
        assertTrue(kept.allows("a", 100, 10, room));
        assertFalse(kept.allows("b", 300, 10, room), "700 is more than half of 1,000");
        assertTrue(kept.allows("c", 300, 10, room), "only one of two that keep the same");
        kept.hold("b", 0, 0);
        assertTrue(kept.allows("c", 300, 10, room));
        assertTrue(kept.allows("c", 400, 10, room));
        assertFalse(kept.allows("c", 401, 10, room));
        assertFalse(kept.allows("c", 200, 10, -1), "less is free than others were promised");
    }

    @Test
    void theEntriesHaveALimitOfTheirOwn() {
        kept.join("a", () -> {});
        kept.join("b", () -> {});
        kept.hold("a", 10, 600);
        assertTrue(kept.allows("b", 500, 400, 1L << 40));
        assertTrue(kept.allows("b", 500, 401, 1L << 40), "the other one keeps more entries");
        assertFalse(kept.allows("a", 10, 601, 1L << 40) && kept.allows("b", 500, 700, 1L << 40));
        assertFalse(kept.allows("b", 500, 601, 1L << 40));
    }

    @Test
    void allGivesWayWhenTheSpaceIsNeeded() throws InterruptedException {
        var woken = new AtomicInteger();
        assertFalse(kept.giveWay(), "nothing is kept");
        kept.join("a", woken::incrementAndGet);
        kept.join("b", () -> kept.hold("b", 0, 0));
        kept.hold("a", 100, 10);
        kept.hold("b", 100, 10);
        assertTrue(kept.giveWay());
        assertEquals(1, woken.get());
        assertEquals(100, kept.bytes());
        assertFalse(kept.allows("a", 1, 1, 1L << 40));
        kept.awaitGone(TimeUnit.MILLISECONDS.toNanos(60));
        assertEquals(100, kept.bytes(), "the wait ends in any case");
        kept.leave("a");
        kept.awaitGone(TimeUnit.MINUTES.toNanos(1));
        clock.addAndGet(TimeUnit.SECONDS.toNanos(10));
        assertTrue(kept.allows("b", 1, 1, 1L << 40), "after a while log is kept again");
    }

    @Test
    void onlyClosedFilesUpToTheBaseCount(@TempDir Path directory) throws Exception {
        for (var name : List.of("log_1-10", "log_11-20", "log_21-30", "log_inprogress_31", "raft-meta")) {
            Files.writeString(directory.resolve(name), "12345");
        }
        assertEquals(List.of(new Segment(1, 10, 5), new Segment(11, 20, 5)),
                KeptLog.covered(directory, 29).stream().sorted(java.util.Comparator.comparing(Segment::start)).toList());
        assertEquals(3, KeptLog.covered(directory, 30).size());
        assertEquals(List.of(), KeptLog.covered(directory, -1));
    }
}
