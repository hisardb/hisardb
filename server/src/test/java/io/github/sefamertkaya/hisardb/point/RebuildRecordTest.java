package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RebuildRecordTest {
    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final PointRecoveryWitness.Position BASE = new PointRecoveryWitness.Position(7, 420);

    @TempDir
    Path voter;

    @Test
    void theLimitCountsRebuildsWithinTheHourAfterTheLatestReset() throws Exception {
        assertEquals(RebuildRecord.History.EMPTY, RebuildRecord.readHistory(voter));
        long now = 10 * HOUR;
        RebuildRecord.recordRebuild(voter, now - 2 * HOUR, BASE, "point-1", 10, "old");
        RebuildRecord.recordRebuild(voter, now - 30_000, BASE, "point-1", 10, "a");
        RebuildRecord.recordRebuild(voter, now - 20_000, BASE, "point-2", 10, "b");
        var history = RebuildRecord.recordRebuild(voter, now - 10_000, BASE, "point-1", 10, "c");
        assertEquals(4, history.total());
        assertEquals(3, history.rebuildsWithin(Duration.ofHours(1), now));
        assertEquals(3, RebuildRecord.readHistory(voter).rebuildsWithin(Duration.ofHours(1), now));

        var events = new ArrayList<String>();
        var reset = RebuildRecord.applyReset(voter, "disk-swapped", now - 5_000, events::add);
        assertEquals(0, reset.rebuildsWithin(Duration.ofHours(1), now), "a new token starts a new window");
        assertEquals(4, reset.total(), "and keeps the history");
        assertEquals(1, events.size());
        assertTrue(events.getFirst().startsWith(BaseRebuild.EVENT + "limit-reset token=disk-swapped"));

        RebuildRecord.recordRebuild(voter, now - 1_000, BASE, "point-1", 10, "d");
        var again = RebuildRecord.applyReset(voter, "disk-swapped", now, events::add);
        assertEquals(1, again.rebuildsWithin(Duration.ofHours(1), now), "the same token resets nothing");
        assertEquals(1, events.size());
        assertEquals(5, again.total());

        var counters = RebuildRecord.Counters.of(again, now);
        assertEquals(5, counters.total());
        assertEquals(5, counters.lastDay());
        assertEquals(now - 1_000, counters.lastMillis());
        assertEquals("d", counters.lastCause());
    }

    @Test
    void aDamagedHistoryIsRefusedAndOnlyANewTokenReplacesIt() throws Exception {
        RebuildRecord.recordRebuild(voter, 1_000, BASE, "point-1", 10, "cause");
        Path file = voter.resolve(RebuildRecord.HISTORY_FILE);
        byte[] bytes = Files.readAllBytes(file);
        bytes[25] ^= 1;
        Files.write(file, bytes);
        var damaged = assertThrows(StorageErrors.CheckFailed.class, () -> RebuildRecord.readHistory(voter));
        assertTrue(damaged.getMessage().contains(RatisPointNode.REBUILD_LIMIT_RESET_KEY), damaged.getMessage());
        assertThrows(StorageErrors.CheckFailed.class, () -> RebuildRecord.applyReset(voter, null, 2_000, line -> {}));
        var events = new ArrayList<String>();
        var replaced = RebuildRecord.applyReset(voter, "new-history", 2_000, events::add);
        assertEquals("new-history", replaced.token());
        assertEquals(List.of(new RebuildRecord.Entry(RebuildRecord.Kind.RESET, 2_000, "new-history")),
                replaced.entries());
        assertEquals(replaced, RebuildRecord.readHistory(voter));
        assertEquals(1, events.size());
        assertTrue(events.getFirst().startsWith(BaseRebuild.EVENT + "history-replaced token=new-history"), events
                .toString());
    }

    @Test
    void aTokenStillInTheHistoryResetsNothingAgain() throws Exception {
        var events = new ArrayList<String>();
        RebuildRecord.applyReset(voter, "first", 1_000, events::add);
        RebuildRecord.applyReset(voter, "second", 2_000, events::add);
        RebuildRecord.recordRebuild(voter, 3_000, BASE, "point-1", 10, "a");
        var reverted = RebuildRecord.applyReset(voter, "first", 4_000, events::add);
        assertEquals(2, events.size(), "an operator who reverts to an older token resets nothing");
        assertEquals(1, reverted.rebuildsWithin(Duration.ofHours(1), 4_000));
    }

    @Test
    void aClockSteppedBackNeverLiftsTheLimit() throws Exception {
        long now = 10 * HOUR;
        RebuildRecord.applyReset(voter, "checked", now, line -> {});
        // The clock steps back two hours: the reset now lies in the future, and the rebuilds after it still count.
        long back = now - 2 * HOUR;
        RebuildRecord.recordRebuild(voter, back + 1_000, BASE, "point-1", 10, "a");
        RebuildRecord.recordRebuild(voter, back + 2_000, BASE, "point-1", 10, "b");
        var history = RebuildRecord.recordRebuild(voter, back + 3_000, BASE, "point-1", 10, "c");
        assertEquals(3, history.rebuildsWithin(Duration.ofHours(1), back + 4_000));
        // A rebuild dated after now also counts.
        RebuildRecord.recordRebuild(voter, now + HOUR, BASE, "point-1", 10, "d");
        assertEquals(4, RebuildRecord.readHistory(voter).rebuildsWithin(Duration.ofHours(1), back + 5_000));
    }

    @Test
    void theBaseRecordIsRetiredOnceAnotherBaseIsPublished() throws Exception {
        RebuildRecord.writeBase(voter, BASE);
        RebuildRecord.retireBase(voter, java.util.Optional.of(BASE));
        assertEquals(BASE, RebuildRecord.readBase(voter).orElseThrow(), "kept while it names the published base");
        RebuildRecord.retireBase(voter, java.util.Optional.of(new PointRecoveryWitness.Position(BASE.term(),
                BASE.index() + 100)));
        assertTrue(Files.notExists(voter.resolve(RebuildRecord.BASE_FILE)), "retired after a newer base");
        RebuildRecord.writeBase(voter, BASE);
        Files.write(voter.resolve(RebuildRecord.BASE_FILE), new byte[] {1, 2, 3});
        RebuildRecord.retireBase(voter, java.util.Optional.of(BASE));
        assertTrue(Files.notExists(voter.resolve(RebuildRecord.BASE_FILE)), "a damaged record is removed too");
    }

    @Test
    void theHistoryKeepsItsLatestEntriesAndTheTotal() throws Exception {
        for (int i = 0; i < RebuildRecord.MAX_ENTRIES + 10; i++) {
            RebuildRecord.recordRebuild(voter, i, BASE, "point-1", i, "cause\nwith a line break");
        }
        var history = RebuildRecord.readHistory(voter);
        assertEquals(RebuildRecord.MAX_ENTRIES + 10, history.total());
        assertEquals(RebuildRecord.MAX_ENTRIES, history.entries().size());
        assertEquals(10, history.entries().getFirst().millis());
        assertTrue(history.entries().getLast().detail().endsWith("cause with a line break"));
    }

    @Test
    void theBaseRecordIsIndependentOfTheHistory() throws Exception {
        assertTrue(RebuildRecord.readBase(voter).isEmpty());
        RebuildRecord.writeBase(voter, BASE);
        assertEquals(BASE, RebuildRecord.readBase(voter).orElseThrow());
        RebuildRecord.recordRebuild(voter, 1_000, BASE, "point-1", 10, "cause");
        Files.delete(voter.resolve(RebuildRecord.HISTORY_FILE));
        assertEquals(BASE, RebuildRecord.readBase(voter).orElseThrow(), "deleting the history keeps the evidence");
        byte[] bytes = Files.readAllBytes(voter.resolve(RebuildRecord.BASE_FILE));
        bytes[6] ^= 1;
        Files.write(voter.resolve(RebuildRecord.BASE_FILE), bytes);
        assertTrue(RebuildRecord.readBase(voter).isEmpty(), "a damaged record counts as absent: the stricter rule");
    }

    @Test
    void aTokenMustBeOneSimpleWord() {
        assertThrows(IllegalArgumentException.class, () -> RebuildRecord.applyReset(voter, "two words", 1, l -> {}));
        assertThrows(IllegalArgumentException.class, () -> RebuildRecord.applyReset(voter, "", 1, l -> {}));
        assertNull(RebuildRecord.History.EMPTY.token());
    }
}
