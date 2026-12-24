package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** The page slots of a group, also while a round holds the answers to scan starts (M1-03e3, ADR 0013 decision 2). */
class PageSlotsTest {
    @Test
    void aSlotIsFreeOnceAllItsPartsHaveEnded() {
        var slots = new PageSlots(1);
        var slot = slots.take(2);
        assertNull(slots.take(1));
        slot.end();
        assertNull(slots.take(1));
        assertTrue(slot.again().isDone(), "a request that was not held goes on at once");
        slot.end();
        assertEquals(0, slots.used());
        assertNotNull(slots.take(1));
    }

    @Test
    void heldStartsComeBackAFewAtATimeAndLeaveSlotsForPages() {
        var slots = new PageSlots(8);
        var held = new ArrayList<PageSlots.Slot>();
        for (int i = 0; i < 20; i++) {
            var start = slots.take(2);
            start.release();
            start.release();
            held.add(start);
        }
        assertEquals(0, slots.used(), "held starts take no slot");
        var turns = new ArrayList<CompletableFuture<Void>>();
        held.forEach(start -> turns.add(start.again()));
        for (int done = 0; done < 20; done++) {
            int back = done;
            assertEquals(Math.min(20, done + 2), turns.stream().filter(CompletableFuture::isDone).count());
            var page = slots.take(1);
            assertNotNull(page, "a page finds a slot while starts come back");
            page.end();
            held.get(back).end();
            assertFalse(turns.stream().filter(CompletableFuture::isDone).count() > back + 2, "one part is left");
            held.get(back).end();
        }
        assertEquals(0, slots.used());
    }

    @Test
    void aStartThatEndsWhileItIsHeldGivesNothingBackTwice() {
        var slots = new PageSlots(2);
        var start = slots.take(2);
        start.end();
        start.release();
        start.end();
        assertEquals(0, slots.used());
        var ended = slots.take(1);
        ended.end();
        ended.release();
        assertEquals(0, slots.used());
    }

    @Test
    void aStartThatHearsOfTheHoldAfterItsEndKeepsItsSlot() {
        var slots = new PageSlots(2);
        var start = slots.take(2);
        assertTrue(start.again().isDone());
        start.release();
        assertEquals(1, slots.used());
        start.end();
        start.end();
        assertEquals(0, slots.used());
    }
}
