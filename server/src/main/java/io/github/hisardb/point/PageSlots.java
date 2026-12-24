package io.github.hisardb.point;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;

/**
 * The scan requests that a group serves at once, each from its marker to its reply (M1-03e3). A request holds up to 2
 * MiB of rows and its serialized response, and each one proposes a Raft entry.
 *
 * <p>A start whose answer a round holds back gives its slot back meanwhile and takes one again before it reads (ADR 0013
 * decision 2). When a hold ends, many starts come back at once. Together they get at most a quarter of the slots, so
 * that the pages of other scans find one. They never fail for it: each waits for its turn.
 */
final class PageSlots {
    private final int limit;
    private final int returning;
    private final Queue<CompletableFuture<Void>> waiting = new ArrayDeque<>();
    private int used;
    /** The used slots that starts hold which came back. */
    private int returned;

    PageSlots(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("A group serves at least one scan request");
        }
        this.limit = limit;
        this.returning = Math.max(1, limit / 4);
    }

    private synchronized boolean tryTake() {
        if (used == limit) {
            return false;
        }
        used++;
        return true;
    }

    private void giveBack(boolean ofReturned) {
        synchronized (this) {
            used--;
            if (ofReturned) {
                returned--;
            }
        }
        letReturn();
    }

    private void letReturn() {
        while (true) {
            CompletableFuture<Void> next;
            synchronized (this) {
                if (used == limit || returned == returning || waiting.isEmpty()) {
                    return;
                }
                used++;
                returned++;
                next = waiting.remove();
            }
            next.complete(null);
        }
    }

    /** A slot for one request, or null if all are in use. The slot is free again after {@code parts} calls of end. */
    Slot take(int parts) {
        return tryTake() ? new Slot(parts) : null;
    }

    synchronized int used() {
        return used;
    }

    final class Slot {
        private int parts;
        private boolean held;
        /** The hold ended before this heard of it: the request goes on with its slot. */
        private boolean kept;
        private boolean back;

        private Slot(int parts) {
            this.parts = parts;
        }

        /** One of the parts that hold the slot has ended. */
        void end() {
            boolean free;
            boolean ofReturned;
            synchronized (this) {
                parts--;
                ofReturned = back;
                free = parts == 0 && (!held || back);
            }
            if (free) {
                giveBack(ofReturned);
            }
        }

        /** The answer waits for the end of a round. */
        void release() {
            synchronized (this) {
                if (held || kept || parts == 0) {
                    return;
                }
                held = true;
            }
            giveBack(false);
        }

        /** Completes when the request has a slot again, at once if it never gave its own back. */
        CompletableFuture<Void> again() {
            synchronized (this) {
                if (!held) {
                    kept = true;
                    return CompletableFuture.completedFuture(null);
                }
            }
            var turn = new CompletableFuture<Void>();
            synchronized (PageSlots.this) {
                waiting.add(turn);
            }
            letReturn();
            return turn.thenRun(() -> {
                synchronized (this) {
                    back = true;
                }
            });
        }
    }
}
