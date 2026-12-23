package io.github.hisardb.point;

import java.util.ArrayDeque;
import java.util.function.BooleanSupplier;

/**
 * Work that only a few voters of a process may do at once. The voters get their turns in the order in which they asked,
 * so that a voter with much work does not starve the others.
 */
final class Turns {
    private static final long LOOK_AGAIN_MILLIS = 50;

    /** One turn. Closing it again does nothing. */
    final class Turn implements AutoCloseable {
        private boolean ended;

        @Override
        public void close() {
            synchronized (Turns.this) {
                if (!ended) {
                    ended = true;
                    free++;
                    Turns.this.notifyAll();
                }
            }
        }
    }

    private final ArrayDeque<Object> waiting = new ArrayDeque<>();
    private final int count;
    private int free;

    Turns(int count) {
        if (count < 1) {
            throw new IllegalArgumentException("At least one turn is required");
        }
        this.count = count;
        this.free = count;
    }

    /** A free turn, if nobody waits for one, or null. */
    synchronized Turn tryTake() {
        if (free == 0 || !waiting.isEmpty()) {
            return null;
        }
        free--;
        return new Turn();
    }

    /**
     * Waits for a turn, or returns null once {@code givenUp} says that it is no longer wanted. That is asked without a
     * lock, and only after a first look, so a free turn is always taken. It must return at once: the first in the queue
     * holds up the others while it asks.
     */
    Turn take(BooleanSupplier givenUp) throws InterruptedException {
        var place = new Object();
        synchronized (this) {
            waiting.add(place);
        }
        try {
            while (true) {
                synchronized (this) {
                    if (free == 0 || waiting.peek() != place) {
                        wait(LOOK_AGAIN_MILLIS);
                    }
                    if (free > 0 && waiting.peek() == place) {
                        free--;
                        return new Turn();
                    }
                }
                if (givenUp.getAsBoolean()) {
                    return null;
                }
            }
        } finally {
            synchronized (this) {
                waiting.remove(place);
                notifyAll();
            }
        }
    }

    synchronized boolean idle() {
        return free == count && waiting.isEmpty();
    }

    synchronized int waiting() {
        return waiting.size();
    }
}
