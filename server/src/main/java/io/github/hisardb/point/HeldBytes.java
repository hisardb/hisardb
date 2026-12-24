package io.github.hisardb.point;

import java.util.concurrent.atomic.AtomicLong;

/** The answers that all groups of a process keep back at once, in bytes (ADR 0013 decision 5). */
final class HeldBytes {
    static final long MAX = 64L << 20;

    private final long limit;
    private final AtomicLong used = new AtomicLong();

    HeldBytes(long limit) {
        this.limit = limit;
    }

    boolean tryTake(long bytes) {
        if (used.addAndGet(bytes) <= limit) {
            return true;
        }
        used.addAndGet(-bytes);
        return false;
    }

    void giveBack(long bytes) {
        used.addAndGet(-bytes);
    }

    long used() {
        return used.get();
    }
}
