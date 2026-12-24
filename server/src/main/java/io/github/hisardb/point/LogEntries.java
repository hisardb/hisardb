package io.github.hisardb.point;

import java.util.HashMap;
import java.util.Map;

/**
 * The entries that a checkpoint of each voter of a process could remove from its Raft log (M1-52). Ratis keeps the
 * position of every entry of a log in memory, about 160 bytes each, however small the entry is.
 *
 * <p>The limit counts all voters together, so a busy group may use what idle ones leave. While the total is above it,
 * each voter that holds at least an equal share is asked for a checkpoint. At least one does then, and a voter with few
 * entries never pays for a busy one.
 */
final class LogEntries {
    private final long limit;
    private final long share;
    /** Guarded by this, as {@link #total}. */
    private final Map<Object, Long> held = new HashMap<>();
    private long total;

    LogEntries(long limit, int voters) {
        this.limit = limit;
        this.share = Math.max(1, limit / voters);
    }

    static LogEntries unlimited() {
        return new LogEntries(Long.MAX_VALUE, 1);
    }

    /** Notes what {@code voter} holds now. Returns whether it should take a checkpoint. */
    synchronized boolean hold(Object voter, long entries) {
        Long before = held.put(voter, entries);
        total += entries - (before == null ? 0 : before);
        return total > limit && entries >= share;
    }

    /** The voter has ended: its log is no longer in memory. */
    synchronized void release(Object voter) {
        Long before = held.remove(voter);
        total -= before == null ? 0 : before;
    }

    synchronized long total() {
        return total;
    }
}
