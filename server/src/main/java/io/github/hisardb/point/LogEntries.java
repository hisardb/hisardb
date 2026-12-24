package io.github.hisardb.point;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The entries that a checkpoint of each voter of a process could remove from its Raft log (M1-52). Ratis keeps the
 * position of every entry of a log in memory, about 160 bytes each, however small the entry is.
 *
 * <p>The limit counts all voters together, so a busy group may use what idle ones leave. Above it, the voters with the
 * most entries are asked for a checkpoint, and only as many of them as it takes to come back to the limit. So groups
 * with the same load take their checkpoints one after the other, and a voter whose checkpoints fail does not make the
 * others take more of them: without it, they stay within the limit.
 */
final class LogEntries {
    private final long limit;
    /** In a fixed order, which decides between voters that hold the same. Guarded by this, as {@link #total}. */
    private final Map<Object, Long> held = new LinkedHashMap<>();
    private long total;

    LogEntries(long limit) {
        this.limit = limit;
    }

    static LogEntries unlimited() {
        return new LogEntries(Long.MAX_VALUE);
    }

    /** Notes what {@code voter} holds now. Returns whether it should take a checkpoint. */
    synchronized boolean hold(Object voter, long entries) {
        Long before = held.put(voter, entries);
        total += entries - (before == null ? 0 : before);
        long excess = total - limit;
        if (excess <= 0) {
            return false;
        }
        long larger = 0;
        boolean earlier = true;
        for (var other : held.entrySet()) {
            if (other.getKey().equals(voter)) {
                earlier = false;
            } else if (other.getValue() > entries || earlier && other.getValue() == entries) {
                larger += other.getValue();
            }
        }
        return larger < excess;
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
