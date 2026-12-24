package io.github.hisardb.point;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * The entries that a checkpoint of each voter of a process could remove from its Raft log (M1-52). Ratis keeps the
 * position of every entry of a log in memory, about 160 bytes each, however small the entry is.
 *
 * <p>The limit counts all voters together, so a busy group may use what idle ones leave. Above it, voters are asked for
 * a checkpoint in the order of their entries times the time since their last base, and only as many of them as it takes
 * to come back to the limit. A voter that holds much and writes little comes first, because its room stays free for
 * long. Groups with the same load take their checkpoints one after the other.
 *
 * <p>A voter whose checkpoint is late or fails still counts with what it holds, so nobody else is asked in its place
 * until the others need more than the limit leaves them.
 */
final class LogEntries {
    private static final class Held {
        long base = Long.MIN_VALUE;
        long since;
        long entries;
    }

    private final long limit;
    private final LongSupplier nanoTime;
    /** In a fixed order, which decides between voters with the same claim. Guarded by this, as {@link #total}. */
    private final Map<Object, Held> voters = new LinkedHashMap<>();
    private long total;

    LogEntries(long limit, LongSupplier nanoTime) {
        this.limit = limit;
        this.nanoTime = nanoTime;
    }

    static LogEntries unlimited() {
        return new LogEntries(Long.MAX_VALUE, System::nanoTime);
    }

    /** Notes the {@code entries} that {@code voter} holds above {@code base}. Returns whether it should checkpoint. */
    synchronized boolean hold(Object voter, long base, long entries) {
        long now = nanoTime.getAsLong();
        var mine = voters.computeIfAbsent(voter, any -> new Held());
        // A voter that held nothing had no claim, however long that was.
        if (mine.base != base || mine.entries == 0) {
            mine.base = base;
            mine.since = now;
        }
        total += entries - mine.entries;
        mine.entries = entries;
        long excess = total - limit;
        if (excess <= 0 || entries == 0) {
            return false;
        }
        double claim = claim(mine, now);
        long before = 0;
        boolean earlier = true;
        for (var other : voters.values()) {
            if (other == mine) {
                earlier = false;
                continue;
            }
            double claimed = claim(other, now);
            if (claimed > claim || earlier && claimed == claim) {
                before += other.entries;
            }
        }
        return before < excess;
    }

    private static double claim(Held held, long now) {
        return held.entries * (1e9 + (now - held.since));
    }

    /** The voter has ended: its log is no longer in memory. */
    synchronized void release(Object voter) {
        var held = voters.remove(voter);
        total -= held == null ? 0 : held.entries;
    }

    synchronized long total() {
        return total;
    }
}
