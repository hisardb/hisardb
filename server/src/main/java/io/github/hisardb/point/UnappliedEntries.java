package io.github.hisardb.point;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * The entries in the Raft logs of a process that are committed and not applied yet (M1-66). A checkpoint cannot remove
 * them from a log, and Ratis holds a record of about 161 bytes in memory for each. On a leader the limit on its pending
 * requests keeps them few. A follower whose apply stands still or is slower than the writes collects them without an
 * end, because the group goes on with the other voters. So a follower takes no more entries while all voters of the
 * process together are over the limit and it holds more than a few itself.
 */
final class UnappliedEntries {
    static final long DEFAULT_MAX = 1_000_000;
    /** A voter that is as good as up to date is never refused because of the others. */
    static final long FEW = 4_096;

    private final long max;
    private final long few;
    private final Map<Object, LongSupplier> voters = new ConcurrentHashMap<>();

    UnappliedEntries(long max) {
        this.max = max;
        this.few = Math.min(FEW, max / ProcessLimits.MAX_VOTERS);
    }

    /** Whether {@code voter} takes more entries. {@code own} is asked again whenever another voter wants to know. */
    boolean takes(Object voter, LongSupplier own) {
        voters.putIfAbsent(voter, own);
        return own.getAsLong() <= few || total() <= max;
    }

    long total() {
        return voters.values().stream().mapToLong(LongSupplier::getAsLong).sum();
    }

    /** The voter has ended. */
    void release(Object voter) {
        voters.remove(voter);
    }
}
