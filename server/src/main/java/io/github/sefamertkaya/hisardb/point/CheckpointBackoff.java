package io.github.sefamertkaya.hisardb.point;

import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Exponential spacing of automatic checkpoint attempts after failures. Ratis asks for a checkpoint after every apply
 * batch once the trigger threshold is reached, and retries a failed attempt the same way. A persistent failure, such
 * as a store above the checkpoint size limit, a full disk or a fenced publisher, would otherwise repeat a flush and a
 * staging pass on the updater thread after every batch. A success resets the spacing. Not thread-safe: the state
 * machine calls it under its snapshot lock.
 */
final class CheckpointBackoff {
    static final Duration INITIAL = Duration.ofSeconds(1);
    static final Duration MAX = Duration.ofMinutes(5);

    private final long initialNanos;
    private final long maxNanos;
    private final LongSupplier nanoTime;
    private long delayNanos;
    private long retryAtNanos;
    private boolean waiting;

    CheckpointBackoff(Duration initial, Duration max, LongSupplier nanoTime) {
        this.initialNanos = initial.toNanos();
        this.maxNanos = max.toNanos();
        if (initialNanos <= 0 || maxNanos < initialNanos) {
            throw new IllegalArgumentException("Invalid checkpoint backoff");
        }
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    }

    /** Whether an automatic attempt may run now. */
    boolean ready() {
        return !waiting || nanoTime.getAsLong() - retryAtNanos >= 0;
    }

    void failed() {
        delayNanos = delayNanos == 0 ? initialNanos : Math.min(maxNanos, delayNanos * 2);
        retryAtNanos = nanoTime.getAsLong() + delayNanos;
        waiting = true;
    }

    void succeeded() {
        delayNanos = 0;
        waiting = false;
    }

    /** The current spacing; zero after a success or before any failure. */
    Duration delay() {
        return Duration.ofNanos(delayNanos);
    }
}
