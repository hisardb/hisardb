package io.github.hisardb.point;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The replay debt of a voter and the leader's admission against its bound (ADR 0009 decision C).
 *
 * <p>The debt {@code D} is the size of the Raft log after the voter's published base: what a restart replays. It is
 * sampled from the segment files. A closed segment counts if it ends after the base, and the open segment always
 * counts, so the sample overestimates by at most the segment holding the base and the preallocated tail of the open
 * one, two segment sizes in all. Between samples, the leader adds what it admits: the command size plus a fixed
 * per-entry overhead.
 *
 * <p>Before proposing, the leader reserves the entry's bytes atomically. A Put is rejected when the estimate would pass
 * {@code D_max}; every other proposing request, Deletes and read markers included, when it would pass {@code D_max + G}.
 * A rejection has no effect. A new sample replaces the estimate at each new term, when the published base moves, and
 * at least once a second. Entries admitted but not yet written are then missing from the sample; Ratis's pending limit
 * bounds them, which is why it is part of the bound.
 *
 * <p>One thread at a time samples, without the lock: a directory that does not answer must not hold up the other
 * requests (M1-39). They go on with the last estimate, or are refused if the term has none yet. What is admitted during
 * the sampling is added to its result, because the sample may have missed it.
 */
final class ReplayDebt {
    /**
     * A provisional per-entry overhead in bytes: the log entry header, the client and call ids and the segment framing.
     * Deliberately high until it is measured; it only raises the estimate between samples.
     */
    static final long DEFAULT_ENTRY_OVERHEAD_BYTES = 256;
    static final long DEFAULT_READ_ALLOWANCE_BYTES = 16L << 20;
    /** The startup check's factor: M1-11a measured a restart at 1.2 to 2.2 times the replayed log. */
    static final double RESTART_FACTOR = 2.5;
    private static final long SAMPLE_INTERVAL_NANOS = 1_000_000_000L;
    /** How long a request waits for the first sample of a term that another thread takes. It usually takes under 1 ms. */
    private static final long FIRST_SAMPLE_WAIT_NANOS = 100_000_000L;
    /** The name of a closed log file, with its first and its last entry. */
    static final Pattern CLOSED = Pattern.compile("log_(\\d+)-(\\d+)");
    private static final Pattern OPEN = Pattern.compile("log_inprogress_(\\d+)");

    /** Rejected because the replay debt is at its bound, before anything was proposed (reason CHECKPOINT_BACKLOG). */
    static final class Backlog extends IOException implements StorageErrors.Classified {
        Backlog(String message) {
            super(message);
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.OUT_OF_SPACE;
        }
    }

    record Limits(long maxBytes, long readAllowanceBytes, long entryOverheadBytes) {
        Limits {
            if (maxBytes <= 0 || readAllowanceBytes < 0 || entryOverheadBytes < 0
                    || maxBytes > Long.MAX_VALUE / 4 || readAllowanceBytes > Long.MAX_VALUE / 4) {
                throw new IllegalArgumentException("Invalid replay debt limits");
            }
        }

        long markBytes() {
            return maxBytes / 2;
        }
    }

    private final Supplier<Path> logDirectory;
    private final LongSupplier baseIndex;
    private final LongSupplier nanoTime;
    private final Limits limits;
    private long sampleTerm = Long.MIN_VALUE;
    private long sampleBase = Long.MIN_VALUE;
    private long sampledAt;
    private boolean sampled;
    /** Whether a thread samples now, and the bytes admitted since it began. */
    private boolean sampling;
    private long samplings;
    private long admittedMeanwhile;
    private long estimate;
    private volatile long lastEstimate;
    /** On while the leader hands over: nothing is admitted. */
    private boolean held;
    /** Whether the hold is for the preferred leader and has nothing to do with the debt. */
    private boolean moving;
    /** Admitted proposals whose submission has not ended. */
    private int inFlight;
    /** Whether a proposal was rejected at the bound since the last new term or base, and since when. */
    private boolean blocked;
    private long blockedSince;

    /**
     * @param logDirectory the Raft log's current directory of this division, or null while it is not available
     * @param baseIndex the published base's index, or -1 before the first one
     */
    ReplayDebt(Supplier<Path> logDirectory, LongSupplier baseIndex, LongSupplier nanoTime, Limits limits) {
        this.logDirectory = logDirectory;
        this.baseIndex = baseIndex;
        this.nanoTime = nanoTime;
        this.limits = limits;
    }

    Limits limits() {
        return limits;
    }

    /** The last estimate, for the metric and the request mark. */
    long estimate() {
        return lastEstimate;
    }

    /**
     * Reserves {@code commandBytes} plus the overhead for a proposal of the leader in {@code term}, or rejects it. A
     * {@code put} is held at {@code D_max}, everything else at {@code D_max + G}. The check and the reservation are one
     * step, so concurrent admissions never pass the limit together.
     */
    void admit(long term, boolean put, long commandBytes) throws IOException {
        admitUpTo(term, put ? limits.maxBytes() : limits.maxBytes() + limits.readAllowanceBytes(), commandBytes);
    }

    /**
     * Admits the entry that ends the group, whatever the debt. A leader whose disk is full may not publish the
     * checkpoint that its debt waits for. It is one small entry, and nothing follows it.
     */
    void admitLast(long term, long commandBytes) throws IOException {
        admitUpTo(term, Long.MAX_VALUE, commandBytes);
    }

    private void admitUpTo(long term, long limit, long commandBytes) throws IOException {
        long giveUp = System.nanoTime() + FIRST_SAMPLE_WAIT_NANOS;
        do {
            requireNotHeld();
            sampleIfStale(term);
        } while (!reserve(term, limit, commandBytes, giveUp));
    }

    private synchronized void requireNotHeld() throws IOException {
        if (held && moving) {
            throw new RatisPointNode.LeadershipMovingException();
        }
        if (held) {
            throw new Backlog("The leader hands over because its replay debt is at its bound; nothing was proposed");
        }
    }

    /** Returns false if the term has no sample and no thread takes one, so that the caller must. */
    private synchronized boolean reserve(long term, long limit, long commandBytes, long giveUp) throws IOException {
        while (!sampled || term != sampleTerm) {
            long left = giveUp - System.nanoTime();
            if (left <= 0) {
                throw new RatisPointNode.UnavailableException(
                        "The replay debt of this term is not known yet; nothing was proposed");
            }
            if (!sampling) {
                return false;
            }
            try {
                TimeUnit.NANOSECONDS.timedWait(this, left);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new RatisPointNode.UnavailableException("Interrupted; nothing was proposed");
            }
        }
        // Again, in the same step as the reservation: a handover waits for what is in flight.
        requireNotHeld();
        long size = Math.addExact(commandBytes, limits.entryOverheadBytes());
        if (estimate + size > limit) {
            if (!blocked) {
                blocked = true;
                blockedSince = nanoTime.getAsLong();
            }
            throw new Backlog("The replay debt " + estimate + " bytes is at its bound of " + limit
                    + " bytes; nothing was proposed until a checkpoint publishes");
        }
        estimate += size;
        lastEstimate = estimate;
        if (sampling) {
            admittedMeanwhile += size;
        }
        inFlight++;
        return true;
    }

    /** The submission of an admitted proposal ended, whatever its outcome. Called once for each admission. */
    synchronized void settle() {
        inFlight--;
    }

    /**
     * Waits for the end of a sampling that runs now, without a limit. For {@link LeaderProgressWatch}: while a sampling
     * does not end nobody else samples, so in time the leader admits nothing.
     */
    synchronized void awaitSampling() {
        long running = samplings;
        boolean interrupted = false;
        while (sampling && samplings == running) {
            try {
                wait();
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    synchronized int inFlight() {
        return inFlight;
    }

    /** While on, every proposal is rejected as at the bound, without counting as blocked by it (ADR 0009, M1-15). */
    synchronized void hold(boolean on) {
        held = on;
        moving = false;
    }

    /** Like a hold, but the proposals hear that the leadership moves to the preferred leader. */
    synchronized void holdForPreferred() {
        held = true;
        moving = true;
    }

    /**
     * How long proposals of the leader in {@code term} have been rejected at the bound: the time since the first
     * rejection after the last new term or base, or -1 if there was none.
     */
    synchronized long blockedNanos(long term) {
        return blocked && term == sampleTerm && baseIndex.getAsLong() == sampleBase
                ? nanoTime.getAsLong() - blockedSince : -1;
    }

    /** Gives back a reservation whose proposal was not submitted. */
    synchronized void release(long commandBytes) {
        estimate = Math.max(0, estimate - commandBytes - limits.entryOverheadBytes());
        lastEstimate = estimate;
    }

    /** Samples again if the sample is stale. Any role; the node's report thread calls it about once a second. */
    long refresh(long term) throws IOException {
        sampleIfStale(term);
        return lastEstimate;
    }

    /** Samples if the sample is stale and no other thread does. The lock is free while the directory is read. */
    private void sampleIfStale(long term) throws IOException {
        long base = baseIndex.getAsLong();
        long now = nanoTime.getAsLong();
        synchronized (this) {
            if (sampling || sampled && term == sampleTerm && base == sampleBase
                    && now - sampledAt < SAMPLE_INTERVAL_NANOS) {
                return;
            }
            sampling = true;
            samplings++;
            admittedMeanwhile = 0;
        }
        long total = -1;
        try {
            // A new term samples before it admits anything, so that entries appended as a follower are counted.
            total = sample(logDirectory.get(), base);
        } finally {
            sampledNow(term, base, now, total);
        }
    }

    /** Ends a sampling; {@code total} is negative if it failed. */
    private synchronized void sampledNow(long term, long base, long now, long total) {
        sampling = false;
        notifyAll();
        if (total < 0) {
            return;
        }
        estimate = total + admittedMeanwhile;
        lastEstimate = estimate;
        if (term != sampleTerm || base != sampleBase) {
            blocked = false;
        }
        sampleTerm = term;
        sampleBase = base;
        sampledAt = now;
        sampled = true;
    }

    /** The bytes of the segments in {@code directory} that hold entries after {@code base}. */
    static long sample(Path directory, long base) throws IOException {
        if (directory == null) {
            throw new RatisPointNode.UnavailableException("The Raft log is not available");
        }
        long total = 0;
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, "log_*")) {
            for (Path file : files) {
                String name = file.getFileName().toString();
                var closed = CLOSED.matcher(name);
                boolean counts;
                if (closed.matches()) {
                    counts = Long.parseLong(closed.group(2)) > base;
                } else {
                    counts = OPEN.matcher(name).matches();
                }
                if (counts) {
                    try {
                        total = Math.addExact(total, Files.size(file));
                    } catch (NoSuchFileException purged) {
                        // Purged or closed under a new name meanwhile: the next sample sees its successor.
                    }
                }
            }
        }
        return total;
    }

    /**
     * The startup checks of ADR 0009 decision C4 and C3: {@code 2.5 × (D_max + G + P + 4096 × h + S) + F} must fit in the
     * restart reserve {@code R}, where {@code F} is what a new store generation takes before it holds data, and the
     * request mark must lie above what the sample alone may hold.
     */
    static void requireFits(Limits limits, long reserveBytes, long pendingBytes, long pendingElements,
            long segmentBytes, long fixedGenerationBytes) {
        double bound = (double) limits.maxBytes() + limits.readAllowanceBytes() + pendingBytes
                + (double) pendingElements * limits.entryOverheadBytes() + segmentBytes;
        if (RESTART_FACTOR * bound + fixedGenerationBytes > reserveBytes) {
            throw new IllegalArgumentException("Replay debt bound exceeds the restart reserve: 2.5 x (" + limits.maxBytes()
                    + " + " + limits.readAllowanceBytes() + " + " + pendingBytes + " + " + pendingElements + " x "
                    + limits.entryOverheadBytes() + " + " + segmentBytes + ") + " + fixedGenerationBytes
                    + " bytes is above " + reserveBytes);
        }
        if (limits.markBytes() <= 2 * segmentBytes + limits.readAllowanceBytes()) {
            throw new IllegalArgumentException("The replay debt request mark " + limits.markBytes()
                    + " bytes is not above two segments and the read allowance");
        }
    }
}
