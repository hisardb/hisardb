package io.github.hisardb.point;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * Proves that the log worker of a closing division ended before Ratis gave up on it. Ratis 3.2.1 waits three seconds
 * for the worker and then closes its file and frees its write buffer, also while the worker still uses both. A write
 * into the freed buffer damages the memory of the whole process, and the error of a sync that both threads run can
 * reach the one that drops it. Neither shows once the worker has ended, so its end alone is not enough.
 *
 * <p>Ratis closes the log before it starts to wait. A worker that ended within three seconds after the log was last
 * seen open therefore ended before Ratis gave up.
 */
final class LogWorkerEnd {
    /** The wait in {@code SegmentedRaftLogWorker.close}. */
    static final long RATIS_WAIT_NANOS = TimeUnit.SECONDS.toNanos(3);
    private static final long POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(5);

    private final BooleanSupplier logOpen;
    private final String worker;
    private long lastOpen;

    private LogWorkerEnd(BooleanSupplier logOpen, String worker, long lastOpen) {
        this.logOpen = logOpen;
        this.worker = worker;
        this.lastOpen = lastOpen;
    }

    /**
     * Starts before the division is asked to close.
     *
     * @param openAt a time at which the log was open, or null if none is known. Ratis may close the division itself
     *     right after a failed reload, before this runs.
     */
    static LogWorkerEnd of(BooleanSupplier logOpen, String member, Long openAt) throws IOException {
        String worker = member + "-SegmentedRaftLogWorker";
        long now = System.nanoTime();
        if (logOpen.getAsBoolean()) {
            if (DivisionThreads.of(worker).isEmpty() && logOpen.getAsBoolean()) {
                throw new IOException("The log is open, but its worker " + worker + " does not run");
            }
            return new LogWorkerEnd(logOpen, worker, now);
        }
        if (openAt == null) {
            throw new IOException("The log was closed at an unknown time");
        }
        return new LogWorkerEnd(logOpen, worker, openAt);
    }

    /** Returns once the worker ended in time, and throws if that is not certain. */
    void await(long until) throws IOException, TimeoutException {
        while (true) {
            long now = System.nanoTime();
            if (!logOpen.getAsBoolean()) {
                break;
            }
            lastOpen = now;
            if (now - until >= 0) {
                throw new TimeoutException("The log of the division is still open");
            }
            LockSupport.parkNanos(POLL_NANOS);
        }
        while (true) {
            boolean ended = DivisionThreads.of(worker).isEmpty();
            if (System.nanoTime() - lastOpen >= RATIS_WAIT_NANOS) {
                throw new IOException("The log worker may have outlived Ratis's wait for it");
            }
            if (ended) {
                return;
            }
            LockSupport.parkNanos(POLL_NANOS);
        }
    }
}
