package io.github.hisardb.point;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * Stops a leader that has work and makes no progress on it (ADR 0007, the M1-40 amendment). An operation of the local
 * storage that never returns gives no error to act on, and Ratis keeps a leader that still sends heartbeats, so the
 * whole group would wait for it for good. Three kinds of progress count, each with a clock of its own ({@link Stall}).
 *
 * <p>The watching thread reads only values that need no lock. What may wait for the stalled work, the locks of an
 * admission and of an apply and the log's last index, is tried by a second thread, and the watching thread sees how long that
 * one waits. The clocks count the watching thread's own ticks, so time in which the whole process stood still, such as a
 * suspended machine, does not count.
 */
final class LeaderProgressWatch implements AutoCloseable {
    /** The progress that is missing. */
    enum Stall {
        /** Committed entries are not applied. */
        APPLY("the applied index did not move although committed entries wait"),
        /**
         * The lock of an admission or of an apply stays taken, or the directory of the Raft log is not read to the end,
         * without which nothing is admitted for long ({@link ReplayDebt}). Requests do not take the second one (M1-39): while
         * they arrive, their committed entries wait and {@link #APPLY} runs as well. This one also sees it before.
         */
        ADMISSION("what every request needs before or after its proposal, a lock or the size of the log, stayed taken"),
        /**
         * Entries appended to the Raft log are not flushed. Ratis never commits past the leader's own flushed index, so
         * this holds the group also while both followers have the entries.
         */
        LOG("the flushed index of the Raft log did not move although appended entries wait");

        private final String description;

        Stall(String description) {
            this.description = description;
        }
    }

    /** What the watch needs from its voter. */
    interface Voter {
        /** Whether it leads and is not closing. */
        boolean leads();

        long term();

        long committed();

        long applied();

        long flushed();

        /** The last index of the Raft log. It may wait for the log's lock. */
        long appended();

        /** Takes and releases the lock of an apply, and waits for a reading of the log's directory that runs now. */
        void passAdmission();
    }

    /** What the second thread waits for. */
    enum Waiting { NOTHING, LOG, ADMISSION }

    record Sample(boolean leads, long term, long committed, long applied, long flushed, long appended,
            long probe, Waiting waiting) {
        /** Whether the second thread still waits for what it waited for at {@code earlier}. */
        private boolean waitsSince(Sample earlier, Waiting target) {
            return waiting == target && earlier.waiting == target && probe == earlier.probe;
        }
    }

    /** The clocks, apart from the threads. */
    static final class Clocks {
        private final long limitNanos;
        private final Map<Stall, Long> running = new EnumMap<>(Stall.class);
        private final Map<Stall, Long> longest = new EnumMap<>(Stall.class);
        private Sample last;

        Clocks(long limitNanos) {
            this.limitNanos = limitNanos;
        }

        /** Takes the next sample, {@code nanos} after the one before, and returns a stall that reached the limit. */
        synchronized Stall observe(Sample now, long nanos) {
            var before = last;
            last = now;
            boolean leading = before != null && before.leads() && now.leads();
            boolean applyStands = leading && now.applied() == before.applied();
            boolean logStands = leading && now.flushed() == before.flushed();
            Stall reached = null;
            for (var stall : Stall.values()) {
                boolean stands = switch (stall) {
                    case APPLY -> applyStands && before.committed() > before.applied();
                    case ADMISSION -> applyStands && now.waitsSince(before, Waiting.ADMISSION);
                    case LOG -> logStands
                            && (before.appended() > before.flushed() || now.waitsSince(before, Waiting.LOG));
                };
                long time = stands ? running.getOrDefault(stall, 0L) + nanos : 0;
                running.put(stall, time);
                longest.merge(stall, time, Math::max);
                if (reached == null && time >= limitNanos) {
                    reached = stall;
                }
            }
            return reached;
        }

        /** The longest time without progress so far, in milliseconds. */
        synchronized Map<Stall, Long> longestMillis() {
            var millis = new EnumMap<Stall, Long>(Stall.class);
            longest.forEach((stall, nanos) -> millis.put(stall, TimeUnit.NANOSECONDS.toMillis(nanos)));
            return millis;
        }
    }

    private static final System.Logger LOG = System.getLogger(LeaderProgressWatch.class.getName());

    static final long TICK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final Voter voter;
    private final long limitNanos;
    private final Consumer<String> stop;
    private final Clocks clocks;
    private final Thread watcher;
    private final Thread prober;
    private volatile boolean closed;
    private volatile boolean reported;
    private volatile long appended = -1;
    private volatile long probe;
    private volatile Waiting waiting = Waiting.NOTHING;

    /** @param stop fails stop. It must take no lock, because the stalled work may hold any of them for good. */
    LeaderProgressWatch(String name, Voter voter, long limitNanos, Consumer<String> stop) {
        this.voter = Objects.requireNonNull(voter, "voter");
        this.limitNanos = limitNanos;
        this.stop = Objects.requireNonNull(stop, "stop");
        this.clocks = new Clocks(limitNanos);
        this.watcher = Thread.ofPlatform().daemon().name("hisardb-progress-" + name).unstarted(this::watch);
        this.prober = Thread.ofPlatform().daemon().name("hisardb-progress-probe-" + name).unstarted(this::probe);
    }

    void start() {
        prober.start();
        watcher.start();
    }

    Map<Stall, Long> longestMillis() {
        return clocks.longestMillis();
    }

    private void watch() {
        try {
            // Built once now: the first use of code may read it from a disk that hangs by the time it is needed.
            new FailStop.Report(reason(Stall.APPLY, sample()), null);
        } catch (Throwable failure) {
            failed(failure);
        }
        long at = System.nanoTime();
        while (!closed) {
            LockSupport.parkNanos(TICK_NANOS);
            try {
                long now = System.nanoTime();
                var sample = sample();
                // A longer tick means that this process did not run, and then nothing else in it could make progress.
                var stall = clocks.observe(sample, Math.min(now - at, 2 * TICK_NANOS));
                at = now;
                if (stall != null && !closed) {
                    stop.accept(reason(stall, sample));
                    return;
                }
            } catch (Throwable failure) {
                // A watch that ends unseen protects nobody: out of memory, for example, may pass.
                failed(failure);
            }
        }
    }

    private Sample sample() {
        return new Sample(voter.leads(), voter.term(), voter.committed(), voter.applied(), voter.flushed(), appended,
                probe, waiting);
    }

    private String reason(Stall stall, Sample sample) {
        return "A leader made no progress for " + TimeUnit.NANOSECONDS.toMillis(limitNanos) + " ms: "
                + stall.description + " (term " + sample.term() + ", applied " + sample.applied() + ", committed "
                + sample.committed() + ", flushed " + sample.flushed() + ", appended " + sample.appended() + ")";
    }

    /** Logs the first failure only, on a thread of its own: neither a flood nor a console that hangs may stop the watch. */
    private void failed(Throwable failure) {
        try {
            if (!reported) {
                Thread.ofPlatform().daemon().name("hisardb-progress-report").start(() -> LOG.log(
                        System.Logger.Level.WARNING, "The leader progress watch goes on after a failure", failure));
                // Only now: without memory or threads, the next failure is reported instead.
                reported = true;
            }
        } catch (Throwable unreported) {
            // Going on matters more than the message.
        }
    }

    private void probe() {
        while (!closed) {
            probe++;
            try {
                waiting = Waiting.LOG;
                appended = voter.appended();
                waiting = Waiting.ADMISSION;
                voter.passAdmission();
            } catch (RuntimeException closing) {
                // The log refuses reads once it closes. The next round, if any, tries again.
                appended = -1;
            } catch (Error failure) {
                failed(failure);
            } finally {
                waiting = Waiting.NOTHING;
            }
            LockSupport.parkNanos(TICK_NANOS);
        }
    }

    /** Ends both threads without waiting for them: one of them may wait for the stalled work. */
    @Override
    public void close() {
        closed = true;
        LockSupport.unpark(watcher);
        LockSupport.unpark(prober);
    }
}
