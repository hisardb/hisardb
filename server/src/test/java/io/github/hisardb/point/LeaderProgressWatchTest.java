package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.point.LeaderProgressWatch.Clocks;
import io.github.hisardb.point.LeaderProgressWatch.Sample;
import io.github.hisardb.point.LeaderProgressWatch.Stall;
import io.github.hisardb.point.LeaderProgressWatch.Waiting;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** When a leader counts as stalled (ADR 0007, the M1-40 amendment). */
@Timeout(60)
class LeaderProgressWatchTest {
    private final Clocks clocks = new Clocks(10);

    private static Sample leader(long committed, long applied, long flushed, long appended) {
        return new Sample(true, 1, committed, applied, flushed, appended, 0, Waiting.NOTHING);
    }

    private static Sample probing(long probe, Waiting waiting, long applied, long flushed) {
        return new Sample(true, 1, applied, applied, flushed, flushed, probe, waiting);
    }

    @Test
    void committedEntriesThatStayUnappliedReachTheLimit() {
        assertNull(clocks.observe(leader(9, 5, 9, 9), 5));
        assertNull(clocks.observe(leader(9, 5, 9, 9), 5));
        // More commits are no progress of the application.
        assertEquals(Stall.APPLY, clocks.observe(leader(12, 5, 12, 12), 5));
    }

    @Test
    void anyAppliedEntryStartsTheClockAgain() {
        for (int applied = 5; applied < 50; applied++) {
            assertNull(clocks.observe(leader(1_000, applied, 1_000, 1_000), 9), "a long backlog that moves");
        }
    }

    @Test
    void aLeaderWithoutWorkIsNeverStalled() {
        for (int i = 0; i < 100; i++) {
            assertNull(clocks.observe(leader(5, 5, 5, 5), 5));
        }
        // The clock starts with the work, not with the last progress.
        assertNull(clocks.observe(leader(6, 5, 6, 6), 5));
        assertNull(clocks.observe(leader(6, 5, 6, 6), 5));
        assertEquals(Stall.APPLY, clocks.observe(leader(6, 5, 6, 6), 5));
    }

    @Test
    void appendedEntriesThatStayUnflushedReachTheLimit() {
        clocks.observe(leader(5, 5, 5, 6), 5);
        assertNull(clocks.observe(leader(5, 5, 5, 7), 5));
        assertEquals(Stall.LOG, clocks.observe(leader(5, 5, 5, 8), 5));
    }

    @Test
    void aProbeCountsOnlyWhileItWaitsForTheSameLock() {
        for (int probe = 0; probe < 100; probe++) {
            assertNull(clocks.observe(probing(probe, Waiting.ADMISSION, 5, 5), 9), "each wait was short");
        }
        assertNull(clocks.observe(probing(100, Waiting.ADMISSION, 5, 5), 9));
        assertNull(clocks.observe(probing(100, Waiting.ADMISSION, 5, 5), 5));
        // A lock that is busy because entries are applied is no stall.
        assertNull(clocks.observe(probing(100, Waiting.ADMISSION, 6, 6), 9));
        assertNull(clocks.observe(probing(100, Waiting.ADMISSION, 6, 6), 5));
        assertEquals(Stall.ADMISSION, clocks.observe(probing(100, Waiting.ADMISSION, 6, 6), 5));
    }

    @Test
    void aFullLogQueueThatHidesTheLastIndexReachesTheLimit() {
        clocks.observe(probing(1, Waiting.LOG, 5, 5), 5);
        assertNull(clocks.observe(probing(1, Waiting.LOG, 5, 5), 5));
        assertEquals(Stall.LOG, clocks.observe(probing(1, Waiting.LOG, 5, 5), 5));
    }

    @Test
    void onlyALeaderCountsAndANewTermAloneIsNoProgress() {
        for (int i = 0; i < 100; i++) {
            assertNull(clocks.observe(new Sample(false, 1, 9, 5, 9, 9, 0, Waiting.NOTHING), 5));
        }
        assertNull(clocks.observe(new Sample(true, 2, 9, 5, 9, 9, 0, Waiting.NOTHING), 9), "it leads only now");
        assertNull(clocks.observe(new Sample(true, 3, 9, 5, 9, 9, 0, Waiting.NOTHING), 9));
        assertEquals(Stall.APPLY, clocks.observe(new Sample(true, 4, 9, 5, 9, 9, 0, Waiting.NOTHING), 9));
    }

    /** A failure in either thread, such as one for lack of memory, does not end the watch. */
    @Test
    void theWatchOutlivesAFailure() throws Exception {
        var stops = new LinkedBlockingQueue<String>();
        var samples = new java.util.concurrent.atomic.AtomicInteger();
        var probes = new java.util.concurrent.atomic.AtomicInteger();
        var voter = new Fixed(5, 5, 6, 7) {
            @Override
            public long applied() {
                if (samples.incrementAndGet() == 3) {
                    throw new OutOfMemoryError("test");
                }
                return super.applied();
            }

            @Override
            public long appended() {
                if (probes.incrementAndGet() == 1) {
                    throw new OutOfMemoryError("test");
                }
                return super.appended();
            }
        };
        try (var watch = new LeaderProgressWatch("test", voter, TimeUnit.MILLISECONDS.toNanos(500), stops::add)) {
            watch.start();
            String reason = stops.poll(30, TimeUnit.SECONDS);
            assertTrue(reason != null && reason.contains("appended entries wait"), reason);
        }
    }

    private static class Fixed implements LeaderProgressWatch.Voter {
        private final long committed;
        private final long applied;
        private final long flushed;
        private final long appended;

        Fixed(long committed, long applied, long flushed, long appended) {
            this.committed = committed;
            this.applied = applied;
            this.flushed = flushed;
            this.appended = appended;
        }

        @Override
        public boolean leads() {
            return true;
        }

        @Override
        public long term() {
            return 1;
        }

        @Override
        public long committed() {
            return committed;
        }

        @Override
        public long applied() {
            return applied;
        }

        @Override
        public long flushed() {
            return flushed;
        }

        @Override
        public long appended() {
            return appended;
        }

        @Override
        public void passAdmission() {}
    }

    /** The threads: each kind stops the voter once, whatever lock the stalled work holds. */
    @ParameterizedTest
    @EnumSource(Stall.class)
    void theWatchStopsAStalledLeaderOnceWithoutWaitingForIt(Stall stall) throws Exception {
        var blocked = new CountDownLatch(1);
        var stops = new LinkedBlockingQueue<String>();
        var voter = new Fixed(stall == Stall.APPLY ? 6 : 5, 5, 6, 6) {
            @Override
            public long appended() {
                if (stall == Stall.LOG) {
                    await(blocked);
                }
                return 6;
            }

            @Override
            public void passAdmission() {
                if (stall == Stall.ADMISSION) {
                    await(blocked);
                }
            }
        };
        try (var watch = new LeaderProgressWatch("test", voter, TimeUnit.MILLISECONDS.toNanos(500), stops::add)) {
            long began = System.nanoTime();
            watch.start();
            String reason = stops.poll(30, TimeUnit.SECONDS);
            assertTrue(System.nanoTime() - began >= TimeUnit.MILLISECONDS.toNanos(400), "not before the limit");
            assertTrue(reason.startsWith("A leader made no progress for 500 ms: "), reason);
            assertTrue(watch.longestMillis().get(stall) >= 500, watch.longestMillis().toString());
            assertNull(stops.poll(1, TimeUnit.SECONDS), "it stops once");
        } finally {
            blocked.countDown();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
