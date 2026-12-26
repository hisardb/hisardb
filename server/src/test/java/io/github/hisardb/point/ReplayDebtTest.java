package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** ADR 0009 decision C: the debt sample, the leader's admission and the startup check. */
class ReplayDebtTest {
    @TempDir
    Path log;

    private final AtomicLong base = new AtomicLong(-1);
    private final AtomicLong now = new AtomicLong();

    @Test
    void theSampleCountsTheSegmentsThatHoldEntriesAfterTheBase() throws IOException {
        segment("log_1-10", 100);
        segment("log_11-20", 200);
        segment("log_inprogress_21", 50);
        Files.writeString(log.resolve("raft-meta"), "x");
        assertEquals(350, ReplayDebt.sample(log, -1));
        assertEquals(250, ReplayDebt.sample(log, 10), "a segment ending at the base is replayed no more");
        assertEquals(250, ReplayDebt.sample(log, 15), "the segment holding the base counts whole");
        assertEquals(50, ReplayDebt.sample(log, 20), "the open segment always counts");
    }

    @Test
    void putsAreHeldAtTheBoundAndOtherProposalsAtTheBoundPlusTheReadAllowance() throws IOException {
        segment("log_inprogress_1", 900);
        var debt = debt(new ReplayDebt.Limits(1_000, 200, 10));
        debt.admit(1, true, 80);
        assertEquals(990, debt.estimate());
        var held = assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, true, 1));
        assertTrue(held.getMessage().contains("nothing was proposed"));
        assertEquals(990, debt.estimate(), "a rejection reserves nothing");
        debt.admit(1, false, 190);
        assertEquals(1_190, debt.estimate(), "a Delete or a read marker still fits in G");
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, false, 1));
        debt.admitLast(1, 90);
        assertEquals(1_290, debt.estimate(), "the end of the group counts, and nothing holds it");
        debt.release(90);
        debt.release(190);
        assertEquals(990, debt.estimate());
    }

    @Test
    void aNewTermOrANewBaseSamplesAgainBeforeAdmitting() throws IOException {
        segment("log_1-10", 500);
        segment("log_inprogress_11", 400);
        var debt = debt(new ReplayDebt.Limits(1_000, 0, 0));
        debt.admit(1, true, 100);
        assertEquals(1_000, debt.estimate());
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, true, 1));
        // A follower's appends while another node led are only in the files.
        segment("log_inprogress_11", 500);
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(2, true, 1), "the new term's sample holds it");
        assertEquals(1_000, debt.estimate());
        base.set(10);
        debt.admit(2, true, 100);
        assertEquals(600, debt.estimate(), "a published base drops the debt at once");
        now.addAndGet(1_000_000_000L);
        assertEquals(500, debt.refresh(2), "and a stale sample is replaced");
    }

    /** ADR 0009, M1-15: the time a leader is held counts from its first rejection, until a new base or term. */
    @Test
    void theHoldCountsFromTheFirstRejectionUntilANewBaseOrTerm() throws IOException {
        segment("log_1-10", 900);
        segment("log_inprogress_11", 50);
        var debt = debt(new ReplayDebt.Limits(1_000, 0, 0));
        debt.admit(1, true, 50);
        assertEquals(-1, debt.blockedNanos(1), "nothing was rejected yet");
        now.set(5);
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, true, 1));
        now.set(3_000_000_005L);
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, true, 60));
        debt.refresh(1);
        assertEquals(3_000_000_000L, debt.blockedNanos(1), "a new sample does not restart it");
        assertEquals(-1, debt.blockedNanos(2), "another leadership was not held");
        base.set(10);
        assertEquals(-1, debt.blockedNanos(1), "a published base ends it before the next sample");
        debt.refresh(1);
        assertEquals(-1, debt.blockedNanos(1));
        base.set(-1);
        debt.refresh(1);
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, true, 60));
        debt.refresh(2);
        debt.refresh(1);
        assertEquals(-1, debt.blockedNanos(1), "a leadership in between ends it");
    }

    @Test
    void aHandoverRejectsEverythingAndKnowsWhatIsInFlight() throws IOException {
        segment("log_inprogress_1", 0);
        var debt = debt(new ReplayDebt.Limits(1_000, 0, 0));
        debt.admit(1, true, 1);
        debt.admit(1, false, 1);
        assertEquals(2, debt.inFlight());
        debt.hold(true);
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, false, 1));
        assertEquals(2, debt.inFlight());
        assertEquals(-1, debt.blockedNanos(1), "the handover's own rejections do not count as held at the bound");
        debt.settle();
        debt.settle();
        assertEquals(0, debt.inFlight());
        debt.hold(false);
        debt.admit(1, true, 1);
    }

    /** A client must not take the move for a leader that is short of checkpoints. */
    @Test
    void aMoveToThePreferredLeaderHasItsOwnReason() throws IOException {
        segment("log_inprogress_1", 0);
        var debt = debt(new ReplayDebt.Limits(1_000, 0, 0));
        debt.admit(1, true, 1);
        debt.holdForPreferred();
        assertThrows(RatisPointNode.LeadershipMovingException.class, () -> debt.admit(1, false, 1));
        assertEquals(-1, debt.blockedNanos(1));
        debt.hold(true);
        assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, false, 1));
        debt.holdForPreferred();
        debt.hold(false);
        debt.admit(1, true, 1);
    }

    @Test
    void concurrentAdmissionsNeverPassTheBound() throws Exception {
        segment("log_inprogress_1", 0);
        var debt = debt(new ReplayDebt.Limits(10_000, 0, 0));
        var admitted = new AtomicInteger();
        var start = new CountDownLatch(1);
        try (var threads = Executors.newFixedThreadPool(8)) {
            for (int t = 0; t < 8; t++) {
                threads.execute(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < 100; i++) {
                            try {
                                debt.admit(1, true, 70);
                                admitted.incrementAndGet();
                            } catch (ReplayDebt.Backlog held) {
                                // Expected once the bound is reached.
                            }
                        }
                    } catch (InterruptedException | IOException e) {
                        throw new AssertionError(e);
                    }
                });
            }
            start.countDown();
        }
        assertEquals(10_000 / 70, admitted.get());
        assertTrue(debt.estimate() <= 10_000);
    }

    /** M1-39: a directory that does not answer holds the one request that reads it and no other. */
    @Test
    @org.junit.jupiter.api.Timeout(30)
    void aSampleThatDoesNotReturnHoldsUpNoOtherRequest() throws Exception {
        segment("log_inprogress_1", 100);
        var reading = new java.util.concurrent.atomic.AtomicReference<CountDownLatch>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var debt = new ReplayDebt(() -> {
            var hold = reading.getAndSet(null);
            if (hold != null) {
                entered.countDown();
                try {
                    hold.await();
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            }
            return log;
        }, base::get, now::get, new ReplayDebt.Limits(1_000, 0, 0));
        debt.admit(1, true, 10);
        now.addAndGet(2_000_000_000L);
        reading.set(release);
        try (var threads = Executors.newFixedThreadPool(1)) {
            var stuck = threads.submit(() -> {
                debt.admit(1, true, 1);
                return null;
            });
            try {
                entered.await();
                debt.admit(1, true, 200);
                assertEquals(310, debt.estimate(), "the last estimate goes on");
                assertEquals(310, debt.refresh(1), "the report thread does not wait either");
                assertEquals(2, debt.inFlight());
                assertThrows(ReplayDebt.Backlog.class, () -> debt.admit(1, true, 691));
                var unknown = assertThrows(RatisPointNode.UnavailableException.class, () -> debt.admit(2, true, 1));
                assertTrue(unknown.getMessage().contains("nothing was proposed"));
                assertEquals(2, debt.inFlight());
                var watch = Thread.ofPlatform().daemon().start(debt::awaitSampling);
                watch.join(300);
                assertTrue(watch.isAlive(), "the progress watch sees the reading that does not end");
                release.countDown();
                watch.join();
            } finally {
                release.countDown();
            }
            stuck.get();
            debt.awaitSampling();
        }
        assertEquals(100 + 200 + 1, debt.estimate(), "the sample may have missed what was admitted meanwhile");
        debt.admit(2, true, 1);
        assertEquals(101, debt.estimate(), "the new term has a sample of its own");
    }

    @Test
    void theStartupCheckRefusesABoundThatTheReserveCannotReplay() {
        long mib = 1L << 20;
        var defaults = new ReplayDebt.Limits(1024 * mib / 5, 16 * mib, 256);
        ReplayDebt.requireFits(defaults, 1024 * mib, 64 * mib, 4096, 32 * mib, 145 * mib);
        // The fixed bytes of a new generation count too: the same bound with 230 MiB of them no longer fits.
        assertThrows(IllegalArgumentException.class,
                () -> ReplayDebt.requireFits(defaults, 1024 * mib, 64 * mib, 4096, 32 * mib, 230 * mib));
        var refused = assertThrows(IllegalArgumentException.class,
                () -> ReplayDebt.requireFits(defaults, 700 * mib, 64 * mib, 4096, 32 * mib, 0));
        assertTrue(refused.getMessage().startsWith("Replay debt bound exceeds the restart reserve"));
        var lowMark = new ReplayDebt.Limits(40 * mib, 16 * mib, 256);
        var mark = assertThrows(IllegalArgumentException.class,
                () -> ReplayDebt.requireFits(lowMark, 1024 * mib, 64 * mib, 4096, 32 * mib, 0));
        assertTrue(mark.getMessage().contains("request mark"));
    }

    @Test
    void theStartupCheckAdmitsABoundThatFillsTheReserveExactly() {
        long mib = 1L << 20;
        // 2.5 x (200 + 16 + 64 + 4096 x 256 B + 32 MiB) = 782.5 MiB, so 241.5 MiB of F fills 1 GiB exactly.
        var limits = new ReplayDebt.Limits(200 * mib, 16 * mib, 256);
        long fixed = 1024 * mib - (782 * mib + mib / 2);
        ReplayDebt.requireFits(limits, 1024 * mib, 64 * mib, 4096, 32 * mib, fixed);
        assertThrows(IllegalArgumentException.class,
                () -> ReplayDebt.requireFits(limits, 1024 * mib, 64 * mib, 4096, 32 * mib, fixed + 1));
    }

    @Test
    void aNewGenerationTakesItsPreallocatedWalAndManifest() {
        long mib = 1L << 20;
        // RocksDB defaults: a 64 MiB write buffer, so two WAL blocks of 1.1 x 64 MiB, and 4 MiB of MANIFEST.
        assertEquals(2 * (64 * mib + 64 * mib / 10) + 4 * mib, RocksPointStore.fixedGenerationBytes());
    }

    private ReplayDebt debt(ReplayDebt.Limits limits) {
        return new ReplayDebt(() -> log, base::get, now::get, limits);
    }

    private void segment(String name, int bytes) throws IOException {
        Files.write(log.resolve(name), new byte[bytes]);
    }
}
