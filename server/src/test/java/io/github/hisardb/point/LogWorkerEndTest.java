package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class LogWorkerEndTest {
    private static final String MEMBER = "test@group-A123456789AB";

    private final AtomicBoolean open = new AtomicBoolean(true);
    private final CountDownLatch release = new CountDownLatch(1);

    @Test
    void aWorkerThatEndsRightAfterTheLogClosedIsAccepted() throws Exception {
        worker();
        var end = LogWorkerEnd.of(open::get, MEMBER, null);
        after(200, () -> open.set(false));
        after(700, release::countDown);
        end.await(in(10));
    }

    @Test
    void aWorkerThatOutlivedTheWaitIsRefusedAlthoughItEnded() throws Exception {
        worker();
        var end = LogWorkerEnd.of(open::get, MEMBER, null);
        open.set(false);
        after(3_300, release::countDown);
        assertThrows(IOException.class, () -> end.await(in(10)));
    }

    @Test
    void aLogThatWasClosedEarlierCountsFromTheLastTimeItWasOpen() throws Exception {
        open.set(false);
        LogWorkerEnd.of(open::get, MEMBER, System.nanoTime()).await(in(10));
        var late = LogWorkerEnd.of(open::get, MEMBER, System.nanoTime() - LogWorkerEnd.RATIS_WAIT_NANOS);
        assertThrows(IOException.class, () -> late.await(in(10)));
        assertThrows(IOException.class, () -> LogWorkerEnd.of(open::get, MEMBER, null));
    }

    @Test
    void aMissingWorkerOfAnOpenLogIsRefused() {
        assertThrows(IOException.class, () -> LogWorkerEnd.of(open::get, MEMBER, null));
    }

    @Test
    void aLogThatStaysOpenEndsTheWait() throws Exception {
        worker();
        var end = LogWorkerEnd.of(open::get, MEMBER, null);
        assertThrows(TimeoutException.class, () -> end.await(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100)));
        release.countDown();
    }

    private void worker() {
        Thread.ofPlatform().daemon().name(MEMBER + "-SegmentedRaftLogWorker").start(() -> {
            try {
                release.await();
            } catch (InterruptedException ended) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static void after(long millis, Runnable action) {
        Thread.ofPlatform().daemon().start(() -> {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException ended) {
                return;
            }
            action.run();
        });
    }

    private static long in(int seconds) {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    }
}
