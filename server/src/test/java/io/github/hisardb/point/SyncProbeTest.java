package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class SyncProbeTest {
    @TempDir
    Path directory;

    @Test
    @Timeout(30)
    void measuresAndRemovesItsFile() throws Exception {
        try (var probe = new SyncProbe(directory)) {
            long nanos = probe.longestNanos(Duration.ofSeconds(20));
            assertTrue(nanos > 0 && nanos < SyncProbe.TOO_SLOW);
        }
        try (var left = Files.list(directory)) {
            assertEquals(0, left.count());
        }
    }

    /** A stalled volume answers nobody in time and holds one thread, however often it is asked. */
    @Test
    @Timeout(30)
    void aStalledProbeHoldsNoCallerAndIsShared() throws Exception {
        var release = new CountDownLatch(1);
        var started = new AtomicInteger();
        try (var probe = new SyncProbe(directory)) {
            probe.onMeasured(measured -> {
                started.incrementAndGet();
                try {
                    release.await();
                } catch (InterruptedException closing) {
                    throw new IllegalStateException(closing);
                }
                return 7;
            });
            // The first one also waits for the real writes.
            assertEquals(SyncProbe.TOO_SLOW, probe.longestNanos(Duration.ofSeconds(1)));
            assertEquals(SyncProbe.TOO_SLOW, probe.longestNanos(Duration.ofMillis(20)));
            assertEquals(1, started.get());
            release.countDown();
            assertEquals(7, probe.longestNanos(Duration.ofSeconds(20)));
        }
    }

    @Test
    @Timeout(30)
    void reportsAFailureAndRefusesAfterTheClose() throws Exception {
        var probe = new SyncProbe(directory.resolve("missing"));
        assertThrows(IOException.class, () -> probe.longestNanos(Duration.ofSeconds(20)));
        probe.close();
        assertThrows(IOException.class, () -> probe.longestNanos(Duration.ofSeconds(20)));
    }
}
