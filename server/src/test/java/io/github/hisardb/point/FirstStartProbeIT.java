package io.github.hisardb.point;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Temporary: repeats two tests that failed once each, with a thread dump when the first one is slow. */
class FirstStartProbeIT {
    @TempDir
    Path directory;

    @RepeatedTest(60)
    @Timeout(180)
    void segmentHeader() throws Exception {
        long started = System.nanoTime();
        var watch = Thread.ofPlatform().daemon().start(() -> {
            try {
                for (int at : new int[] {40, 20, 60}) {
                    TimeUnit.SECONDS.sleep(at);
                    System.out.println("PROBE slow after " + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started));
                    var dump = new ProcessBuilder("jstack", "-l", "" + ProcessHandle.current().pid())
                            .redirectErrorStream(true).start();
                    System.out.println(new String(dump.getInputStream().readAllBytes()).replace("\n", "\nPROBE| "));
                }
            } catch (Exception ended) {
                // The round is over.
            }
        });
        try {
            var test = new PointFirstStartIT();
            test.directory = Files.createDirectories(directory.resolve("round"));
            test.aVoterStoppedBeforeItsNextSegmentHadAHeaderRestarts();
        } finally {
            watch.interrupt();
            System.out.println("PROBE round took " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) + " ms");
        }
    }

    @RepeatedTest(60)
    @Timeout(180)
    void killedWhileItsStoreOpens() throws Exception {
        PointFirstStartIT.killAndStartAgain(directory, null, "points/CURRENT");
    }
}
