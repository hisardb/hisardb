package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** M1-57: the log closes while the thread that evicts its cache waits for the log's lock. */
@Timeout(60)
class RaftLogCloseTest {
    @TempDir
    Path directory;

    @Test
    void aLogClosesWhileItsCacheEvictionWaitsForTheLock() throws Exception {
        Path raft = RaftLogTruncationTest.groupDirectory(directory);
        FirstStart.format(directory, RaftLogTruncationTest.GROUP);
        Files.writeString(raft.resolve("current").resolve("raft-meta"), "term=1000000\nvotedFor=\n");
        var properties = new RaftProperties();
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("64KB"));
        RaftServerConfigKeys.Log.setSegmentCacheNumMax(properties, 1);
        try (var storage = RaftLogTruncationTest.storage(raft)) {
            var log = RaftLogTruncationTest.log(storage, new BaseStateMachine(), properties);
            var closed = new CompletableFuture<Void>();
            // A thread of its own, which stays behind if the close never ends. It keeps the lock from the first roll on,
            // so the eviction that the rolls ask for has to wait. close() takes the lock again.
            var closer = Thread.ofPlatform().daemon().start(() -> {
                try (var lock = log.writeLock()) {
                    for (long index = 0; index < 200; index++) {
                        log.appendEntry(RaftLogTruncationTest.entry(index, 1));
                    }
                    while (!evictionWaits()) {
                        TimeUnit.MILLISECONDS.sleep(1);
                    }
                    log.close();
                    closed.complete(null);
                } catch (Exception failure) {
                    closed.completeExceptionally(failure);
                }
            });
            assertTrue(closer.join(java.time.Duration.ofSeconds(20)), "the log closes: "
                    + Arrays.toString(closer.getStackTrace()));
            closed.get();
            assertFalse(evictionWaits(), "the eviction has ended");
        }
    }

    private static boolean evictionWaits() {
        return Thread.getAllStackTraces().entrySet().stream()
                .anyMatch(thread -> thread.getKey().getName().contains("-cacheEviction-")
                        && thread.getKey().getState() != Thread.State.RUNNABLE
                        && Arrays.stream(thread.getValue()).anyMatch(frame -> frame.getMethodName().equals("checkAndEvictCache")));
    }
}
