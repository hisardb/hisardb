package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.raftlog.RaftLogIOException;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What the patched Ratis log does when a checkpoint is installed at an index below, at or above its end (M1-30). */
@Timeout(60)
class RaftLogInstallTest {
    private static final long END = 20;

    @TempDir
    Path directory;

    /**
     * Entries accepted before the install can extend the log beyond the installed index while the install runs. The next
     * entry must follow them, be flushed, and still be there after a restart.
     */
    @ParameterizedTest
    @ValueSource(longs = {5, END, 30})
    void theLogGoesOnAfterAnInstall(long installed) throws Exception {
        long next = Math.max(END, installed) + 1;
        try (var storage = storage(RaftStorage.StartupOption.FORMAT); var log = log(storage, -1)) {
            for (long index = 0; index <= END; index++) {
                append(log, index);
            }
            log.onSnapshotInstalled(installed).get(10, TimeUnit.SECONDS);
            assertEquals(next - 1, log.getFlushIndex());
            append(log, next);
            assertEquals(next, log.getFlushIndex());
        }
        try (var storage = storage(RaftStorage.StartupOption.RECOVER); var log = log(storage, installed)) {
            assertEquals(next, log.getLastEntryTermIndex().getIndex());
            for (long index = Math.max(installed + 1, log.getStartIndex()); index <= next; index++) {
                assertEquals(index, log.get(index).getIndex());
            }
        }
    }

    /** Writes that wait in the worker's queue when the install ends are written, and their futures complete. */
    @Test
    void queuedWritesCompleteWhenAnInstallEnds() throws Exception {
        var held = new CompletableFuture<Void>();
        var data = new StateMachine.DataApi() {
            @Override
            public CompletableFuture<Void> flush(long index) {
                return index == 0 ? CompletableFuture.completedFuture(null) : held;
            }
        };
        var machine = new BaseStateMachine() {
            @Override
            public DataApi data() {
                return data;
            }
        };
        try (var storage = storage(RaftStorage.StartupOption.FORMAT); var log = log(storage, -1, machine)) {
            append(log, 0);
            var writes = new ArrayList<CompletableFuture<Long>>();
            for (long index = 1; index <= 200; index++) {
                writes.add(log.appendEntry(entry(index)));
            }
            var install = CompletableFuture.supplyAsync(() -> log.onSnapshotInstalled(100));
            assertThrows(TimeoutException.class, () -> install.get(500, TimeUnit.MILLISECONDS), "the install waits");
            assertFalse(writes.getLast().isDone());
            held.complete(null);
            install.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
            for (var write : writes) {
                write.get(10, TimeUnit.SECONDS);
            }
            assertEquals(200, log.getFlushIndex());
        }
    }

    /**
     * A write that failed before the install must fail the install too, also when the log ends above the installed index
     * and whatever the kind of failure. Otherwise the flush index would move over an entry that was never synced, or,
     * after an {@link Error} that ended the worker, the install would wait for good.
     */
    @ParameterizedTest
    @ValueSource(classes = {IOException.class, IllegalStateException.class, OutOfMemoryError.class})
    void anInstallBelowAFailedWriteFailsAndClosesTheServer(Class<? extends Throwable> kind) throws Exception {
        var failure = kind.getConstructor(String.class).newInstance("injected");
        var reached = new CountDownLatch(1);
        var data = new StateMachine.DataApi() {
            @Override
            public CompletableFuture<Void> flush(long index) {
                if (index < 2) {
                    return CompletableFuture.completedFuture(null);
                }
                reached.countDown();
                if (failure instanceof RuntimeException unchecked) {
                    throw unchecked;
                }
                if (failure instanceof Error error) {
                    throw error;
                }
                return CompletableFuture.failedFuture(failure);
            }
        };
        var machine = new BaseStateMachine() {
            @Override
            public DataApi data() {
                return data;
            }
        };
        var closers = new LinkedBlockingQueue<Thread>();
        try (var storage = storage(RaftStorage.StartupOption.FORMAT);
                var log = log(storage, -1, machine, division(machine, closers))) {
            append(log, 0);
            append(log, 1);
            var write = log.appendEntry(entry(2));
            assertTrue(reached.await(10, TimeUnit.SECONDS));
            var refused = assertTimeoutPreemptively(Duration.ofSeconds(20),
                    () -> assertThrows(IllegalStateException.class, () -> log.onSnapshotInstalled(1)));
            assertEquals(1, log.getFlushIndex(), "the entry that was not synced does not count as flushed");
            assertFalse(write.isDone() && !write.isCompletedExceptionally(), "the failed write is not acknowledged");
            if (!(failure instanceof Error)) {
                assertTrue(causes(refused).contains(failure), "the first failure is the reported cause: " + refused);
            }
            awaitCloseByAnotherThread(closers);
        }
    }

    /** A truncation that fails with an unchecked exception leaves both indexes at the old end, and the write after it unrun. */
    @Test
    void anInstallAfterAFailedTruncationFails() throws Exception {
        var machine = new BaseStateMachine();
        var closers = new LinkedBlockingQueue<Thread>();
        try (var storage = storage(RaftStorage.StartupOption.FORMAT);
                var log = log(storage, -1, machine, division(machine, closers))) {
            for (long index = 0; index <= 5; index++) {
                append(log, index);
            }
            // The truncation refuses to rename the segment over this file.
            Files.createFile(storage.getStorageDir().getCurrentDir().toPath().resolve("log_0-2"));
            var conflicting = log.append(List.of(entry(3).toBuilder().setTerm(2).build()));
            var refused = assertThrows(IllegalStateException.class, () -> log.onSnapshotInstalled(1));
            assertTrue(causes(refused).stream().anyMatch(cause -> cause instanceof RaftLogIOException), refused.toString());
            assertTrue(conflicting.stream().noneMatch(write -> write.isDone() && !write.isCompletedExceptionally()),
                    "the write that never ran is not acknowledged");
            awaitCloseByAnotherThread(closers);
        }
    }

    private static void awaitCloseByAnotherThread(LinkedBlockingQueue<Thread> closers) throws InterruptedException {
        Thread closer;
        do {
            closer = closers.poll(10, TimeUnit.SECONDS);
            assertNotNull(closer, "the server is closed");
        } while (!closer.getName().endsWith("-close"));
        assertNotSame(Thread.currentThread(), closer, "the caller holds the server's monitor");
    }

    private static List<Throwable> causes(Throwable failure) {
        return Stream.iterate(failure, Objects::nonNull, Throwable::getCause).toList();
    }

    /** A server that only notes which threads close it. */
    private static RaftServer.Division division(StateMachine machine, Queue<Thread> closers) {
        return (RaftServer.Division) Proxy.newProxyInstance(RaftLogInstallTest.class.getClassLoader(),
                new Class<?>[] {RaftServer.Division.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getStateMachine" -> machine;
                    case "getId" -> RaftPeerId.valueOf("test");
                    case "close" -> {
                        closers.add(Thread.currentThread());
                        yield null;
                    }
                    default -> throw new UnsupportedOperationException(method.toString());
                });
    }

    private static void append(SegmentedRaftLog log, long index) throws Exception {
        log.appendEntry(entry(index)).get(10, TimeUnit.SECONDS);
    }

    private static LogEntryProto entry(long index) {
        return LogEntryProto.newBuilder().setTerm(1).setIndex(index)
                .setMetadataEntry(org.apache.ratis.proto.RaftProtos.MetadataProto.newBuilder().setCommitIndex(index))
                .build();
    }

    private RaftStorage storage(RaftStorage.StartupOption option) throws Exception {
        var storage = RaftStorage.newBuilder().setDirectory(directory.resolve("raft").toFile()).setOption(option)
                .setStorageFreeSpaceMin(SizeInBytes.ONE_MB).build();
        storage.initialize();
        return storage;
    }

    private static SegmentedRaftLog log(RaftStorage storage, long snapshot) throws Exception {
        return log(storage, snapshot, null, null);
    }

    private static SegmentedRaftLog log(RaftStorage storage, long snapshot, StateMachine machine) throws Exception {
        return log(storage, snapshot, machine, null);
    }

    private static SegmentedRaftLog log(RaftStorage storage, long snapshot, StateMachine machine,
            RaftServer.Division server) throws Exception {
        var properties = new RaftProperties();
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        var builder = SegmentedRaftLog.newBuilder()
                .setMemberId(RaftGroupMemberId.valueOf(RaftPeerId.valueOf("test"), RaftGroupId.randomId()))
                .setNotifyTruncatedLogEntry(entry -> {}).setGetTransactionContext((entry, create) -> null)
                .setSubmitUpdateCommitEvent(() -> {}).setStateMachine(machine).setStorage(storage).setSnapshotIndexSupplier(() -> snapshot)
                .setProperties(properties);
        if (server != null) {
            builder.setServer(server);
        }
        var log = builder.build();
        LogMarks.accept(storage.getStorageDir().getRoot().toPath(), snapshot);
        log.open(snapshot, null);
        return log;
    }
}
