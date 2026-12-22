package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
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

    /** A failed sync at 1 must reach the install marker at 0 even though the worker already wrote entry 1. */
    @Test
    void anOlderInstallCannotHideAFailedWrite() throws Exception {
        var failure = new IOException("injected flush failure");
        var data = new StateMachine.DataApi() {
            @Override
            public CompletableFuture<Void> flush(long index) {
                return index == 0 ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(failure);
            }
        };
        var machine = new BaseStateMachine() {
            @Override
            public DataApi data() {
                return data;
            }
        };
        var closed = new CompletableFuture<Thread>();
        var division = (RaftServer.Division) Proxy.newProxyInstance(RaftServer.Division.class.getClassLoader(),
                new Class<?>[] {RaftServer.Division.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getStateMachine" -> machine;
                    case "getId" -> RaftPeerId.valueOf("test");
                    case "close" -> {
                        closed.complete(Thread.currentThread());
                        yield null;
                    }
                    default -> throw new AssertionError(method);
                });
        try (var storage = storage(RaftStorage.StartupOption.FORMAT); var log = log(storage, -1, machine, division)) {
            append(log, 0);
            var write = log.appendEntry(entry(1));
            assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
            assertEquals(0, log.getFlushIndex());
            var error = assertThrows(IllegalStateException.class, () -> log.onSnapshotInstalled(0));
            Throwable root = error;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            assertEquals(failure, root);
            assertEquals(0, log.getFlushIndex());
            assertFalse(Thread.currentThread() == closed.get(10, TimeUnit.SECONDS));
        }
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
        return log(storage, snapshot, null);
    }

    private static SegmentedRaftLog log(RaftStorage storage, long snapshot, StateMachine machine) throws Exception {
        return log(storage, snapshot, machine, null);
    }

    private static SegmentedRaftLog log(RaftStorage storage, long snapshot, StateMachine machine,
            RaftServer.Division division) throws Exception {
        var properties = new RaftProperties();
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        var builder = SegmentedRaftLog.newBuilder()
                .setMemberId(RaftGroupMemberId.valueOf(RaftPeerId.valueOf("test"), RaftGroupId.randomId()))
                .setNotifyTruncatedLogEntry(entry -> {}).setGetTransactionContext((entry, create) -> null)
                .setSubmitUpdateCommitEvent(() -> {}).setStateMachine(machine).setStorage(storage).setSnapshotIndexSupplier(() -> snapshot)
                .setProperties(properties);
        if (division != null) {
            builder.setServer(division);
        }
        var log = builder.build();
        log.open(snapshot, null);
        return log;
    }
}
