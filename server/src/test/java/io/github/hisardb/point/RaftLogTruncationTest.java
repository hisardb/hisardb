package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.MetadataProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * M1-43: the patched Ratis log can be opened again wherever its worker stopped while it cut the tail off the log, and
 * then takes the entries that replace the tail. The log has the closed segments 0-4 and 5-9 and an open one from 10.
 */
@Timeout(60)
class RaftLogTruncationTest {
    private static final long LAST = 14;

    /** Where the truncation of the log at {@code index} stops, and the files that this leaves. */
    enum Stop {
        BEFORE_THE_SEGMENT_OPENS(7, "log_inprogress_5", List.of("log_0-4", "log_5-9")),
        AFTER_THE_SEGMENT_IS_SHORTER(7, "log_5-6", List.of("log_0-4", "log_inprogress_5")),
        AFTER_THE_FIRST_SEGMENT_IS_SHORTER(3, "log_0-2", List.of("log_inprogress_0")),
        AFTER_THE_OPEN_SEGMENT_IS_SHORTER(12, "log_10-11", List.of("log_0-4", "log_5-9", "log_inprogress_10")),
        NOT_AT_ALL(7, null, List.of("log_0-4", "log_5-6", "log_inprogress_7")),
        NOT_AT_ALL_BETWEEN_SEGMENTS(5, null, List.of("log_0-4", "log_inprogress_5"));

        final long index;
        final String obstacle;
        final List<String> left;

        Stop(long index, String obstacle, List<String> left) {
            this.index = index;
            this.obstacle = obstacle;
            this.left = left;
        }
    }

    @TempDir
    Path directory;

    @ParameterizedTest
    @EnumSource(Stop.class)
    void theLogOpensAgainWhereverTheTruncationStopped(Stop stop) throws Exception {
        Path raft = directory.resolve("raft");
        write(raft);
        truncate(raft, stop);
        if (stop.obstacle != null) {
            Files.delete(raft.resolve("current").resolve(stop.obstacle));
        }
        assertEquals(stop.left, segments(raft));
        requireUsable(raft, stop);
    }

    /** The one state that no obstacle can produce: the segment has its new name and still all its entries. */
    @Test
    void theLogOpensAgainWithARenamedSegmentThatIsStillWhole() throws Exception {
        Path raft = directory.resolve("raft");
        write(raft);
        Path current = raft.resolve("current");
        Files.delete(current.resolve("log_inprogress_10"));
        Files.move(current.resolve("log_5-9"), current.resolve("log_inprogress_5"));
        requireUsable(raft, Stop.BEFORE_THE_SEGMENT_OPENS);
    }

    static void write(Path raft) throws Exception {
        try (var storage = storage(raft, RaftStorage.StartupOption.FORMAT);
                var log = log(storage, new BaseStateMachine())) {
            for (long index = 0; index <= LAST; index++) {
                log.appendEntry(entry(index, 1 + index / 5)).get(10, TimeUnit.SECONDS);
            }
        }
    }

    /** Replaces the entry at the stop's index, and either ends or stops at the obstacle, which stays. */
    static void truncate(Path raft, Stop stop) throws Exception {
        var failed = new CountDownLatch(1);
        var machine = new BaseStateMachine() {
            @Override
            public void notifyLogFailed(Throwable cause, LogEntryProto entry) {
                failed.countDown();
            }
        };
        try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER); var log = log(storage, machine)) {
            if (stop.obstacle != null) {
                Files.createFile(raft.resolve("current").resolve(stop.obstacle));
            }
            var writes = log.append(List.of(entry(stop.index, 9)));
            if (stop.obstacle == null) {
                writes.getLast().get(10, TimeUnit.SECONDS);
            } else {
                assertTrue(failed.await(10, TimeUnit.SECONDS), "the worker stops at the obstacle");
            }
        }
    }

    static List<String> segments(Path raft) throws Exception {
        try (var files = Files.list(raft.resolve("current"))) {
            return files.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("log_")).sorted()
                    .toList();
        }
    }

    /** The entries before the index are all there, and the log takes the new entry at the index. */
    static void requireUsable(Path raft, Stop stop) throws Exception {
        try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER);
                var log = log(storage, new BaseStateMachine())) {
            requirePrefix(log, stop.index);
            // Nothing is left to write if the truncation ended.
            for (var write : log.append(List.of(entry(stop.index, 9)))) {
                write.get(10, TimeUnit.SECONDS);
            }
            log.appendEntry(entry(stop.index + 1, 9)).get(10, TimeUnit.SECONDS);
        }
        try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER);
                var log = log(storage, new BaseStateMachine())) {
            requirePrefix(log, stop.index);
            assertEquals(entry(stop.index, 9), log.get(stop.index));
            assertEquals(entry(stop.index + 1, 9), log.get(stop.index + 1));
            assertEquals(stop.index + 1, log.getLastEntryTermIndex().getIndex());
        }
    }

    private static void requirePrefix(SegmentedRaftLog log, long end) throws Exception {
        var expected = new TreeMap<Long, LogEntryProto>();
        var actual = new TreeMap<Long, LogEntryProto>();
        for (long index = 0; index < end; index++) {
            expected.put(index, entry(index, 1 + index / 5));
            actual.put(index, log.get(index));
        }
        assertEquals(expected, actual);
    }

    private static LogEntryProto entry(long index, long term) {
        return LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                .setMetadataEntry(MetadataProto.newBuilder().setCommitIndex(index)).build();
    }

    private static RaftStorage storage(Path raft, RaftStorage.StartupOption option) throws Exception {
        var storage = RaftStorage.newBuilder().setDirectory(raft.toFile()).setOption(option)
                .setStorageFreeSpaceMin(SizeInBytes.ONE_MB).build();
        storage.initialize();
        return storage;
    }

    private static SegmentedRaftLog log(RaftStorage storage, BaseStateMachine machine) throws Exception {
        var server = (RaftServer.Division) Proxy.newProxyInstance(RaftLogTruncationTest.class.getClassLoader(),
                new Class<?>[] {RaftServer.Division.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getStateMachine" -> machine;
                    case "getId" -> RaftPeerId.valueOf("test");
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.toString());
                });
        var log = SegmentedRaftLog.newBuilder()
                .setMemberId(RaftGroupMemberId.valueOf(RaftPeerId.valueOf("test"), RaftGroupId.randomId()))
                .setNotifyTruncatedLogEntry(entry -> {}).setGetTransactionContext((entry, create) -> null)
                .setSubmitUpdateCommitEvent(() -> {}).setStateMachine(machine).setStorage(storage)
                .setSnapshotIndexSupplier(() -> -1).setProperties(new RaftProperties()).setServer(server).build();
        log.open(-1, null);
        return log;
    }
}
