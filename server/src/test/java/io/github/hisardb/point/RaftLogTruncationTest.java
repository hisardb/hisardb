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
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * M1-43: the patched Ratis log can be opened again wherever its worker stopped while it cut the tail off the log, and
 * then takes the entries that replace the tail. The log has the closed segments 0-4 and 5-9 and an open one from 10. The
 * log is a voter's, and each time it opens again, it goes through what the start of a voter does (M1-51).
 */
@Timeout(60)
class RaftLogTruncationTest {
    static final long LAST = 14;
    static final RaftGroup GROUP = RaftGroup.valueOf(RaftGroupId.randomId(),
            RaftPeer.newBuilder().setId("test").setAddress("127.0.0.1:1").build());
    static final com.google.protobuf.ByteString INCARNATION = com.google.protobuf.ByteString.copyFrom(
            new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});
    /** An entry with it is larger than a block of the file system. */
    private static final com.google.protobuf.ByteString LARGE = com.google.protobuf.ByteString.copyFromUtf8(
            "value".repeat(2_000));

    /**
     * Where the truncation of the log at {@code index} stops, and the segments that this leaves. The worker stops at a
     * file that it is about to create, or at one that it is about to delete and does not find.
     */
    enum Stop {
        AFTER_THE_FIRST_DELETION(3, "-log_5-9", List.of("log_0-4", "log_5-9")),
        BEFORE_THE_SEGMENT_OPENS(7, "log_inprogress_5", List.of("log_0-4", "log_5-9")),
        BEFORE_THE_COPY(7, "log_inprogress_5.copy", List.of("log_0-4", "log_inprogress_5")),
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

        void place(Path current) throws Exception {
            if (obstacle != null && obstacle.startsWith("-")) {
                Files.move(current.resolve(obstacle.substring(1)), current.resolve("moved-away"));
            } else if (obstacle != null) {
                Files.createFile(current.resolve(obstacle));
            }
        }

        /** After a power loss the directory may have forgotten the obstacle already. */
        void remove(Path current) throws Exception {
            if (obstacle != null && obstacle.startsWith("-")) {
                if (Files.exists(current.resolve("moved-away"))) {
                    Files.move(current.resolve("moved-away"), current.resolve(obstacle.substring(1)));
                }
            } else if (obstacle != null) {
                Files.deleteIfExists(current.resolve(obstacle));
            }
        }

        /** Whether the segment that holds the index still has the entries from there on. */
        boolean whole() {
            return this == AFTER_THE_FIRST_DELETION || this == BEFORE_THE_SEGMENT_OPENS || this == BEFORE_THE_COPY;
        }
    }

    @TempDir
    Path directory;

    @ParameterizedTest
    @EnumSource(Stop.class)
    void theLogOpensAgainWhereverTheTruncationStopped(Stop stop) throws Exception {
        Path raft = groupDirectory(directory);
        write(raft);
        truncate(raft, stop);
        stop.remove(raft.resolve("current"));
        assertEquals(stop.left, segments(raft));
        requireUsable(raft, stop);
    }

    /** The Raft directory of the group for a voter in the given directory. The methods below take it. */
    static Path groupDirectory(Path voter) {
        return voter.resolve("raft").resolve(GROUP.getGroupId().getUuid().toString());
    }

    static void write(Path raft) throws Exception {
        FirstStart.format(raft.getParent().getParent(), GROUP);
        Files.writeString(raft.resolve("current").resolve("raft-meta"), "term=9\nvotedFor=\n");
        try (var storage = storage(raft);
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
        try (var storage = storage(raft); var log = log(storage, machine)) {
            stop.place(raft.resolve("current"));
            var writes = log.append(List.of(entry(stop.index, 9)));
            if (stop.obstacle == null) {
                writes.getLast().get(10, TimeUnit.SECONDS);
            } else {
                assertTrue(failed.await(10, TimeUnit.SECONDS), "the worker stops at the obstacle");
                assertTrue(log.getFlushIndex() < stop.index, "nothing from " + stop.index
                        + " on is flushed after a truncation that failed (M1-53): " + log.getFlushIndex());
            }
        }
    }

    static List<String> segments(Path raft) throws Exception {
        try (var files = Files.list(raft.resolve("current"))) {
            return files.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("log_")
                    && !name.endsWith(RatisLogRecovery.COPY_SUFFIX)).sorted()
                    .toList();
        }
    }

    /** The entries before the index are all there, and the log takes the new entry at the index. */
    static void requireUsable(Path raft, Stop stop) throws Exception {
        start(raft);
        try (var storage = storage(raft);
                var log = log(storage, new BaseStateMachine())) {
            requirePrefix(log, stop.index);
            if (stop.obstacle != null) {
                assertEquals(stop.whole(), log.getLastEntryTermIndex().getIndex() >= stop.index);
            }
            // Nothing is left to write if the truncation ended.
            for (var write : log.append(List.of(entry(stop.index, 9)))) {
                write.get(10, TimeUnit.SECONDS);
            }
            log.appendEntry(entry(stop.index + 1, 9)).get(10, TimeUnit.SECONDS);
        }
        start(raft);
        try (var storage = storage(raft);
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

    /** What the start of a voter does with its log before Ratis opens it. */
    static RatisLogRecovery.Accepted start(Path raft) throws Exception {
        RatisLogRecovery.syncRetained(raft.getParent(), GROUP);
        RatisLogRecovery.cutTornTail(raft.getParent(), GROUP, SizeInBytes.valueOf("4MB"));
        var accepted = RatisLogRecovery.verify(raft.getParent(), GROUP, INCARNATION, null, SizeInBytes.valueOf("4MB"),
                List.of(), null, List.of(), null);
        RatisLogRecovery.settle(raft.getParent(), GROUP, accepted);
        return accepted;
    }

    static LogEntryProto entry(long index, long term) {
        var entry = LogEntryProto.newBuilder().setTerm(term).setIndex(index);
        if (index == 0) {
            return entry.setConfigurationEntry(RaftConfigurationProto.newBuilder().addAllPeers(
                    GROUP.getPeers().stream().map(RaftPeer::getRaftPeerProto).toList())).build();
        }
        var put = new PointCommand.Put(com.google.protobuf.ByteString.copyFromUtf8("key" + index), LARGE, INCARNATION,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, (int) (term * 1_000 + index)), PointFaultCluster.NOW);
        return entry.setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                .setLogData(ByteString.copyFrom(PointCommandCodec.encode(put).toByteArray()))).build();
    }

    static RaftStorage storage(Path raft) throws Exception {
        var storage = RaftStorage.newBuilder().setDirectory(raft.toFile()).setOption(RaftStorage.StartupOption.RECOVER)
                .setStorageFreeSpaceMin(SizeInBytes.ONE_MB).build();
        storage.initialize();
        return storage;
    }

    static SegmentedRaftLog log(RaftStorage storage, BaseStateMachine machine) throws Exception {
        return log(storage, machine, new RaftProperties());
    }

    static SegmentedRaftLog log(RaftStorage storage, BaseStateMachine machine, RaftProperties properties)
            throws Exception {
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
                .setSnapshotIndexSupplier(() -> -1).setProperties(properties).setServer(server).build();
        log.open(-1, null);
        return log;
    }
}
