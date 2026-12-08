package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.AppendEntriesReplyProto;
import org.apache.ratis.proto.RaftProtos.AppendEntriesReplyProto.AppendResult;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftGroupIdProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.proto.RaftProtos.TermIndexProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A Ratis follower acknowledges and commits only entries it holds durably with the leader's terms (M1-05).
 *
 * <p>Ratis 3.2.1 skips an append whose start index matches one still in flight and replies as if it had written every
 * entry of the request. The patched {@code RaftServerImpl} of the {@code hisardb-ratis-server} module reports only the
 * prefix of the request that the log holds with the same terms and has flushed. Each case drives one real follower
 * directly: request A (entries 0..2 of term 1) is held at its log flush while request B arrives, and B's leader reports
 * B's entries as committed. The checks look past the reply: the follower's flush index when the reply completed, the
 * term and content of every acknowledged and committed entry after a restart from disk, and the next heartbeat at the
 * acknowledged position. See docs/research/2026-12-08-ratis-skipped-append.md.
 */
class RatisAppendAcknowledgementTest {
    private static final ByteString CLIENT = ClientId.randomId().toByteString();

    enum Overlap {
        /** B repeats A's start index with one entry more. Unpatched, the reply acknowledges index 3. */
        LONGER(1, 3, true),
        /** B resends A. The reply must wait for A's flush. */
        EQUAL(1, 2, true),
        /** B comes from the next leader with other entries at the same indexes. Unpatched, term 1 entries commit. */
        NEWER(2, 3, true),
        /** B arrives after A completed: every entry of B is written and acknowledged. */
        AFTER(1, 3, false);

        final long term;
        final long last;
        final boolean whileInFlight;

        Overlap(long term, long last, boolean whileInFlight) {
            this.term = term;
            this.last = last;
            this.whileInFlight = whileInFlight;
        }
    }

    @ParameterizedTest
    @EnumSource(Overlap.class)
    @Timeout(60)
    void aFollowerAcknowledgesAndCommitsOnlyWhatItHoldsDurably(Overlap overlap, @TempDir Path directory)
            throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer first = peer("first");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, first, next);
        RaftPeer leaderOfB = overlap.term == 1 ? first : next;
        RaftProperties properties = properties(directory, follower);

        var stateMachine = new HeldFlushStateMachine();
        AppendEntriesReplyProto reply;
        long flushedAtReply;
        AppendEntriesReplyProto heartbeat;
        long committed;
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            stateMachine.holdNext = overlap.whileInFlight;
            var a = appendWhenReady(server, request(group, first, follower, 1, 1, null, 2, -1));
            if (overlap.whileInFlight) {
                assertTrue(stateMachine.flushHeld.await(20, TimeUnit.SECONDS), "A reaches its flush");
            } else {
                a.get(20, TimeUnit.SECONDS);
            }
            var flushed = new AtomicLong(Long.MIN_VALUE);
            var b = server.appendEntriesAsync(request(group, leaderOfB, follower, 2, overlap.term, null, overlap.last,
                    overlap.last)).thenApply(answer -> {
                        flushed.set(log.getFlushIndex());
                        return answer;
                    });
            stateMachine.release.complete(null);
            a.exceptionally(failure -> null).get(20, TimeUnit.SECONDS);
            reply = b.get(20, TimeUnit.SECONDS);
            flushedAtReply = flushed.get();

            long acknowledged = reply.getMatchIndex();
            var previous = acknowledged < 0 ? null
                    : TermIndexProto.newBuilder().setTerm(overlap.term).setIndex(acknowledged).build();
            heartbeat = server.appendEntriesAsync(request(group, leaderOfB, follower, 3, overlap.term, previous, -1,
                    overlap.last)).get(20, TimeUnit.SECONDS);
            committed = log.getLastCommittedIndex();
        }
        List<String> durable = new ArrayList<>();
        try (RaftServer server = start(properties, follower, group, new HeldFlushStateMachine(),
                RaftStorage.StartupOption.RECOVER)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            var last = log.getLastEntryTermIndex();
            for (long index = 0; last != null && index <= last.getIndex(); index++) {
                durable.add(log.get(index).getStateMachineLogEntry().getLogData().toStringUtf8());
            }
        }

        assertEquals(AppendResult.SUCCESS, reply.getResult(), "B is answered");
        long acknowledged = reply.getMatchIndex();
        assertTrue(flushedAtReply >= acknowledged,
                "acknowledged " + acknowledged + " with the follower flushed to " + flushedAtReply);
        for (long index = 0; index <= Math.max(acknowledged, committed); index++) {
            assertTrue(index < durable.size() && durable.get((int) index).equals(content(overlap.term, index)),
                    "index " + index + " (acknowledged " + acknowledged + ", committed " + committed
                            + ") holds B's entry on disk; the log is " + durable);
        }
        assertEquals(AppendResult.SUCCESS, heartbeat.getResult(),
                "the next heartbeat at the acknowledged index " + acknowledged + " is consistent");
        if (overlap == Overlap.AFTER || overlap == Overlap.EQUAL) {
            assertEquals(overlap.last, acknowledged, "every entry of B is acknowledged");
        }
    }

    /** Holds the next log flush until released, so the append that reached it stays in flight. */
    private static final class HeldFlushStateMachine extends BaseStateMachine implements StateMachine.DataApi {
        private final CountDownLatch flushHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private volatile boolean holdNext;

        @Override
        public CompletableFuture<Void> flush(long logIndex) {
            if (holdNext) {
                holdNext = false;
                flushHeld.countDown();
                return release;
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    private static RaftProperties properties(Path directory, RaftPeer follower) {
        var properties = new RaftProperties();
        RaftServerConfigKeys.setStorageDir(properties, List.of(directory.toFile()));
        // The follower must not start an election while the test plays its leaders.
        RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMin(properties, TimeDuration.valueOf(60, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMax(properties, TimeDuration.valueOf(61, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(60, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(61, TimeUnit.SECONDS));
        String address = follower.getAddress();
        GrpcConfigKeys.Server.setPort(properties, Integer.parseInt(address.substring(address.lastIndexOf(':') + 1)));
        return properties;
    }

    private static RaftServer start(RaftProperties properties, RaftPeer follower, RaftGroup group,
            StateMachine stateMachine, RaftStorage.StartupOption option) throws IOException {
        var server = RaftServer.newBuilder().setServerId(follower.getId()).setGroup(group).setProperties(properties)
                .setStateMachine(stateMachine).setOption(option).build();
        server.start();
        return server;
    }

    private static CompletableFuture<AppendEntriesReplyProto> appendWhenReady(RaftServer server,
            AppendEntriesRequestProto request) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            try {
                return server.appendEntriesAsync(request);
            } catch (IOException notReady) {
                if (System.nanoTime() > deadline) {
                    throw notReady;
                }
                TimeUnit.MILLISECONDS.sleep(50);
            }
        }
    }

    /** Entries 0..last of the term (none when last is negative), as that term's leader sends them. */
    private static AppendEntriesRequestProto request(RaftGroup group, RaftPeer leader, RaftPeer follower, long callId,
            long term, TermIndexProto previous, long last, long leaderCommit) {
        var builder = AppendEntriesRequestProto.newBuilder()
                .setServerRequest(RaftRpcRequestProto.newBuilder()
                        .setRequestorId(leader.getId().toByteString())
                        .setReplyId(follower.getId().toByteString())
                        .setRaftGroupId(RaftGroupIdProto.newBuilder().setId(group.getGroupId().toByteString()))
                        .setCallId(callId))
                .setLeaderTerm(term)
                .setLeaderCommit(leaderCommit)
                .setInitializing(false);
        if (previous != null) {
            builder.setPreviousLog(previous);
        }
        for (long index = 0; index <= last; index++) {
            builder.addEntries(LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                    .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                            .setClientId(CLIENT)
                            .setCallId(term * 1000 + index)
                            .setLogData(ByteString.copyFromUtf8(content(term, index)))));
        }
        return builder.build();
    }

    private static String content(long term, long index) {
        return "t" + term + "/" + index;
    }

    private static RaftPeer peer(String name) throws IOException {
        try (var socket = new ServerSocket(0)) {
            return RaftPeer.newBuilder().setId(RaftPeerId.valueOf(name))
                    .setAddress("127.0.0.1:" + socket.getLocalPort()).build();
        }
    }
}
