/*
 * Research probe for M1-05: does a Ratis follower acknowledge entries of an append request that it skipped?
 *
 * One real Ratis server is a follower in a three-peer group whose other two peers do not run. The probe plays the
 * leader and calls the follower's appendEntriesAsync directly. The follower's state machine holds the first log flush,
 * so request A (entries 0..2) stays in flight while request B (entries 0..3, the same start index, one entry longer)
 * arrives. The probe then compares B's reply with the follower's log and sends the heartbeat a leader would send next.
 * A control case sends B only after A has completed.
 *
 * Run from the repository root after `mvn -B -o -q -pl server -am install -DskipTests` (or any build that resolves
 * the server module's dependencies):
 *
 *   mvn -B -o -q -pl server dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 *   java -cp "$(cat /tmp/cp.txt)" scripts/research/RatisSkippedAppendProbe.java "$(mktemp -d)"
 *
 * Research use only; see docs/research/2026-12-08-ratis-skipped-append.md.
 */

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.AppendEntriesReplyProto;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftGroupIdProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.proto.RaftProtos.TermIndexProto;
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

public final class RatisSkippedAppendProbe {
    private static final long TERM = 1;

    /** Holds the next log flush until released, so the append that reached it stays in flight. */
    static final class HeldFlushStateMachine extends BaseStateMachine implements StateMachine.DataApi {
        private final CountDownLatch flushHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private volatile boolean holdNext;

        @Override
        public CompletableFuture<Void> flush(long logIndex) {
            if (holdNext) {
                holdNext = false;
                System.out.println("  flush of index " + logIndex + " held");
                flushHeld.countDown();
                return release;
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    record Outcome(AppendEntriesReplyProto replyA, AppendEntriesReplyProto replyB, long lastIndex, long flushIndex,
            AppendEntriesReplyProto heartbeat) {
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        System.out.println("Ratis " + RaftServer.class.getPackage().getImplementationVersion()
                + ", Java " + Runtime.version());
        System.out.println("Overlapping case: B arrives while A is in flight");
        Outcome overlap = run(root.resolve("overlap"), true);
        System.out.println("Control case: B arrives after A completed");
        Outcome control = run(root.resolve("control"), false);

        boolean reproduced = overlap.replyB().getResult() == AppendEntriesReplyProto.AppendResult.SUCCESS
                && overlap.replyB().getMatchIndex() > overlap.lastIndex();
        boolean controlConsistent = control.replyB().getResult() == AppendEntriesReplyProto.AppendResult.SUCCESS
                && control.replyB().getMatchIndex() == control.lastIndex();
        System.out.println(reproduced
                ? "RESULT: reproduced; the follower acknowledged index " + overlap.replyB().getMatchIndex()
                        + " but its log ends at " + overlap.lastIndex()
                : "RESULT: not reproduced; B's reply " + overlap.replyB().getResult() + " matchIndex "
                        + overlap.replyB().getMatchIndex() + ", log ends at " + overlap.lastIndex());
        System.out.println("CONTROL: " + (controlConsistent ? "consistent" : "inconsistent"));
        System.exit(reproduced && controlConsistent ? 0 : 1);
    }

    private static Outcome run(Path directory, boolean overlap) throws Exception {
        Files.createDirectories(directory);
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer third = peer("third");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, third);

        RaftProperties properties = new RaftProperties();
        RaftServerConfigKeys.setStorageDir(properties, List.of(directory.toFile()));
        // Keep the follower from starting an election while the probe drives it.
        RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMin(properties, TimeDuration.valueOf(60, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMax(properties, TimeDuration.valueOf(61, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(60, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(61, TimeUnit.SECONDS));
        GrpcConfigKeys.Server.setPort(properties, port(follower));

        HeldFlushStateMachine stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = RaftServer.newBuilder()
                .setServerId(follower.getId())
                .setGroup(group)
                .setProperties(properties)
                .setStateMachine(stateMachine)
                .setOption(RaftStorage.StartupOption.FORMAT)
                .build()) {
            server.start();
            AppendEntriesRequestProto requestA = request(group, leader, follower, 1, null, 0, 2);
            AppendEntriesRequestProto requestB = request(group, leader, follower, 2, null, 0, 3);

            stateMachine.holdNext = overlap;
            CompletableFuture<AppendEntriesReplyProto> replyA = appendWhenReady(server, requestA);
            if (overlap) {
                if (!stateMachine.flushHeld.await(20, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("A never reached a flush");
                }
            } else {
                replyA.get(20, TimeUnit.SECONDS);
            }
            CompletableFuture<AppendEntriesReplyProto> replyB = server.appendEntriesAsync(requestB);
            if (overlap) {
                TimeUnit.MILLISECONDS.sleep(200);
                System.out.println("  B done while A is held: " + replyB.isDone());
                stateMachine.release.complete(null);
            }
            AppendEntriesReplyProto a = replyA.get(20, TimeUnit.SECONDS);
            AppendEntriesReplyProto b = replyB.get(20, TimeUnit.SECONDS);
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            long lastIndex = log.getLastEntryTermIndex().getIndex();
            long flushIndex = log.getFlushIndex();

            // The heartbeat a leader sends after recording matchIndex 3: its previous entry is (TERM, 3).
            long recorded = b.getMatchIndex();
            AppendEntriesRequestProto heartbeat = request(group, leader, follower, 3,
                    TermIndexProto.newBuilder().setTerm(TERM).setIndex(recorded).build(), recorded + 1, recorded);
            AppendEntriesReplyProto h = server.appendEntriesAsync(heartbeat).get(20, TimeUnit.SECONDS);

            System.out.println("  reply A: " + describe(a));
            System.out.println("  reply B: " + describe(b));
            System.out.println("  follower log: last index " + lastIndex + ", flush index " + flushIndex);
            System.out.println("  heartbeat after " + recorded + ": " + describe(h));
            return new Outcome(a, b, lastIndex, flushIndex, h);
        }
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

    /** An AppendEntries request of entries first..last in TERM, as the leader would send it. */
    private static AppendEntriesRequestProto request(RaftGroup group, RaftPeer leader, RaftPeer follower, long callId,
            TermIndexProto previous, long first, long last) {
        var builder = AppendEntriesRequestProto.newBuilder()
                .setServerRequest(RaftRpcRequestProto.newBuilder()
                        .setRequestorId(leader.getId().toByteString())
                        .setReplyId(follower.getId().toByteString())
                        .setRaftGroupId(RaftGroupIdProto.newBuilder().setId(group.getGroupId().toByteString()))
                        .setCallId(callId))
                .setLeaderTerm(TERM)
                .setLeaderCommit(-1)
                .setInitializing(false);
        if (previous != null) {
            builder.setPreviousLog(previous);
        }
        LongStream.rangeClosed(first, last).forEach(index -> builder.addEntries(LogEntryProto.newBuilder()
                .setTerm(TERM)
                .setIndex(index)
                .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                        .setLogData(ByteString.copyFromUtf8("entry " + index)))));
        return builder.build();
    }

    private static String describe(AppendEntriesReplyProto reply) {
        return reply.getResult() + " matchIndex " + reply.getMatchIndex() + " nextIndex " + reply.getNextIndex();
    }

    private static RaftPeer peer(String name) throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return RaftPeer.newBuilder().setId(RaftPeerId.valueOf(name))
                    .setAddress("127.0.0.1:" + socket.getLocalPort()).build();
        }
    }

    private static int port(RaftPeer peer) {
        String address = peer.getAddress();
        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
    }
}
