/*
 * Research probe for M1-05: does a Ratis follower acknowledge entries of an append request that it did not durably
 * write?
 *
 * One real Ratis server is a follower in a three-peer group whose other two peers do not run. The probe plays the
 * leaders and calls the follower's appendEntriesAsync directly, bypassing the gRPC transport. The follower's state
 * machine holds the first log flush, so request A (entries 0..2 of term 1) stays in flight while request B arrives:
 *
 *   longer:  B carries entries 0..3 of term 1 (same start index, one entry more);
 *   equal:   B carries entries 0..2 of term 1 (a resend of A);
 *   newer:   B carries entries 0..3 of term 2 from the next leader (same start index, different entries);
 *   control: B carries entries 0..3 of term 1 and is sent only after A has completed.
 *
 * A fifth case, truncate, starts from entries 0..2 of term 1, flushed, with 0 committed. The term 2 leader sends B
 * (previous (1,0), entries 1..2 of term 2), which truncates the log at 1. The state machine holds the truncation
 * (StateMachine.DataApi.truncate); the log worker waits for it after truncating the segment file and before it lowers
 * the flush index, and it writes B's entries only afterwards. While it is held, the term 2 leader sends heartbeat H at
 * (2,2) reporting 2 as committed, and request R with entry 3. The probe records H's reply, the follower's flush index,
 * commit index and last applied entry in that window, whether R completed in it, and then the same checks as above.
 * The case is SAFE when, in addition, the follower committed nothing in the window beyond its durable prefix (index 0)
 * and acknowledged nothing it had not flushed.
 *
 * For each case the probe records B's reply, the follower's flush index when that reply completed, the follower's log
 * after the flush is released (term and content of every entry, and the same after a restart from disk), the
 * follower's commit index (B's leader reports entries 0..last as committed), and the reply to the heartbeat B's leader
 * sends next. A case is SAFE when every index a SUCCESS reply acknowledges is in the log with B's term and content and
 * was flushed before the reply, every index the follower committed holds B's entry, and the next heartbeat succeeds.
 *
 * The system property probe.compose, when set, sets raft.server.log.append-entries.compose.enabled (Ratis 3.3.0 and
 * later; earlier versions ignore it).
 *
 * Run from the repository root:
 *
 *   mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 *   java [-Dprobe.compose=false] -cp "$(cat /tmp/cp.txt)" scripts/research/RatisSkippedAppendProbe.java "$(mktemp -d)"
 *
 * In this checkout the classpath holds the patched RaftServerImpl of the ratis-patch module. To run upstream Ratis,
 * put its ratis-server jar first (for 3.2.1, ~/.m2/repository/org/apache/ratis/ratis-server/3.2.1/ratis-server-3.2.1.jar),
 * or resolve the classpath of a checkout without the module, adding -Dratis.version=3.3.1 for 3.3.1.
 *
 * Research use only; see docs/research/2026-12-08-ratis-skipped-append.md.
 */

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;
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

public final class RatisSkippedAppendProbe {
    private static final ByteString CLIENT = ClientId.randomId().toByteString();

    enum Case {
        LONGER(1, 3, true), EQUAL(1, 2, true), NEWER(2, 3, true), CONTROL(1, 3, false);

        final long termB;
        final long lastB;
        final boolean overlap;

        Case(long termB, long lastB, boolean overlap) {
            this.termB = termB;
            this.lastB = lastB;
            this.overlap = overlap;
        }
    }

    /** Holds the next log flush, or the next log truncation, until released. */
    static final class HeldFlushStateMachine extends BaseStateMachine implements StateMachine.DataApi {
        private final CountDownLatch flushHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private volatile boolean holdNext;
        private final CountDownLatch truncateHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> releaseTruncate = new CompletableFuture<>();
        private volatile boolean holdTruncate;

        @Override
        public CompletableFuture<Void> truncate(long index) {
            if (holdTruncate) {
                holdTruncate = false;
                truncateHeld.countDown();
                return releaseTruncate;
            }
            return CompletableFuture.completedFuture(null);
        }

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

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        String compose = System.getProperty("probe.compose");
        System.out.println("Ratis " + RaftServer.class.getPackage().getImplementationVersion() + ", Java "
                + Runtime.version() + ", append-entries.compose.enabled "
                + (compose == null ? "default" : compose));
        for (Case c : Case.values()) {
            run(root.resolve(c.name().toLowerCase()), c, compose);
        }
        runTruncate(root.resolve("truncate"), compose);
    }

    private static void runTruncate(Path directory, String compose) throws Exception {
        Files.createDirectories(directory);
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, next);
        RaftProperties properties = properties(directory, follower, compose);

        HeldFlushStateMachine stateMachine = new HeldFlushStateMachine();
        long flushInWindow;
        long commitInWindow;
        String appliedInWindow;
        boolean rDoneInWindow;
        AppendEntriesReplyProto replyH;
        AppendEntriesReplyProto replyB;
        AppendEntriesReplyProto replyR;
        long flushAtReplyB;
        long flushAtReplyR;
        AppendEntriesReplyProto heartbeat;
        long committed;
        List<String> log = new ArrayList<>();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog raftLog = server.getDivision(group.getGroupId()).getRaftLog();
            appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, 0)).get(20, TimeUnit.SECONDS);
            awaitFlush(raftLog);

            stateMachine.holdTruncate = true;
            AtomicLong flushB = new AtomicLong(Long.MIN_VALUE);
            CompletableFuture<AppendEntriesReplyProto> b = server.appendEntriesAsync(
                    request(group, next, follower, 2, 2, termIndex(1, 0), 1, 2, 0)).thenApply(reply -> {
                        flushB.set(raftLog.getFlushIndex());
                        return reply;
                    });
            if (!stateMachine.truncateHeld.await(20, TimeUnit.SECONDS)) {
                throw new IllegalStateException("B never truncated the log");
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!hasTerm(raftLog, 2, 2) && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            flushInWindow = raftLog.getFlushIndex();
            replyH = server.appendEntriesAsync(request(group, next, follower, 3, 2, termIndex(2, 2), 1, 0, 2))
                    .get(20, TimeUnit.SECONDS);
            AtomicLong flushR = new AtomicLong(Long.MIN_VALUE);
            CompletableFuture<AppendEntriesReplyProto> r = server.appendEntriesAsync(
                    request(group, next, follower, 4, 2, termIndex(2, 2), 3, 3, 2)).thenApply(reply -> {
                        flushR.set(raftLog.getFlushIndex());
                        return reply;
                    });
            TimeUnit.MILLISECONDS.sleep(500);
            commitInWindow = raftLog.getLastCommittedIndex();
            appliedInWindow = String.valueOf(stateMachine.getLastAppliedTermIndex());
            rDoneInWindow = r.isDone();
            stateMachine.releaseTruncate.complete(null);

            replyB = b.get(20, TimeUnit.SECONDS);
            flushAtReplyB = flushB.get();
            replyR = r.get(20, TimeUnit.SECONDS);
            flushAtReplyR = flushR.get();
            long acknowledged = replyR.getResult() == AppendResult.SUCCESS ? replyR.getMatchIndex() : -1;
            heartbeat = server.appendEntriesAsync(request(group, next, follower, 5, 2,
                    acknowledged < 0 ? null : termIndex(acknowledged == 0 ? 1 : 2, acknowledged), 1, 0, 3))
                    .get(20, TimeUnit.SECONDS);
            awaitFlush(raftLog);
            committed = raftLog.getLastCommittedIndex();
            describeLog(raftLog, log);
        }
        List<String> reopened = new ArrayList<>();
        try (RaftServer server = start(properties, follower, group, new HeldFlushStateMachine(),
                RaftStorage.StartupOption.RECOVER)) {
            describeLog(server.getDivision(group.getGroupId()).getRaftLog(), reopened);
        }

        List<String> problems = new ArrayList<>();
        if (commitInWindow > 0) {
            problems.add("committed " + commitInWindow + " while its log held durably only index 0 of the"
                    + " committed log (B's entries are written after the held truncation)");
        }
        if (rDoneInWindow && replyR.getResult() == AppendResult.SUCCESS && replyR.getMatchIndex() > 0) {
            problems.add("R acknowledged " + replyR.getMatchIndex() + " during the held truncation");
        }
        checkAcknowledged("B", replyB, flushAtReplyB, reopened, problems);
        checkAcknowledged("R", replyR, flushAtReplyR, reopened, problems);
        for (long index = 0; index <= committed; index++) {
            if (index >= reopened.size() || !reopened.get((int) index).equals(truncateExpected(index))) {
                problems.add("committed index " + index + " holds "
                        + (index < reopened.size() ? reopened.get((int) index) : "nothing"));
            }
        }
        if (heartbeat.getResult() != AppendResult.SUCCESS) {
            problems.add("next heartbeat " + heartbeat.getResult());
        }
        System.out.println("TRUNCATE: log t1/0..t1/2 flushed, commit 0; B (term 2, previous (1,0), entries 1..2)"
                + " truncates at 1 and the truncation is held");
        System.out.println("  in the window: flush index " + flushInWindow + ", H at (2,2) with leaderCommit 2: "
                + describe(replyH) + ", commit index " + commitInWindow + ", last applied " + appliedInWindow
                + ", R (entry 3) completed: " + rDoneInWindow);
        System.out.println("  reply B: " + describe(replyB) + ", flush index at reply " + flushAtReplyB);
        System.out.println("  reply R: " + describe(replyR) + ", flush index at reply " + flushAtReplyR);
        System.out.println("  log after release: " + log + ", commit index " + committed);
        System.out.println("  log after restart: " + reopened);
        System.out.println("  next heartbeat: " + describe(heartbeat));
        System.out.println("  VERDICT TRUNCATE: " + (problems.isEmpty() ? "SAFE" : "UNSAFE " + problems));
    }

    private static void checkAcknowledged(String name, AppendEntriesReplyProto reply, long flushAtReply,
            List<String> reopened, List<String> problems) {
        if (reply.getResult() != AppendResult.SUCCESS) {
            return;
        }
        long acknowledged = reply.getMatchIndex();
        if (flushAtReply < acknowledged) {
            problems.add(name + " acknowledged " + acknowledged + " with flush index " + flushAtReply);
        }
        for (long index = 0; index <= acknowledged; index++) {
            if (index >= reopened.size() || !reopened.get((int) index).equals(truncateExpected(index))) {
                problems.add(name + " acknowledged index " + index + ", on disk "
                        + (index < reopened.size() ? reopened.get((int) index) : "missing"));
            }
        }
    }

    private static String truncateExpected(long index) {
        return index == 0 ? content(1, 0) : content(2, index);
    }

    private static boolean hasTerm(RaftLog log, long term, long index) {
        var stored = log.getTermIndex(index);
        return stored != null && stored.getTerm() == term;
    }

    private static TermIndexProto termIndex(long term, long index) {
        return TermIndexProto.newBuilder().setTerm(term).setIndex(index).build();
    }

    private static void run(Path directory, Case c, String compose) throws Exception {
        Files.createDirectories(directory);
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, next);
        RaftPeer leaderB = c.termB == 1 ? leader : next;
        RaftProperties properties = properties(directory, follower, compose);

        HeldFlushStateMachine stateMachine = new HeldFlushStateMachine();
        AppendEntriesReplyProto replyB;
        boolean doneWhileHeld = false;
        long flushAtReplyB;
        List<String> log = new ArrayList<>();
        long flushIndex;
        long committed;
        AppendEntriesReplyProto heartbeat;
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog raftLog = server.getDivision(group.getGroupId()).getRaftLog();
            stateMachine.holdNext = c.overlap;
            CompletableFuture<AppendEntriesReplyProto> a = appendWhenReady(server,
                    request(group, leader, follower, 1, 1, null, 0, 2, -1));
            if (c.overlap) {
                if (!stateMachine.flushHeld.await(20, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("A never reached a flush");
                }
            } else {
                a.get(20, TimeUnit.SECONDS);
            }
            AtomicLong flushAtReply = new AtomicLong(Long.MIN_VALUE);
            CompletableFuture<AppendEntriesReplyProto> b = server.appendEntriesAsync(
                    request(group, leaderB, follower, 2, c.termB, null, 0, c.lastB, c.lastB))
                    .thenApply(reply -> {
                        flushAtReply.set(raftLog.getFlushIndex());
                        return reply;
                    });
            if (c.overlap) {
                TimeUnit.MILLISECONDS.sleep(300);
                doneWhileHeld = b.isDone();
                stateMachine.release.complete(null);
            }
            a.exceptionally(failure -> null).get(20, TimeUnit.SECONDS);
            replyB = b.get(20, TimeUnit.SECONDS);
            flushAtReplyB = flushAtReply.get();

            long acknowledged = replyB.getResult() == AppendResult.SUCCESS ? replyB.getMatchIndex() : -1;
            TermIndexProto previous = acknowledged < 0 ? null
                    : TermIndexProto.newBuilder().setTerm(c.termB).setIndex(acknowledged).build();
            heartbeat = server.appendEntriesAsync(request(group, leaderB, follower, 3, c.termB, previous, 0, -1, c.lastB))
                    .get(20, TimeUnit.SECONDS);
            awaitFlush(raftLog);
            flushIndex = raftLog.getFlushIndex();
            committed = raftLog.getLastCommittedIndex();
            describeLog(raftLog, log);
        }
        List<String> reopened = new ArrayList<>();
        try (RaftServer server = start(properties, follower, group, new HeldFlushStateMachine(),
                RaftStorage.StartupOption.RECOVER)) {
            describeLog(server.getDivision(group.getGroupId()).getRaftLog(), reopened);
        }

        String verdict = verdict(c, replyB, flushAtReplyB, reopened, committed, heartbeat);
        System.out.println(c + ": B " + (c.overlap ? "while A is in flight" : "after A") + ", term " + c.termB
                + ", entries 0.." + c.lastB);
        System.out.println("  reply B: " + describe(replyB) + (c.overlap ? ", completed while A held: " + doneWhileHeld
                : "") + ", follower flush index at reply " + flushAtReplyB);
        System.out.println("  log after release: " + log + ", flush index " + flushIndex + ", commit index "
                + committed);
        System.out.println("  log after restart: " + reopened);
        System.out.println("  next heartbeat: " + describe(heartbeat));
        System.out.println("  VERDICT " + c + ": " + verdict);
    }

    /**
     * SAFE when every acknowledged index is durable with B's term and content, every index the follower committed (B's
     * leader says 0..last are committed) holds B's entry, and the next heartbeat succeeds.
     */
    private static String verdict(Case c, AppendEntriesReplyProto reply, long flushAtReply, List<String> reopened,
            long committed, AppendEntriesReplyProto heartbeat) {
        List<String> problems = new ArrayList<>();
        for (long index = 0; index <= committed; index++) {
            if (index >= reopened.size() || !reopened.get((int) index).equals(content(c.termB, index))) {
                problems.add("committed index " + index + " holds "
                        + (index < reopened.size() ? reopened.get((int) index) : "nothing"));
            }
        }
        if (reply.getResult() != AppendResult.SUCCESS) {
            return problems.isEmpty() ? "SAFE (B refused: " + reply.getResult() + ")" : "UNSAFE " + problems;
        }
        long acknowledged = reply.getMatchIndex();
        if (flushAtReply < acknowledged) {
            problems.add("acknowledged " + acknowledged + " with flush index " + flushAtReply);
        }
        for (long index = 0; index <= acknowledged; index++) {
            String expected = content(c.termB, index);
            if (index >= reopened.size() || !reopened.get((int) index).equals(expected)) {
                problems.add("index " + index + " on disk is "
                        + (index < reopened.size() ? reopened.get((int) index) : "missing") + ", B sent " + expected);
            }
        }
        if (heartbeat.getResult() != AppendResult.SUCCESS) {
            problems.add("next heartbeat " + heartbeat.getResult());
        }
        return problems.isEmpty() ? "SAFE" : "UNSAFE " + problems;
    }

    private static RaftProperties properties(Path directory, RaftPeer follower, String compose) {
        RaftProperties properties = new RaftProperties();
        RaftServerConfigKeys.setStorageDir(properties, List.of(directory.toFile()));
        // Keep the follower from starting an election while the probe drives it.
        RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMin(properties, TimeDuration.valueOf(60, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setFirstElectionTimeoutMax(properties, TimeDuration.valueOf(61, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(60, TimeUnit.SECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(61, TimeUnit.SECONDS));
        GrpcConfigKeys.Server.setPort(properties, port(follower));
        if (compose != null) {
            properties.setBoolean("raft.server.log.append-entries.compose.enabled", Boolean.parseBoolean(compose));
        }
        return properties;
    }

    private static RaftServer start(RaftProperties properties, RaftPeer follower, RaftGroup group,
            StateMachine stateMachine, RaftStorage.StartupOption option) throws IOException {
        RaftServer server = RaftServer.newBuilder()
                .setServerId(follower.getId())
                .setGroup(group)
                .setProperties(properties)
                .setStateMachine(stateMachine)
                .setOption(option)
                .build();
        server.start();
        return server;
    }

    private static void awaitFlush(RaftLog log) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (log.getFlushIndex() < log.getLastEntryTermIndex().getIndex() && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    private static void describeLog(RaftLog log, List<String> out) throws Exception {
        var last = log.getLastEntryTermIndex();
        for (long index = 0; last != null && index <= last.getIndex(); index++) {
            LogEntryProto entry = log.get(index);
            out.add(entry == null ? "null" : entry.getStateMachineLogEntry().getLogData().toStringUtf8());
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

    /** An AppendEntries request of entries first..last in the given term, as that term's leader would send it. */
    private static AppendEntriesRequestProto request(RaftGroup group, RaftPeer leader, RaftPeer follower, long callId,
            long term, TermIndexProto previous, long first, long last, long leaderCommit) {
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
        LongStream.rangeClosed(first, last).forEach(index -> builder.addEntries(LogEntryProto.newBuilder()
                .setTerm(term)
                .setIndex(index)
                .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                        .setClientId(CLIENT)
                        .setCallId(term * 1000 + index)
                        .setLogData(ByteString.copyFromUtf8(content(term, index))))));
        return builder.build();
    }

    private static String content(long term, long index) {
        return "t" + term + "/" + index;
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
