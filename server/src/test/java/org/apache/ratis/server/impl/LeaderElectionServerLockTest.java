package org.apache.ratis.server.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.management.ManagementFactory;
import java.lang.management.MonitorInfo;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.metrics.Timekeeper;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.metrics.LeaderElectionMetrics;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * M1-23 (RATIS-2761): Ratis 3.2.1's {@code LeaderElection} increments the candidate's term, votes for itself and
 * persists both ({@code initElection}), and checks the election's outcome, while holding the monitor of its own
 * {@code ServerInterface} adapter instead of the server's. {@code requestVote} and the role changes hold the server's
 * monitor, so a vote request could interleave with the candidate's term increment and self-vote. The patched class
 * takes the server's monitor. This drives Ratis's own adapter over a mocked server, for a normal and a forced
 * election that is either rejected on a newer term or won, and records every step that runs without that monitor:
 * {@code initElection}, and the outcome check's reads of the current term. On the 3.2.1 class it records both.
 *
 * <p>A won election must also become leader in the same hold of the monitor that checked its term: otherwise a newer
 * term, a vote in it and a new candidacy can come in between, and {@code changeToLeader}, which checks only that the
 * server is a candidate, makes the server leader of a term it did not win. Upstream calls it from the election loop
 * after the monitor is released. The mocks of the {@code synchronized} {@code changeToLeader} and
 * {@code changeToFollowerAndPersistMetadata} take the monitor on entry, so for them the test asks the JVM which frames
 * hold it: the outcome check ({@code askForVotes}) must be one.
 */
class LeaderElectionServerLockTest {
    @ParameterizedTest(name = "forced election: {0}, won: {1}")
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    @Timeout(30)
    void theElectionInitializesAndActsOnItsOutcomeUnderTheServerMonitor(boolean force, boolean won) throws Exception {
        var peers = List.of(peer("s0"), peer("s1"), peer("s2"));
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var candidate = RaftGroupMemberId.valueOf(peers.get(0).getId(), group.getGroupId());
        var conf = RaftConfigurationImpl.newBuilder().setLogEntryIndex(0).setConf(peers).build();
        var properties = new RaftProperties();
        RaftServerConfigKeys.LeaderElection.setPreVote(properties, false);

        RaftServerImpl server = mock(RaftServerImpl.class, RETURNS_DEEP_STUBS);
        when(server.getRaftServer().getProperties()).thenReturn(properties);
        when(server.getMemberId()).thenReturn(candidate);
        var running = new AtomicBoolean(true);
        when(server.getInfo().isAlive()).thenAnswer(call -> running.get());
        when(server.getInfo().isCandidate()).thenAnswer(call -> running.get());
        var term = new AtomicLong(1);
        List<String> withoutMonitor = new CopyOnWriteArrayList<>();
        when(server.getState().getCurrentTerm()).thenAnswer(call -> {
            if (calledFrom("askForVotes") && !calledFrom("waitForResults") && !Thread.holdsLock(server)) {
                withoutMonitor.add("outcome check");
            }
            return term.get();
        });
        when(server.getState().getLastEntry()).thenReturn(TermIndex.valueOf(1, 0));
        when(server.getRandomElectionTimeout()).thenReturn(TimeDuration.valueOf(200, TimeUnit.MILLISECONDS));
        when(server.getThreadGroup()).thenReturn(new ThreadGroup("election-lock-test"));
        // Every chain the election reaches is stubbed here, before it starts: deep stubs create the rest lazily, which is
        // not thread-safe, and the vote threads call the mock while the election thread does.
        RaftLog log = mock(RaftLog.class);
        when(server.getRaftLog()).thenReturn(log);
        LeaderElectionMetrics metrics = mock(LeaderElectionMetrics.class);
        Timekeeper.Context context = () -> 0L;
        Timekeeper timer = () -> context;
        when(metrics.getLeaderElectionTimer()).thenReturn(timer);
        when(server.getLeaderElectionMetrics()).thenReturn(metrics);

        List<String> calls = new CopyOnWriteArrayList<>();
        when(server.getState().initElection(any())).thenAnswer(call -> {
            calls.add("initElection");
            if (!Thread.holdsLock(server)) {
                withoutMonitor.add("initElection " + call.getArgument(0));
            }
            return new LeaderElection.ConfAndTerm(conf, term.incrementAndGet());
        });
        // Both voters grant the vote, or both answer with a newer term, so the election steps the candidate down
        // through rejected().
        when(server.getServerRpc().requestVote(any())).thenAnswer(call -> {
            RequestVoteRequestProto request = call.getArgument(0);
            var voter = RaftGroupMemberId.valueOf(RaftPeerId.valueOf(request.getServerRequest().getReplyId()),
                    group.getGroupId());
            return won
                    ? ServerProtoUtils.toRequestVoteReplyProto(candidate.getPeerId(), voter, true,
                            request.getCandidateTerm(), false, TermIndex.valueOf(1, 0))
                    : ServerProtoUtils.toRequestVoteReplyProto(candidate.getPeerId(), voter, false, 3, false,
                            TermIndex.valueOf(3, 0));
        });
        doAnswer(call -> {
            calls.add("changeToLeader");
            if (!lockedBy(server, "askForVotes")) {
                withoutMonitor.add("changeToLeader after the outcome check released the monitor");
            }
            running.set(false);
            return null;
        }).when(server).changeToLeader();
        doAnswer(call -> {
            calls.add("changeToFollowerAndPersistMetadata");
            if (!lockedBy(server, "askForVotes")) {
                withoutMonitor.add("changeToFollowerAndPersistMetadata after the outcome check released the monitor");
            }
            term.set(call.getArgument(0));
            running.set(false);
            return CompletableFuture.completedFuture(null);
        }).when(server).changeToFollowerAndPersistMetadata(anyLong(), anyBoolean(), any());

        new LeaderElection(server, force).startInForeground();

        assertEquals(List.of("initElection", won ? "changeToLeader" : "changeToFollowerAndPersistMetadata"), calls,
                won ? "the election initialized once and became leader"
                        : "the election initialized once and stepped down on the newer term");
        assertEquals(List.of(), withoutMonitor, "every election step that changes the term or vote holds the server's monitor");
        assertFalse(running.get());
    }

    /** Whether a {@code LeaderElection} method named {@code method} is on the calling thread's stack. */
    private static boolean calledFrom(String method) {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                frame.getClassName().equals(LeaderElection.class.getName()) && frame.getMethodName().equals(method)));
    }

    /**
     * Whether a frame of {@code LeaderElection.method} on the calling thread's stack holds {@code lock}'s monitor. HotSpot
     * reports a monitor at every frame that entered it, reentrant entries included.
     */
    private static boolean lockedBy(Object lock, String method) {
        var thread = Thread.currentThread();
        var info = ManagementFactory.getThreadMXBean().getThreadInfo(new long[] {thread.threadId()}, true, false)[0];
        for (MonitorInfo monitor : info.getLockedMonitors()) {
            var frame = monitor.getLockedStackFrame();
            if (monitor.getIdentityHashCode() == System.identityHashCode(lock)
                    && frame.getClassName().equals(LeaderElection.class.getName())
                    && frame.getMethodName().equals(method)) {
                return true;
            }
        }
        return false;
    }

    private static RaftPeer peer(String id) {
        return RaftPeer.newBuilder().setId(id).setAddress("127.0.0.1:1").build();
    }
}
