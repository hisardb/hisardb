package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.AppendEntriesReplyProto;
import org.apache.ratis.proto.RaftProtos.AppendEntriesReplyProto.AppendResult;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotResult;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftGroupIdProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.proto.RaftProtos.StartLeaderElectionRequestProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.proto.RaftProtos.TermIndexProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.impl.HeldAppendRegistration;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.StateMachine.DataStream;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A Ratis follower acknowledges and commits only entries it holds durably with the leader's terms (M1-05).
 *
 * <p>Ratis 3.2.1 skips an append whose start index matches one still in flight and replies as if it had written every
 * entry of the request. The patched {@code RaftServerImpl} of the {@code hisardb-ratis-server} module reports only the
 * prefix of the request that the log holds with the same terms and has flushed. Each case drives one real follower
 * directly: request A (entries 0..2 of term 1) is held at its log flush while request B arrives, and B's leader reports
 * B's entries as committed. The checks look past the reply: the follower's flush index when the reply completed, the
 * term and content of every acknowledged and committed entry after a restart from disk, and the next heartbeat at the
 * acknowledged position. Two more cases cover a truncation by a newer leader that is still pending and a follower whose
 * log starts after a snapshot. See docs/research/2026-12-08-ratis-skipped-append.md.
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
            var a = appendWhenReady(server, request(group, first, follower, 1, 1, null, 0, 2, -1));
            if (overlap.whileInFlight) {
                assertTrue(stateMachine.flushHeld.await(20, TimeUnit.SECONDS), "A reaches its flush");
            } else {
                a.get(20, TimeUnit.SECONDS);
            }
            var flushed = new AtomicLong(Long.MIN_VALUE);
            var b = server.appendEntriesAsync(request(group, leaderOfB, follower, 2, overlap.term, null, 0,
                    overlap.last, overlap.last)).thenApply(answer -> {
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
            heartbeat = server.appendEntriesAsync(request(group, leaderOfB, follower, 3, overlap.term, previous, 0,
                    -1, overlap.last)).get(20, TimeUnit.SECONDS);
            committed = log.getLastCommittedIndex();
        }
        List<String> durable = durableLog(properties, follower, group, new HeldFlushStateMachine(), 0);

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

    /**
     * A newer leader's request that truncates the log changes the log cache at once, but the flush index falls only after
     * the log worker truncated the segment file, and the new entries are written after that. While the truncation is
     * held, a heartbeat at a replaced index must not raise the commit index above the durable log, and a request behind
     * the truncating one must not be acknowledged. Unpatched Ratis 3.2.1 commits and applies index 2 in that window.
     */
    @Test
    @Timeout(60)
    void aPendingTruncationBoundsTheCommitIndex(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer first = peer("first");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, first, next);
        RaftProperties properties = properties(directory, follower);

        var stateMachine = new HeldFlushStateMachine();
        long committed;
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            var a = appendWhenReady(server, request(group, first, follower, 1, 1, null, 0, 2, 0)).get(20, TimeUnit.SECONDS);
            assertEquals(2, a.getMatchIndex(), "entries 0..2 of term 1 are durable");

            stateMachine.holdTruncate = true;
            var flushedB = new AtomicLong(Long.MIN_VALUE);
            var b = server.appendEntriesAsync(request(group, next, follower, 2, 2, termIndex(1, 0), 1, 2, 0))
                    .thenApply(answer -> {
                        flushedB.set(log.getFlushIndex());
                        return answer;
                    });
            assertTrue(stateMachine.truncateHeld.await(20, TimeUnit.SECONDS), "B truncates the log at 1");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!hasTerm(log, 2, 2) && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertTrue(hasTerm(log, 2, 2), "B's entries are in the log cache");

            var heartbeat = server.appendEntriesAsync(request(group, next, follower, 3, 2, termIndex(2, 2), 1, 0, 2))
                    .get(20, TimeUnit.SECONDS);
            var flushedR = new AtomicLong(Long.MIN_VALUE);
            var r = server.appendEntriesAsync(request(group, next, follower, 4, 2, termIndex(2, 2), 3, 3, 2))
                    .thenApply(answer -> {
                        flushedR.set(log.getFlushIndex());
                        return answer;
                    });
            TimeUnit.MILLISECONDS.sleep(300);
            assertEquals(AppendResult.SUCCESS, heartbeat.getResult(), "the heartbeat is consistent with the cache");
            assertEquals(-1, heartbeat.getMatchIndex(), "it reports no entry that is only in the cache (M1-48)");
            assertEquals(0, log.getLastCommittedIndex(),
                    "no commit above index 0 while the follower holds only index 0 of the committed log durably");
            assertEquals(0, stateMachine.getLastAppliedTermIndex().getIndex(), "nothing above index 0 is applied");
            assertFalse(r.isDone(), "R waits for B");

            stateMachine.releaseTruncate.complete(null);
            var replyB = b.get(20, TimeUnit.SECONDS);
            var replyR = r.get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.SUCCESS, replyB.getResult());
            assertEquals(2, replyB.getMatchIndex(), "B is acknowledged in full");
            assertTrue(flushedB.get() >= 2, "B was flushed before its reply: " + flushedB.get());
            assertEquals(AppendResult.SUCCESS, replyR.getResult());
            assertEquals(3, replyR.getMatchIndex(), "R is acknowledged in full");
            assertTrue(flushedR.get() >= 3, "R was flushed before its reply: " + flushedR.get());
            var after = server.appendEntriesAsync(request(group, next, follower, 5, 2, termIndex(2, 3), 1, 0, 3))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.SUCCESS, after.getResult(), "the next heartbeat is consistent");
            assertEquals(3, after.getMatchIndex(), "it reports the entry before it, not the end of the log (M1-48)");
            committed = log.getLastCommittedIndex();
        }
        assertEquals(3, committed, "the follower commits once its log is durable");
        assertEquals(List.of("t1/0", "t2/1", "t2/2", "t2/3"), durableLog(properties, follower, group,
                new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    /**
     * A follower whose log starts after a snapshot refuses a request that reaches below the snapshot with the snapshot's
     * next index, before any append, and acknowledges the leader's resend from the snapshot in full. The patch bounds
     * acknowledgements by the flush index or the snapshot index, whichever is higher, so it does not hold the follower
     * below its snapshot.
     */
    @Test
    @Timeout(60)
    void aFollowerAfterASnapshotAcknowledgesTheResendFromIt(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer other = peer("other");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, other);
        RaftProperties properties = properties(directory, follower);
        var snapshot = TermIndex.valueOf(1, 4);

        long committed;
        try (RaftServer server = start(properties, follower, group, new SnapshotStateMachine(snapshot),
                RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            var below = appendWhenReady(server, request(group, leader, follower, 1, 1, termIndex(1, 2), 3, 6, 6))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.INCONSISTENCY, below.getResult(), "a request reaching below the snapshot");
            assertEquals(5, below.getNextIndex(), "the follower asks for the entries after the snapshot");

            var atSnapshot = server.appendEntriesAsync(request(group, leader, follower, 2, 1, termIndex(1, 4), 1, 0, 4))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.SUCCESS, atSnapshot.getResult(), "a heartbeat at the snapshot is consistent");
            assertEquals(4, atSnapshot.getMatchIndex(), "the snapshot is durable");

            var flushed = new AtomicLong(Long.MIN_VALUE);
            var resend = server.appendEntriesAsync(request(group, leader, follower, 3, 1, termIndex(1, 4), 5, 6, 6))
                    .thenApply(answer -> {
                        flushed.set(log.getFlushIndex());
                        return answer;
                    }).get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.SUCCESS, resend.getResult());
            assertEquals(6, resend.getMatchIndex(), "the resend from the snapshot is acknowledged in full");
            assertTrue(flushed.get() >= 6, "flushed before the reply: " + flushed.get());
            var heartbeat = server.appendEntriesAsync(request(group, leader, follower, 4, 1, termIndex(1, 6), 1, 0, 6))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.SUCCESS, heartbeat.getResult(), "the next heartbeat is consistent");
            committed = log.getLastCommittedIndex();
        }
        assertEquals(6, committed, "the follower commits the entries after the snapshot");
        assertEquals(List.of("t1/5", "t1/6"), durableLog(properties, follower, group, new SnapshotStateMachine(snapshot),
                5), "the log on disk after a restart");
    }

    /**
     * While a follower installs a base, it answers each append with a next index below the leader's first entry (M1-41).
     * The leader notifies only a follower whose next entry it no longer has. Unpatched, the answer names the end of the
     * follower's own log, here a tail that reaches past the leader's: the leader then sends neither entries nor
     * notifications, and a follower that restarts during the install stays behind.
     */
    @Test
    @Timeout(60)
    void aFollowerThatInstallsABaseNeverNamesAnEntryTheLeaderHasNot(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer old = peer("old");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, old, next);
        RaftProperties properties = properties(directory, follower);
        RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, false);
        try (RaftServer server = start(properties, follower, group, new InstallingStateMachine(),
                RaftStorage.StartupOption.FORMAT)) {
            var tail = appendWhenReady(server, request(group, old, follower, 1, 1, null, 0, 9, 1))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(9, tail.getMatchIndex());

            // The next leader's log starts at 4 and ends at 6.
            var notification = server.installSnapshot(notification(group, next, follower, 2, termIndex(1, 4)));
            assertEquals(InstallSnapshotResult.IN_PROGRESS, notification.getResult());
            var heartbeat = server.appendEntriesAsync(request(group, next, follower, 3, 2, null, 1, 0, 6))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.INCONSISTENCY, heartbeat.getResult());
            assertEquals(3, heartbeat.getNextIndex(), "an entry that the leader no longer has");
            var entries = server.appendEntriesAsync(request(group, next, follower, 4, 2, termIndex(1, 4), 5, 6, 6))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.INCONSISTENCY, entries.getResult());
            assertEquals(3, entries.getNextIndex(), "an entry that the leader no longer has");
        }
    }

    /** The same for a leader that still has its whole log: the answer stays a valid index and refuses the append. */
    @Test
    @Timeout(60)
    void aFollowerThatInstallsABaseStillRefusesAppendsOfALeaderWithItsWholeLog(@TempDir Path directory)
            throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer other = peer("other");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, other);
        RaftProperties properties = properties(directory, follower);
        RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, false);
        try (RaftServer server = start(properties, follower, group, new InstallingStateMachine(),
                RaftStorage.StartupOption.FORMAT)) {
            appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, -1)).get(20, TimeUnit.SECONDS);
            var notification = server.installSnapshot(notification(group, leader, follower, 1, termIndex(1, 0)));
            assertEquals(InstallSnapshotResult.IN_PROGRESS, notification.getResult());
            var answer = server.appendEntriesAsync(request(group, leader, follower, 3, 1, termIndex(1, 2), 3, 4, -1))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.INCONSISTENCY, answer.getResult(), "the install is still running");
            assertEquals(0, answer.getNextIndex());
        }
    }

    /**
     * A request that relies on the entries of the request before it must be written after them (M1-25). Request A is held
     * between its registration, which lets B pass the check of its previous entry, and the queuing of its write.
     * Unpatched, B's write runs first and fails, and every later append of this follower fails with it.
     */
    @Test
    @Timeout(60)
    void anAppendNeverOvertakesTheOneItReliesOn(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, peer("other"));
        RaftProperties properties = properties(directory, follower);
        try (RaftServer server = start(properties, follower, group, new HeldFlushStateMachine(),
                RaftStorage.StartupOption.FORMAT)) {
            appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, 2)).get(20, TimeUnit.SECONDS);
            var registry = HeldAppendRegistration.install(server.getDivision(group.getGroupId()),
                    HeldAppendRegistration.At.AFTER);
            var a = onItsOwnThread(server, request(group, leader, follower, 2, 1, termIndex(1, 2), 3, 4, 2));
            assertTrue(registry.awaitHeld(), "A is registered");
            var b = onItsOwnThread(server, request(group, leader, follower, 3, 1, termIndex(1, 4), 5, 5, 2));
            settle(b);
            registry.release();

            assertEquals(4, a.get(20, TimeUnit.SECONDS).getMatchIndex(), "A is written in full");
            var answer = b.get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.SUCCESS, answer.getResult());
            assertEquals(5, answer.getMatchIndex(), "B is written after A");
        }
        assertEquals(List.of("t1/0", "t1/1", "t1/2", "t1/3", "t1/4", "t1/5"), durableLog(properties, follower, group,
                new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    /**
     * A request of an old leader that passed the term check must not be written after a request of the next leader
     * (M1-25). Unpatched, the old request truncates an entry that the follower has acknowledged to the new leader, which
     * may have counted that acknowledgement toward a commit.
     */
    @Test
    @Timeout(60)
    void aStaleLeadersAppendNeverReplacesAnAcknowledgedEntry(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, next);
        RaftProperties properties = properties(directory, follower);
        try (RaftServer server = start(properties, follower, group, new HeldFlushStateMachine(),
                RaftStorage.StartupOption.FORMAT)) {
            appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, 2)).get(20, TimeUnit.SECONDS);
            var registry = HeldAppendRegistration.install(server.getDivision(group.getGroupId()),
                    HeldAppendRegistration.At.BEFORE);
            var old = onItsOwnThread(server, request(group, leader, follower, 2, 1, termIndex(1, 2), 3, 4, 2));
            assertTrue(registry.awaitHeld(), "the old leader's request passed the term check");
            var newer = onItsOwnThread(server, request(group, next, follower, 3, 2, termIndex(1, 2), 3, 3, 2));
            settle(newer);
            registry.release();

            old.exceptionally(failure -> null).get(20, TimeUnit.SECONDS);
            var answer = newer.get(20, TimeUnit.SECONDS);
            if (answer.getMatchIndex() < 3) {
                // It found the old request's registration and was skipped with it; a leader sends the entry again.
                answer = server.appendEntriesAsync(request(group, next, follower, 4, 2, termIndex(1, 2), 3, 3, 2))
                        .get(20, TimeUnit.SECONDS);
            }
            assertEquals(AppendResult.SUCCESS, answer.getResult());
            assertEquals(3, answer.getMatchIndex(), "the new leader's entry is acknowledged");
        }
        assertEquals(List.of("t1/0", "t1/1", "t1/2", "t2/3"), durableLog(properties, follower, group,
                new HeldFlushStateMachine(), 0), "the acknowledged entry is on disk after a restart");
    }

    /**
     * A queued request must not replace entries that were committed after its check (M1-36). Request B passes the check
     * and waits behind A's flush, because A holds the share of the log's queue that may wait for a sync (M1-51). The commit index then passes B's entry, which has another term than the follower's.
     * In a group, only an install does this; the leader here contradicts itself to get the same state without one.
     * Without the change, B truncates the committed entries.
     */
    @Test
    @Timeout(60)
    void aQueuedAppendNeverReplacesEntriesCommittedSinceItsCheck(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, next);
        RaftProperties properties = properties(directory, follower);
        RaftServerConfigKeys.Log.setQueueElementLimit(properties, 2);
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, -1)).get(20, TimeUnit.SECONDS);
            stateMachine.holdNext = true;
            var a = server.appendEntriesAsync(request(group, next, follower, 2, 2, termIndex(1, 2), 3, 3, -1));
            assertTrue(stateMachine.flushHeld.await(20, TimeUnit.SECONDS), "A reaches its flush");
            var b = server.appendEntriesAsync(request(group, next, follower, 3, 2, termIndex(1, 0), 1, 1, -1));
            server.appendEntriesAsync(request(group, next, follower, 4, 2, termIndex(1, 2), 1, 0, 2))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(2, log.getLastCommittedIndex(), "the commit index passes B's entry");
            assertFalse(b.isDone(), "B waits behind A");
            stateMachine.release.complete(null);

            a.get(20, TimeUnit.SECONDS);
            var refused = assertThrows(ExecutionException.class, () -> b.get(20, TimeUnit.SECONDS));
            assertTrue(refused.getMessage().contains("committed up to 2"), refused::getMessage);
            var later = server.appendEntriesAsync(request(group, next, follower, 5, 2, termIndex(2, 3), 4, 4, 2))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(4, later.getMatchIndex(), "later appends go on");
        }
        assertEquals(List.of("t1/0", "t1/1", "t1/2", "t2/3", "t2/4"), durableLog(properties, follower, group,
                new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    /**
     * A vote states the last entry of the voter's log, so the voter must not add and acknowledge an old leader's entry
     * after it (M1-25). Request B waits behind A's flush, for the same reason as above, when the follower votes for the next leader, whose log ends
     * where the follower's does. Unpatched, B is then written and acknowledged, and the old leader may commit an entry
     * that the next leader does not have.
     */
    @Test
    @Timeout(60)
    void anAppendQueuedBeforeAVoteIsNotAcknowledgedAfterIt(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, next);
        RaftProperties properties = properties(directory, follower);
        // A follower votes for another server only after it has not heard from its leader for this long.
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(1, TimeUnit.SECONDS));
        RaftServerConfigKeys.Log.setQueueElementLimit(properties, 2);
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            stateMachine.holdNext = true;
            var a = appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, -1));
            assertTrue(stateMachine.flushHeld.await(20, TimeUnit.SECONDS), "A reaches its flush");
            // B's entry is a configuration: it takes effect with the entry, so not at all when the write is dropped.
            var configuration = RaftConfigurationProto.newBuilder();
            group.getPeers().forEach(peer -> configuration.addPeers(peer.getRaftPeerProto()));
            var b = server.appendEntriesAsync(request(group, leader, follower, 2, 1, termIndex(1, 2), 3, 3, -1)
                    .toBuilder().setEntries(0, LogEntryProto.newBuilder().setTerm(1).setIndex(3)
                            .setConfigurationEntry(configuration)).build());
            TimeUnit.MILLISECONDS.sleep(1200);

            var vote = server.requestVote(RequestVoteRequestProto.newBuilder()
                    .setServerRequest(RaftRpcRequestProto.newBuilder()
                            .setRequestorId(next.getId().toByteString())
                            .setReplyId(follower.getId().toByteString())
                            .setRaftGroupId(RaftGroupIdProto.newBuilder().setId(group.getGroupId().toByteString()))
                            .setCallId(3))
                    .setCandidateTerm(2)
                    .setCandidateLastEntry(termIndex(1, 2))
                    .build());
            assertTrue(vote.getServerReply().getSuccess(), "the follower votes for a log that ends at index 2");
            stateMachine.release.complete(null);

            a.get(20, TimeUnit.SECONDS);
            var answer = b.get(20, TimeUnit.SECONDS);
            assertEquals(AppendResult.NOT_LEADER, answer.getResult(),
                    "index 3 is not acknowledged to the leader of term 1 after a vote in term 2");
            assertEquals(2, answer.getTerm(), "the old leader learns the new term");
            var division = server.getDivision(group.getGroupId());
            assertEquals(2, division.getRaftLog().getLastEntryTermIndex().getIndex(),
                    "the log ends where the vote said");
            assertTrue(division.getRaftConf().getLogEntryIndex() < 3, "the dropped configuration is not in effect: "
                    + division.getRaftConf());
        }
    }

    /**
     * The next requests enter the log while the first one syncs, so that their entries can share a sync (M1-51). None is
     * acknowledged before its own sync. An entry that is in the log counts in a vote, although nothing acknowledged it.
     */
    @Test
    @Timeout(60)
    void laterAppendsEnterTheLogWhileTheFirstOneSyncs(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, next);
        RaftProperties properties = properties(directory, follower);
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(1, TimeUnit.SECONDS));
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            stateMachine.holdNext = true;
            var a = appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, 5));
            assertTrue(stateMachine.flushHeld.await(20, TimeUnit.SECONDS), "A reaches its flush");
            var b = server.appendEntriesAsync(request(group, leader, follower, 2, 1, termIndex(1, 2), 3, 4, 5));
            var c = server.appendEntriesAsync(request(group, leader, follower, 3, 1, termIndex(1, 4), 5, 5, 5));
            var repeated = server.appendEntriesAsync(request(group, leader, follower, 4, 1, termIndex(1, 4), 5, 5, 5));
            await(() -> hasTerm(log, 1, 5), "C is in the log while A syncs");
            var heartbeat = server.appendEntriesAsync(request(group, leader, follower, 5, 1, termIndex(1, 5), 1, 0, 5))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(-1, heartbeat.getMatchIndex(), "nothing is synced");
            TimeUnit.MILLISECONDS.sleep(1200);
            assertFalse(vote(server, group, next, follower, 2, termIndex(1, 4)), "the voter's log ends at index 5");
            assertTrue(vote(server, group, next, follower, 3, termIndex(1, 5)));
            for (var reply : List.of(a, b, c, repeated)) {
                assertFalse(reply.isDone(), "no reply before the sync");
            }
            assertEquals(-1, log.getLastCommittedIndex());
            stateMachine.release.complete(null);
            for (var reply : List.of(a, b, c, repeated)) {
                assertEquals(AppendResult.NOT_LEADER, reply.get(20, TimeUnit.SECONDS).getResult(), "the voter voted since");
            }
            var after = server.appendEntriesAsync(request(group, next, follower, 6, 3, termIndex(1, 5), 6, 6, 5))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(6, after.getMatchIndex());
        }
        assertEquals(List.of("t1/0", "t1/1", "t1/2", "t1/3", "t1/4", "t1/5", "t3/6"), durableLog(properties, follower,
                group, new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    /** Two leaders replace the tail while the first truncation still waits: each one bounds what counts as flushed. */
    @Test
    @Timeout(60)
    void twoTruncationsCanWait(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer second = peer("second");
        RaftPeer third = peer("third");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, second, third);
        RaftProperties properties = properties(directory, follower);
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            appendWhenReady(server, request(group, second, follower, 1, 1, null, 0, 5, 0)).get(20, TimeUnit.SECONDS);
            stateMachine.holdTruncate = true;
            var b = server.appendEntriesAsync(request(group, second, follower, 2, 2, termIndex(1, 2), 3, 5, 0));
            assertTrue(stateMachine.truncateHeld.await(20, TimeUnit.SECONDS), "B truncates at 3");
            await(() -> hasTerm(log, 2, 5), "B is in the log cache");
            var c = server.appendEntriesAsync(request(group, third, follower, 3, 3, termIndex(2, 3), 4, 6, 0));
            await(() -> hasTerm(log, 3, 6), "C is in the log cache");
            assertTrue(log.getFlushIndex() < 3, "flushed up to " + log.getFlushIndex());
            assertFalse(b.isDone() || c.isDone());
            stateMachine.releaseTruncate.complete(null);
            assertEquals(6, c.get(20, TimeUnit.SECONDS).getMatchIndex());
            assertEquals(6, log.getFlushIndex());
        }
        assertEquals(List.of("t1/0", "t1/1", "t1/2", "t2/3", "t3/4", "t3/5", "t3/6"), durableLog(properties, follower,
                group, new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    private static boolean vote(RaftServer server, RaftGroup group, RaftPeer candidate, RaftPeer voter, long term,
            TermIndexProto last) throws IOException {
        return server.requestVote(RequestVoteRequestProto.newBuilder()
                .setServerRequest(RaftRpcRequestProto.newBuilder()
                        .setRequestorId(candidate.getId().toByteString())
                        .setReplyId(voter.getId().toByteString())
                        .setRaftGroupId(RaftGroupIdProto.newBuilder().setId(group.getGroupId().toByteString()))
                        .setCallId(term))
                .setCandidateTerm(term).setCandidateLastEntry(last).build()).getServerReply().getSuccess();
    }

    /** A failed write fails the queued write that relies on it, and no later one (M1-25). */
    @Test
    @Timeout(60)
    void aFailedAppendDoesNotFailTheLaterOnes(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer leader = peer("leader");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, leader, peer("other"));
        RaftProperties properties = properties(directory, follower);
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            stateMachine.holdNext = true;
            var first = appendWhenReady(server, request(group, leader, follower, 1, 1, null, 0, 2, 2));
            assertTrue(stateMachine.flushHeld.await(20, TimeUnit.SECONDS), "the first write reaches its flush");
            stateMachine.failAt = 3;
            var a = server.appendEntriesAsync(failing(request(group, leader, follower, 2, 1, termIndex(1, 2), 3, 4, 2), 3));
            var b = server.appendEntriesAsync(request(group, leader, follower, 3, 1, termIndex(1, 4), 5, 5, 2));
            stateMachine.release.complete(null);

            assertEquals(2, first.get(20, TimeUnit.SECONDS).getMatchIndex());
            assertThrows(ExecutionException.class, () -> a.get(20, TimeUnit.SECONDS), "A fails");
            var refused = assertThrows(ExecutionException.class, () -> b.get(20, TimeUnit.SECONDS), "B relies on A");
            assertTrue(refused.toString().contains("is not in the log"), refused.toString());
            var resent = server.appendEntriesAsync(request(group, leader, follower, 4, 1, termIndex(1, 2), 3, 5, 2))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(5, resent.getMatchIndex(), "the resend is written in full");
        }
        assertEquals(List.of("t1/0", "t1/1", "t1/2", "t1/3", "t1/4", "t1/5"), durableLog(properties, follower, group,
                new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    /**
     * An append that fails after it truncated the log leaves the truncation pending. A resend of what the log cache
     * already holds writes nothing, so it must not end the bound that keeps the replaced range unacknowledged.
     */
    @Test
    @Timeout(60)
    void aResendThatWritesNothingDoesNotEndThePendingTruncation(@TempDir Path directory) throws Exception {
        RaftPeer follower = peer("follower");
        RaftPeer first = peer("first");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), follower, first, next);
        RaftProperties properties = properties(directory, follower);
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.FORMAT)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            appendWhenReady(server, request(group, first, follower, 1, 1, null, 0, 2, 0)).get(20, TimeUnit.SECONDS);
            stateMachine.holdTruncate = true;
            stateMachine.failAt = 2;
            var b = server.appendEntriesAsync(failing(request(group, next, follower, 2, 2, termIndex(1, 0), 1, 2, 0), 2));
            assertThrows(ExecutionException.class, () -> b.get(20, TimeUnit.SECONDS), "B fails at its second entry");
            assertTrue(hasTerm(log, 2, 1), "B's first entry is in the log cache");

            var repeated = server.appendEntriesAsync(request(group, next, follower, 3, 2, termIndex(1, 0), 1, 1, 1))
                    .get(20, TimeUnit.SECONDS);
            assertTrue(repeated.getMatchIndex() < 1, "index 1 is not durable: " + repeated.getMatchIndex());
            assertEquals(0, log.getLastCommittedIndex(), "nothing above index 0 is committed");

            stateMachine.releaseTruncate.complete(null);
            var resent = server.appendEntriesAsync(request(group, next, follower, 4, 2, termIndex(1, 0), 1, 2, 2))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(2, resent.getMatchIndex(), "a write that completes ends the bound");
            assertEquals(2, log.getLastCommittedIndex());
        }
        assertEquals(List.of("t1/0", "t2/1", "t2/2"), durableLog(properties, follower, group,
                new HeldFlushStateMachine(), 0), "the log on disk after a restart");
    }

    /**
     * A voter wins an election while its log still truncates (M1-53). The flush index falls only when the truncation
     * ends, and the entry with which the leader starts its term lies below the old one. The leader must not count that
     * entry as its own before it is written: with one follower it would be committed with a single durable copy.
     *
     * <p>A follower starts no election by itself while an append is in progress, and the append waits for the truncation.
     * But a vote request of a later term makes it forget the appends in progress. It also accepts a request to start an
     * election, although a correct leader sends none before the voter has acknowledged its whole log.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(90)
    void aNewLeaderDoesNotCountAnEntryBehindAPendingTruncation(boolean requested, @TempDir Path directory)
            throws Exception {
        RaftPeer candidate = peer("candidate");
        RaftPeer voter = peer("voter");
        RaftPeer next = peer("next");
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), candidate, voter, next);
        RaftProperties properties = properties(directory.resolve("candidate"), candidate);
        RaftProperties others = properties(directory.resolve("voter"), voter);
        // Both follow as long as they hear from the leaders that the test plays, and then vote for another one.
        for (var each : List.of(properties, others)) {
            RaftServerConfigKeys.Rpc.setTimeoutMin(each, TimeDuration.valueOf(1, TimeUnit.SECONDS));
            RaftServerConfigKeys.Rpc.setTimeoutMax(each, TimeDuration.valueOf(2, TimeUnit.SECONDS));
        }
        var stateMachine = new HeldFlushStateMachine();
        try (RaftServer other = start(others, voter, group,
                new HeldFlushStateMachine(), RaftStorage.StartupOption.FORMAT);
                RaftServer server = start(properties, candidate, group, stateMachine,
                        RaftStorage.StartupOption.FORMAT)) {
            var division = server.getDivision(group.getGroupId());
            RaftLog log = division.getRaftLog();
            RaftLog othersLog = other.getDivision(group.getGroupId()).getRaftLog();
            var old = appendWhenReady(server, request(group, voter, candidate, 1, 1, null, 0, 5, 0))
                    .get(20, TimeUnit.SECONDS);
            assertEquals(5, old.getMatchIndex(), "entries 0..5 of term 1 are durable");
            // Ratis does not count the vote of a voter whose log is empty.
            appendWhenReady(other, request(group, next, voter, 1, 1, null, 0, 2, 0)).get(20, TimeUnit.SECONDS);

            stateMachine.holdTruncate = true;
            server.appendEntriesAsync(request(group, next, candidate, 2, 2, termIndex(1, 2), 3, 4, 0));
            assertTrue(stateMachine.truncateHeld.await(20, TimeUnit.SECONDS), "the log truncates at 3");
            await(() -> hasTerm(log, 2, 4), "the entries of term 2 are in the log cache");
            if (requested) {
                assertTrue(server.startLeaderElection(StartLeaderElectionRequestProto.newBuilder()
                        .setServerRequest(request(group, next, candidate, 3, 2, null, 1, 0, 0).getServerRequest())
                        .setLeaderLastEntry(termIndex(2, 4)).build()).getServerReply().getSuccess());
            } else {
                assertFalse(server.requestVote(RequestVoteRequestProto.newBuilder()
                        .setServerRequest(request(group, voter, candidate, 3, 3, null, 1, 0, 0).getServerRequest())
                        .setCandidateTerm(3).setCandidateLastEntry(termIndex(1, 2)).build()).getServerReply()
                        .getSuccess(), "the other voter's log is behind");
            }
            await(() -> division.getInfo().isLeader()
                    && othersLog.getLastEntryTermIndex().getTerm() == division.getInfo().getCurrentTerm()
                    && othersLog.getFlushIndex() == othersLog.getLastEntryTermIndex().getIndex(),
                    "the voter wins, and the other one holds its first entry");
            long start = othersLog.getFlushIndex();
            assertTrue(hasTerm(log, division.getInfo().getCurrentTerm(), start), "that entry is in the leader's cache");
            TimeUnit.MILLISECONDS.sleep(1_000);
            assertTrue(log.getLastCommittedIndex() < 3, "the leader's own entries are not written, only one other voter "
                    + "holds them, and still it committed up to " + log.getLastCommittedIndex());
            assertTrue(stateMachine.getLastAppliedTermIndex().getIndex() < 3, "nothing from index 3 on is applied");
            assertTrue(log.getFlushIndex() < 3, "nothing from index 3 on is flushed: " + log.getFlushIndex());

            stateMachine.releaseTruncate.complete(null);
            await(() -> log.getLastCommittedIndex() >= start, "it commits once its log is durable");
            assertTrue(log.getFlushIndex() >= start);
        }
    }

    private static void await(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, what);
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    /** gRPC delivers the requests of two streams on two threads. */
    private static CompletableFuture<AppendEntriesReplyProto> onItsOwnThread(RaftServer server,
            AppendEntriesRequestProto request) {
        var reply = new CompletableFuture<AppendEntriesReplyProto>();
        Thread.ofPlatform().daemon().start(() -> {
            try {
                server.appendEntriesAsync(request).whenComplete((answer, failure) -> {
                    if (failure == null) {
                        reply.complete(answer);
                    } else {
                        reply.completeExceptionally(failure);
                    }
                });
            } catch (IOException | RuntimeException failure) {
                reply.completeExceptionally(failure);
            }
        });
        return reply;
    }

    /** Gives a request time to finish, which it can only while nothing makes it wait for the held one. */
    private static void settle(CompletableFuture<AppendEntriesReplyProto> request) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!request.isDone() && System.nanoTime() < until) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    /** The log entries from the given index on, read from disk by a restarted follower. */
    private static List<String> durableLog(RaftProperties properties, RaftPeer follower, RaftGroup group,
            StateMachine stateMachine, long from) throws Exception {
        List<String> entries = new ArrayList<>();
        try (RaftServer server = start(properties, follower, group, stateMachine, RaftStorage.StartupOption.RECOVER)) {
            RaftLog log = server.getDivision(group.getGroupId()).getRaftLog();
            var last = log.getLastEntryTermIndex();
            for (long index = from; last != null && index <= last.getIndex(); index++) {
                entries.add(log.get(index).getStateMachineLogEntry().getLogData().toStringUtf8());
            }
        }
        return entries;
    }

    private static boolean hasTerm(RaftLog log, long term, long index) {
        var stored = log.getTermIndex(index);
        return stored != null && stored.getTerm() == term;
    }

    private static TermIndexProto termIndex(long term, long index) {
        return TermIndexProto.newBuilder().setTerm(term).setIndex(index).build();
    }

    /** Ratis initializes the state machine right before it opens the log. */
    private static class MarkedStateMachine extends BaseStateMachine {
        @Override
        public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage storage) throws IOException {
            super.initialize(server, groupId, storage);
            var snapshot = getLatestSnapshot();
            LogMarks.accept(storage.getStorageDir().getRoot().toPath(),
                    snapshot == null ? -1 : snapshot.getTermIndex().getIndex());
        }
    }

    /** Holds the next log flush, or the next log truncation, until released, and can fail the append of one entry. */
    private static final class HeldFlushStateMachine extends MarkedStateMachine implements StateMachine.DataApi {
        private final CountDownLatch flushHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private volatile boolean holdNext;
        private final CountDownLatch truncateHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> releaseTruncate = new CompletableFuture<>();
        private volatile boolean holdTruncate;
        private volatile long failAt = -1;

        /** The log calls this just before it takes an entry that {@link #failing} marked. */
        @Override
        public CompletableFuture<?> link(DataStream stream, LogEntryProto entry) {
            if (entry.getIndex() == failAt) {
                failAt = -1;
                throw new IllegalStateException("Injected failure at index " + entry.getIndex());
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

        @Override
        public CompletableFuture<Void> truncate(long index) {
            if (holdTruncate) {
                holdTruncate = false;
                truncateHeld.countDown();
                return releaseTruncate;
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    /** A state machine that reports a snapshot at the given position and has applied up to it. */
    private static final class SnapshotStateMachine extends MarkedStateMachine {
        private final TermIndex snapshot;

        SnapshotStateMachine(TermIndex snapshot) {
            this.snapshot = snapshot;
        }

        @Override
        public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage storage) throws IOException {
            super.initialize(server, groupId, storage);
            updateLastAppliedTermIndex(snapshot);
        }

        @Override
        public SnapshotInfo getLatestSnapshot() {
            return new SnapshotInfo() {
                @Override
                public TermIndex getTermIndex() {
                    return snapshot;
                }

                @Override
                public List<FileInfo> getFiles() {
                    return List.of();
                }
            };
        }
    }

    /** A state machine whose install of the leader's base never ends. */
    private static final class InstallingStateMachine extends MarkedStateMachine {
        @Override
        public CompletableFuture<TermIndex> notifyInstallSnapshotFromLeader(RoleInfoProto role, TermIndex first) {
            return new CompletableFuture<>();
        }
    }

    private static InstallSnapshotRequestProto notification(RaftGroup group, RaftPeer leader, RaftPeer follower,
            long term, TermIndexProto first) {
        return InstallSnapshotRequestProto.newBuilder()
                .setServerRequest(RaftRpcRequestProto.newBuilder()
                        .setRequestorId(leader.getId().toByteString())
                        .setReplyId(follower.getId().toByteString())
                        .setRaftGroupId(RaftGroupIdProto.newBuilder().setId(group.getGroupId().toByteString()))
                        .setCallId(0))
                .setLeaderTerm(term)
                .setNotification(InstallSnapshotRequestProto.NotificationProto.newBuilder()
                        .setFirstAvailableTermIndex(first))
                .build();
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

    /** Entries first..last of the term (none when last is below first), as that term's leader sends them. */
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
        for (long index = first; index <= last; index++) {
            builder.addEntries(LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                    .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                            .setClientId(CLIENT)
                            .setCallId(term * 1000 + index)
                            .setLogData(ByteString.copyFromUtf8(content(term, index)))));
        }
        return builder.build();
    }

    /** The request with its entry {@code index} marked, so that a {@link HeldFlushStateMachine} can fail its append. */
    private static AppendEntriesRequestProto failing(AppendEntriesRequestProto request, long index) {
        var builder = request.toBuilder();
        builder.getEntriesBuilderList().stream().filter(entry -> entry.getIndex() == index).forEach(entry -> entry
                .getStateMachineLogEntryBuilder().setType(StateMachineLogEntryProto.Type.DATASTREAM));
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
