package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.InterruptedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * ADR 0009, the M1-15 amendment, with three voters in one JVM: which causes of a held leader lead to a handover and
 * which do not. {@link PointLeaderHandoverCrashIT} runs the voters as processes and kills them.
 */
class PointLeaderHandoverIT {
    private static final ByteString VALUE = ByteString.copyFrom(new byte[2048]);
    private static final long AFTER_MILLIS = 1_500;

    @TempDir
    Path directory;

    /** The voters whose publications fail or hang. */
    private volatile Predicate<String> sick = voter -> false;
    private final CountDownLatch release = new CountDownLatch(1);
    private long submissionTimeoutMillis = 5_000;
    /** The voter that applies its next command only after the submission timeout, or -1. */
    private final AtomicInteger applyLateOn = new AtomicInteger(-1);
    private volatile long diagUntil = System.nanoTime();

    @ParameterizedTest
    @CsvSource({"fail, false", "hang, false", "fail, true", "hang, true"})
    @Timeout(120)
    void theVoterWithALowDebtTakesOver(String mode, boolean reads) throws Exception {
        try (var cluster = start(mode)) {
            int leader = cluster.awaitLeader();
            cluster.awaitNoEmptyLog();
            var node = cluster.nodes().get(leader);
            String sickId = cluster.peerId(leader).toString();
            sick = sickId::equals;
            var done = new AtomicBoolean();
            var gets = new AtomicInteger();
            var getsAtTheHold = new AtomicInteger();
            var appendedInTheHold = new AtomicLong();
            node.handover().orElseThrow().onStep(step -> {
                if (step == LeaderHandover.Step.HELD) {
                    // Long enough for several Gets: without the hold, their entries would cost the target its votes.
                    getsAtTheHold.set(gets.get());
                    try {
                        long before = node.logProgress().flushed();
                        Thread.sleep(200);
                        appendedInTheHold.set(node.logProgress().flushed() - before);
                    } catch (java.io.IOException | InterruptedException failure) {
                        throw new IllegalStateException(failure);
                    }
                }
            });
            Thread reader = null;
            try (var rpc = cluster.rpc(leader)) {
                int puts = fillUntilHeld(cluster, rpc);
                if (reads) {
                    reader = Thread.ofPlatform().start(() -> {
                        while (!done.get()) {
                            try {
                                rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                                        .get(PointFaultCluster.get(ByteString.copyFromUtf8("key-1")));
                                gets.incrementAndGet();
                                // Slow enough that G, which is spent after about 200 Gets, lasts until the hold.
                                Thread.sleep(20);
                            } catch (StatusRuntimeException | InterruptedException moved) {
                                // The leadership moved.
                            }
                        }
                    });
                }
                int next = cluster.awaitLeaderExcluding(leader);
                await(() -> node.handover().orElseThrow().lastAttempt() != null, "the old leader's attempt ends");
                assertEquals(LeaderHandover.Outcome.HANDED_OVER, node.handover().orElseThrow().lastAttempt());
                assertEquals(1, node.handover().orElseThrow().handovers());
                assertNotEquals(leader, next);
                try (var other = cluster.rpc(next)) {
                    for (int i = 0; i < 20; i++) {
                        put(cluster, other, "after-" + i, 5_000 + i);
                    }
                    for (int i = 0; i < puts; i++) {
                        assertEquals(VALUE, other.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                                .get(PointFaultCluster.get(ByteString.copyFromUtf8("key-" + i))).getValue(),
                                "an acknowledged Put is kept");
                    }
                }
                assertEquals(0, appendedInTheHold.get(), "nothing is proposed while the leader hands over");
                if (reads) {
                    assertTrue(getsAtTheHold.get() > 20, "Gets ran until the hold: " + getsAtTheHold);
                }
                long committed = cluster.nodes().get(next).logProgress().committed();
                await(() -> node.logProgress().applied() >= committed, "the old leader follows");
                for (var voter : cluster.nodes()) {
                    assertTrue(voter.health().serving(), "every voter stays healthy");
                }
            } finally {
                done.set(true);
                release.countDown();
                if (reader != null) {
                    reader.join();
                }
            }
        }
    }

    /**
     * What happened to this leader before must not keep it from handing over: a request that timed out while its entry
     * was applied late, or a volume of its own that stalls. Four writers go on during the handover.
     */
    @ParameterizedTest
    @CsvSource({"none", "timeout", "timeout", "timeout"})
    @Timeout(120)
    void handsOverUnderConcurrentWritesWhateverHappenedBefore(String before) throws Exception {
        submissionTimeoutMillis = 600;
        try (var cluster = start("fail")) {
            int leader = cluster.awaitLeader();
            cluster.awaitNoEmptyLog();
            var node = cluster.nodes().get(leader);
            if (before.equals("stalledSync")) {
                node.onSyncProbe(measured -> {
                    try {
                        release.await();
                    } catch (InterruptedException closing) {
                        throw new IllegalStateException(closing);
                    }
                    return measured;
                });
            }
            var acknowledged = new ConcurrentLinkedQueue<ByteString>();
            var done = new AtomicBoolean();
            var mutations = new AtomicInteger(10_000);
            var writers = new ArrayList<Thread>();
            try (var rpc = cluster.rpc(leader)) {
                put(cluster, rpc, "warm", 9_000);
                if (before.equals("timeout")) {
                    diagUntil = System.nanoTime() + 3_000_000_000L;
                    System.out.println("DIAG arm leader=" + leader + " at " + System.nanoTime() / 1_000_000 + " " + node.raftStateSummary());
                    applyLateOn.set(leader);
                    try {
                    var slow = assertThrows(StatusRuntimeException.class,
                            () -> rpc.stub().withDeadlineAfter(10, TimeUnit.SECONDS)
                                    .put(cluster.put(ByteString.copyFromUtf8("slow"), VALUE, 9_001)));
                    assertEquals(Status.Code.DEADLINE_EXCEEDED, slow.getStatus().getCode());
                    } finally {
                        System.out.println("DIAG slow put ended at " + System.nanoTime() / 1_000_000 + " " + node.raftStateSummary());
                    }
                    put(cluster, rpc, "recovered", 9_002);
                }
                sick = cluster.peerId(leader).toString()::equals;
                for (int writer = 0; writer < 4; writer++) {
                    writers.add(Thread.ofPlatform().start(() -> {
                        while (!done.get()) {
                            int mutation = mutations.incrementAndGet();
                            var key = ByteString.copyFromUtf8("writer-" + mutation);
                            try {
                                rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS).put(cluster.put(key, VALUE, mutation));
                                acknowledged.add(key);
                            } catch (StatusRuntimeException held) {
                                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
                            }
                        }
                    }));
                }
                int next = cluster.awaitLeaderExcluding(leader);
                await(() -> node.handover().orElseThrow().lastAttempt() == LeaderHandover.Outcome.HANDED_OVER,
                        "the old leader hands over");
                done.set(true);
                for (var writer : writers) {
                    writer.join();
                }
                assertTrue(acknowledged.size() > 20, "writes were acknowledged: " + acknowledged.size());
                try (var other = cluster.rpc(next)) {
                    put(cluster, other, "after", 9_003);
                    for (var key : acknowledged) {
                        assertEquals(VALUE, other.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                                .get(PointFaultCluster.get(key)).getValue(), "an acknowledged Put is kept");
                    }
                }
            } finally {
                done.set(true);
                release.countDown();
            }
        }
    }

    /** The peer endpoint answers members of the group only. */
    @Test
    @Timeout(120)
    void onlyAMemberLearnsAVotersStatus() throws Exception {
        try (var cluster = start("fail")) {
            int leader = cluster.awaitLeader();
            cluster.awaitNoEmptyLog();
            int other = (leader + 1) % 3;
            String asked = cluster.peerId(other).toString();
            var targets = Map.of(asked, cluster.group().getPeer(cluster.peerId(other)).getAddress());
            var identity = LocalCheckpoints.identity(cluster.group(), cluster.incarnation());
            long committed = cluster.nodes().get(leader).logProgress().committed();
            var answers = VoterStatusClient.ask(targets, identity, cluster.peerId(leader).toString(), committed,
                    Duration.ofSeconds(5));
            assertEquals(1, answers.size());
            assertTrue(answers.getFirst().serving() && answers.getFirst().applied() >= committed
                    && answers.getFirst().debt() >= 0, answers::toString);
            assertEquals(java.util.List.of(),
                    VoterStatusClient.ask(targets, identity, "stranger", committed, Duration.ofSeconds(5)));
            assertEquals(java.util.List.of(), VoterStatusClient.ask(targets,
                    LocalCheckpoints.identity(cluster.group(), PointFaultCluster.newIncarnation()),
                    cluster.peerId(leader).toString(), committed, Duration.ofSeconds(5)));
        }
    }

    /** A cause that all voters share: no voter is better off, so the leader stays, and admits again once it is gone. */
    @Test
    @Timeout(120)
    void theLeaderStaysWhenNoVoterCanPublish() throws Exception {
        try (var cluster = start("fail")) {
            int leader = cluster.awaitLeader();
            cluster.awaitNoEmptyLog();
            sick = voter -> true;
            var node = cluster.nodes().get(leader);
            long term = node.currentTerm();
            try (var rpc = cluster.rpc(leader)) {
                fillUntilHeld(cluster, rpc);
                await(() -> node.handover().orElseThrow().lastAttempt() == LeaderHandover.Outcome.NO_VOTER,
                        "the leader finds no voter");
                Thread.sleep(2 * AFTER_MILLIS);
                assertTrue(node.isLeader(), "the leader stays");
                assertEquals(term, node.currentTerm(), "and nobody stood for an election");
                sick = voter -> false;
                put(cluster, rpc, "after", 5_000);
                assertEquals(0, node.handover().orElseThrow().handovers());
            }
        }
    }

    /** The cause of the handover that timed out in the measurements: votes that take longer than an election. */
    @Test
    @Timeout(120)
    void theLeaderStaysWhileTheOthersSyncTooSlowlyToVote() throws Exception {
        try (var cluster = start("fail")) {
            int leader = cluster.awaitLeader();
            cluster.awaitNoEmptyLog();
            sick = cluster.peerId(leader).toString()::equals;
            var slow = new AtomicBoolean(true);
            for (var voter : cluster.nodes()) {
                voter.onSyncProbe(measured -> slow.get() ? TimeUnit.MILLISECONDS.toNanos(400) : measured);
            }
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                fillUntilHeld(cluster, rpc);
                await(() -> node.handover().orElseThrow().lastAttempt() == LeaderHandover.Outcome.NO_VOTER,
                        "the leader finds no voter");
                assertTrue(node.isLeader());
                slow.set(false);
                int next = cluster.awaitLeaderExcluding(leader);
                try (var other = cluster.rpc(next)) {
                    put(cluster, other, "after", 5_000);
                }
            }
        }
    }

    private PointFaultCluster start(String mode) throws Exception {
        CheckpointPublisher.Hook hook = cut -> {
            String thread = Thread.currentThread().getName();
            int at = thread.indexOf('@');
            if (cut != CheckpointPublisher.Cut.MANIFEST_CHECKED || at < 0 || !sick.test(thread.substring(0, at))) {
                return;
            }
            if (mode.equals("fail")) {
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
            try {
                release.await();
            } catch (InterruptedException interrupted) {
                throw new InterruptedIOException();
            }
        };
        Consumer<RaftProperties> tuning = properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, 256 << 10);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, 64 << 10);
            properties.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY, 100);
            properties.setLong(RatisPointNode.SUBMISSION_TIMEOUT_KEY, submissionTimeoutMillis);
            properties.setLong(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, AFTER_MILLIS);
        };
        return PointFaultCluster.start(directory,
                IntStream.range(0, 3).<RocksPointStore.BeforeWrite>mapToObj(slot -> (term, index, command) -> {
                    if (applyLateOn.get() >= 0 || System.nanoTime() - diagUntil < 0) {
                        System.out.println("DIAG apply slot=" + slot + " index=" + index + " term=" + term + " "
                                + (command == null ? "metadata" : command.getClass().getSimpleName()) + " at " + System.nanoTime() / 1_000_000);
                    }
                    if (applyLateOn.compareAndSet(slot, -1)) {
                        System.out.println("DIAG late begins slot=" + slot + " index=" + index + " by " + 2 * submissionTimeoutMillis);
                        // Not a park, which returns at once if the thread was unparked before.
                        try {
                            Thread.sleep(2 * submissionTimeoutMillis);
                        } catch (InterruptedException closing) {
                            Thread.currentThread().interrupt();
                            System.out.println("DIAG late interrupted");
                        }
                        System.out.println("DIAG late ends at " + System.nanoTime() / 1_000_000);
                    }
                }).toList(), (a, b) -> true,
                tuning, hook);
    }

    private static int fillUntilHeld(PointFaultCluster cluster, PointFaultCluster.Rpc rpc) {
        for (int puts = 0; puts < 2_000; puts++) {
            try {
                rpc.stub().withDeadlineAfter(10, TimeUnit.SECONDS)
                        .put(cluster.put(ByteString.copyFromUtf8("key-" + puts), VALUE, puts + 1));
            } catch (StatusRuntimeException rejected) {
                assertEquals(PointRpcService.CHECKPOINT_BACKLOG,
                        rejected.getTrailers().get(PointRpcService.REJECTION_REASON), rejected::toString);
                return puts;
            }
        }
        return fail("The leader never held a Put");
    }

    private static void put(PointFaultCluster cluster, PointFaultCluster.Rpc rpc, String key, int mutation) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (true) {
            try {
                rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                        .put(cluster.put(ByteString.copyFromUtf8(key), VALUE, mutation));
                return;
            } catch (StatusRuntimeException rejected) {
                if (System.nanoTime() > until) {
                    throw rejected;
                }
                Thread.sleep(50);
            }
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.test()) {
            if (System.nanoTime() > until) {
                fail("Timed out waiting: " + description);
            }
            Thread.sleep(10);
        }
    }
}
