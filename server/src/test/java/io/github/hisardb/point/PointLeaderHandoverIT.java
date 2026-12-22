package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import java.io.InterruptedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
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
                                Thread.sleep(5);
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
                if (reads) {
                    assertTrue(gets.get() > 0, "Gets ran before the handover");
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
                voter.onSyncProbe(measured -> slow.get() ? TimeUnit.MILLISECONDS.toNanos(200) : measured);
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
            properties.setLong(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, AFTER_MILLIS);
        };
        return PointFaultCluster.start(directory,
                Collections.<RocksPointStore.BeforeWrite>nCopies(3, (term, index, command) -> {}), (a, b) -> true,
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
