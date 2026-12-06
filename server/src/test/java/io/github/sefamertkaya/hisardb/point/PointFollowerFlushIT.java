package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Observes whether a follower can apply, and therefore publish a base at, a log position that its own log has not
 * flushed. A voter that restarts with a base ahead of its retained log would refuse to start. The follower flushes
 * synchronously, as production requires. The test says nothing about the leader's own commit or fsync durability.
 */
class PointFollowerFlushIT {
    @TempDir
    Path directory;

    @Test
    @Timeout(120)
    void aFollowerNeverCommitsOrAppliesBeyondItsOwnLogFlush() throws Exception {
        var gateFrom = new AtomicLong(Long.MAX_VALUE);
        var release = new CountDownLatch(1);
        var entered = new java.util.concurrent.atomic.AtomicBoolean();
        var messagesAfterGate = new AtomicLong();
        var gated = new java.util.concurrent.atomic.AtomicInteger(-1);
        var flushes = new java.util.ArrayList<LongConsumer>();
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            int voter = slot;
            flushes.add(index -> {
                if (voter == gated.get() && index >= gateFrom.get()) {
                    entered.set(true);
                    try {
                        release.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
        }
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        try (var cluster = PointFaultCluster.start(directory, hooks, flushes, (sender, receiver) -> {
            if (gateFrom.get() != Long.MAX_VALUE
                    && receiver.equals(org.apache.ratis.protocol.RaftPeerId.valueOf("point-" + gated.get()))) {
                messagesAfterGate.incrementAndGet();
            }
            return true;
        }, p -> {}, cut -> {})) {
            int leader = cluster.awaitLeader();
            gated.set((leader + 1) % PointFaultCluster.VOTERS);
            var follower = cluster.nodes().get(gated.get());
            long leaderCommitted;
            try {
                try (var rpc = cluster.rpc(leader)) {
                    for (int i = 1; i <= 5; i++) {
                        put(cluster, rpc, i);
                    }
                    long committed = cluster.nodes().get(leader).logProgress().committed();
                    await(() -> follower.logProgress().applied() >= committed);
                    gateFrom.set(follower.logProgress().flushed() + 1);
                    for (int i = 6; i <= 25; i++) {
                        put(cluster, rpc, i);
                    }
                }
                leaderCommitted = cluster.nodes().get(leader).logProgress().committed();
                long heldFlush = follower.logProgress().flushed();
                long maxApplied = 0;
                long maxCommitted = 0;
                long minFlushed = Long.MAX_VALUE;
                long maxFlushed = 0;
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                while (System.nanoTime() < until) {
                    var progress = follower.logProgress();
                    maxApplied = Math.max(maxApplied, progress.applied());
                    maxCommitted = Math.max(maxCommitted, progress.committed());
                    minFlushed = Math.min(minFlushed, progress.flushed());
                    maxFlushed = Math.max(maxFlushed, progress.flushed());
                    Thread.sleep(5);
                }
                System.out.printf("Held follower: flushed=%d..%d committed=%d applied=%d, the other voters committed %d%n",
                        minFlushed, maxFlushed, maxCommitted, maxApplied, leaderCommitted);
                assertTrue(entered.get(), "the gate was reached");
                assertTrue(messagesAfterGate.get() > 0, "peer messages reached the held follower during the hold");
                assertTrue(leaderCommitted > heldFlush + 10,
                        "the majority committed well beyond the held follower's flush index");
                assertEquals(heldFlush, maxFlushed, "the gate holds the follower's flush");
                assertTrue(maxCommitted <= maxFlushed, "the follower never learns a commit index beyond its own flush");
                assertTrue(maxApplied <= maxFlushed, "the follower never applies beyond its own flush");
            } finally {
                release.countDown();
            }
            long target = leaderCommitted;
            await(() -> follower.logProgress().applied() >= target);
        }
    }

    private static void put(PointFaultCluster cluster, PointFaultCluster.Rpc rpc, int suffix) {
        var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + suffix % 3))
                .setValue(ByteString.copyFromUtf8("v" + suffix)).setClusterIncarnation(cluster.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix)).build();
        assertEquals(PutResponse.getDefaultInstance(),
                rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Timed out");
    }
}
