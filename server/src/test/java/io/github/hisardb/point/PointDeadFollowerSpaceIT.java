package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR 0006's dead follower on a volume that the Raft log can fill. Each voter sees a volume of fixed capacity, of which
 * its own Raft log directory, measured on disk, uses a part: the log alone moves the level. With the reference profile
 * (install on, M1-08) the other two voters purge past the dead follower and stay at the Normal level while their
 * checkpoints succeed. Without install (the profile before M1-08) the dead follower pins the log, which is the outage
 * ADR 0006 records, and its acceptance test: the leader reaches Critical, rejects without effect and stays up.
 */
class PointDeadFollowerSpaceIT {
    private static final long RESERVE = 128 * 1024;
    private static final long HEADROOM = 128 * 1024;
    /** What the log may use before the level drops below Normal. */
    private static final long LOG_BUDGET = 600 * 1024;
    private static final long TRIGGER_THRESHOLD = 300;

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);
    /** The volume's room for the log; a test raises it to free space. */
    private final java.util.concurrent.atomic.AtomicLong budget = new java.util.concurrent.atomic.AtomicLong(LOG_BUDGET);

    @Test
    @Timeout(400)
    void withTheReferenceProfileADeadFollowerDoesNotFillTheOthers() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            int dead = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            var peak = probeLogs(cluster);
            write(cluster, leader, 1, 5);
            isolated.set(dead);
            var follower = cluster.nodes().get(dead);
            long deadFlushed = follower.logProgress().flushed();
            int next = 6;
            for (int round = 1; round <= 4; round++) {
                next = write(cluster, leader, next, 1000);
                for (int slot : new int[] {leader, other}) {
                    var node = cluster.nodes().get(slot);
                    assertEquals(StorageSpace.Level.NORMAL, node.storage().sample(),
                            "voter " + slot + " stays Normal: its log used " + logBytes(cluster.voterRoot(slot)));
                }
                System.out.printf("Round %d with a dead follower: log bytes leader %d, other %d; peak %d, %d%n",
                        round, logBytes(cluster.voterRoot(leader)), logBytes(cluster.voterRoot(other)),
                        peak.get(leader), peak.get(other));
            }
            assertTrue(peak.get(leader) < LOG_BUDGET && peak.get(other) < LOG_BUDGET, peak.toString());

            isolated.set(-1);
            awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
            assertTrue(follower.reloadsStarted() > 0, "the returning follower installed a base");
            assertTrue(follower.publishedBase().orElseThrow().getIndex() > deadFlushed);
            write(cluster, leader, next, 10);
            for (var node : cluster.nodes()) {
                assertFalse(node.health().stopped(), node.health().toString());
            }
        }
    }

    @Test
    @Timeout(400)
    void withoutInstallADeadFollowerBringsTheLeaderToCriticalWithoutAFailStop() throws Exception {
        try (var cluster = start(properties -> {
            properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, false);
            properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, false);
        })) {
            int leader = cluster.awaitLeader();
            int dead = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            var leaderNode = cluster.nodes().get(leader);
            probeLogs(cluster);
            write(cluster, leader, 1, 5);
            isolated.set(dead);
            ByteString lastValue = null;
            int next = 6;
            try (var rpc = cluster.rpc(leader)) {
                // Puts until the leader rejects one at Low: the dead follower pins the log.
                while (true) {
                    try {
                        assertEquals(PutResponse.getDefaultInstance(), deadline(rpc).put(put(cluster, next)));
                        lastValue = value(next);
                        next++;
                    } catch (StatusRuntimeException rejected) {
                        assertSpaceLow(rejected);
                        break;
                    }
                    assertTrue(next < 20_000, "the log never filled the budget");
                }
                System.out.printf("Low after %d Puts: leader log %d bytes%n", next - 6,
                        logBytes(cluster.voterRoot(leader)));
                assertTrue(next - 6 < 4000, "the reference case writes enough Puts to fill the budget without a purge");
                int rejectedPut = next;
                // Reads still propose a marker each, so they fill the rest until Critical.
                while (leaderNode.storage().sample() != StorageSpace.Level.CRITICAL) {
                    try {
                        assertEquals(lastValue, deadline(rpc).get(PointFaultCluster.get(key(next - 1))).getValue());
                    } catch (StatusRuntimeException rejected) {
                        assertSpaceLow(rejected);
                    }
                }
                System.out.printf("Critical: leader log %d bytes, other voter level %s%n",
                        logBytes(cluster.voterRoot(leader)), cluster.nodes().get(other).storage().sample());
                assertSpaceLow(assertThrows(StatusRuntimeException.class,
                        () -> deadline(rpc).put(put(cluster, rejectedPut))));
                assertSpaceLow(assertThrows(StatusRuntimeException.class,
                        () -> deadline(rpc).get(PointFaultCluster.get(key(rejectedPut)))));
                for (int slot : new int[] {leader, other}) {
                    assertFalse(cluster.nodes().get(slot).health().stopped(), "voter " + slot + " stays up");
                }
                assertTrue(cluster.nodes().get(other).storage().sample() != StorageSpace.Level.NORMAL,
                        "the other voter's log is pinned too");

                // The follower returns and catches up from the pinned log, which moves the purge bound. But Ratis purges
                // only after a new checkpoint, and at Critical nothing is applied beyond the last base: the leader stays
                // Critical by itself.
                // Only once a base covers the last applied entry: an earlier spaced request could still checkpoint and purge.
                await(() -> leaderNode.publishedBase().map(base -> base.getIndex()).orElse(-1L)
                        == leaderNode.logProgress().applied(), "a base covers the last applied entry", Duration.ofSeconds(20));
                isolated.set(-1);
                var returning = cluster.nodes().get(dead);
                awaitApplied(returning, leaderNode.logProgress().committed(), Duration.ofSeconds(150));
                long caughtUp = logBytes(cluster.voterRoot(leader));
                TimeUnit.SECONDS.sleep(3);
                assertEquals(StorageSpace.Level.CRITICAL, leaderNode.storage().sample(),
                        "a returning follower alone does not end Critical without install");
                System.out.printf("Follower caught up; leader still Critical with %d log bytes%n", caughtUp);

                // ADR 0006: once space is freed the leader serves by itself. New writes then trigger a checkpoint whose
                // purge, no longer pinned, gives the space back.
                budget.set(LOG_BUDGET + 2 * caughtUp);
                await(() -> leaderNode.storage().sample() == StorageSpace.Level.NORMAL,
                        "the leader returns to Normal once space is freed", Duration.ofSeconds(20));
                var missing = deadline(rpc).get(PointFaultCluster.get(key(rejectedPut)));
                assertEquals(GetResponse.ResultCase.MISSING, missing.getResultCase(), "the rejected Puts had no effect");
                assertEquals(PutResponse.getDefaultInstance(), deadline(rpc).put(put(cluster, rejectedPut)));
                write(cluster, leader, rejectedPut + 1, (int) (2 * TRIGGER_THRESHOLD));
                await(() -> logBytes(cluster.voterRoot(leader)) < LOG_BUDGET / 2, "the purge gives the space back",
                        Duration.ofSeconds(60));
                budget.set(LOG_BUDGET);
                assertEquals(StorageSpace.Level.NORMAL, leaderNode.storage().sample(), "Normal within the first volume");
                System.out.printf("Purged after new writes: leader log %d bytes%n", logBytes(cluster.voterRoot(leader)));
            }
        }
    }

    private PointFaultCluster start(Consumer<RaftProperties> profile) throws IOException {
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        return PointFaultCluster.start(directory, hooks, (sender, receiver) -> {
            int blocked = isolated.get();
            if (blocked < 0) {
                return true;
            }
            var id = RaftPeerId.valueOf("point-" + blocked);
            return !sender.equals(id) && !receiver.equals(id);
        }, properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, TRIGGER_THRESHOLD);
            properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, RESERVE);
            properties.setLong(RatisPointNode.STORAGE_HEADROOM_KEY, HEADROOM);
            // A 128 KiB reserve cannot hold the replay debt bound (ADR 0009 decision C4).
            properties.setBoolean(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, false);
            properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 100);
            properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 200);
            profile.accept(properties);
        });
    }

    /** Makes each voter's usable space the volume minus its own Raft log; returns the peak log size per voter. */
    private AtomicLongArray probeLogs(PointFaultCluster cluster) {
        var peak = new AtomicLongArray(PointFaultCluster.VOTERS);
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            int voter = slot;
            Path root = cluster.voterRoot(slot);
            cluster.nodes().get(slot).storage().useProbe(() -> {
                long used = logBytes(root);
                peak.accumulateAndGet(voter, used, Math::max);
                return RESERVE + HEADROOM + budget.get() - used;
            });
        }
        return peak;
    }

    static long logBytes(Path voterRoot) {
        long[] total = {0};
        try {
            Files.walkFileTree(voterRoot.resolve("raft"), new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    // The mark of the synced log (M1-51) has a constant size and is no part of the log.
                    if (!file.getFileName().toString().equals("log-mark")) {
                        total[0] += attributes.size();
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException failure) {
                    // A segment that Ratis renamed or purged during the walk.
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        return total[0];
    }

    private static ByteString key(int i) {
        return ByteString.copyFromUtf8("key-" + i);
    }

    private static ByteString value(int i) {
        byte[] bytes = new byte[100];
        java.util.Arrays.fill(bytes, (byte) i);
        return ByteString.copyFrom(bytes);
    }

    private static PutRequest put(PointFaultCluster cluster, int i) {
        return PutRequest.newBuilder().setKey(key(i)).setValue(value(i)).setClusterIncarnation(cluster.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
    }

    private static int write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                assertEquals(PutResponse.getDefaultInstance(), deadline(rpc).put(put(cluster, i)));
            }
        }
        return first + count;
    }

    private static io.github.hisardb.v1.PointServiceGrpc.PointServiceBlockingStub deadline(
            PointFaultCluster.Rpc rpc) {
        return rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    private static void assertSpaceLow(StatusRuntimeException rejected) {
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode(), rejected::toString);
        assertEquals(PointRpcService.STORAGE_SPACE_LOW, rejected.getTrailers().get(PointRpcService.REJECTION_REASON));
    }

    private static void awaitApplied(RatisPointNode node, long index) throws Exception {
        awaitApplied(node, index, Duration.ofSeconds(60));
    }

    private static void awaitApplied(RatisPointNode node, long index, Duration limit) throws Exception {
        await(() -> node.logProgress().applied() >= index, "a voter applies index " + index, limit);
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String what, Duration limit) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (!condition.test()) {
            if (System.nanoTime() > deadline) {
                fail("Timed out: " + what);
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }
}
