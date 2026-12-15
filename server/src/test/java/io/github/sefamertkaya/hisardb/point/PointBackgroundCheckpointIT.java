package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** ADR 0009 acceptance tests 1 and 7: the background publication against Ratis, and the replay debt bound. */
class PointBackgroundCheckpointIT {
    private static final ByteString BULK = ByteString.copyFrom(new byte[1024]);

    @TempDir
    Path directory;

    /**
     * A publication held at each cut leaves Ratis with the previous base and the log unpurged, while the leader keeps
     * applying and answering writes. Released, the new base reaches Ratis with no further write, and Ratis purges.
     */
    @ParameterizedTest
    @EnumSource(CheckpointPublisher.Cut.class)
    @Timeout(120)
    void aHeldPublicationReportsAndPurgesNothingUntilItIsDurable(CheckpointPublisher.Cut held) throws Exception {
        var armed = new AtomicBoolean();
        var reached = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == held && armed.getAndSet(false)) {
                reached.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException(interrupted);
                }
            }
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging(), hook)) {
            int leader = cluster.awaitLeader();
            write(cluster, leader, 0, 40);
            var node = cluster.nodes().get(0);
            assertTrue(firstSegmentRetained(cluster.voterRoot(0)));
            armed.set(true);
            var taken = CompletableFuture.supplyAsync(() -> {
                try {
                    return node.takeCheckpoint(60);
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            assertTrue(reached.await(30, TimeUnit.SECONDS), "the publication reaches " + held);

            // Apply is not stalled: the group keeps answering writes while the publication is held.
            write(cluster, leader, 100, 10);
            assertEquals(Optional.empty(), node.reportedBase(), "Ratis has no base before the publication is durable");
            assertTrue(firstSegmentRetained(cluster.voterRoot(0)), "nothing is purged before the base is durable");
            assertTrue(node.health().serving());

            release.countDown();
            TermIndex base = taken.get(60, TimeUnit.SECONDS).orElseThrow();
            assertEquals(Optional.of(base), node.reportedBase(), "checkpointNow returns once Ratis has the base");
            // No write follows: the report thread's request makes Ratis take the base and purge.
            await(() -> !firstSegmentRetained(cluster.voterRoot(0)), "Ratis purges up to the base without writes");
            long start = cluster.nodes().get(0).logStartIndex();
            assertTrue(start <= base.getIndex() + 1, "nothing past the base is purged: start " + start);
        }
    }

    /**
     * With every publication failing, the leader holds Puts at {@code D_max} and then every proposing request at
     * {@code D_max + G}; Deletes and Gets still pass in between. The mark keeps asking for a checkpoint, and once
     * publications succeed again the leader admits Puts again.
     */
    @Test
    @Timeout(180)
    void theDebtBoundHoldsPutsThenEveryProposalAndLiftsOnceACheckpointPublishes() throws Exception {
        long bound = 256 << 10;
        long allowance = 64 << 10;
        var failing = new AtomicBoolean(true);
        var failures = new java.util.concurrent.atomic.AtomicInteger();
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED && failing.get()) {
                failures.incrementAndGet();
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
        };
        Consumer<RaftProperties> tuning = properties -> {
            smallSegments().accept(properties);
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, bound);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, allowance);
            properties.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY, 100);
        };
        // Below the 4096-byte log buffer of the small-segment profile.
        var value = ByteString.copyFrom(new byte[2048]);
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, tuning, hook)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                int puts = 0;
                StatusRuntimeException held = null;
                while (held == null && puts < 1_000) {
                    try {
                        deadline(rpc.stub()).put(cluster.put(ByteString.copyFromUtf8("key-" + puts), value, puts + 1));
                        puts++;
                    } catch (StatusRuntimeException rejected) {
                        held = rejected;
                    }
                }
                assertBacklog(held);
                assertTrue(puts * 2048L < bound, "admitted " + puts + " puts of 2 KiB under a bound of " + bound);
                // The report thread checks the mark about once a second, and the bound may be reached before that.
                await(() -> failures.get() > 0, "the mark asks for checkpoints, which fail");

                // A Delete and Gets still pass within G.
                deadline(rpc.stub()).delete(delete(cluster, ByteString.copyFromUtf8("key-0"), 5_000));
                int gets = 0;
                StatusRuntimeException readsHeld = null;
                while (readsHeld == null && gets < 10_000) {
                    try {
                        deadline(rpc.stub()).get(PointFaultCluster.get(ByteString.copyFromUtf8("key-1")));
                        gets++;
                    } catch (StatusRuntimeException rejected) {
                        readsHeld = rejected;
                    }
                }
                assertBacklog(readsHeld);
                assertTrue(gets > 10, "reads pass while only Puts are held: " + gets);
                long sampled = ReplayDebt.sample(logDirectory(cluster.voterRoot(leader)),
                        node.publishedBase().map(TermIndex::getIndex).orElse(-1L));
                assertTrue(sampled <= bound + allowance + 64 * 1024 + 4096,
                        "the log after the base stays within the bound: " + sampled);
                assertTrue(node.health().serving(), "the leader keeps its role and serves what it admits");

                // Publications succeed again: the mark's next request publishes and the leader admits again.
                failing.set(false);
                long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                while (true) {
                    try {
                        deadline(rpc.stub()).put(cluster.put(ByteString.copyFromUtf8("after"), value, 9_000));
                        break;
                    } catch (StatusRuntimeException rejected) {
                        assertBacklog(rejected);
                        if (System.nanoTime() > until) {
                            fail("The leader never admitted a Put after publications recovered");
                        }
                        TimeUnit.MILLISECONDS.sleep(100);
                    }
                }
                assertTrue(node.publishedBase().isPresent());
            }
        }
    }

    private static void assertBacklog(StatusRuntimeException rejected) {
        if (rejected == null) {
            fail("The leader never held a request");
        }
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode(), rejected::toString);
        assertEquals(PointRpcService.CHECKPOINT_BACKLOG, rejected.getTrailers().get(PointRpcService.REJECTION_REASON),
                rejected::toString);
    }

    private static DeleteRequest delete(PointFaultCluster cluster, ByteString key, int mutation) {
        return DeleteRequest.newBuilder().setKey(key).setClusterIncarnation(cluster.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutation)).build();
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                assertEquals(PutResponse.getDefaultInstance(), deadline(rpc.stub())
                        .put(cluster.put(ByteString.copyFromUtf8("key-" + i % 7), BULK, i + 1)));
            }
        }
    }

    private static Consumer<RaftProperties> smallSegments() {
        return properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        };
    }

    private static Consumer<RaftProperties> purging() {
        return properties -> {
            smallSegments().accept(properties);
            RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
        };
    }

    private static List<RocksPointStore.BeforeWrite> noHooks() {
        return List.of((term, index, command) -> {}, (term, index, command) -> {}, (term, index, command) -> {});
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static boolean firstSegmentRetained(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.anyMatch(path -> path.getFileName().toString().matches("log_0-\\d+|log_inprogress_0"));
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
