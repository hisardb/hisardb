package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointStoreInspection.readMarker;
import static io.github.sefamertkaya.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.GetRequest;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class PointApplyFailureIT {
    private static final ByteString KEY = ByteString.copyFrom(HexFormat.of().parseHex("00ff"));
    private static final ByteString OLD_VALUE = ByteString.copyFrom(HexFormat.of().parseHex("80"));
    private static final ByteString NEW_VALUE = ByteString.copyFrom(HexFormat.of().parseHex("fe00"));
    private static final Duration WAIT = Duration.ofSeconds(8);

    @Test
    @Timeout(60)
    void aFailedLeaderBatchFailsStopAndFencesQueuedReadsAndLaterCommittedProgress(@TempDir Path directory)
            throws Exception {
        var gatedSlot = new AtomicInteger(-1);
        var partition = new PointFaultCluster.Partition();
        var pause = new LeaderApplyGate(KEY);
        var hooks = selectedGate(gatedSlot, (term, index, command) -> {
            if (command instanceof PointCommand.Put put && put.key().equals(KEY)) {
                pause.beforeWrite(term, index, command);
                throw new IOException("Injected leader write failure before RocksDB sync");
            }
        });
        // Several voters share this JVM: the fail stop fences and is recorded instead of ending the test run.
        try (var cluster = PointFaultCluster.start(directory, hooks, partition,
                properties -> properties.set(RatisPointNode.FAIL_STOP_KEY, "fence"))) {
            int leaderSlot = cluster.awaitLeader();
            RatisPointNode failedLeader = cluster.nodes().get(leaderSlot);
            gatedSlot.set(leaderSlot);
            var observedGet = new GetArrival();
            var request = cluster.put(KEY, NEW_VALUE, 1);
            long failedIndex;

            try (var rpc = cluster.rpc(leaderSlot, observedGet); pause) {
                var pendingWrite = rpc.futureStub().withDeadlineAfter(8, TimeUnit.SECONDS).put(request);
                failedIndex = pause.awaitEntered(WAIT).index();
                var duringWrite = failedLeader.logProgress();
                assertTrue(duringWrite.committed() >= failedIndex, "the held Put belongs to the committed log");
                assertEquals(failedIndex - 1, duringWrite.applied(), "the held Put has not advanced durable apply");

                var queuedRead = rpc.futureStub().withDeadlineAfter(8, TimeUnit.SECONDS)
                        .get(PointFaultCluster.get(KEY));
                observedGet.await();
                assertThrows(TimeoutException.class, () -> pendingWrite.get(100, TimeUnit.MILLISECONDS));
                assertThrows(TimeoutException.class, () -> queuedRead.get(100, TimeUnit.MILLISECONDS));
                assertEquals(failedIndex - 1, failedLeader.logProgress().applied());

                pause.release();
                // The leader fails stop (ADR 0008). Whether the failed apply or the stopped node answers first, the
                // outcome is unknown to the client: INTERNAL or UNAVAILABLE.
                var unknown = java.util.Set.of(Status.Code.INTERNAL, Status.Code.UNAVAILABLE);
                var write = failureStatus(pendingWrite);
                assertTrue(unknown.contains(write), write.toString());
                var queued = failureStatus(queuedRead);
                assertTrue(unknown.contains(queued), queued.toString());
                assertEquals(failedIndex - 1, failedLeader.logProgress().applied());
                // A failed check of committed application is a permanent fence: the leader fails stop (ADR 0008).
                assertTrue(failedLeader.health().stopped(), failedLeader.health().toString());
            }

            partition.isolate(cluster.peerId(leaderSlot));
            int replacementSlot = cluster.awaitLeaderExcluding(leaderSlot);
            assertNotEquals(leaderSlot, replacementSlot);
            RatisPointNode replacement = cluster.nodes().get(replacementSlot);
            try (var rpc = cluster.rpc(replacementSlot)) {
                // The first attempt was committed even though the failed replica could not acknowledge it.
                assertEquals(NEW_VALUE, rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                        .get(PointFaultCluster.get(KEY)).getValue());
            }
            long replacementIndex = replacement.logProgress().applied();
            assertTrue(replacementIndex > failedIndex, "the replacement committed a fresh Get marker");
            partition.heal();
            awaitAtLeast(replacementIndex, () -> failedLeader.logProgress().committed(),
                    "the healed voter receives later committed entries");
            assertEquals(failedIndex - 1, failedLeader.logProgress().applied());
            try (var rpc = cluster.rpc(leaderSlot)) {
                var read = assertThrows(StatusRuntimeException.class, () -> rpc.stub()
                        .withDeadlineAfter(5, TimeUnit.SECONDS).get(PointFaultCluster.get(KEY)));
                assertEquals(Status.Code.UNAVAILABLE, read.getStatus().getCode());
            }

            failedLeader.close();
            readStore(cluster.storePath(leaderSlot), (db, families) -> {
                var marker = readMarker(db, families.get(0));
                int indexOffset = Integer.BYTES + PointCommand.IDENTITY_BYTES + Long.BYTES;
                assertEquals(failedIndex - 1, marker.getLong(indexOffset));
                assertNull(db.get(families.get(1), KEY.toByteArray()), "failed value never reached the local store");
                byte[] identity = KEY.concat(request.getMutationId()).toByteArray();
                assertNull(db.get(families.get(2), identity), "failed outcome never reached the local store");
            });
        }
    }

    @Test
    @Timeout(60)
    void aLaggingVoterCannotServeAnOlderValueWhileTheMajorityContinues(@TempDir Path directory) throws Exception {
        var gatedSlot = new AtomicInteger(-1);
        var pause = new LeaderApplyGate(KEY);
        var hooks = selectedGate(gatedSlot, pause);
        try (var cluster = PointFaultCluster.start(directory, hooks, (from, to) -> true)) {
            int leaderSlot = cluster.awaitLeader();
            int laggingSlot = (leaderSlot + 1) % PointFaultCluster.VOTERS;
            RatisPointNode leader = cluster.nodes().get(leaderSlot);
            RatisPointNode lagging = cluster.nodes().get(laggingSlot);
            var observedGet = new GetArrival();
            try (var majority = cluster.rpc(leaderSlot); var follower = cluster.rpc(laggingSlot, observedGet); pause) {
                majority.stub().withDeadlineAfter(5, TimeUnit.SECONDS).put(cluster.put(KEY, OLD_VALUE, 1));
                long oldIndex = leader.logProgress().applied();
                awaitAtLeast(oldIndex, () -> lagging.logProgress().applied(), "the follower applied the old value");
                gatedSlot.set(laggingSlot);
                majority.stub().withDeadlineAfter(5, TimeUnit.SECONDS).put(cluster.put(KEY, NEW_VALUE, 2));
                long heldIndex = pause.awaitEntered(WAIT).index();
                assertEquals(heldIndex - 1, lagging.logProgress().applied(), "the follower has not applied the Put");
                assertEquals(NEW_VALUE, majority.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                        .get(PointFaultCluster.get(KEY)).getValue(), "the healthy majority can still serve");

                var staleAttempt = follower.futureStub().withDeadlineAfter(2, TimeUnit.SECONDS)
                        .get(PointFaultCluster.get(KEY));
                observedGet.await();
                var failure = failureStatus(staleAttempt);
                assertTrue(failure == Status.Code.DEADLINE_EXCEEDED || failure == Status.Code.UNAVAILABLE,
                        () -> "lagging voter returned " + failure);
                assertEquals(heldIndex - 1, lagging.logProgress().applied());

                pause.release();
                awaitAtLeast(heldIndex, () -> lagging.logProgress().applied(), "the released follower catches up");
            }
        }
    }

    /**
     * M1-04j: an {@code Error} thrown by application escapes to the Ratis state machine updater, which closes the division by
     * itself. The node did not start that close, so it fails stop instead of staying up without serving.
     */
    @Test
    @Timeout(60)
    void aCloseThatRatisStartsByItselfFailsStop(@TempDir Path directory) throws Exception {
        var gatedSlot = new AtomicInteger(-1);
        var hooks = selectedGate(gatedSlot, (term, index, command) -> {
            if (command instanceof PointCommand.Put put && put.key().equals(KEY)) {
                throw new AssertionError("Injected error in a follower's application");
            }
        });
        try (var cluster = PointFaultCluster.start(directory, hooks, (from, to) -> true)) {
            int leaderSlot = cluster.awaitLeader();
            int failedSlot = (leaderSlot + 1) % PointFaultCluster.VOTERS;
            RatisPointNode failed = cluster.nodes().get(failedSlot);
            gatedSlot.set(failedSlot);
            try (var rpc = cluster.rpc(leaderSlot)) {
                rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS).put(cluster.put(KEY, NEW_VALUE, 1));
            }
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!failed.health().stopped() && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(20);
            }
            var health = failed.health();
            assertTrue(health.stopped(), health.toString());
            assertEquals(RatisPointStateMachine.RATIS_CLOSED, health.reason());
            assertTrue(cluster.nodes().get(leaderSlot).health().serving(), "the majority keeps serving");
        }
    }

    private static List<RocksPointStore.BeforeWrite> selectedGate(AtomicInteger selected,
            RocksPointStore.BeforeWrite gate) {
        return IntStream.range(0, PointFaultCluster.VOTERS)
                .<RocksPointStore.BeforeWrite>mapToObj(slot -> (term, index, command) -> {
                    if (selected.get() == slot) {
                        gate.beforeWrite(term, index, command);
                    }
                }).toList();
    }

    private static Status.Code failureStatus(Future<?> result) {
        var failed = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        return Status.fromThrowable(failed.getCause()).getCode();
    }

    @FunctionalInterface
    private interface Progress {
        long index() throws IOException;
    }

    private static void awaitAtLeast(long target, Progress progress, String message) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        long observed = progress.index();
        while (observed < target && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
            observed = progress.index();
        }
        assertTrue(observed >= target, message + " (expected at least " + target + ", observed " + observed + ")");
    }

    private static final class GetArrival implements ServerInterceptor {
        private final CountDownLatch received = new CountDownLatch(1);

        void await() throws InterruptedException {
            assertTrue(received.await(WAIT.toNanos(), TimeUnit.NANOSECONDS), "Get reached the direct RPC endpoint");
        }

        @Override
        public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
                Metadata headers, ServerCallHandler<Req, Resp> next) {
            return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(
                    next.startCall(call, headers)) {
                @Override
                public void onMessage(Req message) {
                    if (message instanceof GetRequest request && request.getKey().equals(KEY)) {
                        received.countDown();
                    }
                    super.onMessage(message);
                }
            };
        }
    }
}
