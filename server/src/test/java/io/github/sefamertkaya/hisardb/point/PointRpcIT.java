package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.CLOCK;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.VOTERS;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.closeNodes;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.newIncarnation;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.newPeers;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.GetRequest;
import io.github.sefamertkaya.hisardb.v1.GetResponse;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.proto.RaftProtos.GroupListRequestProto;
import org.apache.ratis.proto.grpc.AdminProtocolServiceGrpc;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

class PointRpcIT {
    private static final ByteString INCARNATION = newIncarnation();
    private static final ByteString KEY = bytes("00ff");
    private static final ByteString VALUE = bytes("00ff80");
    private static final Duration GATE_TIMEOUT = Duration.ofSeconds(3);

    @Test
    @Timeout(60)
    void pointOperationsRequireCommittedEntriesFromAVoterMajority(@TempDir Path directory) throws Exception {
        List<RaftPeer> peers = newPeers();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var nodes = new ArrayList<RatisPointNode>();
        try {
            for (RaftPeer peer : peers) {
                nodes.add(RatisPointNode.start(directory.resolve(peer.getId().toString()), peer.getId(),
                        group, INCARNATION));
            }
            assertPeerTransportDisablesAdminRpc(peers.getFirst());
            assertUnavailableBeforeBootstrap(nodes.getFirst());
            RatisPointNode leader = nodes.get(PointFaultCluster.awaitBootstrap(nodes, INCARNATION, -1));
            withStub(leader, stub -> {
                verifyPointHistory(stub);
                verifyValidationAndLimits(stub);
                verifyConcurrentIdentityConflict(stub);

                List<RatisPointNode> followers = nodes.stream().filter(node -> node != leader).toList();
                followers.getFirst().close();
                assertEquals(VALUE, get(stub, KEY).getValue());

                followers.getLast().close();
                var failedRead = assertThrows(StatusRuntimeException.class,
                        () -> stub.withDeadlineAfter(800, TimeUnit.MILLISECONDS)
                                .get(GetRequest.newBuilder().setKey(KEY).build()));
                assertTrue(List.of(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED)
                        .contains(failedRead.getStatus().getCode()), failedRead::toString);
                var failedWrite = assertThrows(StatusRuntimeException.class,
                        () -> stub.withDeadlineAfter(800, TimeUnit.MILLISECONDS)
                                .put(put(KEY, ByteString.EMPTY, NOW, 11)));
                assertTrue(List.of(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED)
                        .contains(failedWrite.getStatus().getCode()), failedWrite::toString);
            });
        } finally {
            closeNodes(nodes);
        }
    }

    @Test
    @Timeout(60)
    void putWaitsForFollowerFlushAndLeaderBatchSync(@TempDir Path directory) throws Exception {
        List<RaftPeer> peers = newPeers();
        RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var nodes = new ArrayList<RatisPointNode>();
        ByteString incarnation = newIncarnation();
        var request = put(KEY, VALUE, NOW, 24).toBuilder().setClusterIncarnation(incarnation).build();
        var command = new PointCommand.Put(KEY, VALUE, incarnation, request.getMutationId(), NOW);
        var leaderSlot = new AtomicInteger(-1);
        var apply = new LeaderApplyGate(KEY);
        var flush = new FollowerFlushGate();
        try {
            for (int i = 0; i < peers.size(); i++) {
                int slot = i;
                RaftPeer peer = peers.get(slot);
                nodes.add(RatisPointNode.start(directory.resolve(peer.getId().toString()), peer.getId(), group,
                        incarnation, index -> flush.beforeFlush(slot, index), (term, index, entry) -> {
                            if (slot == leaderSlot.get()) {
                                apply.beforeWrite(term, index, entry);
                            }
                        }));
            }
            RatisPointNode leader = nodes.get(PointFaultCluster.awaitBootstrap(nodes, incarnation, -1));
            int leaderIndex = nodes.indexOf(leader);
            leaderSlot.set(leaderIndex);
            int followerIndex = (leaderIndex + 1) % VOTERS;
            RatisPointNode follower = nodes.get(followerIndex);
            nodes.get((leaderIndex + 2) % VOTERS).close();

            var appliedPosition = new AtomicReference<LeaderApplyGate.Position>();
            withStub(leader, stub -> {
                assertEquals(GetResponse.ResultCase.MISSING, get(stub, KEY).getResultCase());
                flush.arm(leader, followerIndex, command);
                appliedPosition.set(verifyDurabilityGates(stub, request, leader, follower, command, flush, apply));
                assertEquals(VALUE, get(stub, KEY).getValue());
            });
            leader.close();
            var position = appliedPosition.get();
            PointStoreInspection.assertCommittedPut(directory.resolve(peers.get(leaderIndex).getId().toString())
                    .resolve("points"), position.term(), position.index(), command);
        } finally {
            flush.release();
            apply.release();
            closeNodes(nodes);
        }
    }

    private static LeaderApplyGate.Position verifyDurabilityGates(PointServiceGrpc.PointServiceBlockingStub stub,
            PutRequest request, RatisPointNode leader, RatisPointNode follower, PointCommand.Put command,
            FollowerFlushGate flush, LeaderApplyGate apply) throws Exception {
        try (var calls = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<PutResponse> pending = calls.submit(() -> deadline(stub).put(request));
            try {
                long index = flush.awaitEntered();
                assertEquals(command, leader.commandAt(index).orElseThrow());
                awaitLocalFlush(leader, index);
                assertPending(pending);
                assertTrue(follower.logProgress().flushed() < index, "Follower already flushed gated Put");
                assertTrue(leader.logProgress().committed() < index, "Put committed without follower flush");
                assertTrue(leader.logProgress().applied() < index, "Uncommitted Put was applied");
                assertFalse(apply.hasEntered(), "Uncommitted Put entered leader apply");

                flush.release();
                var position = apply.awaitEntered(GATE_TIMEOUT);
                assertEquals(index, position.index());
                assertPending(pending);
                assertTrue(follower.logProgress().flushed() >= index, "Follower has not flushed committed Put");
                assertTrue(leader.logProgress().committed() >= index, "Put entered apply before commit");
                assertTrue(leader.logProgress().applied() < index, "Apply published before the synchronous write");

                apply.release();
                assertEquals(PutResponse.getDefaultInstance(), pending.get(3, TimeUnit.SECONDS));
                assertTrue(leader.logProgress().applied() >= index, "Put acknowledged before apply");
                return position;
            } finally {
                flush.release();
                apply.release();
            }
        }
    }

    private static void awaitLocalFlush(RatisPointNode leader, long index) throws Exception {
        long until = System.nanoTime() + GATE_TIMEOUT.toNanos();
        while (leader.logProgress().flushed() < index && System.nanoTime() < until) {
            Thread.sleep(5);
        }
        assertTrue(leader.logProgress().flushed() >= index, "Leader did not reach local flush");
    }

    private static void assertPending(Future<PutResponse> pending) {
        assertThrows(TimeoutException.class, () -> pending.get(100, TimeUnit.MILLISECONDS),
                "Put completed while the durability barrier was closed");
    }

    private static void verifyPointHistory(PointServiceGrpc.PointServiceBlockingStub stub) {
        assertEquals(GetResponse.ResultCase.MISSING, get(stub, KEY).getResultCase());
        PutRequest original = put(KEY, ByteString.EMPTY, NOW, 1);
        deadline(stub).put(original);
        GetResponse presentEmpty = get(stub, KEY);
        assertEquals(GetResponse.ResultCase.VALUE, presentEmpty.getResultCase());
        assertTrue(presentEmpty.getValue().isEmpty());

        var delete = DeleteRequest.newBuilder().setKey(KEY).setClusterIncarnation(INCARNATION);
        deadline(stub).delete(delete.setMutationId(uuidV7(NOW, 2)).build());
        assertEquals(GetResponse.ResultCase.MISSING, get(stub, KEY).getResultCase());
        deadline(stub).delete(delete.setMutationId(uuidV7(NOW, 3)).build());

        deadline(stub).put(put(KEY, VALUE, NOW, 4));
        deadline(stub).put(original);
        assertEquals(VALUE, get(stub, KEY).getValue());
        assertStatus(Status.Code.ALREADY_EXISTS, "MUTATION_ID_CONFLICT",
                () -> deadline(stub).delete(delete.setMutationId(original.getMutationId()).build()));
        assertStatus(Status.Code.FAILED_PRECONDITION, "MUTATION_EXPIRED",
                () -> deadline(stub).put(put(KEY, ByteString.EMPTY, NOW - 60_000, 5)));
        assertStatus(Status.Code.FAILED_PRECONDITION, "MUTATION_TIMESTAMP_AHEAD",
                () -> deadline(stub).put(put(KEY, ByteString.EMPTY, NOW + 5_001, 6)));
        assertEquals(VALUE, get(stub, KEY).getValue());
    }

    private static void verifyValidationAndLimits(PointServiceGrpc.PointServiceBlockingStub stub) {
        assertStatus(Status.Code.INVALID_ARGUMENT, null, () -> get(stub, ByteString.EMPTY));
        assertStatus(Status.Code.INVALID_ARGUMENT, null,
                () -> get(stub, ByteString.copyFrom(new byte[PointCommand.MAX_KEY_BYTES + 1])));
        var put = put(KEY, ByteString.EMPTY, NOW, 7).toBuilder();
        assertStatus(Status.Code.INVALID_ARGUMENT, null, () -> deadline(stub).put(put.clearValue().build()));
        put.setValue(ByteString.EMPTY);
        assertStatus(Status.Code.INVALID_ARGUMENT, null,
                () -> deadline(stub).put(put.setMutationId(ByteString.EMPTY).build()));
        put.setMutationId(uuidV7(NOW, 7));
        assertStatus(Status.Code.FAILED_PRECONDITION, "MUTATION_INCARNATION_MISMATCH",
                () -> deadline(stub).put(put.setClusterIncarnation(bytes("ffffffffffffffffffffffffffffffff"))
                        .build()));
        assertStatus(Status.Code.INVALID_ARGUMENT, null, () -> deadline(stub)
                .put(put(KEY, ByteString.copyFrom(new byte[PointCommand.MAX_VALUE_BYTES + 1]), NOW, 8)));
        // Scans are served by default since M1-03e4: an empty interval answers an empty final page.
        assertEquals(io.github.sefamertkaya.hisardb.v1.ScanResponse.getDefaultInstance(), deadline(stub).scan(
                io.github.sefamertkaya.hisardb.v1.ScanRequest.newBuilder().setStart(io.github.sefamertkaya.hisardb.v1
                        .ScanStart.newBuilder().setLower(KEY).setUpper(KEY).setLimit(1)).build()));
        assertStatus(Status.Code.RESOURCE_EXHAUSTED, null, () -> deadline(stub)
                .put(put(KEY, ByteString.copyFrom(new byte[PointCommand.MAX_MESSAGE_BYTES]), NOW, 9)));
        assertEquals(VALUE, get(stub, KEY).getValue());

        ByteString maxKey = ByteString.copyFrom(new byte[PointCommand.MAX_KEY_BYTES]);
        byte[] payload = new byte[PointCommand.MAX_VALUE_BYTES];
        payload[0] = (byte) 0xff;
        payload[payload.length - 1] = (byte) 0x80;
        ByteString maxValue = ByteString.copyFrom(payload);
        deadline(stub).put(put(maxKey, maxValue, NOW, 10));
        assertEquals(maxValue, get(stub, maxKey).getValue());
    }

    private static void verifyConcurrentIdentityConflict(PointServiceGrpc.PointServiceBlockingStub stub)
            throws Exception {
        ByteString key = bytes("8000");
        PutRequest first = put(key, bytes("fe"), NOW, 12);
        PutRequest second = first.toBuilder().setValue(bytes("ff")).build();
        var start = new CountDownLatch(1);
        try (var calls = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = calls.submit(() -> compete(stub, start, first));
            var b = calls.submit(() -> compete(stub, start, second));
            start.countDown();
            boolean firstApplied = a.get(7, TimeUnit.SECONDS);
            boolean secondApplied = b.get(7, TimeUnit.SECONDS);
            assertTrue(firstApplied ^ secondApplied, "Exactly one distinct payload must win");
            assertEquals(firstApplied ? first.getValue() : second.getValue(), get(stub, key).getValue());
        }
    }

    private static boolean compete(PointServiceGrpc.PointServiceBlockingStub stub, CountDownLatch start,
            PutRequest request) throws InterruptedException {
        start.await();
        try {
            deadline(stub).put(request);
            return true;
        } catch (StatusRuntimeException rejected) {
            assertEquals(Status.Code.ALREADY_EXISTS, rejected.getStatus().getCode());
            assertNotNull(rejected.getTrailers());
            assertEquals("MUTATION_ID_CONFLICT", rejected.getTrailers().get(PointRpcService.REJECTION_REASON));
            return false;
        }
    }

    private static void assertUnavailableBeforeBootstrap(RatisPointNode node) throws Exception {
        withStub(node, stub -> assertStatus(Status.Code.UNAVAILABLE, null, () -> get(stub, KEY)));
    }

    private static void assertPeerTransportDisablesAdminRpc(RaftPeer peer) throws InterruptedException {
        var channel = org.apache.ratis.thirdparty.io.grpc.ManagedChannelBuilder.forTarget(peer.getAddress())
                .usePlaintext().build();
        try {
            var stub = AdminProtocolServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            var rejected = assertThrows(org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException.class,
                    () -> stub.groupList(GroupListRequestProto.getDefaultInstance()));
            assertEquals(org.apache.ratis.thirdparty.io.grpc.Status.Code.UNIMPLEMENTED,
                    rejected.getStatus().getCode());
        } finally {
            assertTrue(channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS), "Ratis client did not stop");
        }
    }

    private static void withStub(RatisPointNode node, StubAction action) throws Exception {
        try (var rpc = new PointFaultCluster.Rpc(node, CLOCK)) {
            action.run(rpc.stub());
        }
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(
            PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private static GetResponse get(PointServiceGrpc.PointServiceBlockingStub stub, ByteString key) {
        return deadline(stub).get(GetRequest.newBuilder().setKey(key).build());
    }

    private static void assertStatus(Status.Code code, String reason, Executable operation) {
        var failure = assertThrows(StatusRuntimeException.class, operation);
        assertEquals(code, failure.getStatus().getCode(), failure::toString);
        if (reason != null) {
            assertNotNull(failure.getTrailers());
            assertEquals(reason, failure.getTrailers().get(PointRpcService.REJECTION_REASON));
        }
    }

    private static PutRequest put(ByteString key, ByteString value, long timestamp, int suffix) {
        return PutRequest.newBuilder().setKey(key).setValue(value).setClusterIncarnation(INCARNATION)
                .setMutationId(uuidV7(timestamp, suffix)).build();
    }

    private static ByteString bytes(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }

    @FunctionalInterface
    private interface StubAction {
        void run(PointServiceGrpc.PointServiceBlockingStub stub) throws Exception;
    }

    private static final class FollowerFlushGate {
        private final AtomicReference<Target> target = new AtomicReference<>();
        private final CompletableFuture<Long> entered = new CompletableFuture<>();
        private final CountDownLatch released = new CountDownLatch(1);

        private record Target(RatisPointNode leader, int followerSlot, PointCommand.Put command) {}

        void arm(RatisPointNode leader, int followerSlot, PointCommand.Put command) {
            target.set(new Target(leader, followerSlot, command));
        }

        void beforeFlush(int slot, long index) {
            Target active = target.get();
            if (active == null || slot != active.followerSlot() || entered.isDone()) {
                return;
            }
            try {
                if (active.leader().commandAt(index).filter(active.command()::equals).isEmpty()
                        || !entered.complete(index)) {
                    return;
                }
                if (!released.await(15, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Follower log flush gate was not released");
                }
            } catch (IOException failure) {
                entered.completeExceptionally(failure);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Follower log flush gate was interrupted", interrupted);
            }
        }

        long awaitEntered() throws InterruptedException, ExecutionException, TimeoutException {
            return entered.get(GATE_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
        }

        void release() {
            released.countDown();
        }
    }
}
