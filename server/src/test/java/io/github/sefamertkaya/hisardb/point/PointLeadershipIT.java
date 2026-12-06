package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.clockAt;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;
import static io.github.sefamertkaya.hisardb.point.PointHistory.Kind.DELETE;
import static io.github.sefamertkaya.hisardb.point.PointHistory.Kind.GET;
import static io.github.sefamertkaya.hisardb.point.PointHistory.Kind.PUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.GetResponse;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

class PointLeadershipIT {
    private static final ByteString KEY = ByteString.copyFrom(new byte[]{0, (byte) 0xff});
    private static final ByteString A = ByteString.copyFrom(new byte[]{1, (byte) 0x80});
    private static final ByteString B = ByteString.copyFrom(new byte[]{2, (byte) 0xff});

    @Test
    @Timeout(60)
    void isolatedLeaderCannotServeAndRetryOnNewLeaderPreservesOverwrite(@TempDir Path directory) throws Exception {
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        var partition = new PointFaultCluster.Partition();
        try (var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), partition)) {
            int originalSlot = cluster.awaitLeader();
            var originalNode = cluster.nodes().get(originalSlot);
            var first = cluster.put(KEY, A, 1);
            var second = cluster.put(KEY, B, 2);
            var expiring = cluster.put(ByteString.copyFromUtf8("expired"), A, 3).toBuilder()
                    .setMutationId(uuidV7(NOW - 59_999, 3))
                    .build();
            advanceClockPastExpiry(cluster, originalSlot, expiring);

            var drop = new DropAcknowledgement(first);
            try (var originalRpc = cluster.rpc(originalSlot, drop)) {
                var original = originalRpc.stub();
                var missingReply = assertThrows(StatusRuntimeException.class, () -> deadline(original).put(first));
                assertEquals(Status.Code.UNAVAILABLE, missingReply.getStatus().getCode());
                assertNull(missingReply.getTrailers().get(PointRpcService.REJECTION_REASON));
                assertTrue(drop.dropped.get(), "Server did not generate a successful acknowledgement to drop");
                assertEquals(A, deadline(original).get(get(KEY)).getValue());

                assertTrue(originalNode.isLeader());
                partition.isolate(cluster.peerId(originalSlot));
                assertUnavailable(() -> original.withDeadlineAfter(700, TimeUnit.MILLISECONDS).get(get(KEY)));
                int replacementSlot = cluster.awaitLeaderExcluding(originalSlot);
                assertNotEquals(originalSlot, replacementSlot);
                try (var replacementRpc = cluster.rpc(replacementSlot, clockAt(NOW - 120_000))) {
                    var replacement = replacementRpc.stub();
                    assertEquals(A, deadline(replacement).get(get(KEY)).getValue(),
                            "The already-applied mutation must survive election");
                    assertEquals(PutResponse.getDefaultInstance(), deadline(replacement).put(second));
                    assertUnavailable(() -> original.withDeadlineAfter(700, TimeUnit.MILLISECONDS).get(get(KEY)));
                    assertTrue(partition.blockedBothDirections(), "Peer traffic did not hit both sides of the partition");

                    var concurrent = replacementRpc.futureStub();
                    var firstRetry = concurrent.withDeadlineAfter(5, TimeUnit.SECONDS).put(first);
                    var secondRetry = concurrent.withDeadlineAfter(5, TimeUnit.SECONDS).put(first);
                    assertEquals(PutResponse.getDefaultInstance(), firstRetry.get(6, TimeUnit.SECONDS));
                    assertEquals(PutResponse.getDefaultInstance(), secondRetry.get(6, TimeUnit.SECONDS));
                    assertReason(Status.Code.ALREADY_EXISTS, "MUTATION_ID_CONFLICT", () ->
                            deadline(replacement).put(first.toBuilder().setValue(B).build()));
                    assertReason(Status.Code.FAILED_PRECONDITION, "MUTATION_EXPIRED", () ->
                            deadline(replacement).put(expiring));
                    assertEquals(B, deadline(replacement).get(get(KEY)).getValue());
                    verifyConcurrentHistory(cluster, replacement);
                }
                var malformed = assertThrows(StatusRuntimeException.class,
                        () -> deadline(original).get(get(ByteString.EMPTY)));
                assertEquals(Status.Code.INVALID_ARGUMENT, malformed.getStatus().getCode(),
                        "The isolated point endpoint should still respond to admission checks");
            }
        }
    }

    private static void advanceClockPastExpiry(PointFaultCluster cluster, int slot, PutRequest expiring)
            throws Exception {
        try (var original = cluster.rpc(slot); var faster = cluster.rpc(slot, clockAt(NOW + 1))) {
            assertEquals(PutResponse.getDefaultInstance(), deadline(original.stub()).put(expiring));
            var unrelated = cluster.put(ByteString.copyFromUtf8("clock"), ByteString.EMPTY, 4);
            assertEquals(PutResponse.getDefaultInstance(), deadline(faster.stub()).put(unrelated));
            assertReason(Status.Code.FAILED_PRECONDITION, "MUTATION_EXPIRED", () ->
                    deadline(original.stub()).put(expiring));
        }
    }

    private static void verifyConcurrentHistory(PointFaultCluster cluster,
            PointServiceGrpc.PointServiceBlockingStub leader) throws Exception {
        ByteString key = ByteString.copyFromUtf8("concurrent");
        var order = new AtomicLong();
        var start = new CountDownLatch(1);
        Callable<PointHistory.Operation> read = () -> observe(order, GET,
                () -> readValue(deadline(leader).get(get(key))));
        Callable<PointHistory.Operation> putEmpty = () -> observe(order, PUT, () -> {
            deadline(leader).put(cluster.put(key, ByteString.EMPTY, 5));
            return ByteString.EMPTY;
        });
        Callable<PointHistory.Operation> putValue = () -> observe(order, PUT, () -> {
            deadline(leader).put(cluster.put(key, A, 6));
            return A;
        });
        Callable<PointHistory.Operation> delete = () -> observe(order, DELETE, () -> {
            deadline(leader).delete(DeleteRequest.newBuilder().setKey(key)
                    .setClusterIncarnation(cluster.incarnation()).setMutationId(uuidV7(NOW, 7)).build());
            return null;
        });
        var history = new ArrayList<PointHistory.Operation>();
        try (var calls = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = List.of(putEmpty, read, putValue, delete, read).stream()
                    .map(rpc -> calls.submit(() -> {
                        start.await();
                        return rpc.call();
                    })).toList();
            start.countDown();
            for (var call : pending) {
                history.add(call.get(6, TimeUnit.SECONDS));
            }
        }
        history.add(read.call());
        assertTrue(PointHistory.isLinearizable(history), () -> "No legal order for " + history);
        System.out.println("Verified single-key history " + history);
    }

    private static PointHistory.Operation observe(AtomicLong order, PointHistory.Kind kind, Callable<ByteString> rpc)
            throws Exception {
        long started = order.getAndIncrement();
        ByteString value = rpc.call();
        long ended = order.getAndIncrement();
        return new PointHistory.Operation(kind, value, started, ended);
    }

    private static ByteString readValue(GetResponse response) {
        return switch (response.getResultCase()) {
            case VALUE -> response.getValue();
            case MISSING -> null;
            case RESULT_NOT_SET -> throw new AssertionError("Successful Get has no result");
        };
    }

    private static void assertUnavailable(Executable operation) {
        var failure = assertThrows(StatusRuntimeException.class, operation);
        assertTrue(List.of(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED)
                .contains(failure.getStatus().getCode()), failure::toString);
    }

    private static void assertReason(Status.Code status, String reason, Executable operation) {
        var failure = assertThrows(StatusRuntimeException.class, operation);
        assertEquals(status, failure.getStatus().getCode(), failure::toString);
        assertEquals(reason, failure.getTrailers().get(PointRpcService.REJECTION_REASON));
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private static final class DropAcknowledgement implements ServerInterceptor {
        private final PutRequest selected;
        private final AtomicBoolean armed = new AtomicBoolean(true);
        private final AtomicBoolean dropped = new AtomicBoolean();

        DropAcknowledgement(PutRequest selected) {
            this.selected = selected;
        }

        @Override
        public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
                Metadata headers, ServerCallHandler<Req, Resp> next) {
            if (!PointServiceGrpc.getPutMethod().getFullMethodName().equals(call.getMethodDescriptor().getFullMethodName())) {
                return next.startCall(call, headers);
            }
            var intercepted = new SimpleForwardingServerCall<Req, Resp>(call) {
                volatile boolean discard;
                boolean responseSeen;

                @Override
                public void sendMessage(Resp message) {
                    if (discard) {
                        responseSeen = true;
                    } else {
                        super.sendMessage(message);
                    }
                }

                @Override
                public void close(Status status, Metadata trailers) {
                    if (discard && responseSeen && status.isOk()) {
                        dropped.set(true);
                        super.close(Status.UNAVAILABLE.withDescription("Test dropped the acknowledgement"),
                                new Metadata());
                    } else {
                        super.close(status, trailers);
                    }
                }
            };
            return new SimpleForwardingServerCallListener<Req>(next.startCall(intercepted, headers)) {
                @Override
                public void onMessage(Req request) {
                    intercepted.discard = selected.equals(request) && armed.compareAndSet(true, false);
                    super.onMessage(request);
                }
            };
        }
    }
}
