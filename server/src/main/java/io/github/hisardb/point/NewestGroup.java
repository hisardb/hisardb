package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.v1.NewestGroupRequest;
import io.github.hisardb.v1.NewestGroupResponse;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * Asks other nodes for the newest group of a range that they know (ADR 0014 decision 5). A voter that was away while its
 * group ended learns so where the range went on, and a voter that was prepared learns that it was named.
 */
final class NewestGroup implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.NewestGroup";
    static final String ASK = SERVICE + "/Ask";

    private final RaftPeerId localId;
    private final Duration deadline;
    private final Map<String, ManagedChannel> channels = new HashMap<>();
    private boolean closed;

    NewestGroup(RaftPeerId localId, Duration deadline) {
        this.localId = localId;
        this.deadline = deadline;
    }

    /** The question about one range, sent to several nodes. */
    record Asked(RangeDirectory range, List<Future<byte[]>> answers) {
        /** Whether one of the nodes gave an answer. Waits as {@link #newest} does. */
        boolean answered() throws InterruptedException {
            for (var answer : answers) {
                try {
                    answer.get();
                    return true;
                } catch (ExecutionException silent) {
                    // The next one.
                }
            }
            return false;
        }
    }

    /** Sends the question to the nodes at {@code addresses} and does not wait. */
    synchronized Asked ask(RangeDirectory range, Collection<String> addresses) {
        byte[] request = NewestGroupRequest.newBuilder().setRangeId(bytes(range.ownership().rangeId()))
                .setIncarnation(range.incarnation()).setMapDigest(range.ownership().mapDigest())
                .setRequesterId(localId.toString()).build().toByteArray();
        var answers = new ArrayList<Future<byte[]>>();
        for (String address : closed ? List.<String>of() : addresses) {
            var channel = channels.computeIfAbsent(address,
                    target -> ManagedChannelBuilder.forTarget(target).usePlaintext().build());
            answers.add(ClientCalls.futureUnaryCall(channel.newCall(CALL, CallOptions.DEFAULT.withDeadlineAfter(
                    deadline.toMillis(), TimeUnit.MILLISECONDS)), request));
        }
        return new Asked(range, answers);
    }

    /** The step to the newest group that one of them named, or null. Waits until all have answered or were too late. */
    static Succession newest(Asked asked) throws InterruptedException {
        Succession newest = null;
        for (var answer : asked.answers()) {
            try {
                var step = NewestGroupResponse.parseFrom(answer.get()).getStep();
                if (!step.isEmpty()) {
                    var named = Succession.decode(step);
                    if (named.rangeId().equals(asked.range().ownership().rangeId())
                            && (newest == null || named.number() > newest.number())) {
                        newest = named;
                    }
                }
            } catch (ExecutionException | InvalidProtocolBufferException | IllegalArgumentException unusable) {
                // Asked again later.
            }
        }
        return newest;
    }

    @Override
    public synchronized void close() {
        closed = true;
        channels.values().forEach(ManagedChannel::shutdownNow);
    }

    static ServerServiceDefinition definition(RaftPeerId localId, Function<ByteString, Founding.Served> ranges) {
        var marshaller = new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return all(stream);
            }
        };
        var ask = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(ASK).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE).addMethod(ask, ServerCalls.asyncUnaryCall(
                (encoded, out) -> answer(localId, ranges, encoded, out))).build();
    }

    private static void answer(RaftPeerId localId, Function<ByteString, Founding.Served> ranges, byte[] encoded,
            StreamObserver<byte[]> out) {
        NewestGroupRequest request;
        try {
            request = NewestGroupRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        var served = ranges.apply(request.getRangeId());
        if (served == null) {
            out.onError(Status.NOT_FOUND.withDescription("Nothing of this range here").asRuntimeException());
            return;
        }
        if (request.getRequesterId().isEmpty() || !request.getIncarnation().equals(served.range().incarnation())
                || !request.getMapDigest().equals(served.range().ownership().mapDigest())) {
            out.onError(Status.FAILED_PRECONDITION.withDescription("Another cluster or keyspace map")
                    .asRuntimeException());
            return;
        }
        if (!served.allowPeerMessage().test(RaftPeerId.valueOf(request.getRequesterId()), localId)) {
            out.onError(Status.UNAVAILABLE.withDescription("Raft peer path is unavailable").asRuntimeException());
            return;
        }
        var newest = served.range().newest();
        out.onNext(NewestGroupResponse.newBuilder().setStep(newest == null ? ByteString.EMPTY : newest.encode()).build()
                .toByteArray());
        out.onCompleted();
    }

    private static final io.grpc.MethodDescriptor<byte[], byte[]> CALL = call();

    private static io.grpc.MethodDescriptor<byte[], byte[]> call() {
        var marshaller = new io.grpc.MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return all(stream);
            }
        };
        return io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(ASK)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static ByteString bytes(java.util.UUID id) {
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).flip());
    }

    private static byte[] all(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
