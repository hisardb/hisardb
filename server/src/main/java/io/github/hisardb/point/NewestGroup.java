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
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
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

    /** The question about one range, sent to the nodes at several addresses. */
    record Asked(java.util.UUID range, Map<String, Future<byte[]>> answers) {
    }

    /**
     * What one node says. {@code newest} is the step to the newest group that it knows, and {@code begun} the one to the
     * group that its voter has begun in, whose state it gives. Either is null if there is only the first group.
     * {@code ended} says whether that voter knows that its group has ended. {@code settled} is the number of the newest
     * later group that has committed an entry of its own, as far as that voter has applied, or 0. {@code group} is
     * the number of the group that the voter is in, whether it runs or not.
     */
    record Answer(Succession newest, Succession begun, boolean ended, long settled, long group) {
        Answer(Succession newest, Succession begun, boolean ended) {
            this(newest, begun, ended, 0, begun == null ? 1 : begun.number());
        }

        /**
         * Whether that voter needs nothing more of the group that {@code step} ended: it is in a later one, perhaps
         * without a start there yet, or its own group told it of the end. To have heard of the step from another node is
         * not enough, because then it would have to copy the state although it may have all of it.
         */
        boolean isDoneBefore(Succession step) {
            return group >= step.number() || ended && group == step.number() - 1;
        }
    }

    /**
     * Sends the question to the nodes at {@code addresses} and does not wait. For one that is asked again soon: a node
     * that was away may miss the first question after it is back.
     */
    Asked ask(RangeDirectory range, Collection<String> addresses) {
        return ask(range.ownership(), range.incarnation(), addresses, false);
    }

    /** The same for a question that counts by itself. A node that is away costs the whole deadline. */
    Asked askOnce(RangeDirectory range, Collection<String> addresses) {
        return ask(range.ownership(), range.incarnation(), addresses, true);
    }

    /** Also for a node that has nothing of the range. */
    synchronized Asked ask(Ownership range, ByteString incarnation, Collection<String> addresses, boolean once) {
        byte[] request = NewestGroupRequest.newBuilder().setRangeId(bytes(range.rangeId()))
                .setIncarnation(incarnation).setMapDigest(range.mapDigest())
                .setRequesterId(localId.toString()).build().toByteArray();
        var answers = new LinkedHashMap<String, Future<byte[]>>();
        for (String address : closed ? List.<String>of() : addresses) {
            try {
                var channel = channels.computeIfAbsent(address,
                        target -> ManagedChannelBuilder.forTarget(target).usePlaintext().build());
                // Without this a node that comes back is not tried again for a growing time, up to two minutes.
                channel.resetConnectBackoff();
                var options = CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS);
                answers.put(address, ClientCalls.futureUnaryCall(
                        channel.newCall(CALL, once ? options.withWaitForReady() : options), request));
            } catch (IllegalArgumentException noAddress) {
                // gRPC takes less than a step does. This node gives no answer then, and the others are asked.
            }
        }
        return new Asked(range.rangeId(), answers);
    }

    /** What the nodes say, by address. Waits until all have answered or were too late, and leaves out what is unusable. */
    static Map<String, Answer> answers(Asked asked) throws InterruptedException {
        var usable = new LinkedHashMap<String, Answer>();
        for (var answer : asked.answers().entrySet()) {
            try {
                var said = NewestGroupResponse.parseFrom(answer.getValue().get());
                usable.put(answer.getKey(), new Answer(step(asked, said.getStep()), step(asked, said.getBegunStep()),
                        said.getEnded(), said.getSettledNumber(), said.getGroupNumber()));
            } catch (ExecutionException | InvalidProtocolBufferException | IllegalArgumentException unusable) {
                // Asked again later.
            }
        }
        return usable;
    }

    private static Succession step(Asked asked, ByteString encoded) {
        if (encoded.isEmpty()) {
            return null;
        }
        var step = Succession.decode(encoded);
        if (!step.rangeId().equals(asked.range())) {
            throw new IllegalArgumentException("A step of another range");
        }
        return step;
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
        var said = served.range().answer();
        var response = NewestGroupResponse.newBuilder().setEnded(said.ended()).setSettledNumber(said.settled())
                .setGroupNumber(said.group());
        if (said.newest() != null) {
            response.setStep(said.newest().encode());
        }
        if (said.begun() != null) {
            response.setBegunStep(said.begun().encode());
        }
        out.onNext(response.build().toByteArray());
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
