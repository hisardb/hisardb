package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.v1.CheckImageRequest;
import io.github.hisardb.v1.CheckImageResponse;
import io.github.hisardb.v1.EndGroupRequest;
import io.github.hisardb.v1.EndGroupResponse;
import io.github.hisardb.v1.IdentifyRequest;
import io.github.hisardb.v1.IdentifyResponse;
import io.grpc.CallOptions;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * What nodes say to each other when an operator replaces a voter (ADR 0014 decision 7). The node that gets the new voter
 * runs the command, {@link RatisPointHost#replace}, and asks the leader of the group to end it.
 */
final class Replacement {
    static final String SERVICE = "hisardb.v1.Replacement";
    static final String IDENTIFY = SERVICE + "/Identify";
    static final String END_GROUP = SERVICE + "/EndGroup";
    static final String CHECK_IMAGE = SERVICE + "/CheckImage";

    private Replacement() {}

    /**
     * The replacement cannot be done as it was asked for, and this try changed nothing. One before it, whose answer was
     * lost, may still end the group and name the voter.
     */
    static final class Refused extends IOException {
        Refused(String message) {
            super(message);
        }
    }

    /** The command ended before the replacement did. The same command goes on with it. */
    static final class Unfinished extends IOException {
        Unfinished(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * The voter on {@code node} is to take the place of the one on {@code gone}. Without a copy of the state,
     * {@code copied} is null: then the leader only looks after the images from which the copy could be made.
     */
    record Wish(UUID group, String gone, String node, ByteString voterId, String address, UUID copied) {}

    /** The voter of a range on this node. */
    interface Served {
        /**
         * Ends the group as its leader. If the wish names no copy, it only sees that the images are whole. Any failure
         * but {@link Refused} leaves it open whether it has ended.
         */
        End end(Wish wish) throws IOException, InterruptedException;

        /** Whether the image is whole from which the voter would leave the group, see {@link ImageRead}. */
        ImageRead.Answer image(ImageWish wish) throws IOException;
    }

    /**
     * What the leader asks of a voter's image. With {@code asSource} it is to replace the image of another voter. With
     * {@code repair}, which is null otherwise, the voter replaces its own if it is damaged.
     */
    record ImageWish(UUID group, boolean asSource, Position repair) {}

    /** The term of a leader that has applied an entry of its own in it, and the last entry that it knows to be committed. */
    record Position(long term, long committed) {}

    /**
     * What the leader did. {@code step} is null if the group did not end. Then {@code silent} has the nodes of the voters
     * that stay and did not say whether their image is whole, so nobody should copy it.
     */
    record End(Succession step, java.util.Set<String> silent) {}

    /** The voter of a node. */
    record Identity(String node, ByteString voterId) {}

    /** Who is behind {@code address}. */
    static Identity identify(String address, Ownership range, ByteString incarnation, String requester, Duration deadline)
            throws IOException {
        var request = IdentifyRequest.newBuilder().setRangeId(bytes(range.rangeId()))
                .setIncarnation(incarnation).setMapDigest(range.mapDigest())
                .setRequesterId(requester).build();
        var answer = IdentifyResponse.parseFrom(call(IDENTIFY, address, request.toByteArray(), deadline));
        return new Identity(answer.getNodeId(), answer.getVoterId());
    }

    /** Asks the node at {@code address} to end the group. */
    static End end(String address, Ownership range, ByteString incarnation, Wish wish, Duration deadline)
            throws IOException {
        var request = EndGroupRequest.newBuilder().setRangeId(bytes(range.rangeId()))
                .setIncarnation(incarnation).setMapDigest(range.mapDigest())
                .setRequesterId(wish.node()).setGroupId(bytes(wish.group())).setReplacedNodeId(wish.gone())
                .setVoterId(wish.voterId()).setAddress(wish.address());
        if (wish.copied() == null) {
            request.setOnlyImages(true);
        } else {
            request.setCopiedGroupId(bytes(wish.copied()));
        }
        try {
            var answer = EndGroupResponse.parseFrom(call(END_GROUP, address, request.build().toByteArray(), deadline));
            return wish.copied() == null && answer.getStep().isEmpty()
                    ? new End(null, java.util.Set.copyOf(answer.getSilentNodeIdsList()))
                    : new End(Succession.decode(answer.getStep()), java.util.Set.of());
        } catch (IllegalArgumentException malformed) {
            throw new StorageErrors.TransferFailed("Malformed step", malformed);
        }
    }

    /** Asks the voter at {@code address} for its image. */
    static ImageRead.Answer image(String address, Ownership range, ByteString incarnation, String requester,
            ImageWish wish, Duration deadline) throws IOException {
        var request = CheckImageRequest.newBuilder().setRangeId(bytes(range.rangeId())).setIncarnation(incarnation)
                .setMapDigest(range.mapDigest()).setRequesterId(requester).setGroupId(bytes(wish.group()))
                .setAsSource(wish.asSource());
        if (wish.repair() != null) {
            request.setRepair(true).setLeaderTerm(wish.repair().term()).setCommittedIndex(wish.repair().committed());
        }
        var answer = CheckImageResponse.parseFrom(call(CHECK_IMAGE, address, request.build().toByteArray(), deadline));
        var state = switch (answer.getState()) {
            case STATE_READING -> ImageRead.State.READING;
            case STATE_WHOLE -> ImageRead.State.WHOLE;
            case STATE_DAMAGED -> ImageRead.State.DAMAGED;
            case STATE_REPAIRING -> ImageRead.State.REPAIRING;
            case STATE_NONE -> ImageRead.State.NONE;
            case STATE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new StorageErrors.TransferFailed("Unknown state of an image: " + answer.getStateValue());
        };
        return new ImageRead.Answer(state, answer.getDamage(), answer.getNotRepaired(), answer.getMayStop(),
                answer.getAhead(), answer.getWaitsForRoom());
    }

    private static byte[] call(String method, String address, byte[] request, Duration deadline) throws IOException {
        final io.grpc.ManagedChannel channel;
        try {
            channel = ManagedChannelBuilder.forTarget(address).usePlaintext().build();
        } catch (IllegalArgumentException noAddress) {
            throw new Refused("gRPC cannot use the address " + address);
        }
        try {
            return ClientCalls.blockingUnaryCall(channel, clientMethod(method), CallOptions.DEFAULT
                    .withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS), request);
        } catch (StatusRuntimeException failed) {
            String said = failed.getStatus().getDescription();
            if (failed.getStatus().getCode() == io.grpc.Status.Code.FAILED_PRECONDITION) {
                throw new Refused(said);
            }
            throw new StorageErrors.TransferFailed(address + " did not answer or could not: "
                    + (said == null ? failed.getStatus().getCode() : said), failed);
        } finally {
            channel.shutdownNow();
        }
    }

    static ServerServiceDefinition definition(RaftPeerId localId, Function<ByteString, Founding.Served> ranges) {
        return ServerServiceDefinition.builder(SERVICE)
                .addMethod(serverMethod(IDENTIFY), ServerCalls.asyncUnaryCall(
                        (encoded, out) -> identify(localId, ranges, encoded, out)))
                .addMethod(serverMethod(END_GROUP), ServerCalls.asyncUnaryCall(
                        // It waits for other nodes and for the commit, so not on a thread of the endpoint.
                        (encoded, out) -> Thread.ofVirtual().name("hisardb-ends-group")
                                .start(() -> end(localId, ranges, encoded, out))))
                .addMethod(serverMethod(CHECK_IMAGE), ServerCalls.asyncUnaryCall(
                        // It may wait for the monitors of the voter.
                        (encoded, out) -> Thread.ofPlatform().daemon().name("hisardb-checks-image")
                                .start(() -> image(localId, ranges, encoded, out))))
                .build();
    }

    private static void identify(RaftPeerId localId, Function<ByteString, Founding.Served> ranges, byte[] encoded,
            StreamObserver<byte[]> out) {
        try {
            var request = IdentifyRequest.parseFrom(encoded);
            var served = served(localId, ranges, request.getRangeId(), request.getIncarnation(), request.getMapDigest(),
                    request.getRequesterId());
            var held = served.range().held();
            if (held == null) {
                throw Status.NOT_FOUND.withDescription("No voter of this range here").asRuntimeException();
            }
            out.onNext(IdentifyResponse.newBuilder().setNodeId(localId.toString()).setVoterId(held.voterId()).build()
                    .toByteArray());
            out.onCompleted();
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
        } catch (org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException refused) {
            out.onError(refused);
        }
    }

    private static void end(RaftPeerId localId, Function<ByteString, Founding.Served> ranges, byte[] encoded,
            StreamObserver<byte[]> out) {
        try {
            var request = EndGroupRequest.parseFrom(encoded);
            var served = served(localId, ranges, request.getRangeId(), request.getIncarnation(), request.getMapDigest(),
                    request.getRequesterId());
            var done = served.voter().end(new Wish(id(request.getGroupId()), request.getReplacedNodeId(),
                    request.getRequesterId(), request.getVoterId(), request.getAddress(),
                    request.getOnlyImages() ? null : id(request.getCopiedGroupId())));
            out.onNext(EndGroupResponse.newBuilder().setStep(done.step() == null ? ByteString.EMPTY : done.step().encode())
                    .addAllSilentNodeIds(done.silent()).build().toByteArray());
            out.onCompleted();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
        } catch (org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException refused) {
            out.onError(refused);
        } catch (Refused refused) {
            out.onError(Status.FAILED_PRECONDITION.withDescription(refused.getMessage()).asRuntimeException());
        } catch (InterruptedException closing) {
            Thread.currentThread().interrupt();
            out.onError(Status.UNAVAILABLE.withDescription("The voter is closing").asRuntimeException());
        } catch (IOException | RuntimeException failed) {
            out.onError(Status.UNAVAILABLE.withDescription(String.valueOf(failed.getMessage())).asRuntimeException());
        }
    }

    private static void image(RaftPeerId localId, Function<ByteString, Founding.Served> ranges, byte[] encoded,
            StreamObserver<byte[]> out) {
        try {
            var request = CheckImageRequest.parseFrom(encoded);
            var served = served(localId, ranges, request.getRangeId(), request.getIncarnation(), request.getMapDigest(),
                    request.getRequesterId());
            var answer = served.voter().image(new ImageWish(id(request.getGroupId()), request.getAsSource(),
                    request.getRepair() ? new Position(request.getLeaderTerm(), request.getCommittedIndex()) : null));
            out.onNext(CheckImageResponse.newBuilder().setState(switch (answer.state()) {
                case READING -> CheckImageResponse.State.STATE_READING;
                case WHOLE -> CheckImageResponse.State.STATE_WHOLE;
                case DAMAGED -> CheckImageResponse.State.STATE_DAMAGED;
                case REPAIRING -> CheckImageResponse.State.STATE_REPAIRING;
                case NONE -> CheckImageResponse.State.STATE_NONE;
            }).setDamage(answer.damage()).setNotRepaired(answer.notRepaired()).setMayStop(answer.mayStop())
                    .setAhead(answer.ahead()).setWaitsForRoom(answer.waitsForRoom()).build().toByteArray());
            out.onCompleted();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
        } catch (org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException refused) {
            out.onError(refused);
        } catch (IOException | RuntimeException failed) {
            out.onError(Status.UNAVAILABLE.withDescription(String.valueOf(failed.getMessage())).asRuntimeException());
        }
    }

    private static Founding.Served served(RaftPeerId localId, Function<ByteString, Founding.Served> ranges,
            ByteString rangeId, ByteString incarnation, ByteString mapDigest, String requester) {
        var served = ranges.apply(rangeId);
        if (served == null) {
            throw Status.NOT_FOUND.withDescription("Nothing of this range here").asRuntimeException();
        }
        if (requester.isEmpty() || !incarnation.equals(served.range().incarnation())
                || !mapDigest.equals(served.range().ownership().mapDigest())) {
            throw Status.FAILED_PRECONDITION.withDescription("Another cluster or keyspace map").asRuntimeException();
        }
        if (!served.allowPeerMessage().test(RaftPeerId.valueOf(requester), localId)) {
            throw Status.UNAVAILABLE.withDescription("Raft peer path is unavailable").asRuntimeException();
        }
        return served;
    }

    private static MethodDescriptor<byte[], byte[]> serverMethod(String name) {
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
        return MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(name).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static io.grpc.MethodDescriptor<byte[], byte[]> clientMethod(String name) {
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
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(name)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static byte[] all(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static ByteString bytes(UUID id) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).flip());
    }

    private static UUID id(ByteString bytes) {
        if (bytes.size() != 16) {
            throw new IllegalArgumentException("An ID has 16 bytes");
        }
        var buffer = bytes.asReadOnlyByteBuffer();
        return new UUID(buffer.getLong(), buffer.getLong());
    }
}
