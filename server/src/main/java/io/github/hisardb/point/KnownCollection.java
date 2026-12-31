package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.KnownCollectionRequest;
import io.github.hisardb.v1.KnownCollectionResponse;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * Finds the definition of a collection in any copy that a node has (ADR 0016 decision 4). A voter tells only what it has
 * applied from its log, so what is found is committed. It can be missing in a copy that is behind.
 */
final class KnownCollection implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.KnownCollection";
    static final String FIND = SERVICE + "/Find";

    /** What this node's own voters have applied. */
    interface Own {
        /** Null if the node has no voter of the group that runs, or if {@code from} may not hear from it. */
        Definitions known(UUID range, String from);
    }

    /** @param firstGroup the nodes whose voter of the first group was looked at and did not have it */
    record Found(CollectionDefinition definition, Set<String> firstGroup) {}

    private final KeyspaceMap map;
    private final String node;
    private final Own own;
    private final RangePlaces places;
    private final PeerChannels channels;

    KnownCollection(KeyspaceMap map, String node, Own own, RangePlaces places, Duration deadline) {
        this.map = map;
        this.node = node;
        this.own = own;
        this.places = places;
        this.channels = new PeerChannels(deadline);
    }

    /** Asks the voters here and then, at once, all nodes that this one can reach. Ends with the first that has it. */
    CompletableFuture<Found> find(ByteString identity) {
        var here = here(identity, node);
        if (!here.getDefinition().isEmpty()) {
            return CompletableFuture.completedFuture(new Found(decode(here, identity), Set.of()));
        }
        Set<String> without = ConcurrentHashMap.newKeySet();
        if (here.getFirstGroup()) {
            without.add(node);
        }
        byte[] request = KnownCollectionRequest.newBuilder().setCollection(identity).setIncarnation(map.incarnation())
                .setMapDigest(map.digest()).setRequesterId(node).build().toByteArray();
        var targets = places.targets();
        var result = new CompletableFuture<Found>();
        // One more, so that the last answer cannot come before the last question.
        var open = new AtomicInteger(targets.size() + 1);
        Runnable ended = () -> {
            if (open.decrementAndGet() == 0) {
                result.complete(new Found(null, new HashSet<>(without)));
            }
        };
        targets.forEach((other, address) -> {
            try {
                channels.ask(address, CALL, request).whenComplete((answer, failure) -> {
                    try {
                        if (failure == null) {
                            var said = KnownCollectionResponse.parseFrom(answer);
                            if (!said.getDefinition().isEmpty()) {
                                result.complete(new Found(decode(said, identity), Set.of()));
                            } else if (said.getFirstGroup()) {
                                without.add(other);
                            }
                        }
                    } catch (InvalidProtocolBufferException | IllegalArgumentException unusable) {
                        // As if it had not answered.
                    } finally {
                        ended.run();
                    }
                });
            } catch (IllegalArgumentException noAddress) {
                // gRPC takes less than a step does. The others are asked.
                ended.run();
            }
        });
        ended.run();
        return result;
    }

    private static CollectionDefinition decode(KnownCollectionResponse said, ByteString identity) {
        // Refuses one from a copy that knows deletions.
        var definition = new PointCommand.Define(CollectionDefinition.decode(said.getDefinition()), said.getDeletions())
                .definition();
        if (!definition.identity().equals(identity)) {
            throw new IllegalArgumentException("Another collection than the one that was asked for");
        }
        return definition;
    }

    private KnownCollectionResponse here(ByteString identity, String from) {
        var said = KnownCollectionResponse.newBuilder();
        for (var range : map.ranges()) {
            var known = own.known(range.groupId(), from);
            if (known == null) {
                continue;
            }
            var definition = known.get(identity);
            if (definition != null) {
                return said.setDefinition(definition.encode()).setDeletions(PointCommand.Define.NO_DELETIONS).build();
            }
            if (map.number(range.groupId()) == CollectionCatalog.FIRST) {
                said.setFirstGroup(true);
            }
        }
        return said.build();
    }

    @Override
    public void close() {
        channels.close();
    }

    /** The endpoint starts before the host is complete, so {@code own} gives null until then. */
    static ServerServiceDefinition definition(Supplier<KnownCollection> own) {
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
        var find = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(FIND).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE).addMethod(find, ServerCalls.asyncUnaryCall(
                (encoded, out) -> answer(own.get(), encoded, out))).build();
    }

    private static void answer(KnownCollection own, byte[] encoded, StreamObserver<byte[]> out) {
        if (own == null) {
            out.onError(Status.UNAVAILABLE.withDescription("The node starts, or its map is not one for collections")
                    .asRuntimeException());
            return;
        }
        KnownCollectionRequest request;
        try {
            request = KnownCollectionRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        if (!KeyspaceMap.isNodeId(request.getRequesterId()) || !request.getIncarnation().equals(own.map.incarnation())
                || !request.getMapDigest().equals(own.map.digest())) {
            out.onError(Status.FAILED_PRECONDITION.withDescription("Another cluster or keyspace map").asRuntimeException());
            return;
        }
        out.onNext(own.here(request.getCollection(), request.getRequesterId()).toByteArray());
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
        return io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder().setType(io.grpc.MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(FIND).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static byte[] all(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
