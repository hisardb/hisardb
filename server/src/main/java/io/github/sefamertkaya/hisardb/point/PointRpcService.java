package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.MessageLite;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.DeleteResponse;
import io.github.sefamertkaya.hisardb.v1.GetRequest;
import io.github.sefamertkaya.hisardb.v1.GetResponse;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

final class PointRpcService extends PointServiceGrpc.PointServiceImplBase {
    static final Metadata.Key<String> REJECTION_REASON =
            Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER);

    private final RatisPointNode node;
    private final Clock clock;

    private PointRpcService(RatisPointNode node, Clock clock) {
        this.node = Objects.requireNonNull(node);
        this.clock = Objects.requireNonNull(clock);
    }

    // The reference profile is restricted to a local integration test endpoint.
    static Server startLoopback(RatisPointNode node, Clock clock, ServerInterceptor... interceptors)
            throws IOException {
        var builder = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .maxInboundMessageSize(PointCommand.MAX_MESSAGE_BYTES)
                .addService(new PointRpcService(node, clock));
        for (ServerInterceptor interceptor : interceptors) {
            builder.intercept(interceptor);
        }
        return builder.build().start();
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> response) {
        execute(request, () -> {
            if (!request.hasValue()) {
                throw new IllegalArgumentException("Put value is required");
            }
            return new PointCommand.Put(request.getKey(), request.getValue(), request.getClusterIncarnation(),
                    request.getMutationId(), clock.millis());
        }, result -> acknowledge(result, PutResponse.getDefaultInstance()), response);
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> response) {
        execute(request, () -> new PointCommand.Get(request.getKey()), result -> switch (result) {
            case PointResult.Found found -> GetResponse.newBuilder().setValue(found.value()).build();
            case PointResult.Missing ignored -> GetResponse.newBuilder()
                    .setMissing(GetResponse.Missing.getDefaultInstance())
                    .build();
            default -> throw new IllegalStateException("Unexpected read result");
        }, response);
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> response) {
        execute(request, () -> new PointCommand.Delete(request.getKey(), request.getClusterIncarnation(),
                request.getMutationId(), clock.millis()),
                result -> acknowledge(result, DeleteResponse.getDefaultInstance()), response);
    }

    private <T> void execute(MessageLite request, Supplier<PointCommand> buildCommand,
            Function<PointResult, T> mapResult, StreamObserver<T> response) {
        Context context = Context.current();
        if (context.isCancelled()) {
            return;
        }
        if (request.getSerializedSize() > PointCommand.MAX_MESSAGE_BYTES) {
            response.onError(Status.RESOURCE_EXHAUSTED.withDescription("Point message exceeds 2 MiB").asRuntimeException());
            return;
        }

        PointCommand command;
        try {
            command = buildCommand.get();
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        if (command instanceof PointCommand.Mutation mutation
                && !node.incarnation().equals(mutation.incarnation())) {
            response.onError(rejection(PointResult.Rejected.MUTATION_INCARNATION_MISMATCH));
            return;
        }
        node.submit(command).whenComplete((result, failure) ->
                context.run(() -> complete(result, failure, context, mapResult, response)));
    }

    private <T> void complete(PointResult result, Throwable failure, Context context,
            Function<PointResult, T> mapResult, StreamObserver<T> response) {
        if (context.isCancelled()) {
            return;
        }
        if (failure != null) {
            response.onError(requestFailure(failure));
            return;
        }

        try {
            node.replyWhileHealthy(() -> {
                if (context.isCancelled()) {
                    return;
                }
                if (result instanceof PointResult.Rejected rejected) {
                    response.onError(rejection(rejected));
                    return;
                }
                response.onNext(mapResult.apply(result));
                response.onCompleted();
            });
        } catch (IOException | IllegalStateException failed) {
            response.onError(requestFailure(failed));
        }
    }

    private static <T> T acknowledge(PointResult result, T reply) {
        if (result != PointResult.Ack.OK) {
            throw new IllegalStateException("Unexpected mutation result");
        }
        return reply;
    }

    private static RuntimeException requestFailure(Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return switch (failure) {
            case RatisPointNode.UnavailableException ignored -> Status.UNAVAILABLE
                    .withDescription("Point group cannot serve this request").asRuntimeException();
            case TimeoutException ignored -> Status.DEADLINE_EXCEEDED
                    .withDescription("Point consensus timed out").asRuntimeException();
            default -> Status.INTERNAL.withDescription("Point request failed").asRuntimeException();
        };
    }

    private static RuntimeException rejection(PointResult.Rejected reason) {
        Status status = switch (reason) {
            case MUTATION_ID_CONFLICT -> Status.ALREADY_EXISTS;
            case MUTATION_EXPIRED, MUTATION_TIMESTAMP_AHEAD, MUTATION_INCARNATION_MISMATCH ->
                Status.FAILED_PRECONDITION;
            case RETRY_CAPACITY_EXHAUSTED -> Status.RESOURCE_EXHAUSTED;
        };
        var trailers = new Metadata();
        trailers.put(REJECTION_REASON, reason.name());
        return status.asRuntimeException(trailers);
    }
}
