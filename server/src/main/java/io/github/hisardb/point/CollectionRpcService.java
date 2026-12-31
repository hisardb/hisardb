package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import io.github.hisardb.v1.Collection;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.CreateCollectionResponse;
import io.github.hisardb.v1.DescribeCollectionRequest;
import io.github.hisardb.v1.DescribeCollectionResponse;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.ListCollectionsRequest;
import io.github.hisardb.v1.ListCollectionsResponse;
import io.github.hisardb.v1.OrderedRanges;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

/** Creates and describes collections. Each answer comes from the leader of the first group. */
final class CollectionRpcService extends CollectionServiceGrpc.CollectionServiceImplBase {
    private final HostRpcService host;
    private final CollectionCatalog collections;

    CollectionRpcService(HostRpcService host, CollectionCatalog collections) {
        this.host = host;
        this.collections = Objects.requireNonNull(collections, "collections");
    }

    @Override
    public void createCollection(CreateCollectionRequest request, StreamObserver<CreateCollectionResponse> response) {
        var ranges = request.getOrdered();
        if (request.getStrategyCase() == CreateCollectionRequest.StrategyCase.STRATEGY_NOT_SET) {
            invalid("A collection is either ordered or hashed", response);
            return;
        }
        boolean ordered = request.hasOrdered();
        int groups = request.getHashed().getGroups();
        if (!ordered && groups != 0 && groups != host.groupCount()) {
            invalid("A hashed collection lies in all groups, and this cluster has " + host.groupCount(), response);
            return;
        }
        // It waits for two commits and for the creations before it.
        inFirstGroup(request.getClusterIncarnation(), response, node -> {
            var created = new CompletableFuture<CollectionDefinition>();
            Thread.ofVirtual().name("hisardb-create-collection").start(() -> {
                try {
                    created.complete(collections.create(node, request.getName(), ordered ? Strategy.ORDERED : Strategy.HASHED,
                            ranges.getBoundsList(), ranges.getGroupsList()));
                } catch (ExecutionException failed) {
                    created.completeExceptionally(failed.getCause());
                } catch (IllegalArgumentException invalid) {
                    created.completeExceptionally(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage())
                            .asRuntimeException());
                } catch (Throwable failed) {
                    created.completeExceptionally(failed);
                }
            });
            return created;
        }, definition -> CreateCollectionResponse.newBuilder().setCollection(described(definition)).build());
    }

    @Override
    public void describeCollection(DescribeCollectionRequest request, StreamObserver<DescribeCollectionResponse> response) {
        if (request.getWhichCase() == DescribeCollectionRequest.WhichCase.WHICH_NOT_SET) {
            invalid("The name or the ID of the collection is missing", response);
            return;
        }
        inFirstGroup(request.getClusterIncarnation(), response, node -> collections.all(node).thenCompose(known -> {
            var definition = request.hasId() ? known.get(request.getId()) : known.all().stream()
                    .filter(each -> each.name().equals(request.getName())).findFirst().orElse(null);
            return definition == null ? CompletableFuture.failedFuture(CollectionCatalog.unknown())
                    : CompletableFuture.completedFuture(definition);
        }), definition -> DescribeCollectionResponse.newBuilder().setCollection(described(definition)).build());
    }

    @Override
    public void listCollections(ListCollectionsRequest request, StreamObserver<ListCollectionsResponse> response) {
        inFirstGroup(request.getClusterIncarnation(), response, collections::all, known -> {
            var listed = ListCollectionsResponse.newBuilder();
            known.all().stream().sorted(Comparator.comparing(CollectionDefinition::name))
                    .forEach(each -> listed.addCollections(ListCollectionsResponse.Listed.newBuilder()
                            .setId(each.identity()).setName(each.name())));
            return listed.build();
        });
    }

    private <R, T> void inFirstGroup(ByteString incarnation, StreamObserver<T> response,
            Function<RatisPointNode, CompletableFuture<R>> ask, Function<R, T> answer) {
        if (host.isOtherCluster(incarnation, response)) {
            return;
        }
        var node = host.voter(CollectionCatalog.FIRST, response);
        if (node == null) {
            return;
        }
        Context context = Context.current();
        ask.apply(node).whenComplete((result, failure) -> context.run(() -> {
            if (context.isCancelled()) {
                return;
            }
            if (failure != null) {
                response.onError(PointRpcService.requestFailure(failure));
                return;
            }
            response.onNext(answer.apply(result));
            response.onCompleted();
        }));
    }

    private static void invalid(String message, StreamObserver<?> response) {
        response.onError(Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException());
    }

    private static Collection described(CollectionDefinition definition) {
        var described = Collection.newBuilder().setId(definition.identity()).setName(definition.name());
        List<Integer> groups = definition.groups();
        return (definition.strategy() == Strategy.HASHED
                ? described.setHashed(HashedPartitions.newBuilder().setGroups(groups.size()))
                : described.setOrdered(OrderedRanges.newBuilder().addAllBounds(definition.bounds()).addAllGroups(groups)))
                .build();
    }
}
