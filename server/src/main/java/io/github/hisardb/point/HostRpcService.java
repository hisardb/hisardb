package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.CloseScanResponse;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.DeleteResponse;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.OpenScanResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.github.hisardb.v1.RenewScanRequest;
import io.github.hisardb.v1.RenewScanResponse;
import io.github.hisardb.v1.Route;
import io.github.hisardb.v1.ScanPart;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The client endpoint of a node with several groups (ADR 0012, M2-01e). It gives a request to the local voter of the
 * group that holds the key, as this node's map says. It never sends one to another node: a client that hears that the
 * group is led or held elsewhere asks there, with the retry rules of the point API.
 *
 * <p>A request may name the map and the group that its sender used. If they are not the ones of this node, nothing is
 * proposed. The voter checks the range again before the proposal, and every voter at the apply.
 */
final class HostRpcService extends PointServiceGrpc.PointServiceImplBase {
    private static final System.Logger LOG = System.getLogger(HostRpcService.class.getName());
    /** The epoch of the map of the node that answered. */
    static final Metadata.Key<String> MAP_EPOCH = Metadata.Key.of("hisardb-map-epoch", Metadata.ASCII_STRING_MARSHALLER);

    /** The sender used another map than this node. */
    static final String KEYSPACE_MAP_MISMATCH = "KEYSPACE_MAP_MISMATCH";
    /** The sender used this map, but the named group does not hold the key. */
    static final String WRONG_GROUP = "WRONG_GROUP";
    /** This node has no voter of the group that holds the key. */
    static final String GROUP_NOT_ON_NODE = "GROUP_NOT_ON_NODE";
    /** The interval of a scan reaches over the range of one group. */
    static final String SCAN_CROSSES_GROUPS = "SCAN_CROSSES_GROUPS";
    /** The operator has not turned on scans over several groups. */
    static final String SNAPSHOTS_DISABLED = "SNAPSHOTS_DISABLED";
    /** The groups of a scan had no common snapshot in time. Nothing is pinned for it. */
    static final String SCAN_SNAPSHOT_UNAVAILABLE = "SCAN_SNAPSHOT_UNAVAILABLE";
    /** The group that failed last, as a UUID, with {@link #SCAN_SNAPSHOT_UNAVAILABLE}. */
    static final Metadata.Key<String> FAILED_GROUP = Metadata.Key.of("hisardb-failed-group",
            Metadata.ASCII_STRING_MARSHALLER);

    /** The voter here does not lead. The leader is in {@link PointRpcService#LEADER_HINT}, if it knows one. */
    static final String NOT_LEADER = "NOT_LEADER";
    /** A request other than a mutation is for another cluster. */
    static final String CLUSTER_MISMATCH = "CLUSTER_MISMATCH";
    /** The number of the group that holds the key, with {@link #WRONG_GROUP}, if the node knows it. */
    static final Metadata.Key<String> RIGHT_GROUP = Metadata.Key.of("hisardb-group", Metadata.ASCII_STRING_MARSHALLER);

    /** What a request counts for while it waits for a definition, besides its own size. */
    private static final long WAITING_BYTES = 16 * 1024;
    private static final long MAX_WAITING_BYTES = 64L << 20;
    private static final long MAX_WAITING_BYTES_OF_A_GROUP = MAX_WAITING_BYTES / 4;

    /** The scan pages that all groups of a node serve at once, when each group may serve more than two. */
    private static final int SCAN_PAGES = 64;
    /**
     * What is left of a client's deadline for the answer to {@link #openScan}: a tenth, within these bounds. With less, a
     * busy machine tells the client only that its time is over, and not which group was missing.
     */
    private static final Duration LEAST_ANSWER = Duration.ofMillis(50);
    private static final Duration MOST_ANSWER = Duration.ofMillis(500);

    private final KeyspaceMap map;
    /** Those that this node has or had a voter of. Filled as requests come, because a voter can come and go. */
    private final Map<UUID, PointRpcService> groups = new ConcurrentHashMap<>();
    private final RatisPointHost host;
    private final Clock clock;
    private final int pages;
    private final boolean scans;
    private final Supplier<SnapshotPeers> snapshots;
    /** Null if the map is not one for collections, which only tests of the layer below have. */
    private final CollectionCatalog collections;
    /** What the requests that wait for a definition hold of the memory. */
    private final AtomicLong waiting = new AtomicLong();
    /** The part of each group, so that one that hangs leaves room for the others. */
    private final java.util.concurrent.atomic.AtomicLongArray waitingFor;

    HostRpcService(RatisPointHost host, KeyspaceMap map, Clock clock, int scanPageLimit, boolean scans) {
        this.map = map;
        this.scans = scans;
        this.snapshots = host::snapshots;
        // Each group has its own page slots and threads, so that a group that stalls does not hold those of the others.
        this.pages = Math.min(scanPageLimit, Math.max(2, SCAN_PAGES / host.limits().voters()));
        this.host = host;
        this.clock = clock;
        this.collections = host.collections();
        this.waitingFor = new java.util.concurrent.atomic.AtomicLongArray(collections == null ? 0 : map.ranges().size());
    }

    /** The groups that this node has a voter of. Views are also opened by other nodes, before any request of a client. */
    private Map<UUID, PointRpcService> groups() {
        for (var range : map.ranges()) {
            if (host.node(range.groupId()).isPresent()) {
                group(range.groupId());
            }
        }
        return groups;
    }

    private PointRpcService group(UUID range) {
        return groups.computeIfAbsent(range, any -> new PointRpcService(() -> host.node(any), clock, pages, true));
    }

    static Server startLoopback(RatisPointHost host, KeyspaceMap map, Clock clock, int scanPageLimit,
            boolean scans, ServerInterceptor... interceptors) throws IOException {
        return PointRpcService.start(new HostRpcService(host, map, clock, scanPageLimit, scans).services(),
                new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0), null, null, interceptors);
    }

    /** All that clients can call on a node. */
    List<io.grpc.BindableService> services() {
        return collections == null ? List.of(this) : List.of(this, new CollectionRpcService(this, collections));
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> response) {
        if (map.numbered()) {
            var at = new At(request.getCollection(), request.hasPartition() ? request.getPartition() : null, request.getKey(),
                    request.hasGroup() ? request.getGroup() : -1, sameCluster(request.getClusterIncarnation())
                    && request.hasRoute() ? request.getRoute() : null, request.getSerializedSize());
            forKey(at, request.getClusterIncarnation(), true, response,
                    (group, stored) -> group.put(request, () -> stored, response));
            return;
        }
        forKey(request.getKey(), sameCluster(request.getClusterIncarnation()) && request.hasRoute()
                ? request.getRoute() : null, response, group -> group.put(request, response));
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> response) {
        if (map.numbered()) {
            if (isOtherCluster(request.getClusterIncarnation(), response)) {
                return;
            }
            var at = new At(request.getCollection(), request.hasPartition() ? request.getPartition() : null, request.getKey(),
                    request.hasGroup() ? request.getGroup() : -1, request.hasRoute() ? request.getRoute() : null,
                    request.getSerializedSize());
            forKey(at, request.getClusterIncarnation(), false, response,
                    (group, stored) -> group.get(request, () -> stored, response));
            return;
        }
        forKey(request.getKey(), request.hasRoute() ? request.getRoute() : null, response,
                group -> group.get(request, response));
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> response) {
        if (map.numbered()) {
            var at = new At(request.getCollection(), request.hasPartition() ? request.getPartition() : null, request.getKey(),
                    request.hasGroup() ? request.getGroup() : -1, sameCluster(request.getClusterIncarnation())
                    && request.hasRoute() ? request.getRoute() : null, request.getSerializedSize());
            forKey(at, request.getClusterIncarnation(), true, response,
                    (group, stored) -> group.delete(request, () -> stored, response));
            return;
        }
        forKey(request.getKey(), sameCluster(request.getClusterIncarnation()) && request.hasRoute()
                ? request.getRoute() : null, response, group -> group.delete(request, response));
    }

    /** The group refuses a mutation of another cluster by the rules of the point API, whatever its route says. */
    private boolean sameCluster(ByteString incarnation) {
        return map.incarnation().equals(incarnation);
    }

    /**
     * Where a request says that its key is.
     *
     * @param partition null if there is none
     * @param key null for a scan
     * @param group the number, or -1 if there is none. Numbers above 2^31 are negative too
     */
    private record At(ByteString collection, ByteString partition, ByteString key, int group, Route route, int bytes) {}

    private interface InGroup {
        void serve(PointRpcService group, ByteString stored);
    }

    /** Finds the group and the stored key (ADR 0016 decision 5). */
    private void forKey(At at, ByteString incarnation, boolean mutation, StreamObserver<?> response, InGroup serve) {
        inCollection(at, incarnation, mutation, response, collection -> serve(collection, at, response, serve));
    }

    /**
     * Goes on with the definition of the collection. If the group that the request names does not know it yet, the request
     * waits until the group has learned it.
     */
    private void inCollection(At at, ByteString incarnation, boolean mutation, StreamObserver<?> response,
            Consumer<CollectionDefinition> serve) {
        if (at.bytes() > PointCommand.MAX_MESSAGE_BYTES) {
            response.onError(Status.RESOURCE_EXHAUSTED.withDescription("Point message exceeds 2 MiB").asRuntimeException());
            return;
        }
        if (at.collection().size() != CollectionDefinition.IDENTITY_BYTES || at.group() < 0) {
            response.onError(Status.INVALID_ARGUMENT.withDescription("A request names its collection by the 16 bytes of the ID,"
                    + " and the number of the group that holds the key").asRuntimeException());
            return;
        }
        if (at.group() >= groupCount()) {
            wrongGroup("This cluster has " + groupCount() + " groups", null, response);
            return;
        }
        var range = map.ranges().get(at.group());
        if (refused(at.route(), range.groupId(), response)) {
            return;
        }
        var node = voter(at.group(), response);
        if (node == null) {
            return;
        }
        if (mutation && !node.incarnation().equals(incarnation)) {
            // Before the group learns anything for it.
            response.onError(PointRpcService.rejection(PointResult.Rejected.MUTATION_INCARNATION_MISMATCH));
            return;
        }
        var known = node.definitions().get(at.collection());
        if (known != null) {
            serve.accept(known);
            return;
        }
        // The value stays in memory while the request waits.
        long bytes = WAITING_BYTES + at.bytes();
        if (waiting.addAndGet(bytes) > MAX_WAITING_BYTES
                | waitingFor.addAndGet(at.group(), bytes) > MAX_WAITING_BYTES_OF_A_GROUP) {
            noLongerWaits(at.group(), bytes);
            response.onError(PointRpcService.requestFailure(new CollectionCatalog.Refused(Status.RESOURCE_EXHAUSTED,
                    CollectionCatalog.COLLECTION_LOOKUPS_BUSY, "Too many requests wait for a collection that their group has"
                    + " not used yet; nothing was proposed")));
            return;
        }
        var context = Context.current();
        collections.learn(range.groupId(), node, at.collection()).whenComplete((learned, failure) -> context.run(() -> {
            noLongerWaits(at.group(), bytes);
            if (context.isCancelled()) {
                return;
            }
            if (failure != null) {
                response.onError(PointRpcService.requestFailure(failure));
                return;
            }
            answering(response, () -> serve.accept(learned), () -> {});
        }));
    }

    private void noLongerWaits(int group, long bytes) {
        waiting.addAndGet(-bytes);
        waitingFor.addAndGet(group, -bytes);
    }

    private void serve(CollectionDefinition collection, At at, StreamObserver<?> response, InGroup serve) {
        final ByteString stored;
        try {
            stored = at.partition() == null ? collection.stored(at.key()) : collection.stored(at.partition(), at.key());
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        int owner = CollectionDefinition.group(stored);
        if (owner != at.group()) {
            wrongGroup("Group " + owner + " holds this key of the " + collection + ", and the request names group "
                    + at.group(), owner, response);
            return;
        }
        serve.serve(group(map.ranges().get(owner).groupId()), stored);
    }

    private void wrongGroup(String message, Integer right, StreamObserver<?> response) {
        var trailers = trailers(WRONG_GROUP);
        if (right != null) {
            trailers.put(RIGHT_GROUP, Integer.toString(right));
        }
        response.onError(Status.FAILED_PRECONDITION.withDescription(message + "; nothing was proposed")
                .asRuntimeException(trailers));
    }

    int groupCount() {
        return map.ranges().size();
    }

    /** Refuses a request for another cluster, but not a mutation, for which the point API has a reason of its own. */
    boolean isOtherCluster(ByteString incarnation, StreamObserver<?> response) {
        if (sameCluster(incarnation)) {
            return false;
        }
        response.onError(Status.FAILED_PRECONDITION.withDescription("The request is for a cluster with another incarnation")
                .asRuntimeException(trailers(CLUSTER_MISMATCH)));
        return true;
    }

    /**
     * The voter here of the group with this number, or null after an answer that there is none or that it does not lead.
     * It may stop leading right after this. Then Ratis refuses what it is given, and nobody can tell whether it was proposed.
     */
    RatisPointNode voter(int number, StreamObserver<?> response) {
        var range = map.ranges().get(number);
        if (isElsewhere(range, response)) {
            return null;
        }
        var node = host.node(range.groupId()).orElse(null);
        if (node == null) {
            response.onError(PointRpcService.requestFailure(new RatisPointNode.UnavailableException("The voter restarts")));
            return null;
        }
        if (!node.leads()) {
            var trailers = trailers(NOT_LEADER);
            node.leader().filter(leader -> !leader.equals(host.id()))
                    .ifPresent(leader -> trailers.put(PointRpcService.LEADER_HINT, leader));
            response.onError(Status.UNAVAILABLE.withDescription("The voter on this node does not lead group " + number
                    + "; nothing was proposed").asRuntimeException(trailers));
            return null;
        }
        return node;
    }

    private void forKey(ByteString key, Route route, StreamObserver<?> response, Consumer<PointRpcService> serve) {
        if (key.isEmpty() || key.size() > PointCommand.MAX_KEY_BYTES) {
            response.onError(Status.INVALID_ARGUMENT.withDescription("A key holds 1 to " + PointCommand.MAX_KEY_BYTES
                    + " bytes").asRuntimeException());
            return;
        }
        in(map.owner(key), route, response, serve);
    }

    private void in(KeyspaceMap.Range range, Route route, StreamObserver<?> response,
            Consumer<PointRpcService> serve) {
        if (!refused(route, range.groupId(), response) && !isElsewhere(range, response)) {
            serve.accept(group(range.groupId()));
        }
    }

    /** Whether this node has no voter of the group. Then it has said so. */
    private boolean isElsewhere(KeyspaceMap.Range range, StreamObserver<?> response) {
        // The voters move when one is replaced, and the map keeps the first ones.
        var place = host.places().at(range.groupId());
        if (!place.nodes().contains(host.id())) {
            var trailers = trailers(GROUP_NOT_ON_NODE);
            trailers.put(PointRpcService.LEADER_HINT, place.preferredLeader());
            response.onError(Status.UNAVAILABLE.withDescription("This node has no voter of group " + range.groupId()
                    + "; its voters are on " + place.nodes()).asRuntimeException(trailers));
            return true;
        }
        return false;
    }

    /** Answers a request whose route does not match, and says so. A request without a route is never refused. */
    private boolean refused(Route route, UUID owner, StreamObserver<?> response) {
        if (route == null) {
            return false;
        }
        if (route.getMapEpoch() != map.epoch() || !route.getMapDigest().equals(map.digest())) {
            response.onError(Status.FAILED_PRECONDITION.withDescription("The request was routed with map epoch "
                    + Long.toUnsignedString(route.getMapEpoch()) + " and this node has another map, of epoch "
                    + map.epoch() + "; nothing was proposed").asRuntimeException(trailers(KEYSPACE_MAP_MISMATCH)));
            return true;
        }
        if (owner != null && !route.getGroupId().equals(bytes(owner))) {
            response.onError(Status.FAILED_PRECONDITION.withDescription("Group " + owner + " serves this request in map"
                    + " epoch " + map.epoch() + ", not the group it names; nothing was proposed")
                    .asRuntimeException(trailers(WRONG_GROUP)));
            return true;
        }
        return false;
    }

    /** A scan with a start stays in the range of one group. {@link #openScan} reaches over several. */
    @Override
    public void scan(ScanRequest request, StreamObserver<ScanResponse> response) {
        if (!scans) {
            super.scan(request, response);
            return;
        }
        var route = request.hasRoute() ? request.getRoute() : null;
        switch (request.getPositionCase()) {
            case START -> {
                if (map.numbered()) {
                    scanInCollection(request, response);
                    return;
                }
                ScanQuery query;
                try {
                    query = ScanQuery.of(request.getStart());
                } catch (IllegalArgumentException invalid) {
                    response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
                    return;
                }
                var range = query.lower() == null ? map.ranges().getFirst() : map.owner(query.lower());
                if (!Ownership.of(map, range.groupId()).holds(query)) {
                    if (!refused(route, null, response)) {
                        response.onError(Status.FAILED_PRECONDITION.withDescription("The scan reaches over the range of"
                                + " group " + range.groupId() + " in map epoch " + map.epoch()
                                + "; OpenScan takes one snapshot of several groups")
                        .asRuntimeException(trailers(SCAN_CROSSES_GROUPS)));
                    }
                    return;
                }
                in(range, route, response, group -> group.scan(request, response));
            }
            case CONTINUATION -> {
                UUID owner;
                try {
                    owner = issuer(request.getContinuation()).orElse(null);
                } catch (IllegalArgumentException malformed) {
                    response.onError(Status.INVALID_ARGUMENT.withDescription(malformed.getMessage())
                            .asRuntimeException());
                    return;
                }
                if (refused(route, owner, response)) {
                    return;
                }
                if (owner == null) {
                    response.onError(PointRpcService.scanFailure(new RatisPointNode.ScanRestartRequired(
                            "The scan is not live on this process", ended(request.getContinuation()))));
                    return;
                }
                groups.get(owner).scan(request, response);
            }
            default -> response.onError(Status.INVALID_ARGUMENT.withDescription(
                    "A scan request sets either start or continuation").asRuntimeException());
        }
    }

    private void scanInCollection(ScanRequest request, StreamObserver<ScanResponse> response) {
        var start = request.getStart();
        if (isOtherCluster(start.getClusterIncarnation(), response)) {
            return;
        }
        var at = new At(start.getCollection(), null, null, start.hasGroup() ? start.getGroup() : -1,
                request.hasRoute() ? request.getRoute() : null, request.getSerializedSize());
        inCollection(at, start.getClusterIncarnation(), false, response, collection -> {
            final WholeScan scan;
            try {
                scan = WholeScan.of(collection, start);
            } catch (IllegalArgumentException invalid) {
                response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
                return;
            }
            if (scan.empty()) {
                response.onNext(ScanResponse.getDefaultInstance());
                response.onCompleted();
                return;
            }
            var parts = scan.parts(map);
            var first = parts.entrySet().iterator().next();
            int owner = map.number(first.getKey());
            if (parts.size() > 1) {
                response.onError(Status.FAILED_PRECONDITION.withDescription("The scan of the " + collection + " reaches over "
                        + parts.size() + " groups; OpenScan takes one snapshot of several groups")
                        .asRuntimeException(trailers(SCAN_CROSSES_GROUPS)));
            } else if (owner != at.group()) {
                wrongGroup("Group " + owner + " holds this part of the " + collection + ", and the request names group "
                        + at.group(), owner, response);
            } else {
                group(first.getKey()).scan(request, first::getValue, response);
            }
        });
    }

    /**
     * Takes one snapshot of every group that the interval touches and answers with the parts to read (ADR 0013
     * decision 6). A client that leaves before the answer ends the search and gives back what was pinned for it.
     */
    @Override
    public void openScan(OpenScanRequest request, StreamObserver<OpenScanResponse> response) {
        var peers = snapshots.get();
        if (!scans || peers == null) {
            response.onError(Status.UNIMPLEMENTED.withDescription("The operator of the nodes has not turned on scans over"
                    + " several groups").asRuntimeException(trailers(SNAPSHOTS_DISABLED)));
            return;
        }
        var opening = new Opening(peers, (ServerCallStreamObserver<OpenScanResponse>) response);
        if (map.numbered()) {
            openScanOfCollection(opening, request, response);
            return;
        }
        ScanQuery query;
        try {
            query = ScanQuery.of(request.getStart());
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        if (!refused(request.hasRoute() ? request.getRoute() : null, null, response)) {
            openScan(opening, WholeScan.of(query), response);
        }
    }

    /** What ends if the client leaves. gRPC lets a call have a handler for that only before the service returns. */
    private static final class Opening {
        private final SnapshotPeers peers;
        private final ServerCallStreamObserver<OpenScanResponse> call;
        private final AtomicReference<CompletableFuture<List<SnapshotRouter.Part>>> search = new AtomicReference<>();
        private final AtomicReference<List<SnapshotRouter.Part>> given = new AtomicReference<>();

        Opening(SnapshotPeers peers, ServerCallStreamObserver<OpenScanResponse> call) {
            this.peers = peers;
            this.call = call;
            // Also while the answer is on its way out. If it had left before the client did, only the lease ends its views.
            call.setOnCancelHandler(this::end);
        }

        CompletableFuture<List<SnapshotRouter.Part>> begin(WholeScan scan, Duration longest) {
            var begun = peers.acquire(scan, longest);
            search.set(begun);
            if (call.isCancelled()) {
                end();
            }
            return begun;
        }

        /** Whether the client is there to take them. */
        boolean give(List<SnapshotRouter.Part> parts) {
            given.set(parts);
            // Not the context: gRPC cancels it after it has called the handler.
            if (call.isCancelled()) {
                end();
                return false;
            }
            return true;
        }

        private void end() {
            var begun = search.get();
            if (begun != null) {
                begun.cancel(false);
            }
            var unknown = given.getAndSet(null);
            if (unknown != null) {
                // The client does not know them.
                peers.giveBack(unknown);
            }
        }
    }

    private void openScanOfCollection(Opening opening, OpenScanRequest request, StreamObserver<OpenScanResponse> response) {
        var start = request.getStart();
        if (isOtherCluster(start.getClusterIncarnation(), response)
                || refused(request.hasRoute() ? request.getRoute() : null, null, response)) {
            return;
        }
        try {
            // Before anything waits for it.
            ScanQuery.of(start);
            if (start.getCollection().size() != CollectionDefinition.IDENTITY_BYTES) {
                throw new IllegalArgumentException("A scan names its collection by the 16 bytes of the ID");
            }
            if (start.getPartition().size() > CollectionDefinition.MAX_KEY_BYTES) {
                throw new IllegalArgumentException("A partition has at most " + CollectionDefinition.MAX_KEY_BYTES + " bytes");
            }
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        var context = Context.current();
        // Any copy will do: a group that does not know the collection yet has no keys of it, and its part is empty.
        collections.find(start.getCollection()).whenComplete((collection, failure) -> context.run(() -> {
            if (context.isCancelled()) {
                return;
            }
            if (failure != null) {
                response.onError(PointRpcService.requestFailure(failure));
                return;
            }
            answering(response, () -> {
                final WholeScan scan;
                try {
                    scan = WholeScan.of(collection, start);
                } catch (IllegalArgumentException invalid) {
                    response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
                    return;
                }
                openScan(opening, scan, response);
            }, opening::end);
        }));
    }

    /** For what goes on after the method has returned: gRPC does not see an exception there, and the client would wait. */
    static void answering(StreamObserver<?> response, Runnable work, Runnable undo) {
        try {
            work.run();
        } catch (RuntimeException unexpected) {
            LOG.log(System.Logger.Level.ERROR, "A request failed unexpectedly", unexpected);
            undo.run();
            try {
                response.onError(Status.INTERNAL.withDescription("The request failed unexpectedly").asRuntimeException());
            } catch (IllegalStateException answered) {
                // The answer was on its way.
            }
        }
    }

    private void openScan(Opening opening, WholeScan scan, StreamObserver<OpenScanResponse> response) {
        var result = OpenScanResponse.newBuilder().setMapEpoch(map.epoch()).setMapDigest(map.digest());
        if (scan.empty()) {
            response.onNext(result.build());
            response.onCompleted();
            return;
        }
        var context = Context.current();
        var longest = SnapshotRouter.LONGEST;
        if (context.getDeadline() != null) {
            // The answer still needs its way to the client.
            var left = withoutAnswer(Duration.ofNanos(context.getDeadline().timeRemaining(TimeUnit.NANOSECONDS)));
            longest = left.compareTo(longest) < 0 ? left : longest;
        }
        if (longest.isNegative() || longest.isZero()) {
            response.onError(unavailable(new SnapshotRouter.SnapshotUnavailable("The deadline leaves no time")));
            return;
        }
        var intervals = scan.parts(map);
        opening.begin(scan, longest).whenComplete((parts, failure) -> context.run(() -> answering(response, () -> {
            if (failure != null) {
                if (!opening.call.isCancelled()) {
                    response.onError(unavailable(failure));
                }
                return;
            }
            if (!opening.give(parts)) {
                return;
            }
            var byGroup = new java.util.HashMap<UUID, SnapshotRouter.Part>();
            parts.forEach(part -> byGroup.put(part.group(), part));
            // The ranges of a collection can lie in the groups in any order, and the rows come in the order of the keys.
            intervals.forEach((group, interval) -> {
                var part = byGroup.get(group);
                var answer = ScanPart.newBuilder().setGroupId(bytes(group)).setNode(part.node()).setToken(part.token());
                if (map.numbered()) {
                    answer.setGroup(map.number(group));
                }
                var bounds = scan.shownBounds(interval);
                if (bounds.lower() != null) {
                    answer.setLower(bounds.lower());
                }
                if (bounds.upper() != null) {
                    answer.setUpper(bounds.upper());
                }
                result.addParts(answer);
            });
            response.onNext(result.build());
            response.onCompleted();
        }, opening::end)));
    }

    static Duration withoutAnswer(Duration left) {
        var tenth = left.dividedBy(10);
        return left.minus(tenth.compareTo(LEAST_ANSWER) < 0 ? LEAST_ANSWER
                : tenth.compareTo(MOST_ANSWER) > 0 ? MOST_ANSWER : tenth);
    }

    private RuntimeException unavailable(Throwable failure) {
        var trailers = trailers(SCAN_SNAPSHOT_UNAVAILABLE);
        if (failure instanceof SnapshotRouter.SnapshotUnavailable known && known.group() != null) {
            trailers.put(FAILED_GROUP, known.group().toString());
        }
        return Status.UNAVAILABLE.withDescription(failure.getMessage()).asRuntimeException(trailers);
    }

    @Override
    public void renewScan(RenewScanRequest request, StreamObserver<RenewScanResponse> response) {
        if (!scans) {
            super.renewScan(request, response);
            return;
        }
        if (!refused(request.hasRoute() ? request.getRoute() : null, null, response)) {
            PointRpcService.renew(request, token -> issuer(token).map(owner -> groups.get(owner).renewed(token))
                    .orElseGet(() -> PointRpcService.ended(ended(token))), response);
        }
    }

    /** Why the view of a token ended, or null if no group here knows. */
    private ScanRegistry.End ended(ByteString token) {
        try {
            var scanId = ScanToken.decode(token).scanId();
            return groups().values().stream().flatMap(group -> group.ended(scanId).stream()).findFirst().orElse(null);
        } catch (ScanToken.Invalid unknown) {
            return null;
        }
    }

    @Override
    public void closeScan(CloseScanRequest request, StreamObserver<CloseScanResponse> response) {
        if (!scans) {
            super.closeScan(request, response);
            return;
        }
        UUID owner;
        try {
            owner = issuer(request.getContinuation()).orElse(null);
        } catch (IllegalArgumentException malformed) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(malformed.getMessage()).asRuntimeException());
            return;
        }
        if (refused(request.hasRoute() ? request.getRoute() : null, owner, response)) {
            return;
        }
        if (owner == null) {
            // Nothing to release, as for an unknown view of a single group.
            response.onNext(CloseScanResponse.getDefaultInstance());
            response.onCompleted();
            return;
        }
        groups.get(owner).closeScan(request, response);
    }

    /**
     * The group whose live view the token names. The group itself then checks that it issued the token. Scan IDs are
     * random, so at most one group has the view.
     */
    private Optional<UUID> issuer(ByteString token) {
        ScanToken decoded;
        try {
            decoded = ScanToken.decode(token);
        } catch (ScanToken.Invalid invalid) {
            if (invalid.rejection() == ScanToken.Rejection.UNKNOWN_VERSION) {
                return Optional.empty();
            }
            throw new IllegalArgumentException(invalid.getMessage());
        }
        for (var group : groups().entrySet()) {
            if (group.getValue().hasView(decoded.scanId())) {
                return Optional.of(group.getKey());
            }
        }
        return Optional.empty();
    }

    private Metadata trailers(String reason) {
        var trailers = new Metadata();
        trailers.put(PointRpcService.REJECTION_REASON, reason);
        trailers.put(MAP_EPOCH, Long.toString(map.epoch()));
        return trailers;
    }

    static ByteString bytes(UUID id) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).flip());
    }
}
