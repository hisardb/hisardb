package io.github.hisardb.point;

import com.google.protobuf.ByteString;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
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
    /** The groups of a scan had no common snapshot in time. Nothing is pinned for it. */
    static final String SCAN_SNAPSHOT_UNAVAILABLE = "SCAN_SNAPSHOT_UNAVAILABLE";
    /** The group that failed last, as a UUID, with {@link #SCAN_SNAPSHOT_UNAVAILABLE}. */
    static final Metadata.Key<String> FAILED_GROUP = Metadata.Key.of("hisardb-failed-group",
            Metadata.ASCII_STRING_MARSHALLER);

    /** The scan pages that all groups of a node serve at once, when each group may serve more than two. */
    private static final int SCAN_PAGES = 64;
    /** What is left of a client's deadline for the answer to {@link #openScan}. */
    private static final Duration ANSWER = Duration.ofMillis(50);

    private final KeyspaceMap map;
    /** Those that this node has or had a voter of. Filled as requests come, because a voter can come and go. */
    private final Map<UUID, PointRpcService> groups = new ConcurrentHashMap<>();
    private final RatisPointHost host;
    private final Clock clock;
    private final int pages;
    private final boolean scans;
    private final Supplier<SnapshotPeers> snapshots;

    HostRpcService(RatisPointHost host, KeyspaceMap map, Clock clock, int scanPageLimit, boolean scans) {
        this.map = map;
        this.scans = scans;
        this.snapshots = host::snapshots;
        // Each group has its own page slots and threads, so that a group that stalls does not hold those of the others.
        this.pages = Math.min(scanPageLimit, Math.max(2, SCAN_PAGES / host.limits().voters()));
        this.host = host;
        this.clock = clock;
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
        return startLoopback(host, map, clock, scanPageLimit, scans, 0, interceptors);
    }

    static Server startLoopback(RatisPointHost host, KeyspaceMap map, Clock clock, int scanPageLimit,
            boolean scans, int port, ServerInterceptor... interceptors) throws IOException {
        return PointRpcService.startLoopback(new HostRpcService(host, map, clock, scanPageLimit, scans), port,
                interceptors);
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> response) {
        forKey(request.getKey(), sameCluster(request.getClusterIncarnation()) && request.hasRoute()
                ? request.getRoute() : null, response, group -> group.put(request, response));
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> response) {
        forKey(request.getKey(), request.hasRoute() ? request.getRoute() : null, response,
                group -> group.get(request, response));
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> response) {
        forKey(request.getKey(), sameCluster(request.getClusterIncarnation()) && request.hasRoute()
                ? request.getRoute() : null, response, group -> group.delete(request, response));
    }

    /** The group refuses a mutation of another cluster by the rules of the point API, whatever its route says. */
    private boolean sameCluster(ByteString incarnation) {
        return map.incarnation().equals(incarnation);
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
        if (refused(route, range.groupId(), response)) {
            return;
        }
        // The voters move when one is replaced, and the map keeps the first ones.
        var place = host.places().at(range.groupId());
        if (!place.nodes().contains(host.id())) {
            var trailers = trailers(GROUP_NOT_ON_NODE);
            trailers.put(PointRpcService.LEADER_HINT, place.preferredLeader());
            response.onError(Status.UNAVAILABLE.withDescription("This node has no voter of group " + range.groupId()
                    + ", which holds the key; its voters are on " + place.nodes()).asRuntimeException(trailers));
            return;
        }
        serve.accept(group(range.groupId()));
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

    /**
     * Takes one snapshot of every group that the interval touches and answers with the parts to read (ADR 0013
     * decision 6). A client that leaves before the answer ends the search and gives back what was pinned for it.
     */
    @Override
    public void openScan(OpenScanRequest request, StreamObserver<OpenScanResponse> response) {
        var peers = snapshots.get();
        if (!scans || peers == null) {
            super.openScan(request, response);
            return;
        }
        ScanQuery query;
        try {
            query = ScanQuery.of(request.getStart());
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        if (refused(request.hasRoute() ? request.getRoute() : null, null, response)) {
            return;
        }
        var result = OpenScanResponse.newBuilder().setMapEpoch(map.epoch()).setMapDigest(map.digest());
        if (query.empty()) {
            response.onNext(result.build());
            response.onCompleted();
            return;
        }
        var context = Context.current();
        var longest = SnapshotRouter.LONGEST;
        if (context.getDeadline() != null) {
            // The answer still needs its way to the client.
            var left = Duration.ofNanos(context.getDeadline().timeRemaining(TimeUnit.NANOSECONDS)).minus(ANSWER);
            longest = left.compareTo(longest) < 0 ? left : longest;
        }
        if (longest.isNegative() || longest.isZero()) {
            response.onError(unavailable(new SnapshotRouter.SnapshotUnavailable("The deadline leaves no time")));
            return;
        }
        var intervals = SnapshotPeers.parts(map, query);
        var search = peers.acquire(query, longest);
        var given = new AtomicReference<List<SnapshotRouter.Part>>();
        Runnable takeBack = () -> {
            var unknown = given.getAndSet(null);
            if (unknown != null) {
                peers.giveBack(unknown);
            }
        };
        // Also while the answer is on its way out. If it had left before the client did, only the lease ends its views.
        var call = (ServerCallStreamObserver<OpenScanResponse>) response;
        call.setOnCancelHandler(() -> {
            search.cancel(false);
            takeBack.run();
        });
        search.whenComplete((parts, failure) -> context.run(() -> {
            if (failure != null) {
                if (!call.isCancelled()) {
                    response.onError(unavailable(failure));
                }
                return;
            }
            given.set(parts);
            // Not the context: gRPC cancels it after it has called the handler.
            if (call.isCancelled()) {
                // The client does not know them.
                takeBack.run();
                return;
            }
            for (var part : parts) {
                var interval = intervals.get(part.group());
                var answer = ScanPart.newBuilder().setGroupId(bytes(part.group())).setNode(part.node())
                        .setToken(part.token());
                if (interval.lower() != null) {
                    answer.setLower(interval.lower());
                }
                if (interval.upper() != null) {
                    answer.setUpper(interval.upper());
                }
                result.addParts(answer);
            }
            response.onNext(result.build());
            response.onCompleted();
        }));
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
