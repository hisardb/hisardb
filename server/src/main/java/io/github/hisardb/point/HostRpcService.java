package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.CloseScanResponse;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.DeleteResponse;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.github.hisardb.v1.Route;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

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

    /** The scan pages that all groups of a node serve at once, when each group may serve more than two. */
    private static final int SCAN_PAGES = 64;

    private final KeyspaceMap map;
    private final Map<UUID, PointRpcService> groups = new HashMap<>();
    private final boolean scans;

    HostRpcService(RatisPointHost host, KeyspaceMap map, Clock clock, int scanPageLimit, boolean scans) {
        this.map = map;
        this.scans = scans;
        // Each group has its own page slots and threads, so that a group that stalls does not hold those of the others.
        int pages = Math.min(scanPageLimit, Math.max(2, SCAN_PAGES / host.limits().voters()));
        for (var range : map.ranges()) {
            if (range.voters().contains(host.id())) {
                groups.put(range.groupId(), new PointRpcService(() -> host.node(range.groupId()), clock, pages, true));
            }
        }
    }

    static Server startLoopback(RatisPointHost host, KeyspaceMap map, Clock clock, int scanPageLimit,
            boolean scans, ServerInterceptor... interceptors) throws IOException {
        return PointRpcService.startLoopback(new HostRpcService(host, map, clock, scanPageLimit, scans), interceptors);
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
        var group = groups.get(range.groupId());
        if (group == null) {
            var trailers = trailers(GROUP_NOT_ON_NODE);
            trailers.put(PointRpcService.LEADER_HINT, range.preferredLeader());
            response.onError(Status.UNAVAILABLE.withDescription("This node has no voter of group " + range.groupId()
                    + ", which holds the key; its voters are on " + range.voters()).asRuntimeException(trailers));
            return;
        }
        serve.accept(group);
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

    /** A scan stays in the range of one group until M2-02. */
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
                                + "; scan each range by itself").asRuntimeException(trailers(SCAN_CROSSES_GROUPS)));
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
                            "The scan is not live on this process")));
                    return;
                }
                groups.get(owner).scan(request, response);
            }
            default -> response.onError(Status.INVALID_ARGUMENT.withDescription(
                    "A scan request sets either start or continuation").asRuntimeException());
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
        for (var group : groups.entrySet()) {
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
