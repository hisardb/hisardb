package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.CloseScanResponse;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.DeleteResponse;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.github.hisardb.v1.RenewScanRequest;
import io.github.hisardb.v1.RenewScanResponse;
import io.github.hisardb.v1.RenewedScan;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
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
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

final class PointRpcService extends PointServiceGrpc.PointServiceImplBase {
    private static final System.Logger LOG = System.getLogger(PointRpcService.class.getName());

    static final Metadata.Key<String> REJECTION_REASON =
            Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER);

    /** Reason trailer values of the scan RPCs (point API specification). */
    static final String SCAN_RESTART_REQUIRED = "SCAN_RESTART_REQUIRED";
    static final String SCAN_CAPACITY_EXHAUSTED = "SCAN_CAPACITY_EXHAUSTED";
    /** The scans that one renewal names. */
    static final int MAX_RENEWED = 1_024;
    static final String STORAGE_SPACE_LOW = "STORAGE_SPACE_LOW";
    /** ADR 0009 decision C2: the leader's replay debt is at its bound; nothing was proposed. */
    static final String CHECKPOINT_BACKLOG = "CHECKPOINT_BACKLOG";
    /** The leader hands over to the preferred one, which takes a few seconds at most. Nothing was proposed. */
    static final String LEADERSHIP_MOVING = "LEADERSHIP_MOVING";
    /** The range goes on in another Raft group (ADR 0014). The request had no effect. */
    static final String GROUP_ENDED = "GROUP_ENDED";
    static final String SCAN_PAGE_CAPACITY_EXHAUSTED = "SCAN_PAGE_CAPACITY_EXHAUSTED";

    /** The limit that ended the view of a scan, with {@link #SCAN_RESTART_REQUIRED}, if the node knows it. */
    static final Metadata.Key<String> SCAN_ENDED =
            Metadata.Key.of("hisardb-scan-ended", Metadata.ASCII_STRING_MARSHALLER);

    /** The ID of the node to ask instead, if this one knows it. It is a hint: that node may have lost its role since. */
    static final Metadata.Key<String> LEADER_HINT =
            Metadata.Key.of("hisardb-leader", Metadata.ASCII_STRING_MARSHALLER);

    /** The voter's instance that serves now. It is empty while the voter restarts, and another one after it. */
    private final Supplier<Optional<RatisPointNode>> nodes;
    private final Clock clock;
    /** The scan requests served at once. One beyond the limit is refused before anything is proposed. */
    private final PageSlots pageSlots;
    /** Reads pages off the Ratis reply threads; one thread per slot, so no read waits in a queue. */
    private final ExecutorService pageReaders;

    /** Whether {@link HostRpcService} has compared the route of a request with the node's map before. */
    private final boolean routed;

    PointRpcService(Supplier<Optional<RatisPointNode>> nodes, Clock clock, int limit, boolean routed) {
        this.nodes = Objects.requireNonNull(nodes);
        this.routed = routed;
        this.clock = Objects.requireNonNull(clock);
        this.pageSlots = new PageSlots(limit);
        var readers = new java.util.concurrent.ThreadPoolExecutor(limit, limit, 60, java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(), task -> {
                    var thread = new Thread(task, "point-scan-page");
                    thread.setDaemon(true);
                    return thread;
                });
        // Idle readers end, as the cached pool's did, so a stopped service leaves no threads behind for long.
        readers.allowCoreThreadTimeOut(true);
        this.pageReaders = readers;
    }

    // The reference profile is restricted to a local integration test endpoint.
    static Server startLoopback(RatisPointNode node, Clock clock, ServerInterceptor... interceptors)
            throws IOException {
        Objects.requireNonNull(node, "node");
        return startLoopback(new PointRpcService(() -> Optional.of(node), clock, node.scanPageLimit(), false),
                interceptors);
    }

    static Server startLoopback(PointServiceGrpc.PointServiceImplBase service, ServerInterceptor... interceptors)
            throws IOException {
        return startLoopback(service, 0, interceptors);
    }

    static Server startLoopback(PointServiceGrpc.PointServiceImplBase service, int port, ServerInterceptor... interceptors)
            throws IOException {
        return start(List.of(service), new InetSocketAddress(InetAddress.getLoopbackAddress(), port), null, null,
                interceptors);
    }

    /** With one service, which only tests have. */
    static Server start(PointServiceGrpc.PointServiceImplBase service, InetSocketAddress at, ClientIdentity identity,
            ConnectionLimit limit, ServerInterceptor... interceptors) throws IOException {
        return start(List.of(service), at, identity, limit, interceptors);
    }

    /**
     * @param identity what clients have to prove, or null, which is only for loopback
     * @param limit counts the connections, or null for any number, which is for tests
     */
    static Server start(List<? extends io.grpc.BindableService> services, InetSocketAddress at, ClientIdentity identity,
            ConnectionLimit limit, ServerInterceptor... interceptors) throws IOException {
        if (identity == null && !at.getAddress().isLoopbackAddress()) {
            throw new IllegalArgumentException("Without TLS clients are served only on loopback, not on " + at);
        }
        // By default gRPC ends a connection that asks more often than every 5 minutes whether the node still hears. The
        // client library asks every 10 s, and only while it has calls.
        var builder = NettyServerBuilder.forAddress(at).maxInboundMessageSize(PointCommand.MAX_MESSAGE_BYTES)
                .permitKeepAliveTime(5, java.util.concurrent.TimeUnit.SECONDS);
        services.forEach(builder::addService);
        for (ServerInterceptor interceptor : interceptors) {
            builder.intercept(interceptor);
        }
        if (identity != null) {
            // The last one is asked first.
            identity.guard(builder);
        }
        return limit == null ? builder.build().start() : ClientEventLoops.start(builder, limit, identity != null);
    }

    /** Whether a live scan view of this group has the ID. */
    boolean hasView(ByteString scanId) {
        return nodes.get().map(node -> node.scans().captured(scanId).isPresent()).orElse(false);
    }

    /** Why this group ended a view, if it did and still knows. */
    Optional<ScanRegistry.End> ended(ByteString scanId) {
        return nodes.get().flatMap(node -> node.scans().ended(scanId));
    }

    /**
     * Keeps the views of a client that reads other parts first (ADR 0013, "How long a client may read"). Commits
     * nothing: the time of a view bounds resources only, and each page proves its term by itself.
     */
    @Override
    public void renewScan(RenewScanRequest request, StreamObserver<RenewScanResponse> response) {
        if (hasNoMap(request.hasRoute(), response)) {
            return;
        }
        var node = serving(response);
        if (node == null) {
            return;
        }
        if (!node.scanRpcEnabled()) {
            super.renewScan(request, response);
            return;
        }
        renew(request, this::renewed, response);
    }

    static void renew(RenewScanRequest request, Function<ByteString, RenewedScan> renewal,
            StreamObserver<RenewScanResponse> response) {
        int count = request.getContinuationsCount();
        if (count < 1 || count > MAX_RENEWED) {
            response.onError(Status.INVALID_ARGUMENT.withDescription("A renewal names 1 to " + MAX_RENEWED + " scans")
                    .asRuntimeException());
            return;
        }
        RenewScanResponse result;
        try {
            result = RenewScanResponse.newBuilder().addAllScans(request.getContinuationsList().stream().map(renewal)
                    .toList()).build();
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        response.onNext(result);
        response.onCompleted();
    }

    /** Renews the view of one token, or says why there is none. Throws for a token that nobody issued. */
    RenewedScan renewed(ByteString token) {
        var node = nodes.get().orElse(null);
        if (node == null) {
            return ended((ScanRegistry.End) null);
        }
        try {
            var left = node.pages().renew(token);
            return RenewedScan.newBuilder().setLive(RenewedScan.Live.newBuilder()
                    .setMillisWithoutSign((int) left.withoutSign().toMillis())
                    .setMillisAtMost((int) left.atMost().toMillis())).build();
        } catch (RatisPointNode.ScanRestartRequired gone) {
            return ended(gone.end());
        }
    }

    static RenewedScan ended(ScanRegistry.End end) {
        return RenewedScan.newBuilder().setEnded(RenewedScan.Ended.newBuilder().setReason(end == null ? "" : end.name()))
                .build();
    }

    /** The instance to serve a request with, or null after an answer that there is none. */
    private RatisPointNode serving(StreamObserver<?> response) {
        var node = nodes.get().orElse(null);
        if (node == null) {
            response.onError(requestFailure(new RatisPointNode.UnavailableException("The voter restarts")));
        }
        return node;
    }

    /** Refuses a request that was routed with a map when this endpoint has none: it is another cluster's. */
    private boolean hasNoMap(boolean hasRoute, StreamObserver<?> response) {
        if (routed || !hasRoute) {
            return false;
        }
        var trailers = new Metadata();
        trailers.put(REJECTION_REASON, HostRpcService.KEYSPACE_MAP_MISMATCH);
        response.onError(Status.FAILED_PRECONDITION.withDescription("The request was routed with a keyspace map and this"
                + " cluster has none; nothing was proposed").asRuntimeException(trailers));
        return true;
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> response) {
        if (!hasNoMap(request.hasRoute(), response)) {
            put(request, () -> key(request.getKey()), response);
        }
    }

    /** @param stored gives the key as it is stored, or throws */
    void put(PutRequest request, Supplier<ByteString> stored, StreamObserver<PutResponse> response) {
        execute(request, () -> {
            if (!request.hasValue()) {
                throw new IllegalArgumentException("Put value is required");
            }
            return new PointCommand.Put(stored.get(), request.getValue(), request.getClusterIncarnation(),
                    request.getMutationId(), clock.millis());
        }, result -> acknowledge(result, PutResponse.getDefaultInstance()), response);
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> response) {
        if (!hasNoMap(request.hasRoute(), response)) {
            get(request, () -> key(request.getKey()), response);
        }
    }

    void get(GetRequest request, Supplier<ByteString> stored, StreamObserver<GetResponse> response) {
        execute(request, () -> new PointCommand.Get(stored.get()), result -> switch (result) {
            case PointResult.Found found -> GetResponse.newBuilder().setValue(found.value()).build();
            case PointResult.Missing ignored -> GetResponse.newBuilder()
                    .setMissing(GetResponse.Missing.getDefaultInstance())
                    .build();
            default -> throw new IllegalStateException("Unexpected read result");
        }, response);
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> response) {
        if (!hasNoMap(request.hasRoute(), response)) {
            delete(request, () -> key(request.getKey()), response);
        }
    }

    void delete(DeleteRequest request, Supplier<ByteString> stored, StreamObserver<DeleteResponse> response) {
        execute(request, () -> new PointCommand.Delete(stored.get(), request.getClusterIncarnation(),
                request.getMutationId(), clock.millis()),
                result -> acknowledge(result, DeleteResponse.getDefaultInstance()), response);
    }

    /**
     * Serves a page of a single-group scan (ADR 0004 decisions 5 to 7, M1-03d) unless an operator turned scans off. A start
     * acquires a view through a committed marker; a continuation commits a fresh marker in the view's term. Rows are
     * read only after the successful Ratis reply, and the term, generation and lease are checked again after the
     * read. A start whose caller is gone before the reply releases its view, since no token reached anyone.
     */
    @Override
    public void scan(ScanRequest request, StreamObserver<ScanResponse> response) {
        scan(request, () -> ScanQuery.of(request.getStart()), response);
    }

    /** @param interval the one of a request that starts a scan. Refuses one that is invalid */
    void scan(ScanRequest request, Supplier<ScanQuery> interval, StreamObserver<ScanResponse> response) {
        if (hasNoMap(request.hasRoute(), response)) {
            return;
        }
        var node = serving(response);
        if (node == null) {
            return;
        }
        if (!node.scanRpcEnabled()) {
            super.scan(request, response);
            return;
        }
        Context context = Context.current();
        if (context.isCancelled()) {
            return;
        }
        if (request.getSerializedSize() > PointCommand.MAX_MESSAGE_BYTES) {
            response.onError(Status.RESOURCE_EXHAUSTED.withDescription("Point message exceeds 2 MiB").asRuntimeException());
            return;
        }
        CompletableFuture<ScanPages.Page> page;
        boolean start;
        // Returns the slot once every part that holds it has ended; a no-op until a slot is taken.
        Runnable done = () -> {};
        var pages = node.pages();
        try {
            switch (request.getPositionCase()) {
                case START -> {
                    var query = interval.get();
                    start = true;
                    if (query.empty()) {
                        // An empty interval needs neither consensus nor a view.
                        page = CompletableFuture.completedFuture(new ScanPages.Page(List.of(), null));
                    } else {
                        // The slot is held until the page is answered and the marker's submission has ended: a
                        // cancelled start answers at once while its marker is still proposed.
                        var slot = pageSlots.take(2);
                        if (slot == null) {
                            response.onError(pagesBusy());
                            return;
                        }
                        done = slot::end;
                        var acquisition = node.openScan(query, done, slot::release);
                        // A caller that leaves before the view is delivered gives its reservation back.
                        context.addListener(cancelled -> acquisition.cancel(false), Runnable::run);
                        page = acquisition.thenCompose(view -> slot.again().thenApplyAsync(
                                mayRead -> read(node, () -> pages.first(view), view, true), pageReaders));
                    }
                }
                case CONTINUATION -> {
                    start = false;
                    var continuation = pages.resolve(request.getContinuation());
                    // Also when the page cannot be served now: the client is there.
                    node.scans().sign(continuation.view().scanId());
                    var slot = pageSlots.take(1);
                    if (slot == null) {
                        // The view stays: the same request can be retried.
                        response.onError(pagesBusy());
                        return;
                    }
                    done = slot::end;
                    page = node.confirmScan(continuation.view()).thenApplyAsync(
                            view -> read(node, () -> pages.next(continuation), view, false), pageReaders);
                }
                default -> throw new IllegalArgumentException("A scan request sets either start or continuation");
            }
        } catch (IllegalArgumentException invalid) {
            done.run();
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        } catch (RatisPointNode.ScanRestartRequired restart) {
            done.run();
            response.onError(scanFailure(restart));
            return;
        } catch (RuntimeException | Error unexpected) {
            done.run();
            throw unexpected;
        }
        Runnable answered = done;
        page.whenComplete((result, failure) -> {
            try {
                deliver(node, result, failure, context, start, pages, response);
            } finally {
                answered.run();
            }
        });
    }

    private static RuntimeException pagesBusy() {
        return reason(Status.RESOURCE_EXHAUSTED.withDescription(
                "The scan pages this process serves at once are in use; nothing was proposed"),
                SCAN_PAGE_CAPACITY_EXHAUSTED);
    }

    private void deliver(RatisPointNode node, ScanPages.Page result, Throwable failure, Context context, boolean start,
            ScanPages pages, StreamObserver<ScanResponse> response) {
        context.run(() -> {
            if (failure != null) {
                if (!context.isCancelled()) {
                    response.onError(scanFailure(failure));
                }
                return;
            }
            boolean delivered = false;
            try {
                if (!context.isCancelled()) {
                    node.replyWhileHealthy(() -> {
                        response.onNext(result.toResponse());
                        response.onCompleted();
                    });
                    delivered = true;
                }
            } catch (IOException | IllegalStateException failed) {
                response.onError(requestFailure(failed));
            } finally {
                if (!delivered && start && result.continuation() != null) {
                    pages.releaseFor(result.continuation());
                }
            }
        });
    }

    @FunctionalInterface
    private interface PageRead {
        ScanPages.Page read() throws IOException;
    }

    /**
     * Reads a page, then requires the view's term and generation again (ADR 0004 decision 5). A terminal first page
     * has already released its view; it was read from a view whose marker the reply confirmed in its term.
     */
    private static ScanPages.Page read(RatisPointNode node, PageRead read, ScanRegistry.Captured view, boolean first) {
        try {
            final ScanPages.Page page;
            try {
                page = node.shown(view.query(), read.read());
            } catch (CollectionCatalog.Refused damaged) {
                // As after a storage failure: nobody goes on with this view.
                node.scans().release(view.scanId());
                throw damaged;
            }
            if (!(first && page.terminal())) {
                try {
                    node.requireScanTerm(view);
                } catch (IOException | RuntimeException rejected) {
                    if (first) {
                        // No client holds the token of this first page.
                        node.scans().release(view.scanId());
                    }
                    throw rejected;
                }
            }
            return page;
        } catch (IOException failure) {
            throw new CompletionException(failure);
        }
    }

    /**
     * Releases the view of a token at once. Succeeds for an unknown, closed or expired view and for a token of another
     * version, process or generation; a malformed token or an altered token of a live view is an invalid argument.
     */
    @Override
    public void closeScan(CloseScanRequest request, StreamObserver<CloseScanResponse> response) {
        if (hasNoMap(request.hasRoute(), response)) {
            return;
        }
        var node = serving(response);
        if (node == null) {
            return;
        }
        if (!node.scanRpcEnabled()) {
            super.closeScan(request, response);
            return;
        }
        if (request.getSerializedSize() > PointCommand.MAX_MESSAGE_BYTES) {
            response.onError(Status.RESOURCE_EXHAUSTED.withDescription("Point message exceeds 2 MiB").asRuntimeException());
            return;
        }
        try {
            node.pages().close(request.getContinuation());
        } catch (IllegalArgumentException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
            return;
        }
        response.onNext(CloseScanResponse.getDefaultInstance());
        response.onCompleted();
    }

    static RuntimeException scanFailure(Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return switch (failure) {
            case IllegalArgumentException invalid -> Status.INVALID_ARGUMENT.withDescription(invalid.getMessage())
                    .asRuntimeException();
            case RatisPointNode.ScanRestartRequired restart when restart.end() != null -> {
                var trailers = new Metadata();
                trailers.put(REJECTION_REASON, SCAN_RESTART_REQUIRED);
                trailers.put(SCAN_ENDED, restart.end().name());
                yield Status.FAILED_PRECONDITION.withDescription("The scan must start again: " + switch (restart.end()) {
                    case NO_SIGN -> "its client gave no sign for too long";
                    case MAX_AGE -> "it reached the greatest age of a scan";
                    case WRITTEN_BYTES -> "too many bytes were written on this node since it began";
                    case LOW_SPACE -> "this node is short of storage space";
                    case SNAPSHOT_LIMIT -> "all snapshots of the group were in use, and it was one of the younger ones";
                }).asRuntimeException(trailers);
            }
            case RatisPointNode.ScanRestartRequired ignored -> reason(Status.FAILED_PRECONDITION
                    .withDescription("The scan must start again"), SCAN_RESTART_REQUIRED);
            case ScanRegistry.CapacityExhausted ignored -> reason(Status.RESOURCE_EXHAUSTED
                    .withDescription("The scan pins of this process are in use"), SCAN_CAPACITY_EXHAUSTED);
            case ScanPages.StorageFailure ignored -> Status.INTERNAL.withDescription("The scan page could not be read")
                    .asRuntimeException();
            default -> requestFailure(failure);
        };
    }

    private static RuntimeException reason(Status status, String reason) {
        var trailers = new Metadata();
        trailers.put(REJECTION_REASON, reason);
        return status.asRuntimeException(trailers);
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
        var node = serving(response);
        if (node == null) {
            return;
        }
        if (command instanceof PointCommand.Mutation mutation
                && !node.incarnation().equals(mutation.incarnation())) {
            response.onError(rejection(PointResult.Rejected.MUTATION_INCARNATION_MISMATCH));
            return;
        }
        node.submit(command).whenComplete((result, failure) ->
                context.run(() -> complete(node, result, failure, context, mapResult, response)));
    }

    /** What a client may give as a key. A stored one can be longer (ADR 0016). */
    private static ByteString key(ByteString given) {
        if (given.isEmpty() || given.size() > PointCommand.MAX_KEY_BYTES) {
            throw new IllegalArgumentException("Key must contain 1 to 1,024 bytes");
        }
        return given;
    }

    private <T> void complete(RatisPointNode node, PointResult result, Throwable failure, Context context,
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

    static RuntimeException requestFailure(Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return switch (failure) {
            case StorageSpace.SpaceLow ignored -> reason(Status.RESOURCE_EXHAUSTED
                    .withDescription("Storage space is low on the leader; nothing was proposed"), STORAGE_SPACE_LOW);
            case ReplayDebt.Backlog ignored -> reason(Status.RESOURCE_EXHAUSTED.withDescription(
                    "The leader's replay debt is at its bound until a checkpoint publishes; nothing was proposed"),
                    CHECKPOINT_BACKLOG);
            case RatisPointNode.LeadershipMovingException moving -> reason(Status.UNAVAILABLE.withDescription(
                    moving.getMessage()), LEADERSHIP_MOVING);
            case RatisPointNode.GroupEnded ended -> reason(Status.UNAVAILABLE.withDescription(ended.getMessage()),
                    GROUP_ENDED);
            case RatisPointNode.UnavailableException unavailable -> Status.UNAVAILABLE
                    .withDescription("Point group cannot serve this request").asRuntimeException(leader(unavailable));
            case Ownership.NotOwned misrouted -> reason(Status.FAILED_PRECONDITION.withDescription(
                    misrouted.getMessage() + "; nothing was proposed"), HostRpcService.WRONG_GROUP);
            case CollectionCatalog.Refused refused -> reason(refused.status(), refused.reason());
            case io.grpc.StatusRuntimeException answer -> answer;
            case TimeoutException ignored -> Status.DEADLINE_EXCEEDED
                    .withDescription("Point consensus timed out").asRuntimeException();
            default -> {
                // Unexpected: the client sees only INTERNAL, so the cause is kept here.
                LOG.log(System.Logger.Level.WARNING, "A point request failed unexpectedly", failure);
                yield Status.INTERNAL.withDescription("Point request failed").asRuntimeException();
            }
        };
    }

    private static Metadata leader(RatisPointNode.UnavailableException unavailable) {
        var trailers = new Metadata();
        if (unavailable.getCause() instanceof org.apache.ratis.protocol.exceptions.NotLeaderException elsewhere
                && elsewhere.getSuggestedLeader() != null) {
            trailers.put(LEADER_HINT, elsewhere.getSuggestedLeader().getId().toString());
        }
        return trailers;
    }

    static RuntimeException rejection(PointResult.Rejected reason) {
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
