package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.CollectionServiceGrpc.CollectionServiceBlockingStub;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.DescribeCollectionRequest;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.ListCollectionsRequest;
import io.github.hisardb.v1.ListCollectionsResponse.Listed;
import io.github.hisardb.v1.OrderedRanges;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A cluster and its collections. A program opens one and keeps it: it has the connections to the nodes, and any number of
 * threads may use it. It finds the node that serves a request and asks again until the time that the caller gives is over. A
 * write keeps its identity, so it happens once at most.
 *
 * <p>All methods wait for the answer. They throw {@link HisarDbException} if there is none, and
 * {@link IllegalArgumentException} for a key of the wrong kind.
 *
 * <p>The files of {@link NodeTls} are looked at every 10 s, and new connections use the new ones. Open connections stay.
 * Only if a CA has left the file, all are replaced.
 */
public final class HisarDbClient implements AutoCloseable {
    static final String COLLECTION_UNKNOWN = "COLLECTION_UNKNOWN";
    private static final String CLOSED = "CLIENT_CLOSED";
    private static final Metadata.Key<String> REASON = Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> LEADER = Metadata.Key.of("hisardb-leader", Metadata.ASCII_STRING_MARSHALLER);
    /** The group that decides which collections exist. */
    private static final int FIRST = 0;
    /** Instead of a group: every node can answer. */
    static final int ANY = -1;
    /** A node that says nothing for so long is left for another one. */
    private static final long ATTEMPT_NANOS = TimeUnit.SECONDS.toNanos(5);
    /** With less time than this, another attempt would only hide what the last one said. */
    private static final long LEAST_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long PAUSE_MILLIS = 10;
    private static final long MAX_PAUSE_MILLIS = 500;
    /** The attempt had no effect, and it may go better in a moment. Each of them comes with RESOURCE_EXHAUSTED. */
    private static final Set<String> FULL = Set.of("STORAGE_SPACE_LOW", "CHECKPOINT_BACKLOG", "RETRY_CAPACITY_EXHAUSTED",
            "COLLECTION_LOOKUPS_BUSY", "SCAN_CAPACITY_EXHAUSTED", "SCAN_PAGE_CAPACITY_EXHAUSTED");
    /** With one of these an attempt that found no leader had no effect. Without one nobody knows. */
    private static final Set<String> NOTHING_HAPPENED = Set.of("NOT_LEADER", "GROUP_NOT_ON_NODE", "GROUP_ENDED",
            "LEADERSHIP_MOVING", "COLLECTION_NOT_REACHED", COLLECTION_UNKNOWN);

    private final NodeChannels nodes;
    private final List<String> names;
    private final ByteString incarnation;
    /** The node that answered last for a group. */
    private final Map<Integer, String> leaders = new ConcurrentHashMap<>();

    /** Keeps the scans alive that are read slowly. */
    private final Renewals renewals;
    private volatile boolean closed;

    /**
     * Connects with the first request, and not yet here.
     *
     * @param places the host and the port of each node by its ID, such as {@code node-a.example:7500}
     * @param tls null only if all of them are on 127.0.0.1. Then neither side proves anything
     * @param incarnation the 16 bytes that the keyspace map of the cluster has
     * @throws IllegalArgumentException if a place cannot be used
     */
    public static HisarDbClient open(Map<String, String> places, NodeTls tls, Bytes incarnation) {
        if (places.isEmpty() || incarnation.size() != 16) {
            throw new IllegalArgumentException("A cluster has nodes and an incarnation of 16 bytes");
        }
        return new HisarDbClient(new NodeChannels(places, tls), incarnation);
    }

    private HisarDbClient(NodeChannels nodes, Bytes incarnation) {
        this.nodes = nodes;
        this.names = List.copyOf(nodes.nodes());
        this.incarnation = Wire.of(incarnation);
        this.renewals = new Renewals(nodes);
    }

    /** Why the files of {@link NodeTls}, as they are now, are not in use, or empty if they are or there are none. */
    public Optional<String> problem() {
        return nodes.problem();
    }

    /** Ends all requests, scans and connections. Those that wait fail with the reason {@code CLIENT_CLOSED}. */
    @Override
    public void close() {
        closed = true;
        renewals.close();
        nodes.close();
    }

    /** Without a connection every attempt would fail, and the caller would wait until its time is over. */
    void requireOpen(Doubt doubt, Throwable last) {
        if (closed) {
            throw ended("The client is closed", CLOSED, doubt, last);
        }
    }

    NodeChannels nodes() {
        return nodes;
    }

    Renewals renewals() {
        return renewals;
    }

    /**
     * Creates a collection whose keys have one order, or returns the one that has this name and these bounds.
     *
     * @param bounds where the second and each later range begins, ascending. They never change. Empty for a single range
     */
    public HisarDbCollection createOrdered(String name, List<Bytes> bounds, Duration within) {
        return create(CreateCollectionRequest.newBuilder().setName(name)
                .setOrdered(OrderedRanges.newBuilder().addAllBounds(bounds.stream().map(Wire::of).toList())), within);
    }

    /** Creates a collection whose partitions are spread over all groups, or returns the one that has this name. */
    public HisarDbCollection createHashed(String name, Duration within) {
        return create(CreateCollectionRequest.newBuilder().setName(name).setHashed(HashedPartitions.getDefaultInstance()),
                within);
    }

    private HisarDbCollection create(CreateCollectionRequest.Builder request, Duration within) {
        var complete = request.setClusterIncarnation(incarnation).build();
        return new HisarDbCollection(this, Wire.of(first(until(within), new Doubt(),
                stub -> stub.createCollection(complete)).getCollection()));
    }

    /** Fails with the reason {@code COLLECTION_UNKNOWN} if there is none with this name. */
    public HisarDbCollection collection(String name, Duration within) {
        var request = DescribeCollectionRequest.newBuilder().setClusterIncarnation(incarnation).setName(name).build();
        return new HisarDbCollection(this, Wire.of(first(until(within), null,
                stub -> stub.describeCollection(request)).getCollection()));
    }

    /** The names of all collections, in their order. */
    public List<String> collections(Duration within) {
        var request = ListCollectionsRequest.newBuilder().setClusterIncarnation(incarnation).build();
        return first(until(within), null, stub -> stub.listCollections(request)).getCollectionsList().stream()
                .map(Listed::getName).toList();
    }

    ByteString incarnation() {
        return incarnation;
    }

    static long until(Duration within) {
        return System.nanoTime() + within.toNanos();
    }

    private <T> T first(long until, Doubt doubt, Function<CollectionServiceBlockingStub, T> call) {
        return ask(FIRST, null, until, doubt, (channel, nanos) -> call.apply(CollectionServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(nanos, TimeUnit.NANOSECONDS)));
    }

    interface Attempt<T> {
        T at(NodeChannels.Node node, long nanos);
    }

    /**
     * Asks until the leader of the group answers, or for {@link #ANY} one node.
     *
     * @param collection the one that the request is for, or null
     * @param doubt of what the request changes, or null if it only reads
     */
    <T> T ask(int group, ByteString collection, long until, Doubt doubt, Attempt<T> call) {
        if (doubt == null) {
            return attempts(group, collection, until, null, call);
        }
        doubt.begin();
        try {
            return attempts(group, collection, until, doubt, call);
        } finally {
            doubt.end();
        }
    }

    private <T> T attempts(int group, ByteString collection, long until, Doubt doubt, Attempt<T> call) {
        String node = leaders.get(group);
        int turn = ThreadLocalRandom.current().nextInt(names.size());
        long pause = PAUSE_MILLIS;
        // The last failure that a node has given a reason for. One that only ran out of time says less.
        StatusRuntimeException told = null;
        String toldBy = null;
        for (int failed = 0; ; ) {
            requireOpen(doubt, told);
            if (node == null) {
                node = names.get(turn++ % names.size());
            }
            StatusRuntimeException failure = null;
            boolean nothing = false;
            try {
                long left = Math.max(1, Math.min(ATTEMPT_NANOS, until - System.nanoTime()));
                T answer = call.at(nodes.to(node).orElseThrow(), left);
                leaders.put(group, node);
                return answer;
            } catch (StatusRuntimeException noAnswer) {
                failure = noAnswer;
                nothing = hadNoEffect(noAnswer);
            } finally {
                if (doubt != null && !nothing) {
                    doubt.remains();
                }
            }
            var trailers = failure.getTrailers() == null ? new Metadata() : failure.getTrailers();
            String reason = reason(failure);
            if (told == null || trailers.containsKey(REASON) || told.getTrailers() == null
                    || !told.getTrailers().containsKey(REASON)) {
                told = failure;
                toldBy = node;
            }
            boolean full = FULL.contains(reason);
            boolean again = switch (failure.getStatus().getCode()) {
                case UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, INTERNAL, UNKNOWN, ABORTED -> true;
                case RESOURCE_EXHAUSTED -> full;
                case NOT_FOUND -> collection != null && reason.equals(COLLECTION_UNKNOWN);
                default -> false;
            };
            if (Thread.currentThread().isInterrupted()) {
                throw ended("The thread was interrupted", reason, doubt, failure);
            }
            if (!again) {
                // One before it may have come through.
                throw ended("Refused with " + said(failure), reason, doubt, failure);
            }
            if (reason.equals(COLLECTION_UNKNOWN)) {
                requireExists(collection, until, doubt);
                // So the caller must not hear that there is no such collection.
                told = Status.DEADLINE_EXCEEDED.withDescription("The group has not learned the collection yet")
                        .withCause(failure).asRuntimeException();
            }
            String hint = trailers.get(LEADER);
            if (full) {
                // It leads. Another node would only name it.
                failed = names.size();
            } else if (hint != null && !hint.equals(node) && nodes.to(hint).isPresent()) {
                node = hint;
                failed++;
            } else {
                leaders.remove(group, node);
                node = null;
                failed++;
            }
            if (failed >= names.size()) {
                failed = 0;
                pause(Math.min(ThreadLocalRandom.current().nextLong(pause / 2, pause + 1),
                        Math.max(0, TimeUnit.NANOSECONDS.toMillis(until - System.nanoTime())) + 1), doubt);
                pause = Math.min(2 * pause, MAX_PAUSE_MILLIS);
            }
            if (until - System.nanoTime() < LEAST_NANOS) {
                throw ended("No answer in time. The last reason, from " + toldBy + ": " + said(told), reason(told),
                        doubt, told);
            }
        }
    }

    /** Without the cause, which the exception has already. */
    static String said(StatusRuntimeException failure) {
        var status = failure.getStatus();
        return reason(failure) + (status.getDescription() == null ? "" : ": " + status.getDescription());
    }

    /** What the node said, or the name of the status. */
    static String reason(StatusRuntimeException failure) {
        String given = failure.getTrailers() == null ? null : failure.getTrailers().get(REASON);
        return given == null ? failure.getStatus().getCode().name() : given;
    }

    /** Whether the attempt that failed like this certainly changed nothing. Without a reason of a node nobody knows. */
    private static boolean hadNoEffect(StatusRuntimeException failure) {
        String reason = failure.getTrailers() == null ? null : failure.getTrailers().get(REASON);
        return switch (failure.getStatus().getCode()) {
            case INVALID_ARGUMENT -> true;
            // Others than nodes give these too, such as a proxy, and also after the request has arrived.
            case FAILED_PRECONDITION, NOT_FOUND, ALREADY_EXISTS, RESOURCE_EXHAUSTED -> reason != null;
            default -> reason != null && NOTHING_HAPPENED.contains(reason);
        };
    }

    /** Only the first group can say that there is no such collection. The group that was asked may be behind. */
    private void requireExists(ByteString collection, long until, Doubt doubt) {
        var request = DescribeCollectionRequest.newBuilder().setClusterIncarnation(incarnation).setId(collection).build();
        try {
            first(until, null, stub -> stub.describeCollection(request));
        } catch (HisarDbException failed) {
            throw ended(failed.getMessage(), failed.reason(), doubt, failed);
        }
    }

    static void pause(long millis, Doubt doubt) {
        try {
            Thread.sleep(Math.max(1, millis));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw ended("The thread was interrupted", Status.Code.CANCELLED.name(), doubt, interrupted);
        }
    }

    static HisarDbException ended(String message, String reason, Doubt doubt, Throwable cause) {
        boolean unknown = doubt != null && doubt.existsForCaller();
        return new HisarDbException(message + (unknown ? ". It is not known whether it happened" : ""), reason, unknown, cause);
    }
}
