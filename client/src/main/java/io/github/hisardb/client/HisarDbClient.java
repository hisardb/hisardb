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
import io.grpc.Channel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The collections of one cluster. It finds the node that serves a request and asks again until the time that the caller gives
 * is over. A write keeps its identity, so it happens once at most. Any number of threads may use one object.
 *
 * <p>All methods wait for the answer. They throw {@link HisarDbException} if there is none, and
 * {@link IllegalArgumentException} for a key of the wrong kind.
 */
public final class HisarDbClient {
    static final String COLLECTION_UNKNOWN = "COLLECTION_UNKNOWN";
    private static final Metadata.Key<String> REASON = Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> LEADER = Metadata.Key.of("hisardb-leader", Metadata.ASCII_STRING_MARSHALLER);
    /** The group that decides which collections exist. */
    private static final int FIRST = 0;
    /** A node that says nothing for so long is left for another one. */
    private static final long ATTEMPT_NANOS = TimeUnit.SECONDS.toNanos(5);
    /** With less time than this, another attempt would only hide what the last one said. */
    private static final long LEAST_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long PAUSE_MILLIS = 10;
    private static final long MAX_PAUSE_MILLIS = 500;
    /** Nothing was proposed, and it may go better in a moment. Each of them comes with RESOURCE_EXHAUSTED. */
    private static final Set<String> FULL = Set.of("STORAGE_SPACE_LOW", "CHECKPOINT_BACKLOG", "RETRY_CAPACITY_EXHAUSTED",
            "COLLECTION_LOOKUPS_BUSY");
    /** With one of these the attempt had no effect. Without one nobody knows. */
    private static final Set<String> NOTHING_HAPPENED = Set.of("NOT_LEADER", "GROUP_NOT_ON_NODE", "GROUP_ENDED", "LEADERSHIP_MOVING",
            "COLLECTION_NOT_REACHED", COLLECTION_UNKNOWN);

    private final NodeChannels nodes;
    private final List<String> names;
    private final ByteString incarnation;
    /** The node that answered last for a group. */
    private final Map<Integer, String> leaders = new ConcurrentHashMap<>();

    /**
     * @param nodes stays open and belongs to the caller
     * @param incarnation the 16 bytes that the keyspace map of the cluster has
     */
    public HisarDbClient(NodeChannels nodes, ByteString incarnation) {
        this.nodes = nodes;
        this.names = List.copyOf(nodes.nodes());
        this.incarnation = incarnation;
        if (names.isEmpty() || incarnation.size() != 16) {
            throw new IllegalArgumentException("A cluster has nodes and an incarnation of 16 bytes");
        }
    }

    /**
     * Creates a collection whose keys have one order, or returns the one that has this name and these bounds.
     *
     * @param bounds where the second and each later range begins, ascending. They never change. Empty for a single range
     */
    public Collection createOrdered(String name, List<ByteString> bounds, Duration within) {
        return create(CreateCollectionRequest.newBuilder().setName(name)
                .setOrdered(OrderedRanges.newBuilder().addAllBounds(bounds)), within);
    }

    /** Creates a collection whose partitions are spread over all groups, or returns the one that has this name. */
    public Collection createHashed(String name, Duration within) {
        return create(CreateCollectionRequest.newBuilder().setName(name).setHashed(HashedPartitions.getDefaultInstance()),
                within);
    }

    private Collection create(CreateCollectionRequest.Builder request, Duration within) {
        var complete = request.setClusterIncarnation(incarnation).build();
        return new Collection(this, first(until(within), true, stub -> stub.createCollection(complete)).getCollection());
    }

    /** Fails with the reason {@code COLLECTION_UNKNOWN} if there is none with this name. */
    public Collection collection(String name, Duration within) {
        var request = DescribeCollectionRequest.newBuilder().setClusterIncarnation(incarnation).setName(name).build();
        return new Collection(this, first(until(within), false, stub -> stub.describeCollection(request)).getCollection());
    }

    /** The names of all collections, in their order. */
    public List<String> collections(Duration within) {
        var request = ListCollectionsRequest.newBuilder().setClusterIncarnation(incarnation).build();
        return first(until(within), false, stub -> stub.listCollections(request)).getCollectionsList().stream()
                .map(Listed::getName).toList();
    }

    ByteString incarnation() {
        return incarnation;
    }

    static long until(Duration within) {
        return System.nanoTime() + within.toNanos();
    }

    private <T> T first(long until, boolean changes, Function<CollectionServiceBlockingStub, T> call) {
        return ask(FIRST, null, until, changes, (channel, nanos) -> call.apply(CollectionServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(nanos, TimeUnit.NANOSECONDS)));
    }

    interface Attempt<T> {
        T at(Channel node, long nanos);
    }

    /**
     * Asks until the leader of the group answers.
     *
     * @param collection the one that the request is for, or null
     * @param changes whether the outcome matters if there is no answer
     */
    <T> T ask(int group, ByteString collection, long until, boolean changes, Attempt<T> call) {
        String node = leaders.get(group);
        int turn = ThreadLocalRandom.current().nextInt(names.size());
        long pause = PAUSE_MILLIS;
        boolean unknown = false;
        for (int failed = 0; ; ) {
            if (node == null) {
                node = names.get(turn++ % names.size());
            }
            StatusRuntimeException failure;
            try {
                T answer = call.at(nodes.to(node).orElseThrow(), Math.max(1, Math.min(ATTEMPT_NANOS, until - System.nanoTime())));
                leaders.put(group, node);
                return answer;
            } catch (StatusRuntimeException noAnswer) {
                failure = noAnswer;
            }
            var trailers = failure.getTrailers() == null ? new Metadata() : failure.getTrailers();
            String given = trailers.get(REASON);
            String reason = given == null ? failure.getStatus().getCode().name() : given;
            boolean full = FULL.contains(reason);
            boolean nothing = full || NOTHING_HAPPENED.contains(reason);
            boolean again = switch (failure.getStatus().getCode()) {
                case UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, INTERNAL, UNKNOWN, ABORTED -> true;
                case RESOURCE_EXHAUSTED -> full;
                case NOT_FOUND -> collection != null && reason.equals(COLLECTION_UNKNOWN);
                default -> false;
            };
            if (Thread.currentThread().isInterrupted()) {
                throw ended("The thread was interrupted", reason, changes && (unknown || !nothing), failure);
            }
            if (!again) {
                // This attempt was refused. One before it may have come through.
                throw ended("Refused with " + reason + (failure.getStatus().getDescription() == null ? ""
                        : ": " + failure.getStatus().getDescription()), reason, changes && unknown, failure);
            }
            unknown |= !nothing;
            if (reason.equals(COLLECTION_UNKNOWN)) {
                requireExists(collection, until, changes && unknown);
            }
            String asked = node;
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
                        Math.max(0, TimeUnit.NANOSECONDS.toMillis(until - System.nanoTime())) + 1), changes && unknown);
                pause = Math.min(2 * pause, MAX_PAUSE_MILLIS);
            }
            if (until - System.nanoTime() < LEAST_NANOS) {
                throw ended("No answer in time. The last node, " + asked + ", said: " + failure.getStatus(), reason,
                        changes && unknown, failure);
            }
        }
    }

    /** Only the first group can say that there is no such collection. The group that was asked may be behind. */
    private void requireExists(ByteString collection, long until, boolean unknown) {
        var request = DescribeCollectionRequest.newBuilder().setClusterIncarnation(incarnation).setId(collection).build();
        try {
            first(until, false, stub -> stub.describeCollection(request));
        } catch (HisarDbException failed) {
            throw ended(failed.getMessage(), failed.reason(), unknown, failed);
        }
    }

    private static void pause(long millis, boolean unknown) {
        try {
            Thread.sleep(Math.max(1, millis));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw ended("The thread was interrupted", Status.Code.CANCELLED.name(), unknown, interrupted);
        }
    }

    private static HisarDbException ended(String message, String reason, boolean unknown, Throwable cause) {
        return new HisarDbException(message + (unknown ? ". It is not known whether it happened" : ""), reason, unknown, cause);
    }
}
