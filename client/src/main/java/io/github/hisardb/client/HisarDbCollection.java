package io.github.hisardb.client;

import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * The keys and values of one collection. What it is never changes, so an object can be kept for as long as its
 * {@link HisarDbClient} is open.
 */
public final class HisarDbCollection {
    private static final int MAX_VALUE_BYTES = 1 << 20;

    private final HisarDbClient cluster;
    private final Description description;

    HisarDbCollection(HisarDbClient cluster, Description description) {
        this.cluster = cluster;
        this.description = description;
    }

    public String name() {
        return description.name();
    }

    /** The 16 bytes that tell it from every other collection. */
    public Bytes id() {
        return description.id();
    }

    /** Whether its keys have partitions. Otherwise all its keys have one order. */
    public boolean isHashed() {
        return description.hashed();
    }

    /** Where the second and each later range of an ordered collection begins. Empty for a hashed one. */
    public List<Bytes> bounds() {
        return description.bounds();
    }

    /** The value, or empty if the key has none. It is at least as new as every write that was confirmed before the call. */
    public Optional<Bytes> get(Key key, Duration within) {
        var request = GetRequest.newBuilder().setClusterIncarnation(cluster.incarnation()).setCollection(Wire.of(id()))
                .setKey(Wire.of(key.key())).setGroup(Groups.of(description, key));
        if (key.partition() != null) {
            request.setPartition(Wire.of(key.partition()));
        }
        var complete = request.build();
        var answer = cluster.ask(complete.getGroup(), complete.getCollection(), HisarDbClient.until(within), null,
                (node, nanos) -> PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(nanos, TimeUnit.NANOSECONDS)
                        .get(complete));
        return switch (answer.getResultCase()) {
            case VALUE -> Optional.of(Wire.of(answer.getValue()));
            case MISSING -> Optional.empty();
            case RESULT_NOT_SET -> throw new HisarDbException("The node gave an answer that this version does not know",
                    "UNKNOWN_ANSWER", false, null);
        };
    }

    public void put(Key key, Bytes value, Duration within) {
        send(newPut(key, value), within);
    }

    /** Succeeds too if the key has no value. */
    public void delete(Key key, Duration within) {
        send(newDelete(key), within);
    }

    /**
     * A write to {@link #send}, for a program that wants to go on with it after an unknown outcome.
     *
     * @param value at most 1 MiB
     */
    public Mutation newPut(Key key, Bytes value) {
        if (value.size() > MAX_VALUE_BYTES) {
            throw new IllegalArgumentException("A value has at most " + MAX_VALUE_BYTES + " bytes, not " + value.size());
        }
        int group = Groups.of(description, key);
        var request = PutRequest.newBuilder().setClusterIncarnation(cluster.incarnation()).setCollection(Wire.of(id()))
                .setMutationId(Mutation.identity()).setKey(Wire.of(key.key())).setValue(Wire.of(value)).setGroup(group);
        if (key.partition() != null) {
            request.setPartition(Wire.of(key.partition()));
        }
        return new Mutation(request.build(), group, id());
    }

    /** As {@link #newPut}. */
    public Mutation newDelete(Key key) {
        int group = Groups.of(description, key);
        var request = DeleteRequest.newBuilder().setClusterIncarnation(cluster.incarnation()).setCollection(Wire.of(id()))
                .setMutationId(Mutation.identity()).setKey(Wire.of(key.key())).setGroup(group);
        if (key.partition() != null) {
            request.setPartition(Wire.of(key.partition()));
        }
        return new Mutation(request.build(), group, id());
    }

    /** Returns once the write is durable on a majority of the copies. */
    public void send(Mutation write, Duration within) {
        if (!write.collection.equals(id())) {
            throw new IllegalArgumentException("The write is for another collection than " + name());
        }
        cluster.ask(write.group, Wire.of(id()), HisarDbClient.until(within), write.doubt, (node, nanos) -> {
            var stub = PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(nanos, TimeUnit.NANOSECONDS);
            return write.request instanceof PutRequest put ? stub.put(put) : stub.delete((DeleteRequest) write.request);
        });
    }

    /**
     * Reads the rows of the range, all as they were at one moment. It lies between the first call of
     * {@link HisarDbScan#hasNext} and its answer. Every write that was confirmed before is there, and later ones change nothing.
     *
     * <p>If the range lies in several groups, the nodes take one snapshot of them all. They only do that if their operator has
     * turned it on. Otherwise the scan fails with the reason {@code SNAPSHOTS_DISABLED}.
     *
     * @param within how long the scan may wait each time that it needs more rows from the nodes
     * @throws IllegalArgumentException if the collection has another kind of key
     */
    public HisarDbScan scan(ScanRange range, Duration within) {
        return new HisarDbScan(cluster, description, range, within);
    }

    @Override
    public String toString() {
        return "collection " + name();
    }
}
