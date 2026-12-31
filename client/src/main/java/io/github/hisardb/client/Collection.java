package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** The keys and values of one collection. What it is never changes, so an object can be kept for as long as its cluster. */
public final class Collection {
    private static final int MAX_VALUE_BYTES = 1 << 20;

    private final HisarDbClient cluster;
    private final io.github.hisardb.v1.Collection description;

    Collection(HisarDbClient cluster, io.github.hisardb.v1.Collection description) {
        this.cluster = cluster;
        this.description = description;
    }

    public String name() {
        return description.getName();
    }

    /** The strategy with its bounds and groups, and the ID. */
    public io.github.hisardb.v1.Collection description() {
        return description;
    }

    /** The value, or empty if the key has none. It is at least as new as every write that was confirmed before the call. */
    public Optional<ByteString> get(Key key, Duration within) {
        var request = GetRequest.newBuilder().setClusterIncarnation(cluster.incarnation()).setCollection(description.getId())
                .setKey(key.key()).setGroup(Groups.of(description, key));
        if (key.partition() != null) {
            request.setPartition(key.partition());
        }
        var complete = request.build();
        var answer = cluster.ask(complete.getGroup(), description.getId(), HisarDbClient.until(within), null, (node, nanos) ->
                PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(nanos, TimeUnit.NANOSECONDS).get(complete));
        return switch (answer.getResultCase()) {
            case VALUE -> Optional.of(answer.getValue());
            case MISSING -> Optional.empty();
            case RESULT_NOT_SET -> throw new HisarDbException("The node gave an answer that this version does not know",
                    "UNKNOWN_ANSWER", false, null);
        };
    }

    public void put(Key key, ByteString value, Duration within) {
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
    public Mutation newPut(Key key, ByteString value) {
        if (value.size() > MAX_VALUE_BYTES) {
            throw new IllegalArgumentException("A value has at most " + MAX_VALUE_BYTES + " bytes, not " + value.size());
        }
        int group = Groups.of(description, key);
        var request = PutRequest.newBuilder().setClusterIncarnation(cluster.incarnation()).setCollection(description.getId())
                .setMutationId(Mutation.identity()).setKey(key.key()).setValue(value).setGroup(group);
        if (key.partition() != null) {
            request.setPartition(key.partition());
        }
        return new Mutation(request.build(), group, description.getId());
    }

    /** As {@link #newPut}. */
    public Mutation newDelete(Key key) {
        int group = Groups.of(description, key);
        var request = DeleteRequest.newBuilder().setClusterIncarnation(cluster.incarnation())
                .setCollection(description.getId()).setMutationId(Mutation.identity()).setKey(key.key()).setGroup(group);
        if (key.partition() != null) {
            request.setPartition(key.partition());
        }
        return new Mutation(request.build(), group, description.getId());
    }

    /** Returns once the write is durable on a majority of the copies. */
    public void send(Mutation write, Duration within) {
        if (!write.collection.equals(description.getId())) {
            throw new IllegalArgumentException("The write is for another collection than " + name());
        }
        cluster.ask(write.group, description.getId(), HisarDbClient.until(within), write.doubt, (node, nanos) -> {
            var stub = PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(nanos, TimeUnit.NANOSECONDS);
            return write.request instanceof PutRequest put ? stub.put(put) : stub.delete((DeleteRequest) write.request);
        });
    }

    @Override
    public String toString() {
        return "collection " + name();
    }
}
