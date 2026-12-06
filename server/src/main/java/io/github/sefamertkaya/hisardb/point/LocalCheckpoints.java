package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;

/**
 * The checkpoint root of one voter and the operation that stages and publishes the store's applied prefix into it.
 * It reports no position until publication is durable.
 */
final class LocalCheckpoints implements AutoCloseable {
    /** Logical size limit of one checkpoint. */
    static final long MAX_BYTES = 8L << 30;

    private final RocksPointStore store;
    private final CheckpointPublisher publisher;
    private final Identity identity;
    private final AtomicLong sequence = new AtomicLong();
    private final String run = UUID.randomUUID().toString();

    private LocalCheckpoints(RocksPointStore store, CheckpointPublisher publisher, Identity identity) {
        this.store = store;
        this.publisher = publisher;
        this.identity = identity;
    }

    static LocalCheckpoints create(Path root, RocksPointStore store, RaftGroup group, ByteString incarnation)
            throws IOException {
        return create(root, store, group, incarnation, cut -> {});
    }

    static LocalCheckpoints create(Path root, RocksPointStore store, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        Identity identity = identity(group, incarnation);
        return new LocalCheckpoints(store, CheckpointPublisher.create(root, identity, MAX_BYTES, hook), identity);
    }

    /** Binds an already opened publisher to the store that restart built from its base. */
    static LocalCheckpoints over(CheckpointPublisher publisher, RocksPointStore store, RaftGroup group,
            ByteString incarnation) {
        return new LocalCheckpoints(store, publisher, identity(group, incarnation));
    }

    static CheckpointPublisher createPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        return CheckpointPublisher.create(root, identity(group, incarnation), MAX_BYTES, hook);
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation) throws IOException {
        return openPublisher(root, group, incarnation, cut -> {});
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        return CheckpointPublisher.open(root, identity(group, incarnation), MAX_BYTES, hook, false);
    }

    /** The identity a checkpoint must carry: the Raft group, the incarnation and the fixed voter set. */
    static Identity identity(RaftGroup group, ByteString incarnation) {
        var digest = new StringBuilder();
        group.getPeers().stream().sorted(Comparator.comparing(peer -> peer.getId().toString())).forEach(peer ->
                digest.append(peer.getId()).append('@').append(peer.getAddress()).append(';'));
        long high = group.getGroupId().getUuid().getMostSignificantBits();
        long low = group.getGroupId().getUuid().getLeastSignificantBits();
        byte[] groupId = java.nio.ByteBuffer.allocate(16).putLong(high).putLong(low).array();
        return new Identity(ByteString.copyFrom(groupId), incarnation,
                ByteString.copyFrom(CheckpointManifest.sha256(digest.toString().getBytes(StandardCharsets.UTF_8))));
    }

    /**
     * Stages the applied prefix and publishes it. The caller must keep the store from advancing for the duration,
     * as the Ratis updater thread does while it runs a snapshot.
     */
    CheckpointPublisher.Published checkpoint() throws IOException {
        var ticket = publisher.begin();
        String name = "s-" + run + "-" + sequence.incrementAndGet();
        var stage = CheckpointStage.stage(store, publisher.stagingDirectory(), name, identity, MAX_BYTES);
        try {
            return publisher.publish(ticket, stage.directory());
        } catch (IOException | RuntimeException | Error failure) {
            // A rejected stage keeps hard links to live table files, so it must not wait for the next start.
            try {
                CheckpointStage.deleteTree(stage.directory());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    java.util.Optional<CheckpointPublisher.Published> current() throws IOException {
        return publisher.current();
    }

    @Override
    public void close() throws IOException {
        publisher.close();
    }
}
