package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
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
    /** Default logical size limit of one checkpoint image; a node may configure another (ADR 0003, M1-08). */
    static final long MAX_BYTES = 8L << 30;

    private volatile RocksPointStore store;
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
        store.bindCheckpointIdentity(identity);
        return new LocalCheckpoints(store, CheckpointPublisher.create(root, identity, MAX_BYTES, hook), identity);
    }

    /** Binds an already opened publisher to the store that restart built from its base. */
    static LocalCheckpoints over(CheckpointPublisher publisher, RocksPointStore store, RaftGroup group,
            ByteString incarnation) throws IOException {
        Identity identity = identity(group, incarnation);
        store.bindCheckpointIdentity(identity);
        return new LocalCheckpoints(store, publisher, identity);
    }

    static CheckpointPublisher createPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        return createPublisher(root, group, incarnation, hook, MAX_BYTES);
    }

    static CheckpointPublisher createPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook, long maxBytes) throws IOException {
        return CheckpointPublisher.create(root, identity(group, incarnation), maxBytes, hook);
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation) throws IOException {
        return openPublisher(root, group, incarnation, cut -> {});
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        return openPublisher(root, group, incarnation, hook, MAX_BYTES);
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook, long maxBytes) throws IOException {
        return CheckpointPublisher.open(root, identity(group, incarnation), legacyIdentity(group, incarnation),
                maxBytes, hook, false);
    }

    /** The identity a checkpoint must carry: the Raft group, the incarnation and the fixed voter set. */
    static Identity identity(RaftGroup group, ByteString incarnation) {
        var peers = group.getPeers().stream().map(peer -> peer.getRaftPeerProto().toByteArray())
                .sorted(Arrays::compareUnsigned).toList();
        int size = Integer.BYTES;
        for (byte[] peer : peers) {
            size = Math.addExact(size, Integer.BYTES + peer.length);
        }
        var canonical = ByteBuffer.allocate(size).putInt(peers.size());
        for (byte[] peer : peers) {
            canonical.putInt(peer.length).put(peer);
        }
        return identityWithDigest(group, incarnation, canonical.array());
    }

    /** Manifest v1 used only the peer IDs and addresses. Match it only through the old local pointer. */
    private static Identity legacyIdentity(RaftGroup group, ByteString incarnation) {
        var digest = new StringBuilder();
        group.getPeers().stream().sorted(Comparator.comparing(peer -> peer.getId().toString())).forEach(peer ->
                digest.append(peer.getId()).append('@').append(peer.getAddress()).append(';'));
        return identityWithDigest(group, incarnation, digest.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static Identity identityWithDigest(RaftGroup group, ByteString incarnation, byte[] bytes) {
        long high = group.getGroupId().getUuid().getMostSignificantBits();
        long low = group.getGroupId().getUuid().getLeastSignificantBits();
        byte[] groupId = ByteBuffer.allocate(16).putLong(high).putLong(low).array();
        return new Identity(ByteString.copyFrom(groupId), incarnation,
                ByteString.copyFrom(CheckpointManifest.sha256(bytes)));
    }

    /** Whether the publisher is fenced for good (ADR 0008). */
    boolean publisherFenced() {
        return publisher.isFenced();
    }

    /**
     * Stages the applied prefix and publishes it. The caller must keep the store from advancing for the duration,
     * as the Ratis updater thread does while it runs a snapshot.
     */
    CheckpointPublisher.Published checkpoint() throws IOException {
        var ticket = publisher.begin();
        String name = "s-" + run + "-" + sequence.incrementAndGet();
        var stage = CheckpointStage.stage(store, publisher.stagingDirectory(), name, identity, publisher.maxBytes());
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

    /** Points later checkpoints at the store generation that replaced the old one after a follower install. */
    void useStore(RocksPointStore replacement) throws IOException {
        replacement.bindCheckpointIdentity(identity);
        this.store = replacement;
    }

    java.util.Optional<CheckpointPublisher.Published> current() throws IOException {
        return publisher.current();
    }

    @Override
    public void close() throws IOException {
        publisher.close();
    }
}
