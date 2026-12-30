package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.CheckpointManifest.Identity;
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
    /**
     * Size bound of one checkpoint image: the manifest's structural limit. ADR 0003 decision 10, as amended for M1-11,
     * removed the configurable image limit; rule 8 of ADR 0006 decides whether a follower has room for an image.
     */
    static final long MAX_BYTES = CheckpointManifest.MAX_TOTAL_BYTES;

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
        Identity identity = identity(group, incarnation, null);
        store.bindCheckpointIdentity(identity);
        return new LocalCheckpoints(store, CheckpointPublisher.create(root, identity, MAX_BYTES, hook), identity);
    }

    /** Binds an already opened publisher to the store that restart built from its base. */
    static LocalCheckpoints over(CheckpointPublisher publisher, RocksPointStore store, RaftGroup group,
            ByteString incarnation) throws IOException {
        return over(publisher, store, identity(group, incarnation, null));
    }

    static LocalCheckpoints over(CheckpointPublisher publisher, RocksPointStore store, Identity identity)
            throws IOException {
        store.bindCheckpointIdentity(identity);
        return new LocalCheckpoints(store, publisher, identity);
    }

    static CheckpointPublisher createPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        return createPublisher(root, identity(group, incarnation, null), hook);
    }

    static CheckpointPublisher createPublisher(Path root, Identity identity, CheckpointPublisher.Hook hook)
            throws IOException {
        return CheckpointPublisher.create(root, identity, MAX_BYTES, hook);
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation) throws IOException {
        return openPublisher(root, group, incarnation, cut -> {});
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation,
            CheckpointPublisher.Hook hook) throws IOException {
        return openPublisher(root, group, incarnation, null, hook);
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation, Ownership ownership,
            CheckpointPublisher.Hook hook) throws IOException {
        return openPublisher(root, group, incarnation, ownership, hook, null);
    }

    static CheckpointPublisher openPublisher(Path root, RaftGroup group, ByteString incarnation, Ownership ownership,
            CheckpointPublisher.Hook hook, CheckpointPublisher.Evidence evidence) throws IOException {
        // A manifest v1 names no range. No build wrote one for a group with a keyspace map.
        return CheckpointPublisher.open(root, identity(group, incarnation, ownership),
                ownership == null ? legacyIdentity(group, incarnation) : null, MAX_BYTES, hook, false, evidence);
    }

    /** For an identity with a range, which no old build wrote. */
    static CheckpointPublisher openPublisher(Path root, Identity identity) throws IOException {
        return CheckpointPublisher.open(root, identity, null, MAX_BYTES, cut -> {}, false, null);
    }

    /** {@link #identity(RaftGroup, ByteString, Ownership)} for a cluster without a keyspace map. */
    static Identity identity(RaftGroup group, ByteString incarnation) {
        return identity(group, incarnation, null);
    }

    /**
     * The identity a checkpoint must carry: the Raft group, the incarnation and a digest over the fixed voter set and,
     * in a cluster with a keyspace map, over what the group owns in it. The store binds the same digest, and the
     * requests between voters name it.
     */
    static Identity identity(RaftGroup group, ByteString incarnation, Ownership ownership) {
        byte[] range = ownership == null ? new byte[0] : ownership.encode();
        var peers = group.getPeers().stream().map(peer -> peer.getRaftPeerProto().toByteArray())
                .sorted(Arrays::compareUnsigned).toList();
        int size = Integer.BYTES;
        for (byte[] peer : peers) {
            size = Math.addExact(size, Integer.BYTES + peer.length);
        }
        size = Math.addExact(size, range.length);
        var canonical = ByteBuffer.allocate(size).putInt(peers.size());
        for (byte[] peer : peers) {
            canonical.putInt(peer.length).put(peer);
        }
        return identityWithDigest(group, incarnation, canonical.put(range).array());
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
        return publishCaptured(capture(), () -> false, false);
    }

    /**
     * Takes a ticket and publishes a captured stage. The publication thread calls this, so that the caller of the
     * capture never waits for the publisher monitor (ADR 0009 decision A3). The stage is removed on any failure. With
     * {@code replaceEqual}, it may replace a published image at the same position (ADR 0009 decision E).
     */
    CheckpointPublisher.Published publishCaptured(CheckpointStage.Captured captured,
            java.util.function.BooleanSupplier cancelled, boolean replaceEqual) throws IOException {
        CheckpointPublisher.Ticket ticket;
        try {
            ticket = publisher.begin();
        } catch (IOException | RuntimeException | Error failure) {
            try {
                CheckpointStage.deleteTree(captured.directory());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return seal(ticket, captured, cancelled, replaceEqual);
    }

    /**
     * The bytes of the published image's tables that the live store no longer has, because a compaction replaced them:
     * space that a new image at the same position would give back (ADR 0009 decision E). RocksDB never reuses a table's
     * file number within a store, and a restored store starts from its image's tables, so a table is compared by name.
     * It reads directory entries only, but waits for the publisher monitor, so no caller may hold the snapshot lock.
     */
    long supersededTableBytes() throws IOException {
        var base = publisher.current();
        if (base.isEmpty()) {
            return 0;
        }
        var live = store.directory();
        long bytes = 0;
        for (var file : base.get().manifest().files()) {
            if (file.name().endsWith(".sst")) {
                try {
                    // Not Files.exists, which reads an I/O error as a missing file (ADR 0007).
                    java.nio.file.Files.readAttributes(live.resolve(file.name()),
                            java.nio.file.attribute.BasicFileAttributes.class,
                            java.nio.file.LinkOption.NOFOLLOW_LINKS);
                } catch (java.nio.file.NoSuchFileException replaced) {
                    bytes += file.length();
                }
            }
        }
        return bytes;
    }

    /** Creates the RocksDB checkpoint of the applied prefix in a new stage. Application waits only for this call. */
    CheckpointStage.Captured capture() throws IOException {
        String name = "s-" + run + "-" + sequence.incrementAndGet();
        var captured = CheckpointStage.capture(store, publisher.stagingDirectory(), name);
        try {
            cutHook.at(Cut.CAPTURING);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                CheckpointStage.deleteTree(captured.directory());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return captured;
    }

    /**
     * Hashes with one read, seals and publishes a captured stage (ADR 0009 decision B). The published image stays
     * pinned meanwhile, so the shared tables whose digests are reused keep their inodes. A failed or cancelled stage
     * is removed: it keeps hard links to live table files, so it must not wait for the next start.
     */
    CheckpointPublisher.Published seal(CheckpointPublisher.Ticket ticket, CheckpointStage.Captured captured,
            java.util.function.BooleanSupplier cancelled, boolean replaceEqual) throws IOException {
        var hook = cutHook;
        var observer = readObserver;
        var first = new java.util.concurrent.atomic.AtomicBoolean(true);
        CheckpointStage.ReadObserver reads = name -> {
            if (first.getAndSet(false)) {
                hook.at(Cut.HASHING);
            }
            observer.reading(name);
        };
        try (var pin = publisher.pinIfPublished()) {
            hook.at(Cut.CAPTURED);
            var reference = pin == null ? null : pin.published();
            var sealed = CheckpointStage.seal(captured, publisher.stagingDirectory(), identity, publisher.maxBytes(),
                    reference, cancelled, reads);
            lastSealed = sealed;
            if (cancelled.getAsBoolean()) {
                throw new CheckpointStage.Cancelled();
            }
            return publisher.publish(ticket, sealed, replaceEqual);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                CheckpointStage.deleteTree(captured.directory());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * The local cuts of a checkpoint, before the publisher's own (ADR 0009 acceptance test 3). {@code CAPTURING} runs on
     * the capturing thread, under the snapshot lock, once the RocksDB checkpoint exists in its stage and before the
     * capture returns: the Ratis updater for an automatic checkpoint, which then applies nothing while a test holds it,
     * or the caller of {@code checkpointNow}.
     * {@code CAPTURED} and {@code HASHING} run on the publication thread: after the published image is pinned, and
     * before the first file is read.
     */
    enum Cut { CAPTURING, CAPTURED, HASHING }

    @FunctionalInterface
    interface Hook {
        void at(Cut cut) throws IOException;
    }

    private volatile Hook cutHook = cut -> {};

    /**
     * Test hook: runs at the local cuts of every later checkpoint, on the publication thread. A plain {@link IOException}
     * from it counts as a storage I/O error and fails the node stop; throw {@link StorageErrors.CheckFailed} for a
     * failure the node retries.
     */
    void onCut(Hook hook) {
        this.cutHook = java.util.Objects.requireNonNull(hook, "hook");
    }

    private volatile CheckpointStage.ReadObserver readObserver = CheckpointStage.ReadObserver.NONE;
    private volatile CheckpointStage.Sealed lastSealed;

    /** Lets a test observe which files a sealing reads. */
    void observeReads(CheckpointStage.ReadObserver observer) {
        this.readObserver = java.util.Objects.requireNonNull(observer, "observer");
    }

    /** The last stage this owner sealed, for tests and measurements: how many bytes it read and reused. */
    CheckpointStage.Sealed lastSealed() {
        return lastSealed;
    }

    /** Points later checkpoints at the store generation that replaced the old one after a follower install. */
    void useStore(RocksPointStore replacement) throws IOException {
        replacement.bindCheckpointIdentity(identity);
        this.store = replacement;
    }

    /** Keeps the published image in place, or returns null without one. */
    CheckpointPublisher.Pin pin() throws IOException {
        return publisher.pinIfPublished();
    }

    /**
     * Makes up for a start that did not read its base: reads the published image, which is that base or shares its
     * tables. Does nothing after a start that read it.
     */
    void readUnread(java.util.function.BooleanSupplier givenUp) throws IOException {
        if (publisher.openedUnread()) {
            try (var pin = publisher.pin()) {
                pin.read(givenUp);
            }
        }
    }

    /** See {@link CheckpointPublisher#damagedFiles}. */
    java.util.Set<String> damagedFiles() {
        return publisher.damagedFiles();
    }

    /** See {@link CheckpointPublisher#unreadableFiles}. */
    java.util.SortedMap<String, String> unreadableFiles() {
        return publisher.unreadableFiles();
    }

    /** See {@link CheckpointPublisher#readSince}. */
    java.util.OptionalLong readSince() {
        return publisher.readSince();
    }

    Identity identity() {
        return identity;
    }

    java.util.Optional<CheckpointPublisher.Published> current() throws IOException {
        return publisher.current();
    }

    @Override
    public void close() throws IOException {
        publisher.close();
    }
}
