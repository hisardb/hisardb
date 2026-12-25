package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import org.apache.ratis.proto.RaftProtos.RaftPeerProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.ProtoUtils;

/**
 * Stores the fixed voter identity and holds exclusive ownership of its persistent directory. In a cluster with a
 * keyspace map the identity includes 128 random bits that the voter draws when its directory is created (ADR 0014
 * decision 3): a voter that lost its disk and comes back under the same node name is another one.
 */
final class VoterGenesis implements AutoCloseable {
    static final String MANIFEST = "voter-genesis";
    static final String STAGED_MANIFEST = ".voter-genesis.tmp";
    static final String LOCK_FILE = "voter.lock";
    private static final int MAGIC = 0x4853474e; // HSGN
    private static final int VERSION = 1;
    /** A voter of a cluster with a keyspace map: version 1, its {@link Ownership} and then its ID. Version 2 had no ID. */
    private static final int VERSION_WITH_OWNERSHIP = 3;
    private static final int MAX_MANIFEST_BYTES = 64 * 1024;

    private final DirectoryLock lock;
    /** The ID that the voter drew for itself, or null in a cluster without a keyspace map. */
    private final ByteString voterId;

    private VoterGenesis(DirectoryLock lock, ByteString voterId) {
        this.lock = lock;
        this.voterId = voterId;
    }

    /** For a cluster without a keyspace map. */
    static VoterGenesis create(Path voterRoot, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return create(voterRoot, localId, group, incarnation, null);
    }

    static VoterGenesis create(Path voterRoot, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership) throws IOException {
        if (ownership != null && !ownership.rangeId().equals(group.getGroupId().getUuid())) {
            throw new IllegalArgumentException("Only the first group of a range has the ID of the range");
        }
        byte[] identity = encode(localId, group, incarnation, ownership);
        ByteString voterId = ownership == null ? null : VoterId.draw();
        byte[] manifest = voterId == null ? identity
                : ByteString.copyFrom(identity).concat(voterId).toByteArray();
        Path root = voterRoot.toAbsolutePath();
        if (!Files.isDirectory(root, NOFOLLOW_LINKS)) {
            Files.createDirectory(root);
        } else if (!neverPublished(root)) {
            throw new java.nio.file.FileAlreadyExistsException(root.toString());
        }
        if (Files.notExists(root.resolve(LOCK_FILE), NOFOLLOW_LINKS)) {
            Files.createFile(root.resolve(LOCK_FILE));
        }
        var lock = DirectoryLock.acquire(root.resolve(LOCK_FILE));
        try {
            // Under the lock: another process may have published meanwhile.
            if (!neverPublished(root)) {
                throw new java.nio.file.FileAlreadyExistsException(root.toString());
            }
            Files.deleteIfExists(root.resolve(STAGED_MANIFEST));
            if (Files.notExists(root.resolve(FirstStart.STARTING), NOFOLLOW_LINKS)) {
                Files.createFile(root.resolve(FirstStart.STARTING));
            }
            // The mark and the lock file must not be missing where the identity is not.
            forceDirectory(root);
            lock.force();
            publish(root, manifest);
            return new VoterGenesis(lock, voterId);
        } catch (IOException | RuntimeException | Error failure) {
            closeAfterFailure(lock, failure);
            throw failure;
        }
    }

    /**
     * Writes the identity of a voter that goes on in the next group of its range into {@code directory}, which nobody uses
     * yet. The voter keeps its ID. There is no mark of a first start: the directory is complete before it has its name.
     */
    static void writeSuccessor(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, ByteString voterId) throws IOException {
        Files.createFile(directory.resolve(LOCK_FILE));
        try (var lock = DirectoryLock.acquire(directory.resolve(LOCK_FILE))) {
            lock.force();
            publish(directory, ByteString.copyFrom(encode(localId, group, incarnation, ownership)).concat(voterId)
                    .toByteArray());
        }
    }

    /**
     * The Raft group that a voter of a cluster with a keyspace map has as its own. A voter that restarts knows only the
     * first group of its range from the map. {@link #open} checks the rest.
     */
    static RaftGroup readGroup(Path voterRoot) throws IOException {
        Path file = voterRoot.resolve(MANIFEST);
        var attributes = Files.readAttributes(file, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isRegularFile() || attributes.size() > MAX_MANIFEST_BYTES + VoterId.BYTES) {
            throw new StorageErrors.CheckFailed("Voter genesis manifest has an unexpected file type or size");
        }
        var body = ByteBuffer.wrap(Files.readAllBytes(file));
        try {
            if (body.getInt() != MAGIC || body.getInt() != VERSION_WITH_OWNERSHIP) {
                throw new StorageErrors.CheckFailed("Voter genesis manifest has another format");
            }
            take(body, PointCommand.IDENTITY_BYTES);
            var groupId = RaftGroupId.valueOf(new java.util.UUID(body.getLong(), body.getLong()));
            take(body, body.getInt());
            var peers = new ArrayList<RaftPeer>();
            for (int left = body.getInt(); left > 0; left--) {
                peers.add(ProtoUtils.toRaftPeer(RaftPeerProto.parseFrom(take(body, body.getInt()))));
            }
            return RaftGroup.valueOf(groupId, peers);
        } catch (java.nio.BufferUnderflowException | IndexOutOfBoundsException | IllegalArgumentException
                | org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new StorageErrors.CheckFailed("Voter genesis manifest is damaged", malformed);
        }
    }

    private static byte[] take(ByteBuffer body, int length) {
        java.util.Objects.checkFromIndexSize(0, length, body.remaining());
        byte[] bytes = new byte[length];
        body.get(bytes);
        return bytes;
    }

    /** Whether {@code root} holds nothing but what a creation leaves that stopped before it published the identity. */
    private static boolean neverPublished(Path root) throws IOException {
        try (var files = Files.list(root)) {
            return files.map(file -> file.getFileName().toString())
                    .allMatch(name -> name.equals(LOCK_FILE) || name.equals(STAGED_MANIFEST)
                            || name.equals(FirstStart.STARTING));
        }
    }

    /** For a cluster without a keyspace map. */
    static VoterGenesis open(Path voterRoot, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return open(voterRoot, localId, group, incarnation, null);
    }

    static VoterGenesis open(Path voterRoot, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership) throws IOException {
        byte[] expected = encode(localId, group, incarnation, ownership);
        Path root = voterRoot.toAbsolutePath();
        if (!Files.readAttributes(root, BasicFileAttributes.class, NOFOLLOW_LINKS).isDirectory()) {
            throw new StorageErrors.CheckFailed("Voter root must be an existing directory");
        }
        var lock = DirectoryLock.acquire(root.resolve(LOCK_FILE));
        try {
            var voterId = requireManifest(root.resolve(MANIFEST), expected, ownership != null);
            // The process that published it may have died before its own syncs. A voter must not promise anything while
            // a power loss could still take the name of its directory.
            forceDirectory(root);
            forceDirectory(root.getParent());
            return new VoterGenesis(lock, voterId);
        } catch (IOException | RuntimeException | Error failure) {
            closeAfterFailure(lock, failure);
            throw failure;
        }
    }

    private static void publish(Path root, byte[] manifest) throws IOException {
        Path staged = root.resolve(STAGED_MANIFEST);
        try (var output = FileChannel.open(staged, CREATE_NEW, WRITE)) {
            ByteBuffer bytes = ByteBuffer.wrap(manifest);
            while (bytes.hasRemaining()) {
                output.write(bytes);
            }
            output.force(true);
        }
        // Link the forced inode into place. Link creation is atomic and fails if the target exists.
        Files.createLink(root.resolve(MANIFEST), staged);
        Files.delete(staged);
        forceDirectory(root);
        forceDirectory(root.getParent());
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (var output = FileChannel.open(directory, READ)) {
            output.force(true);
        }
    }

    /** Returns the voter's ID, which follows the expected bytes, or null without one. */
    private static ByteString requireManifest(Path path, byte[] expected, boolean withId) throws IOException {
        int size = expected.length + (withId ? VoterId.BYTES : 0);
        var attributes = Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isRegularFile() || attributes.size() != size) {
            throw new StorageErrors.CheckFailed("Voter genesis manifest has an unexpected file type or size");
        }
        try (var input = Files.newInputStream(path, READ, NOFOLLOW_LINKS)) {
            byte[] found = input.readNBytes(size + 1);
            if (found.length != size || !Arrays.equals(expected, 0, expected.length, found, 0, expected.length)) {
                throw new StorageErrors.CheckFailed(
                        "Voter genesis manifest does not match the expected identity and configuration");
            }
            return withId ? ByteString.copyFrom(found, expected.length, VoterId.BYTES) : null;
        }
    }

    ByteString voterId() {
        return voterId;
    }

    private static byte[] encode(RaftPeerId localId, RaftGroup group, ByteString incarnation, Ownership ownership) {
        Objects.requireNonNull(localId, "localId");
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(incarnation, "incarnation");
        int localBytes = localId.toByteString().size();
        if (incarnation.size() != PointCommand.IDENTITY_BYTES || localBytes == 0 || group.getPeer(localId) == null) {
            throw new IllegalArgumentException("Voter genesis requires a 16-byte incarnation and a local voter");
        }
        byte[] range = ownership == null ? new byte[0] : ownership.encode();
        byte[] groupId = group.getGroupId().toByteString().toByteArray();
        // Big-endian header, cluster incarnation, group UUID, local ID length and bytes, and peer count.
        int bytes = 4 * Integer.BYTES + PointCommand.IDENTITY_BYTES + groupId.length;
        bytes = includeBounded(bytes, localBytes);
        var peers = new ArrayList<byte[]>();
        for (var peer : group.getPeers()) {
            var proto = peer.getRaftPeerProto();
            bytes = includeBounded(bytes, Integer.BYTES + (long) proto.getSerializedSize());
            peers.add(proto.toByteArray());
        }
        peers.sort(Arrays::compareUnsigned);
        bytes = includeBounded(bytes, range.length);

        ByteBuffer encoded = ByteBuffer.allocate(bytes).putInt(MAGIC)
                .putInt(ownership == null ? VERSION : VERSION_WITH_OWNERSHIP)
                .put(incarnation.toByteArray()).put(groupId)
                .putInt(localBytes).put(localId.toByteString().toByteArray()).putInt(peers.size());
        for (byte[] peer : peers) {
            encoded.putInt(peer.length).put(peer);
        }
        return encoded.put(range).array();
    }

    private static int includeBounded(int bytes, long added) {
        long total = bytes + added;
        if (added < 0 || total > MAX_MANIFEST_BYTES) {
            throw new IllegalArgumentException("Voter genesis manifest exceeds 64 KiB");
        }
        return (int) total;
    }

    @Override
    public void close() throws IOException {
        lock.close();
    }

    private static void closeAfterFailure(AutoCloseable resource, Throwable failure) {
        try {
            resource.close();
        } catch (Exception closeFailed) {
            failure.addSuppressed(closeFailed);
        }
    }
}
