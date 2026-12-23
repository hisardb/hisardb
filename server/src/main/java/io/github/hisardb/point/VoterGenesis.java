package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;

/** Stores the fixed voter identity and holds exclusive ownership of its persistent directory. */
final class VoterGenesis implements AutoCloseable {
    static final String MANIFEST = "voter-genesis";
    static final String STAGED_MANIFEST = ".voter-genesis.tmp";
    static final String LOCK_FILE = "voter.lock";
    private static final int MAGIC = 0x4853474e; // HSGN
    private static final int VERSION = 1;
    /** A voter of a cluster with a keyspace map: version 1 and then its {@link Ownership}. */
    private static final int VERSION_WITH_OWNERSHIP = 2;
    private static final int MAX_MANIFEST_BYTES = 64 * 1024;

    // POSIX locks can be released by closing a second channel for the same inode.
    // The values keep the owners reachable: Java closes the channel of an owner that nothing refers to any more, and with
    // it goes the lock. A voter that could not be stopped must keep its directory until the process ends.
    private static final Map<Object, Object> LOCKS_IN_THIS_PROCESS = new ConcurrentHashMap<>();

    private final Object fileIdentity;
    private final FileChannel channel;
    private final FileLock lock;
    private boolean closed;

    private VoterGenesis(Object fileIdentity, FileChannel channel, FileLock lock) {
        this.fileIdentity = fileIdentity;
        this.channel = channel;
        this.lock = lock;
    }

    /** For a cluster without a keyspace map. */
    static VoterGenesis create(Path voterRoot, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return create(voterRoot, localId, group, incarnation, null);
    }

    static VoterGenesis create(Path voterRoot, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership) throws IOException {
        byte[] manifest = encode(localId, group, incarnation, ownership);
        Path root = voterRoot.toAbsolutePath();
        if (!Files.isDirectory(root, NOFOLLOW_LINKS)) {
            Files.createDirectory(root);
        } else if (!neverPublished(root)) {
            throw new java.nio.file.FileAlreadyExistsException(root.toString());
        }
        if (Files.notExists(root.resolve(LOCK_FILE), NOFOLLOW_LINKS)) {
            Files.createFile(root.resolve(LOCK_FILE));
        }
        VoterGenesis owner = acquire(root);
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
            owner.channel.force(true);
            publish(root, manifest);
            return owner;
        } catch (IOException | RuntimeException | Error failure) {
            closeAfterFailure(owner, failure);
            throw failure;
        }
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
        VoterGenesis owner = acquire(root);
        try {
            requireExactManifest(root.resolve(MANIFEST), expected);
            // The process that published it may have died before its own syncs. A voter must not promise anything while
            // a power loss could still take the name of its directory.
            forceDirectory(root);
            forceDirectory(root.getParent());
            return owner;
        } catch (IOException | RuntimeException | Error failure) {
            closeAfterFailure(owner, failure);
            throw failure;
        }
    }

    private static VoterGenesis acquire(Path root) throws IOException {
        Path lockPath = root.resolve(LOCK_FILE);
        var attributes = Files.readAttributes(lockPath, BasicFileAttributes.class, NOFOLLOW_LINKS);
        Object identity = attributes.fileKey();
        if (!attributes.isRegularFile() || attributes.size() != 0 || identity == null) {
            throw new StorageErrors.CheckFailed(
                    "Voter lock must be an existing empty regular file with a stable identity");
        }
        if (LOCKS_IN_THIS_PROCESS.putIfAbsent(identity, identity) != null) {
            throw new StorageErrors.CheckFailed("Voter directory is already owned by this process");
        }

        FileChannel opened = null;
        try {
            opened = FileChannel.open(lockPath, WRITE, NOFOLLOW_LINKS);
            final FileLock exclusive;
            try {
                exclusive = opened.tryLock();
            } catch (OverlappingFileLockException e) {
                throw new IOException("Voter directory lock overlaps a lock in this process", e);
            }
            if (exclusive == null) {
                throw new StorageErrors.CheckFailed("Voter directory is already owned by another process");
            }
            var owner = new VoterGenesis(identity, opened, exclusive);
            LOCKS_IN_THIS_PROCESS.put(identity, owner);
            return owner;
        } catch (IOException | RuntimeException | Error failure) {
            if (opened != null) {
                closeAfterFailure(opened, failure);
            }
            LOCKS_IN_THIS_PROCESS.remove(identity);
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

    private static void requireExactManifest(Path path, byte[] expected) throws IOException {
        var attributes = Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isRegularFile() || attributes.size() != expected.length) {
            throw new StorageErrors.CheckFailed("Voter genesis manifest has an unexpected file type or size");
        }
        try (var input = Files.newInputStream(path, READ, NOFOLLOW_LINKS)) {
            if (!Arrays.equals(expected, input.readNBytes(expected.length + 1))) {
                throw new StorageErrors.CheckFailed(
                        "Voter genesis manifest does not match the expected identity and configuration");
            }
        }
    }

    private static byte[] encode(RaftPeerId localId, RaftGroup group, ByteString incarnation, Ownership ownership) {
        Objects.requireNonNull(localId, "localId");
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(incarnation, "incarnation");
        int localBytes = localId.toByteString().size();
        if (incarnation.size() != PointCommand.IDENTITY_BYTES || localBytes == 0 || group.getPeer(localId) == null) {
            throw new IllegalArgumentException("Voter genesis requires a 16-byte incarnation and a local voter");
        }
        if (ownership != null && !ownership.groupId().equals(group.getGroupId().getUuid())) {
            throw new IllegalArgumentException("The range belongs to another group");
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
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try (channel; lock) {
            // Release the file lock before closing its channel.
        } finally {
            LOCKS_IN_THIS_PROCESS.remove(fileIdentity);
        }
    }

    private static void closeAfterFailure(AutoCloseable resource, Throwable failure) {
        try {
            resource.close();
        } catch (Exception closeFailed) {
            failure.addSuppressed(closeFailed);
        }
    }
}
