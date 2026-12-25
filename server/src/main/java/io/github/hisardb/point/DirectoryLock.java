package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Holds a directory for one owner, against other owners in this process and against other processes. */
final class DirectoryLock implements AutoCloseable {
    // POSIX locks can be released by closing a second channel for the same inode.
    // The values keep the owners reachable: Java closes the channel of an owner that nothing refers to any more, and with
    // it goes the lock. A voter that could not be stopped must keep its directory until the process ends.
    private static final Map<Object, Object> LOCKS_IN_THIS_PROCESS = new ConcurrentHashMap<>();

    private final Object fileIdentity;
    private final FileChannel channel;
    private final FileLock lock;
    private boolean closed;

    private DirectoryLock(Object fileIdentity, FileChannel channel, FileLock lock) {
        this.fileIdentity = fileIdentity;
        this.channel = channel;
        this.lock = lock;
    }

    /** Takes the lock of {@code file}, which must exist and be empty. */
    static DirectoryLock acquire(Path file) throws IOException {
        var attributes = Files.readAttributes(file, BasicFileAttributes.class, NOFOLLOW_LINKS);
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
            opened = FileChannel.open(file, WRITE, NOFOLLOW_LINKS);
            final FileLock exclusive;
            try {
                exclusive = opened.tryLock();
            } catch (OverlappingFileLockException e) {
                throw new IOException("Voter directory lock overlaps a lock in this process", e);
            }
            if (exclusive == null) {
                throw new StorageErrors.CheckFailed("Voter directory is already owned by another process");
            }
            var owner = new DirectoryLock(identity, opened, exclusive);
            LOCKS_IN_THIS_PROCESS.put(identity, owner);
            return owner;
        } catch (IOException | RuntimeException | Error failure) {
            if (opened != null) {
                try {
                    opened.close();
                } catch (IOException closeFailed) {
                    failure.addSuppressed(closeFailed);
                }
            }
            LOCKS_IN_THIS_PROCESS.remove(identity);
            throw failure;
        }
    }

    /** Makes the lock file durable. */
    void force() throws IOException {
        channel.force(true);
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
}
