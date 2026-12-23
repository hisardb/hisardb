package io.github.hisardb.point;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.LongUnaryOperator;

/**
 * Measures how long a voter's volume takes to make a term and a vote durable. Ratis writes both to a new file, forces
 * it, renames it and forces the directory before the voter answers a vote request, and a candidate starts over when
 * the votes take longer than its election timeout (M1-15). The probe does the same steps on a file of its own in the
 * voter's directory, which lies on the volume of the Raft log.
 *
 * <p>The writes run on a thread of their own, because a sync on a volume that stalls does not return. Callers that come
 * while they run share them, so a stalled volume holds one thread, not one more for each question.
 */
final class SyncProbe implements AutoCloseable {
    /** The writes did not end within the caller's limit. */
    static final long TOO_SLOW = Long.MAX_VALUE;
    static final String FILE = "sync-probe";
    /** One write can miss a disk that is slow only now and then. */
    private static final int ROUNDS = 3;

    private final Path directory;
    private final Consumer<Throwable> onIoError;
    private volatile LongUnaryOperator seam = measured -> measured;
    private CompletableFuture<Long> running;
    private Thread thread;
    private boolean closed;

    /**
     * @param onIoError gets an I/O error of the volume (ADR 0007), on the probe's thread, also when it comes after
     *        every caller has stopped waiting
     */
    SyncProbe(Path directory, Consumer<Throwable> onIoError) {
        this.directory = directory;
        this.onIoError = onIoError;
    }

    /** Test seam: replaces what was measured, on the probe's thread. */
    void onMeasured(LongUnaryOperator seam) {
        this.seam = seam;
    }

    /** The longest of a few durable writes, in nanoseconds, or {@link #TOO_SLOW}. */
    long longestNanos(Duration limit) throws IOException, InterruptedException {
        try {
            return running().get(limit.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException stalled) {
            return TOO_SLOW;
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof IOException failure) {
                throw failure;
            }
            throw new IOException("The sync probe failed", failed.getCause());
        }
    }

    private synchronized CompletableFuture<Long> running() throws IOException {
        if (closed) {
            throw new StorageErrors.Inactive("The voter is closing");
        }
        if (running == null || running.isDone()) {
            var result = new CompletableFuture<Long>();
            thread = Thread.ofPlatform().daemon().name("hisardb-sync-probe").start(() -> {
                try {
                    result.complete(seam.applyAsLong(measure()));
                } catch (Throwable failure) {
                    if (StorageErrors.isIoError(failure)) {
                        onIoError.accept(failure);
                    }
                    result.completeExceptionally(failure);
                }
            });
            running = result;
        }
        return running;
    }

    /** The thread of the last probe, which may have ended. */
    synchronized java.util.Optional<Thread> lastThread() {
        return java.util.Optional.ofNullable(thread);
    }

    /** Ends a probe under way and waits for it, for a bounded time: a stalled sync cannot be interrupted. */
    @Override
    public void close() {
        Thread last;
        synchronized (this) {
            closed = true;
            last = thread;
        }
        if (last == null) {
            return;
        }
        last.interrupt();
        try {
            last.join(Duration.ofSeconds(5));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Removes its file. */
    private long measure() throws IOException {
        Path staged = directory.resolve(FILE + ".tmp");
        Path file = directory.resolve(FILE);
        long longest = 0;
        try {
            for (int round = 0; round < ROUNDS; round++) {
                long started = System.nanoTime();
                try (var channel = FileChannel.open(staged, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING)) {
                    var content = ByteBuffer.allocate(64);
                    while (content.hasRemaining()) {
                        channel.write(content);
                    }
                    channel.force(true);
                }
                Files.move(staged, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                StoreGenerations.syncDirectory(directory);
                longest = Math.max(longest, System.nanoTime() - started);
            }
        } finally {
            Files.deleteIfExists(staged);
            Files.deleteIfExists(file);
        }
        return longest;
    }
}
