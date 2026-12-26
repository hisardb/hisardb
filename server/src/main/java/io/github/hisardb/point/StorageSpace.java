package io.github.hisardb.point;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The free-space level of a voter's filesystem (ADR 0006 decisions 4 to 8). Two sizes define it: the reserve {@code R}
 * and the headroom {@code H}. With at least {@code R + H} usable bytes the level is {@link Level#NORMAL}; with at
 * least {@code R} it is {@link Level#LOW}; below {@code R} it is {@link Level#CRITICAL}. A sampler thread updates the
 * level; admission reads the last sample and never blocks on the filesystem.
 *
 * <p>The leader rejects, before proposing anything, the commands that its level does not admit: Puts at Low, and
 * every command at Critical, since each one proposes an entry. Followers cannot refuse appends; their level only asks
 * for a checkpoint. No level fails stop, and the node returns to service by itself once space returns.
 */
final class StorageSpace implements AutoCloseable {
    /**
     * The defaults of M1-03e2 (docs/research/2026-12-09-pinned-view-storage.md). With the RocksDB and Ratis defaults the
     * node uses, the space taken between two samples without notice (WAL preallocation, memtable flushes, an L0 to L1
     * compaction, a log segment) adds up to about 800 MiB. They are derived from those settings, not measured on Linux.
     */
    static final long DEFAULT_RESERVE_BYTES = 1L << 30;

    static final long DEFAULT_HEADROOM_BYTES = 1L << 30;
    static final Duration DEFAULT_SAMPLE_INTERVAL = Duration.ofSeconds(1);

    /** How long the node waits between two checkpoints it asks for because space is low. */
    static final Duration DEFAULT_CHECKPOINT_SPACING = Duration.ofSeconds(30);

    enum Level { NORMAL, LOW, CRITICAL }

    /** Rejected for lack of space before anything was proposed (reason {@code STORAGE_SPACE_LOW}). */
    static final class SpaceLow extends IOException implements StorageErrors.Classified {
        SpaceLow(String message) {
            super(message);
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.OUT_OF_SPACE;
        }
    }

    /** What the node does when the level is not Normal. Runs on the sampler thread. */
    interface Actions {
        /** Asks for a checkpoint so that Ratis can purge the log. Must not block for long. */
        void requestCheckpoint();

        /** Releases the pinned scan views, whose snapshots hold back space. */
        void releaseViews();

        /** Space is low: ends the views that are kept longer than their first time. */
        default void releaseExtendedViews() {}

        /** Reading the free space failed with an I/O error of the local storage, which fails stop (ADR 0007). */
        default void probeFailed(Throwable failure) {}

        /** Space is below the reserve: a compaction that this node started must stop. */
        default void cancelCompaction() {}
    }

    private final long reserveBytes;
    private final long headroomBytes;
    private final boolean admission;
    private final LongSupplier clock;
    private final long checkpointSpacingNanos;
    private volatile LongSupplier usable;
    private volatile Level level = Level.NORMAL;
    private volatile long lastUsable = -1;
    private volatile Actions actions = new Actions() {
        @Override
        public void requestCheckpoint() {}

        @Override
        public void releaseViews() {}
    };
    private long lastCheckpointRequest;
    private boolean requestedBefore;
    private ScheduledExecutorService sampler;
    private boolean closed;

    StorageSpace(Path root, long reserveBytes, long headroomBytes, boolean admission, Duration checkpointSpacing) {
        this(() -> usableSpace(root), reserveBytes, headroomBytes, admission, checkpointSpacing, System::nanoTime);
    }

    StorageSpace(LongSupplier usable, long reserveBytes, long headroomBytes, boolean admission,
            Duration checkpointSpacing, LongSupplier clock) {
        if (reserveBytes < 0 || headroomBytes < 0 || reserveBytes > Long.MAX_VALUE - headroomBytes) {
            throw new IllegalArgumentException("The storage reserve and headroom must be non-negative");
        }
        this.usable = Objects.requireNonNull(usable, "usable");
        this.reserveBytes = reserveBytes;
        this.headroomBytes = headroomBytes;
        this.admission = admission;
        this.checkpointSpacingNanos = checkpointSpacing.toNanos();
        this.clock = clock;
    }

    long reserveBytes() {
        return reserveBytes;
    }

    long headroomBytes() {
        return headroomBytes;
    }

    Level level() {
        return level;
    }

    /** The usable bytes of the last sample, or -1 before the first one. */
    long lastUsable() {
        return lastUsable;
    }

    /**
     * The usable bytes above the reserve, read now, or 0 if there are none or the probe fails. The next sample handles
     * a failure.
     */
    long roomAboveReserve() {
        try {
            return Math.max(0, usable.getAsLong() - reserveBytes);
        } catch (RuntimeException unavailable) {
            return 0;
        }
    }

    /** Whether {@code needed} bytes are free. The volume is asked now, and one that cannot be asked has no room. */
    boolean hasFree(long needed) {
        try {
            return usable.getAsLong() >= needed;
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    void useActions(Actions actions) {
        this.actions = Objects.requireNonNull(actions, "actions");
    }

    /** Test seam: where the usable bytes come from. The next sample uses it. */
    void useProbe(LongSupplier usable) {
        this.usable = Objects.requireNonNull(usable, "usable");
    }

    Level levelFor(long usableBytes) {
        if (usableBytes < reserveBytes) {
            return Level.CRITICAL;
        }
        return usableBytes - reserveBytes < headroomBytes ? Level.LOW : Level.NORMAL;
    }

    /** Takes a sample, updates the level and runs the actions the level asks for. Returns the new level. */
    synchronized Level sample() {
        if (closed) {
            // A sample already waiting for the monitor when close() ran must not act for a closing node.
            return level;
        }
        long bytes;
        try {
            bytes = usable.getAsLong();
        } catch (RuntimeException failure) {
            // The level stays. An I/O error of the local storage fails stop (ADR 0007); a probe that fails otherwise
            // is tried again at the next sample.
            Throwable cause = failure instanceof java.io.UncheckedIOException unchecked ? unchecked.getCause()
                    : failure;
            if (StorageErrors.isIoError(cause)) {
                runQuietly(() -> actions.probeFailed(cause));
            }
            return level;
        }
        lastUsable = bytes;
        Level now = levelFor(bytes);
        level = now;
        if (now != Level.NORMAL) {
            long time = clock.getAsLong();
            if (!requestedBefore || time - lastCheckpointRequest >= checkpointSpacingNanos) {
                requestedBefore = true;
                lastCheckpointRequest = time;
                runQuietly(() -> actions.requestCheckpoint());
            }
            if (now == Level.CRITICAL) {
                runQuietly(() -> actions.cancelCompaction());
                runQuietly(() -> actions.releaseViews());
            } else {
                runQuietly(() -> actions.releaseExtendedViews());
            }
        }
        return now;
    }

    /**
     * Rejects {@code command} if the leader's level does not admit it. Only the leader calls this: a follower's
     * request would fail as not led anyway, and its level must not hide that.
     */
    void requireAdmits(PointCommand command) throws SpaceLow {
        if (!admission) {
            return;
        }
        Level now = level;
        if (command instanceof PointCommand.Succeed) {
            // One small entry, the last one of the group. Without it a voter with a full disk that leads could not be
            // replaced (M2B-04c). The leader has looked at the disks of the voters that stay.
            return;
        }
        if (now == Level.CRITICAL || (now == Level.LOW && command instanceof PointCommand.Put)) {
            throw new SpaceLow("Storage space is " + now.name().toLowerCase(java.util.Locale.ROOT)
                    + " on the leader (" + lastUsable + " usable bytes, reserve " + reserveBytes + ", headroom "
                    + headroomBytes + ")");
        }
    }

    /** The usable bytes at the restart reserve check and the wall-clock time of that check. */
    record RestartCheck(long usableBytes, long atMillis) {}

    private volatile RestartCheck restartCheck;

    /** The restart reserve check of this start, if it ran: what a restart may use from there is bounded by R. */
    java.util.Optional<RestartCheck> restartCheck() {
        return java.util.Optional.ofNullable(restartCheck);
    }

    /** ADR 0006 decision 7: before a restart builds its generation, at least the reserve must be free. */
    void requireRestartReserve() throws IOException {
        requireRestartReserve(reserveBytes);
    }

    /** With {@code needed} for this voter and those that start after it (ADR 0012 decision 4). */
    void requireRestartReserve(long needed) throws IOException {
        long bytes = usable.getAsLong();
        lastUsable = bytes;
        restartCheck = new RestartCheck(bytes, System.currentTimeMillis());
        if (bytes < needed) {
            throw new StorageErrors.CheckFailed(
                    "Storage space below the restart reserve: " + bytes + " usable bytes, reserve "
                    + needed);
        }
    }

    /** The voter's volume cannot hold the reserve plus the headroom: the node refuses to start. */
    static final class VolumeTooSmall extends IOException implements StorageErrors.Classified {
        VolumeTooSmall(String message) {
            super(message);
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.OUT_OF_SPACE;
        }
    }

    /**
     * Refuses a voter whose volume could never reach Normal: one whose total size is below {@code R + H}, and a new
     * voter whose usable space is below {@code R + H}. A restarting voter needs only {@code R} usable bytes (decision 7,
     * {@link #requireRestartReserve()}), so that a voter at Low can rejoin and let checkpoints and purges free space.
     */
    static void requireVolume(Path directory, long reserveBytes, long headroomBytes, long usableNeeded,
            boolean creating) throws IOException {
        Path existing = directory.toAbsolutePath();
        while (!Files.exists(existing) && existing.getParent() != null) {
            existing = existing.getParent();
        }
        var store = Files.getFileStore(existing);
        requireVolume(store.getTotalSpace(), store.getUsableSpace(), reserveBytes, headroomBytes, usableNeeded, creating);
    }

    static void requireVolume(long totalBytes, long usableBytes, long reserveBytes, long headroomBytes,
            boolean creating) throws VolumeTooSmall {
        requireVolume(totalBytes, usableBytes, reserveBytes, headroomBytes, reserveBytes + headroomBytes, creating);
    }

    /** {@code usableNeeded} leaves out what voters that were created before this one have already taken. */
    static void requireVolume(long totalBytes, long usableBytes, long reserveBytes, long headroomBytes,
            long usableNeeded, boolean creating) throws VolumeTooSmall {
        long needed = reserveBytes + headroomBytes;
        String limits = " the storage reserve " + reserveBytes + " (" + RatisPointNode.STORAGE_RESERVE_KEY
                + ") plus the headroom " + headroomBytes + " (" + RatisPointNode.STORAGE_HEADROOM_KEY + ") = " + needed
                + " bytes. Give the voter a larger volume or configure a smaller reserve and headroom.";
        if (totalBytes < needed) {
            throw new VolumeTooSmall("The voter volume holds " + totalBytes + " bytes in all, less than" + limits);
        }
        if (creating && usableBytes < usableNeeded) {
            throw new VolumeTooSmall("A new voter needs free space for" + limits + " The volume has only "
                    + usableBytes + " usable bytes.");
        }
    }

    /** Starts sampling every {@code interval}. */
    synchronized void start(Duration interval, String name) {
        if (sampler != null) {
            throw new IllegalStateException("Already sampling");
        }
        sampler = Executors.newSingleThreadScheduledExecutor(task -> {
            var thread = new Thread(task, "storage-space-" + name);
            thread.setDaemon(true);
            return thread;
        });
        sampler.scheduleWithFixedDelay(this::sample, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (sampler != null) {
            sampler.shutdownNow();
        }
    }

    static long usableSpace(Path root) {
        try {
            return Files.getFileStore(root).getUsableSpace();
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static void runQuietly(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException ignored) {
            // A failed request or release is retried at the next sample.
        }
    }
}
