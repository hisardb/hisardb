package io.github.hisardb.point;

import java.io.IOException;
import io.github.hisardb.placement.KeyspaceMap;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.rocksdb.LRUCache;
import org.rocksdb.RocksDB;

/**
 * What the voters of one process share (ADR 0012 decision 4): memory, the free space of their volume and the heavy
 * background work. The number of voters is fixed when the process starts.
 *
 * <p>Memory that a group fills by writing is divided evenly, so that no group can take the share of another. RocksDB's
 * own limit across stores would not do that: only the store that writes flushes, so full memtables of idle stores would
 * leave a busy one flushing at every write. The block cache is one for all, because it only loses speed.
 */
final class ProcessLimits implements AutoCloseable {
    static final int MAX_VOTERS = KeyspaceMap.MAX_VOTERS_PER_NODE;

    /** The bytes of the block cache of all stores. */
    static final String BLOCK_CACHE_KEY = "hisardb.point.process.block-cache-bytes";

    static final long DEFAULT_BLOCK_CACHE_BYTES = 512L << 20;

    /** The bytes that the memtables of all stores may hold before they flush. */
    static final String MEMTABLES_KEY = "hisardb.point.process.memtable-bytes";

    static final long DEFAULT_MEMTABLE_BYTES = 512L << 20;

    /**
     * The bytes of Raft log entries that all voters keep in memory, by their size on the disk. In the heap an entry takes
     * about 300 bytes more than its key and value (M1-52).
     */
    static final String LOG_CACHE_KEY = "hisardb.point.process.log-cache-bytes";

    static final long DEFAULT_LOG_CACHE_BYTES = 256L << 20;

    /** The entries that the logs of all voters may hold before some of them take a checkpoint ({@link LogEntries}). */
    static final String LOG_ENTRIES_KEY = "hisardb.point.process.log-entries";
    /** The committed entries that all voters may hold without having applied them ({@link UnappliedEntries}). */
    static final String UNAPPLIED_ENTRIES_KEY = "hisardb.point.process.unapplied-entries";

    static final long DEFAULT_LOG_ENTRIES = 1_000_000;

    /** An open segment stays in memory as a whole, so it gets a part of the share. A new one costs several syncs. */
    static final long MIN_LOG_SEGMENT_BYTES = 4L << 20;

    /**
     * The entries below their checkpoints that all voters may keep for followers that are behind ({@link KeptLog}). Each
     * takes about 161 bytes of memory.
     */
    static final String KEPT_ENTRIES_KEY = "hisardb.point.process.kept-log-entries";

    /** How many voters hash and publish a checkpoint at once. */
    static final String CHECKPOINTS_KEY = "hisardb.point.process.checkpoints";

    static final int DEFAULT_CHECKPOINTS = 2;

    /** Below this a store would flush files of a few hundred kilobytes. */
    static final long MIN_MEMTABLE_BYTES = 4L << 20;

    private final int voters;
    private final StoreMemory memory;
    private final Turns checkpoints;
    /** One, because a step may take all the room above the reserve. */
    private final Turns compactions = new Turns(1);
    /** One, because an image comes over one network and goes to one volume. */
    private final Turns fetches = new Turns(1);
    /** Apart from the installs: the fetch of a rebuild may take half an hour, and a waiting install stops a voter. */
    private final Turns rebuilds = new Turns(1);
    /** Apart from the rebuilds: a copy in advance may take hours, and a voter that rebuilds is one less in its group. */
    private final Turns copies = new Turns(1);
    /** One voter of this node replaces another one at a time, so that few ranges have only two voters (ADR 0014). */
    private final Turns replacements = new Turns(1);
    /** One, because the writes of a group wait while its leadership moves. */
    private final Turns handovers = new Turns(1);
    /** The answers that rounds of snapshots over several groups keep back. */
    private final HeldBytes heldAnswers = new HeldBytes(HeldBytes.MAX);
    private final ExtendedViews extendedViews = new ExtendedViews();
    /** When this process last looked for fast commits of ext4, by device ({@link VolumeCheck}). */
    private final java.util.Map<String, Long> syncedVolumes = new java.util.concurrent.ConcurrentHashMap<>();
    private final LogEntries logEntries;
    private final KeptLog keptLog;
    private final UnappliedEntries unapplied;
    private final RestartRoom restarts;
    /** Free bytes that arriving images will still use, and that nobody else may count on. Written under this. */
    private volatile long claimed;
    /** Images that arrive or wait for a running compaction step. Guarded by this. */
    private int images;
    /** Whether a compaction step runs, which may use all the room it found. Guarded by this. */
    private boolean stepRuns;
    /** Whether an image kept a compaction step off since the last one began. Guarded by this. */
    private boolean stepWaits;
    /** A step that was refused looks again within this time, or it is not needed any more. */
    private static final long STEP_LOOKS_AGAIN_NANOS = java.time.Duration.ofSeconds(2).toNanos();

    java.util.Map<String, Long> syncedVolumes() {
        return syncedVolumes;
    }

    /** The free space that an arriving image will use. */
    final class Claim implements AutoCloseable {
        private long left;
        private boolean ended;

        private Claim(long bytes) {
            left = bytes;
            claimed += bytes;
        }

        /** {@code bytes} are written now, so the volume itself shows them. */
        void used(long bytes) {
            synchronized (ProcessLimits.this) {
                long part = Math.min(left, bytes);
                left -= part;
                claimed -= part;
            }
        }

        /** Gives back what was not used. */
        @Override
        public void close() {
            synchronized (ProcessLimits.this) {
                used(Long.MAX_VALUE);
                if (!ended) {
                    ended = true;
                    images--;
                }
            }
        }
    }

    private ProcessLimits(int voters, StoreMemory memory, int checkpoints, LogEntries logEntries, KeptLog keptLog,
            UnappliedEntries unapplied) {
        this.voters = voters;
        this.logEntries = logEntries;
        this.keptLog = keptLog;
        this.unapplied = unapplied;
        this.memory = memory;
        this.checkpoints = new Turns(checkpoints);
        this.restarts = new RestartRoom(voters, memory, () -> claimed, System::nanoTime);
        restarts.useKeptLog(keptLog);
    }

    /** For a voter that has the process for itself: nothing is divided, and RocksDB and Ratis keep their defaults. */
    static ProcessLimits single() {
        return single(new RaftProperties());
    }

    static ProcessLimits single(RaftProperties properties) {
        return new ProcessLimits(1, StoreMemory.DEFAULTS, 1, LogEntries.unlimited(),
                new KeptLog(KeptLog.DEFAULT_MAX_ENTRIES, System::nanoTime), unapplied(properties));
    }

    private static UnappliedEntries unapplied(RaftProperties properties) {
        return new UnappliedEntries(positive(properties, UNAPPLIED_ENTRIES_KEY, UnappliedEntries.DEFAULT_MAX));
    }

    static ProcessLimits shared(int voters, RaftProperties properties) {
        if (voters < 1 || voters > MAX_VOTERS) {
            throw new IllegalArgumentException("A node holds 1 to " + MAX_VOTERS + " voters, not " + voters);
        }
        long cache = positive(properties, BLOCK_CACHE_KEY, DEFAULT_BLOCK_CACHE_BYTES);
        long memtables = positive(properties, MEMTABLES_KEY, DEFAULT_MEMTABLE_BYTES);
        if (memtables / voters < MIN_MEMTABLE_BYTES) {
            throw new IllegalArgumentException(MEMTABLES_KEY + " gives each of " + voters + " voters less than "
                    + MIN_MEMTABLE_BYTES + " bytes");
        }
        int checkpoints = properties.getInt(CHECKPOINTS_KEY, DEFAULT_CHECKPOINTS);
        if (checkpoints < 1) {
            throw new IllegalArgumentException(CHECKPOINTS_KEY + " must be positive");
        }
        long entries = positive(properties, LOG_ENTRIES_KEY, DEFAULT_LOG_ENTRIES);
        RocksDB.loadLibrary();
        return new ProcessLimits(voters, new StoreMemory(new LRUCache(cache, -1, false, 0.5), memtables / voters),
                checkpoints, new LogEntries(entries, System::nanoTime), new KeptLog(
                        positive(properties, KEPT_ENTRIES_KEY, KeptLog.DEFAULT_MAX_ENTRIES), System::nanoTime),
                unapplied(properties));
    }

    /**
     * Sets each voter's share of the Raft log cache, which Ratis reads from the server's properties. Ratis cannot evict
     * the open segment, so a segment takes a quarter of the share, from {@link #MIN_LOG_SEGMENT_BYTES} to the default of Ratis.
     */
    static void divideLogCache(int voters, RaftProperties properties) {
        long share = positive(properties, LOG_CACHE_KEY, DEFAULT_LOG_CACHE_BYTES) / voters;
        if (properties.get(RaftServerConfigKeys.Log.SEGMENT_CACHE_SIZE_MAX_KEY) == null) {
            RaftServerConfigKeys.Log.setSegmentCacheSizeMax(properties, SizeInBytes.valueOf(Math.min(share,
                    RaftServerConfigKeys.Log.SEGMENT_CACHE_SIZE_MAX_DEFAULT.getSize())));
        }
        if (properties.get(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY) == null) {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(Math.clamp(share / 4,
                    MIN_LOG_SEGMENT_BYTES, RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_DEFAULT.getSize())));
        }
    }

    private static long positive(RaftProperties properties, String key, long byDefault) {
        long value = properties.getLong(key, byDefault);
        if (value < 1) {
            throw new IllegalArgumentException(key + " must be positive");
        }
        return value;
    }

    int voters() {
        return voters;
    }

    /** The process is about to stop, so its voters should not get a leadership any more. */
    void leave() {
        leaving = true;
    }

    boolean leaving() {
        return leaving;
    }

    private volatile boolean leaving;

    StoreMemory memory() {
        return memory;
    }

    HeldBytes heldAnswers() {
        return heldAnswers;
    }

    /** The scan views of all groups that only the signs of their clients keep. */
    ExtendedViews extendedViews() {
        return extendedViews;
    }

    LogEntries logEntries() {
        return logEntries;
    }

    UnappliedEntries unapplied() {
        return unapplied;
    }

    KeptLog keptLog() {
        return keptLog;
    }

    /** Free bytes that arriving images and allowed compactions will still use. */
    long promised() {
        return claimed + restarts.compactions();
    }

    Turns checkpoints() {
        return checkpoints;
    }

    Turns compactions() {
        return compactions;
    }

    Turns fetches() {
        return fetches;
    }

    Turns rebuilds() {
        return rebuilds;
    }

    Turns copies() {
        return copies;
    }

    Turns replacements() {
        return replacements;
    }

    Turns handovers() {
        return handovers;
    }

    /** What the voters need to start again, and which of them may. */
    RestartRoom restarts() {
        return restarts;
    }

    /**
     * Claims {@code bytes} of the free space for an image, or returns null if there is less. Two voters could otherwise
     * both count on the same free bytes. An image goes before compaction steps, as within one voter: a voter that
     * installs takes no entries. So this waits for a running step and keeps further ones off. If log that is kept for
     * followers takes the space, it goes first. It fails when {@code givenUp} says so, asked about every 50 ms.
     *
     * @param left what must stay free after the image, asked for each claim with what is free now
     */
    Claim claim(java.util.function.LongSupplier usable, java.util.function.LongUnaryOperator left, long bytes,
            java.util.function.BooleanSupplier givenUp) throws InterruptedException, IOException {
        boolean claims = false;
        synchronized (this) {
            images++;
        }
        try {
            synchronized (this) {
                while (stepRuns) {
                    if (givenUp.getAsBoolean()) {
                        throw new RatisPointNode.UnavailableException("The wait for a compaction step was given up");
                    }
                    wait(50);
                }
            }
            boolean gaveWay = false;
            while (true) {
                long seen = restarts.version();
                long arriving = claimed;
                long missing = 0;
                // Without a monitor, as in RestartRoom.admit: a volume that does not answer must not hold up the others.
                long free = usable.getAsLong();
                synchronized (this) {
                    // So that no voter is admitted to the same space meanwhile.
                    synchronized (restarts) {
                        if (seen == restarts.version()) {
                            long room = free - Math.max(arriving, claimed);
                            missing = bytes - (room - left.applyAsLong(room));
                            claims = missing <= 0;
                            if (claims) {
                                return new Claim(bytes);
                            }
                        }
                    }
                }
                if (missing > 0) {
                    if (gaveWay || !keptLog.makeRoom(missing, givenUp)) {
                        return null;
                    }
                    gaveWay = true;
                }
                if (givenUp.getAsBoolean()) {
                    throw new RatisPointNode.UnavailableException("The wait for free space was given up");
                }
            }
        } finally {
            if (!claims) {
                synchronized (this) {
                    images--;
                }
            }
        }
    }

    /** Whether a compaction step may use the free space now. If so, {@link #endStep} must follow. */
    synchronized boolean beginStep() {
        if (stepRuns || images > 0) {
            stepWaits |= images > 0;
            return false;
        }
        stepRuns = true;
        stepWaits = false;
        notifyAll();
        return true;
    }

    /** Between two claims of a copy that is not urgent: lets a compaction step begin that they kept off. */
    synchronized void letStepGoFirst(java.util.function.BooleanSupplier givenUp) throws InterruptedException {
        long until = System.nanoTime() + STEP_LOOKS_AGAIN_NANOS;
        while (stepWaits && System.nanoTime() - until < 0 && !givenUp.getAsBoolean()) {
            wait(50);
        }
        stepWaits = false;
    }

    synchronized void endStep() {
        stepRuns = false;
        notifyAll();
    }

    /** Whether no voter holds or waits for a turn or claims space. */
    boolean idle() {
        return checkpoints.idle() && compactions.idle() && fetches.idle() && rebuilds.idle() && copies.idle() && replacements.idle()
                && handovers.idle() && spaceIsFree();
    }

    private synchronized boolean spaceIsFree() {
        return claimed == 0 && images == 0 && !stepRuns;
    }

    /** Only after every store has closed. */
    @Override
    public void close() {
        if (memory.blockCache() != null) {
            memory.blockCache().close();
        }
    }
}
