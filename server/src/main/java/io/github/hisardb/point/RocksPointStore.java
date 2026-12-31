package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WALRecoveryMode;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * Owns one live RocksDB generation. Only the ordered Raft application path may advance it.
 */
final class RocksPointStore implements AutoCloseable {
    static final int FORMAT_VERSION = 1;
    private static final int ID_BYTES = PointCommand.IDENTITY_BYTES;
    private static final int FINGERPRINT_BYTES = 32;
    private static final int MAX_OUTCOMES = 65_536;
    private static final int MAX_PRUNED_PER_ATTEMPT = 256;
    private static final long RETENTION_MILLIS = 60_000;
    private static final long FUTURE_TOLERANCE_MILLIS = 5_000;
    private static final long UNINITIALIZED_WATERMARK = -1;
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] STATE_KEY = "point-state".getBytes(StandardCharsets.US_ASCII);
    /** The cluster profile of the first committed bootstrap (ADR 0003 decision 8), one byte, written once. */
    private static final byte[] PROFILE_KEY = "cluster-profile".getBytes(StandardCharsets.US_ASCII);
    /** The {@link Succession} that ended the group, written with the state at the entry that took effect. */
    private static final byte[] SUCCESSION_KEY = "succession".getBytes(StandardCharsets.US_ASCII);
    /** Before the number of a collection, four bytes: its definition (ADR 0016). */
    static final byte[] DEFINITION_PREFIX = "collection/".getBytes(StandardCharsets.US_ASCII);
    private static final BeforeWrite NO_GATE = (term, index, command) -> {};

    private final Path directory;
    private final ByteString incarnation;
    private final int outcomeBudget;
    private final RocksDB db;
    private final List<ColumnFamilyHandle> families;
    private final ColumnFamilyHandle metadata;
    private final ColumnFamilyHandle values;
    private final ColumnFamilyHandle outcomes;
    private final ColumnFamilyHandle expiry;
    private final WriteOptions writes;
    private final BeforeWrite beforeWrite;
    private final ByteString generation;
    private final PinnedSnapshots pins;
    private final ValueCompactor compactor;
    private final ValueCompactor.Passes passes;
    private State state = new State(-1, -1, UNINITIALIZED_WATERMARK, 0);
    /**
     * The last entry of the group, once it is applied (ADR 0014 decision 2). {@link #state} then stays there for good and
     * later entries move only {@link #passed}, which no file shows: an image must not claim them.
     */
    private volatile Ended ended;
    private Succession pendingSuccession;
    /** The collections that the group knows at {@link #state}. Read without the store's monitor. */
    private volatile Definitions definitions = Definitions.NONE;
    private Definitions pendingDefinitions;
    /** The last entry that was applied without an effect because the group had ended. Only in memory. */
    private PointRecoveryWitness.Position passed;
    /**
     * No outcome that is still retained sorts before this key of {@link #expiry}. A search from the front would pass
     * every deleted entry that RocksDB still holds, in each mutation. Only in memory: the first mutation after an open
     * searches from the front. If the batch that prunes fails, the store is fenced and never searches again.
     */
    private byte[] oldestExpiry = EMPTY;
    /** The profile the store holds, or null if no bootstrap wrote one. */
    private ClusterProfile storedProfile;
    private ClusterProfile pendingProfile;
    private CheckpointManifest.Identity checkpointIdentity;
    private byte[] pendingCheckpointBinding;
    private volatile IOException failure;
    private volatile boolean closed;

    private record State(long term, long index, long watermark, int outcomeCount) {}

    private record Applied(PointResult result, long watermark, int outcomeCount) {}

    /** How the group ended, and at which index. */
    record Ended(Succession succession, long index) {}

    @FunctionalInterface
    interface BeforeWrite {
        /**
         * A test hook may throw a {@link RocksDBException} to stand for a RocksDB failure at the write. The command is
         * null for a configuration or metadata entry, which only advances the progress.
         */
        void beforeWrite(long term, long index, PointCommand command) throws IOException, RocksDBException;

        /** A test hook may throw a {@link RocksDBException} to stand for a failed WAL sync at {@code point}. */
        default void beforeSync(SyncPoint point) throws RocksDBException {}

        /** A test hook may throw a {@link RocksDBException} to stand for a failed compaction, or cancel the step. */
        default void beforeCompaction(ValueCompactor.Step step) throws RocksDBException {}
    }

    /**
     * Where the store syncs its WAL (ADR 0010 decision 2). Every batch is written with the WAL on and without a sync:
     * the durability of an applied entry comes from the Raft log. A failed sync fences the store, and the caller fails
     * stop (ADR 0007).
     */
    enum SyncPoint {
        /** A new generation was created or restored, at a start or an install reload, before anything relies on it. */
        OPENED,
        /** Before a checkpoint capture, so that a writeback error of the WAL surfaces before RocksDB copies it. */
        CAPTURE,
        /** The restart replay reached its serving fence, before reads are served. */
        REPLAY_END,
        /** The node closes itself in order. */
        CLOSE
    }

    /**
     * A RocksDB failure while committed state was applied, such as a WAL sync that failed with EIO. After a failed
     * sync neither the files nor the page cache can be trusted, so the state machine fails stop instead of retrying
     * (maintainer decision, December 8, 2026), and the restart rebuilds a fresh generation.
     */
    static final class StorageFailure extends IOException {
        StorageFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * Runs after a scan marker's progress is persisted, still under the store monitor, so a snapshot taken here holds
     * exactly the committed state through the marker. It must not throw: a failed capture fails only its scan.
     */
    @FunctionalInterface
    interface AfterMarker {
        void applied(long term, PointCommand.ScanMarker marker);
    }

    private RocksPointStore(Path directory, ByteString incarnation, int outcomeBudget, RocksDB db,
            List<ColumnFamilyHandle> families, BeforeWrite beforeWrite, ValueCompactor.Passes passes) {
        this.directory = directory;
        this.incarnation = incarnation;
        this.outcomeBudget = outcomeBudget;
        this.db = db;
        this.families = List.copyOf(families);
        this.beforeWrite = beforeWrite;
        metadata = families.get(0);
        values = families.get(1);
        outcomes = families.get(2);
        expiry = families.get(3);
        // ADR 0010 decision 1: the WAL on, no sync per batch. The store syncs at its SyncPoints.
        writes = new WriteOptions().setSync(false).setDisableWAL(false);
        byte[] id = new byte[ID_BYTES];
        new java.security.SecureRandom().nextBytes(id);
        generation = ByteString.copyFrom(id);
        pins = new PinnedSnapshots(db, values);
        this.passes = passes;
        compactor = new ValueCompactor(db, values, passes);
    }

    /** The directory of this store generation. */
    Path directory() {
        return directory;
    }

    /** A random identifier of this opened instance: new after every restart and every install reopen. */
    ByteString generation() {
        return generation;
    }

    /** The snapshots that scan views pin on this generation. */
    PinnedSnapshots pins() {
        return pins;
    }

    /**
     * Ends every scan view and compaction step of this generation: refuses new ones, cancels a running step and waits
     * for it, waits for open iterators and releases every snapshot. Callers run it before they take the state-machine
     * monitor to close or replace the store; {@link #close()} runs it again as a backstop.
     */
    void closeViews() {
        compactor.close();
        pins.close();
    }

    /**
     * Runs one compaction step over the values that writes at most {@code room} bytes (ADR 0009 decision F). It takes
     * no store monitor, so entries are applied and checkpoints captured meanwhile.
     */
    ValueCompactor.Result compactStep(long room) throws IOException {
        return compactor.step(room, beforeWrite::beforeCompaction);
    }

    /** Asks a running compaction step to stop, without waiting for it. */
    void cancelCompaction() {
        compactor.cancel();
    }

    /** RocksDB's own count of the snapshots it holds for this generation. */
    synchronized long liveSnapshots() throws IOException {
        if (closed) {
            throw new StorageErrors.Inactive("Point store is closed");
        }
        try {
            return db.getLongProperty("rocksdb.num-snapshots");
        } catch (RocksDBException e) {
            throw new IOException("Could not read the snapshot count", e);
        }
    }

    /** The bytes that the memtables of this store hold now, those being flushed included. */
    long memtableBytes() throws IOException {
        try {
            return db.getAggregatedLongProperty("rocksdb.cur-size-all-mem-tables");
        } catch (RocksDBException e) {
            throw new IOException("Could not read the memtable size", e);
        }
    }

    long memtableLimitBytes() throws IOException {
        try (var options = values.getDescriptor().getOptions()) {
            return options.writeBufferSize();
        } catch (RocksDBException e) {
            throw new IOException("Could not read the options of the values", e);
        }
    }

    /** Creates a new, exclusively owned directory for a verified fresh genesis. */
    static RocksPointStore create(Path directory, ByteString incarnation) throws IOException {
        return create(directory, incarnation, MAX_OUTCOMES);
    }

    static RocksPointStore create(Path directory, ByteString incarnation, int outcomeBudget) throws IOException {
        return create(directory, incarnation, outcomeBudget, NO_GATE, StoreMemory.DEFAULTS);
    }

    static RocksPointStore create(Path directory, ByteString incarnation, BeforeWrite beforeWrite) throws IOException {
        return create(directory, incarnation, beforeWrite, StoreMemory.DEFAULTS);
    }

    static RocksPointStore create(Path directory, ByteString incarnation, BeforeWrite beforeWrite, StoreMemory memory)
            throws IOException {
        return create(directory, incarnation, MAX_OUTCOMES, beforeWrite, memory);
    }

    /**
     * Creates an empty generation in {@code staging} and renames it to {@code directory} once it is complete and
     * durable. RocksDB needs several files before a store can be read, and a later restart refuses a generation it
     * cannot read, because it could have been a witness. A leftover staging directory is never read (M1-42).
     */
    static RocksPointStore create(Path directory, Path staging, ByteString incarnation, BeforeWrite beforeWrite,
            StoreMemory memory) throws IOException {
        create(staging, incarnation, MAX_OUTCOMES, beforeWrite, memory).close();
        force(staging);
        Files.move(staging, directory, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        force(directory.getParent());
        return open(directory, incarnation, MAX_OUTCOMES, beforeWrite, false, memory);
    }

    /**
     * The bytes a new writable generation takes before it holds any data, which a restart needs on top of what it replays
     * (M1-14). RocksDB preallocates the WAL in blocks of {@code 1.1 × write_buffer_size}, capped by
     * {@code max_total_wal_size} and {@code db_write_buffer_size} when they are set ({@code
     * DBImpl::GetWalPreallocateBlockSize}), and the MANIFEST by {@code manifest_preallocation_size}. Two WAL blocks count:
     * a memtable switch preallocates a new WAL while the old one keeps its unused block until it is closed
     * ({@code DBImpl::SwitchMemtable}), and the four column families share one WAL. With the defaults this is
     * 2 × 70.4 + 4 MiB; the restart test on the disk fault runner measured one block and the MANIFEST.
     */
    static long fixedGenerationBytes() {
        return fixedGenerationBytes(StoreMemory.DEFAULTS);
    }

    /** The same for a store that has only a share of the memory of its process. */
    static long fixedGenerationBytes(StoreMemory memory) {
        RocksDB.loadLibrary();
        try (var options = writableOptions()) {
            return Math.addExact(Math.multiplyExact(2, walBytes(memory)), options.manifestPreallocationSize());
        }
    }

    /** The bytes that one write-ahead log takes before it holds data. */
    static long walBytes(StoreMemory memory) {
        RocksDB.loadLibrary();
        try (var options = writableOptions(); var family = familyOptions()) {
            long buffer = memory.blockCache() == null ? family.writeBufferSize()
                    : Math.min(family.writeBufferSize(), memory.memtableBytes());
            long wal = buffer + buffer / 10;
            return options.maxTotalWalSize() > 0 ? Math.min(wal, options.maxTotalWalSize()) : wal;
        }
    }

    /** Options for every column family of a writable generation, which {@link #fixedGenerationBytes} reads too. */
    static ColumnFamilyOptions familyOptions() {
        return new ColumnFamilyOptions();
    }

    /**
     * Options for the values. The bound on a compaction's bytes also bounds how much of the next level a table reaches,
     * which keeps the steps of {@link ValueCompactor} small.
     */
    static ColumnFamilyOptions valuesOptions() {
        return familyOptions().setMaxCompactionBytes(ValueCompactor.REACH_BYTES);
    }

    /**
     * Options for every writable generation. Each new table then carries RocksDB's whole-file CRC32C, which a
     * checkpoint compares with its own read (ADR 0009 decision B4), and the MANIFEST records each closed WAL file's
     * synced size, which the witness check reads (ADR 0010 decision 4). RocksJava 9.10.0 has no setter for either, so
     * both are set through an options string. Tables written before this option have no checksum value.
     */
    static DBOptions writableOptions() {
        var properties = new java.util.Properties();
        properties.setProperty("file_checksum_gen_factory", "FileChecksumGenCrc32cFactory");
        properties.setProperty("track_and_verify_wals_in_manifest", "true");
        try (var config = new org.rocksdb.ConfigOptions()) {
            DBOptions options = DBOptions.getDBOptionsFromProps(config, properties);
            if (options == null) {
                throw new IllegalStateException("RocksDB rejected the file checksum generator option");
            }
            return options;
        }
    }

    private static RocksPointStore create(Path directory, ByteString incarnation, int outcomeBudget,
            BeforeWrite beforeWrite, StoreMemory memory) throws IOException {
        Objects.requireNonNull(beforeWrite, "beforeWrite");
        if (incarnation == null || incarnation.size() != ID_BYTES
                || outcomeBudget < 1 || outcomeBudget > MAX_OUTCOMES) {
            throw new IllegalArgumentException("Invalid point store genesis configuration");
        }
        Files.createDirectory(directory);
        return open(directory, incarnation, outcomeBudget, beforeWrite, true, memory);
    }

    /** Opens a generation without any state. With {@code missing} RocksDB creates it. */
    private static RocksPointStore open(Path directory, ByteString incarnation, int outcomeBudget,
            BeforeWrite beforeWrite, boolean missing, StoreMemory memory) throws IOException {
        RocksDB.loadLibrary();
        var handles = new ArrayList<ColumnFamilyHandle>();
        RocksDB opened = null;
        var passes = new ValueCompactor.Passes(directory);
        try (var options = memory.apply(writableOptions()).setCreateIfMissing(missing).setCreateMissingColumnFamilies(missing)
                .setListeners(List.of(passes));
                var familyOptions = memory.apply(familyOptions());
                var valuesOptions = memory.apply(valuesOptions())) {
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor("values".getBytes(StandardCharsets.US_ASCII), valuesOptions),
                    new ColumnFamilyDescriptor("outcomes".getBytes(StandardCharsets.US_ASCII), familyOptions),
                    new ColumnFamilyDescriptor("expiry".getBytes(StandardCharsets.US_ASCII), familyOptions));
            opened = RocksDB.open(options, directory.toString(), descriptors, handles);
            var store = new RocksPointStore(directory, incarnation, outcomeBudget, opened, handles, beforeWrite,
                    passes);
            store.compactionHeld = memory.holdsCompaction();
            try {
                store.syncWal(SyncPoint.OPENED);
            } catch (IOException failure) {
                store.close();
                throw failure;
            }
            return store;
        } catch (RocksDBException | RuntimeException e) {
            handles.forEach(ColumnFamilyHandle::close);
            if (opened != null) {
                opened.close();
            }
            passes.close();
            throw new IOException("Could not create point store", e);
        }
    }

    /**
     * Builds a fresh writable generation in {@code directory} from the files of a verified checkpoint and opens it. The
     * checkpoint is never opened in place. Immutable SST files are hard-linked, and copied only on a filesystem without
     * hard links: a link that fails with an I/O error stops the restore (ADR 0007). Every other file is copied, because
     * RocksDB rewrites them on open. The persisted state must carry the
     * expected position and incarnation and an occupancy counter that matches the stored retry outcomes. On any failure
     * the partial generation is removed. The caller applies the committed suffix from {@code expectedIndex + 1}.
     */
    static RocksPointStore restore(Path directory, Path checkpointData, ByteString incarnation, long expectedTerm,
            long expectedIndex, BeforeWrite beforeWrite) throws IOException {
        return restore(directory, checkpointData, incarnation, expectedTerm, expectedIndex, beforeWrite,
                Files::createLink);
    }

    /** Creates a hard link for a table file. A failure makes the restore copy that file instead. */
    @FunctionalInterface
    interface FileLinker {
        void link(Path link, Path existing) throws IOException;
    }

    static RocksPointStore restore(Path directory, Path checkpointData, ByteString incarnation, long expectedTerm,
            long expectedIndex, BeforeWrite beforeWrite, FileLinker linker) throws IOException {
        return restore(directory, checkpointData, incarnation, expectedTerm, expectedIndex, beforeWrite, linker, null);
    }

    /**
     * Like the other overloads, but with a non-null {@code staging} the generation is built there and renamed to
     * {@code directory} only when it is complete and durable. A crash then leaves either no generation under its final
     * name or a complete one, and a leftover staging directory is never read as a generation.
     */
    static RocksPointStore restore(Path directory, Path checkpointData, ByteString incarnation, long expectedTerm,
            long expectedIndex, BeforeWrite beforeWrite, FileLinker linker, Path staging) throws IOException {
        return restore(directory, checkpointData, incarnation, expectedTerm, expectedIndex, beforeWrite, linker,
                staging, null, false, StoreMemory.DEFAULTS);
    }

    static RocksPointStore restore(Path directory, Path checkpointData, ByteString incarnation, long expectedTerm,
            long expectedIndex, BeforeWrite beforeWrite, FileLinker linker, Path staging,
            CheckpointManifest.Identity expectedIdentity, boolean legacy, StoreMemory memory) throws IOException {
        Objects.requireNonNull(beforeWrite, "beforeWrite");
        Objects.requireNonNull(linker, "linker");
        if (incarnation == null || incarnation.size() != ID_BYTES || expectedTerm < 0 || expectedIndex < 0
                || (expectedIdentity != null && !incarnation.equals(expectedIdentity.incarnation()))) {
            throw new IllegalArgumentException("Invalid point store restore configuration");
        }
        RocksDB.loadLibrary();
        Path build = staging == null ? directory : staging;
        if (staging != null && Files.exists(directory, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new java.nio.file.FileAlreadyExistsException(directory.toString());
        }
        Files.createDirectory(build);
        var handles = new ArrayList<ColumnFamilyHandle>();
        RocksDB opened = null;
        var passes = new ValueCompactor.Passes(directory);
        try {
            materialize(checkpointData, build, linker);
            if (staging != null) {
                Files.move(staging, directory, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                force(directory.getParent());
                force(staging.getParent());
            }
            try (var options = memory.apply(writableOptions()).setCreateIfMissing(false).setCreateMissingColumnFamilies(false)
                    .setParanoidChecks(true).setWalRecoveryMode(WALRecoveryMode.AbsoluteConsistency)
                    .setListeners(List.of(passes));
                    var familyOptions = memory.apply(familyOptions());
                var valuesOptions = memory.apply(valuesOptions())) {
                var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                        new ColumnFamilyDescriptor("values".getBytes(StandardCharsets.US_ASCII), valuesOptions),
                        new ColumnFamilyDescriptor("outcomes".getBytes(StandardCharsets.US_ASCII), familyOptions),
                        new ColumnFamilyDescriptor("expiry".getBytes(StandardCharsets.US_ASCII), familyOptions));
                opened = RocksDB.open(options, directory.toString(), descriptors, handles);
            }
            State restored = readState(opened, handles.get(0), incarnation);
            if (restored.term() != expectedTerm || restored.index() != expectedIndex) {
                throw new StorageErrors.CheckFailed("The restored state is at term " + restored.term() + ", index "
                        + restored.index() + " instead of the checkpoint position");
            }
            requireOccupancy(opened, handles, restored);
            byte[] pending = expectedIdentity == null ? null
                    : prepareCheckpointBinding(opened, handles.getFirst(), expectedIdentity, restored.index());
            if (expectedIdentity != null && (pending != null) != legacy) {
                throw new StorageErrors.CheckFailed(
                        "The restored checkpoint binding does not match the manifest version");
            }
            var store = new RocksPointStore(directory, incarnation, MAX_OUTCOMES, opened, handles, beforeWrite,
                    passes);
            store.compactionHeld = memory.holdsCompaction();
            store.state = restored;
            store.storedProfile = readProfile(opened, handles.get(0));
            store.definitions = Definitions.read(opened, handles.get(0));
            store.ended = readEnd(opened, handles.get(0)).map(step -> new Ended(step, restored.index())).orElse(null);
            store.checkpointIdentity = expectedIdentity;
            store.pendingCheckpointBinding = pending;
            // An install reload retires the generation this one replaces only after this sync (ADR 0006 rule 2).
            try {
                store.syncWal(SyncPoint.OPENED);
            } catch (IOException | RuntimeException failure) {
                store.writes.close(); // the handles and the database close below
                throw failure;
            }
            return store;
        } catch (RocksDBException failure) {
            abandonRestore(handles, opened, passes, failure, directory, staging);
            throw new IOException("Could not restore the point store", failure);
        } catch (IOException | RuntimeException | Error failure) {
            abandonRestore(handles, opened, passes, failure, directory, staging);
            throw failure;
        }
    }

    private static void abandonRestore(List<ColumnFamilyHandle> handles, RocksDB opened,
            ValueCompactor.Passes passes, Throwable failure, Path... directories) {
        for (ColumnFamilyHandle handle : handles) {
            try {
                handle.close();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
        if (opened != null) {
            try {
                opened.close();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
        passes.close();
        for (Path directory : directories) {
            if (directory == null) {
                continue;
            }
            try {
                CheckpointStage.deleteTree(directory);
            } catch (IOException | RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    private static void materialize(Path source, Path target, FileLinker linker) throws IOException {
        if (!Files.isDirectory(source, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("The checkpoint data directory is missing");
        }
        var copied = new ArrayList<Path>();
        try (var entries = Files.newDirectoryStream(source)) {
            for (Path file : entries) {
                if (!Files.isRegularFile(file, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                    throw new StorageErrors.CheckFailed("Unexpected entry in the checkpoint: " + file.getFileName());
                }
                Path destination = target.resolve(file.getFileName().toString());
                if (file.getFileName().toString().endsWith(".sst")) {
                    try {
                        linker.link(destination, file);
                    } catch (IOException | UnsupportedOperationException linkFailure) {
                        if (StorageErrors.isIoError(linkFailure)) {
                            // ADR 0007: an I/O failure of the link is a storage failure, and a copy would hide it.
                            // Only a filesystem without hard links falls back to a copy.
                            throw linkFailure instanceof IOException io ? io
                                    : new IOException("Linking a table file failed", linkFailure);
                        }
                        Files.copy(file, destination);
                    }
                } else {
                    Files.copy(file, destination);
                }
                copied.add(destination);
            }
        }
        for (Path file : copied) {
            force(file);
        }
        force(target);
        force(target.getParent());
    }

    private static void force(Path path) throws IOException {
        try (var channel = FileChannel.open(path, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static State readState(RocksDB db, ColumnFamilyHandle metadataFamily, ByteString incarnation)
            throws RocksDBException, IOException {
        byte[] marker = db.get(metadataFamily, STATE_KEY);
        if (marker == null || marker.length != 2 * Integer.BYTES + 3 * Long.BYTES + ID_BYTES) {
            throw new StorageErrors.CheckFailed("The checkpoint has no valid point-state marker");
        }
        ByteBuffer in = ByteBuffer.wrap(marker);
        if (in.getInt() != FORMAT_VERSION) {
            throw new StorageErrors.CheckFailed("Unsupported point-state format");
        }
        byte[] stored = new byte[ID_BYTES];
        in.get(stored);
        if (!incarnation.equals(ByteString.copyFrom(stored))) {
            throw new StorageErrors.CheckFailed("The checkpoint belongs to a different incarnation");
        }
        long term = in.getLong();
        long index = in.getLong();
        long watermark = in.getLong();
        int count = in.getInt();
        if (term <= 0 || index < 0 || watermark < UNINITIALIZED_WATERMARK
                || watermark > PointCommand.MAX_TIMESTAMP_MILLIS || count < 0 || count > MAX_OUTCOMES
                || (watermark == UNINITIALIZED_WATERMARK && count != 0)) {
            throw new StorageErrors.CheckFailed("Invalid fields in the point-state marker");
        }
        return new State(term, index, watermark, count);
    }

    private static void requireOccupancy(RocksDB db, List<ColumnFamilyHandle> families, State restored)
            throws RocksDBException, IOException {
        for (ColumnFamilyHandle family : List.of(families.get(2), families.get(3))) {
            int entries = 0;
            try (var iterator = db.newIterator(family)) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    if (++entries > MAX_OUTCOMES) {
                        break;
                    }
                }
                iterator.status();
            }
            if (entries != restored.outcomeCount()) {
                throw new StorageErrors.CheckFailed("The retry occupancy counter disagrees with the stored outcomes");
            }
        }
    }

    /**
     * The cluster profile that the committed bootstrap fixed, if the store holds a bootstrap: the stored one, or the
     * legacy profile for a store that an earlier build bootstrapped without one.
     */
    synchronized java.util.Optional<ClusterProfile> committedProfile() {
        if (storedProfile != null) {
            return java.util.Optional.of(storedProfile);
        }
        return isBootstrapped() ? java.util.Optional.of(ClusterProfile.LEGACY) : java.util.Optional.empty();
    }

    private static ClusterProfile readProfile(RocksDB db, ColumnFamilyHandle metadataFamily)
            throws RocksDBException, IOException {
        byte[] stored = db.get(metadataFamily, PROFILE_KEY);
        if (stored == null) {
            return null;
        }
        if (stored.length != 1) {
            throw new StorageErrors.CheckFailed("Invalid cluster profile marker");
        }
        try {
            return ClusterProfile.decode(stored[0]);
        } catch (IllegalArgumentException invalid) {
            throw new StorageErrors.CheckFailed("Invalid cluster profile marker", invalid);
        }
    }

    static java.util.Optional<Succession> readEnd(RocksDB db, ColumnFamilyHandle metadataFamily)
            throws RocksDBException, IOException {
        byte[] stored = db.get(metadataFamily, SUCCESSION_KEY);
        if (stored == null) {
            return java.util.Optional.empty();
        }
        try {
            return java.util.Optional.of(Succession.decode(ByteString.copyFrom(stored)));
        } catch (IllegalArgumentException invalid) {
            throw new StorageErrors.CheckFailed("Invalid succession in the point store", invalid);
        }
    }

    /** How the group ended, if the store holds its last entry. Without the store's monitor. */
    java.util.Optional<Ended> ended() {
        return java.util.Optional.ofNullable(ended);
    }

    /** True once the committed bootstrap is part of the applied state, as in a store restored from a later base. */
    synchronized boolean isBootstrapped() {
        return state.watermark() != UNINITIALIZED_WATERMARK;
    }

    /**
     * Sets the verified fixed group for this generation. A new binding is persisted when the next committed entry
     * advances the applied state. Checkpoint capture never writes identity into an image.
     */
    synchronized void bindCheckpointIdentity(CheckpointManifest.Identity identity) throws IOException {
        ensureHealthy();
        if (!incarnation.equals(identity.incarnation()) || (checkpointIdentity != null
                && !checkpointIdentity.equals(identity))) {
            throw new StorageErrors.CheckFailed("Cannot change the point store's checkpoint identity");
        }
        if (checkpointIdentity != null) {
            return;
        }
        try {
            pendingCheckpointBinding = prepareCheckpointBinding(db, metadata, identity, state.index());
        } catch (RocksDBException e) {
            throw new IOException("Could not read the point store's checkpoint binding", e);
        }
        checkpointIdentity = identity;
    }

    private static byte[] prepareCheckpointBinding(RocksDB db, ColumnFamilyHandle metadata,
            CheckpointManifest.Identity identity, long appliedIndex) throws RocksDBException, IOException {
        byte[] value = new byte[CheckpointBinding.ENCODED_BYTES];
        int length = db.get(metadata, CheckpointBinding.KEY, value);
        if (length == RocksDB.NOT_FOUND) {
            return CheckpointBinding.encode(identity);
        }
        CheckpointBinding.requireMatches(value, length, identity, appliedIndex);
        return null;
    }

    synchronized PointResult apply(long term, long index, PointCommand command) throws IOException {
        return apply(term, index, command, null, null, false);
    }

    /** For a group without a keyspace map. */
    synchronized PointResult apply(long term, long index, PointCommand command, AfterMarker afterMarker)
            throws IOException {
        return apply(term, index, command, afterMarker, null, false);
    }

    /** For a group whose keys belong to no collection. */
    synchronized PointResult apply(long term, long index, PointCommand command, AfterMarker afterMarker,
            Membership membership) throws IOException {
        return apply(term, index, command, afterMarker, membership, false);
    }

    /**
     * Applies a committed command. For a scan marker, {@code afterMarker} runs once the progress is durable.
     * {@code membership} decides on a {@link PointCommand.Succeed}; it is null for a group without a keyspace map, whose
     * commands include none. Once the group has ended, no command changes anything. With {@code collections} every key has to
     * fit the definition of its collection.
     *
     * @throws Definitions.Mismatch if it does not. Nothing has changed then, and the store takes no command any more
     */
    synchronized PointResult apply(long term, long index, PointCommand command, AfterMarker afterMarker,
            Membership membership, boolean collections) throws IOException {
        var end = ended;
        if (end != null) {
            pass(term, index);
            return new PointResult.Ended(end.succession());
        }
        PointResult result = applyDurably(term, index, command, membership, collections);
        if (afterMarker != null && command instanceof PointCommand.ScanMarker marker) {
            try {
                afterMarker.applied(term, marker);
            } catch (RuntimeException | LinkageError captureFailure) {
                // Only the scan fails. The marker is applied and durable, so the store stays healthy.
            }
        }
        return result;
    }

    /** An entry after the last one of the group: only the position in memory moves. */
    private void pass(long term, long index) throws IOException {
        ensureNext(term, index);
        passed = new PointRecoveryWitness.Position(term, index);
    }

    private PointResult applyDurably(long term, long index, PointCommand command, Membership membership,
            boolean collections) throws IOException {
        ensureNext(term, index);
        pendingProfile = null;
        pendingSuccession = null;
        pendingDefinitions = null;
        try (var batch = new WriteBatch()) {
            var application = switch (command) {
                case PointCommand.Bootstrap bootstrap -> bootstrap(batch, bootstrap);
                case PointCommand.Get get -> {
                    requireBootstrap();
                    requireFit(get.key(), collections);
                    byte[] value = db.get(values, get.key().toByteArray());
                    PointResult result = value == null
                            ? PointResult.Missing.KEY
                            : new PointResult.Found(ByteString.copyFrom(value));
                    yield new Applied(result, state.watermark(), state.outcomeCount());
                }
                case PointCommand.ScanMarker ignored -> {
                    // Advances the applied position only. The reserving process captures its view afterwards.
                    requireBootstrap();
                    yield new Applied(PointResult.Ack.OK, state.watermark(), state.outcomeCount());
                }
                case PointCommand.Mutation mutation -> applyMutation(batch, mutation, collections);
                case PointCommand.Succeed succeed -> end(batch, succeed.succession(), membership);
                case PointCommand.Define define -> define(batch, define.definition());
            };
            var next = new State(term, index, application.watermark(), application.outcomeCount());
            stageProgress(batch, next);
            beforeWrite.beforeWrite(term, index, command);
            persist(batch, next);
            if (command instanceof PointCommand.Mutation) {
                // A marker replaces only the position, so a page that is read makes its own view cost nothing.
                pins.wrote(batch.getDataSize());
            }
            return application.result();
        } catch (Definitions.Mismatch mismatch) {
            failure = mismatch;
            throw mismatch;
        } catch (RocksDBException | IOException | RuntimeException e) {
            throw fence("Point application failed at index " + index, e);
        }
    }

    /**
     * Creates an immutable RocksDB checkpoint of the contiguous applied prefix. The store monitor excludes ordered
     * application while the checkpoint is created, so its embedded marker equals the returned position. A failed attempt
     * leaves the live store unchanged and serving, except a failed WAL sync before the capture, which fences it (see
     * {@link #syncWal}).
     */
    synchronized PointRecoveryWitness.Position checkpointTo(Path checkpointDirectory) throws IOException {
        ensureHealthy();
        if (state.index() < 0) {
            throw new StorageErrors.CheckFailed("No applied prefix is available to checkpoint");
        }
        // RocksDB hard-links immutable files only within one filesystem. Otherwise it copies the whole database while
        // the monitor blocks ordered application, and the caller's size limit could apply only after that copy.
        Path target = checkpointDirectory.toAbsolutePath().getParent();
        if (target == null || !Files.getFileStore(directory).equals(Files.getFileStore(target))) {
            throw new StorageErrors.CheckFailed("A checkpoint must be staged on the live store's filesystem");
        }
        syncWal(SyncPoint.CAPTURE);
        try (var checkpoint = Checkpoint.create(db)) {
            checkpoint.createCheckpoint(checkpointDirectory.toString());
        } catch (RocksDBException | RuntimeException e) {
            throw new IOException("Could not create a point checkpoint", e);
        }
        return new PointRecoveryWitness.Position(state.term(), state.index());
    }

    /**
     * Whether a capture now would wait for a compaction. Before it links the tables, RocksDB flushes the memtables, and
     * it holds that flush back until one more level 0 table would not slow writes down
     * ({@code DBImpl::WaitUntilFlushWouldNotStallWrites}; RocksJava has no option for a checkpoint without that wait).
     * The capture holds this monitor meanwhile, so nothing is applied or read for as long as the compaction takes: up to
     * 12.5 s were measured with a store of 4 GiB on a busy disk, and 455 s with three voters in one process (M1-40).
     *
     * <p>It answers true one table before RocksDB would wait. It does not cover the capture's own work, which takes
     * seconds on a busy disk: the WAL sync, the flushes, and a memtable whose flush has started already.
     */
    synchronized boolean captureWouldWait() throws IOException {
        ensureHealthy();
        if (compactionHeld) {
            // Then RocksDB does not slow writes down for the tables that wait.
            return false;
        }
        try {
            for (var family : families) {
                // Every memtable becomes a table at level 0 first, the active one included.
                long tables = Long.parseLong(db.getProperty(family, "rocksdb.num-files-at-level0"))
                        + db.getLongProperty(family, "rocksdb.num-immutable-mem-table") + 1;
                if (tables + 1 >= SLOWDOWN_TABLES
                        || db.getLongProperty(family, "rocksdb.estimate-pending-compaction-bytes") >= SLOWDOWN_BYTES) {
                    return true;
                }
            }
            return false;
        } catch (RocksDBException e) {
            throw new IOException("Could not read the state of the point store's tables", e);
        }
    }

    /** Whether the store was opened without RocksDB's own compactions and still has none. */
    private volatile boolean compactionHeld;

    boolean compactionHeld() {
        return compactionHeld;
    }

    /**
     * What the compactions write that begin once RocksDB compacts again, at most: all of levels 0 and 1, and one of a
     * deeper level. The tables that they replace may stay, because an image has them.
     */
    synchronized long firstCompactionBytes() throws IOException {
        ensureHealthy();
        long upper = 0;
        long deeper = 0;
        for (var family : families) {
            for (var level : db.getColumnFamilyMetaData(family).levels()) {
                if (level.level() <= 1) {
                    upper += level.size();
                } else {
                    deeper += level.size();
                }
            }
        }
        return upper + Math.min(deeper, ValueCompactor.REACH_BYTES);
    }

    /** Lets RocksDB compact by itself from now on. */
    synchronized void releaseCompaction() throws IOException {
        ensureHealthy();
        if (!compactionHeld) {
            return;
        }
        try {
            db.enableAutoCompaction(families);
            compactionHeld = false;
        } catch (RocksDBException e) {
            throw new IOException("Could not let the point store compact", e);
        }
    }

    /** Where RocksDB starts to slow writes down: its level 0 tables and the bytes that wait for a compaction. */
    private static final int SLOWDOWN_TABLES;
    private static final long SLOWDOWN_BYTES;

    static {
        RocksDB.loadLibrary();
        try (var options = valuesOptions()) {
            SLOWDOWN_TABLES = options.level0SlowdownWritesTrigger();
            SLOWDOWN_BYTES = options.softPendingCompactionBytesLimit();
        }
    }

    /**
     * Syncs the WAL files of this generation (ADR 0010 decision 2). Any failure, whatever its status (out of space
     * included), fences the store with a {@link StorageFailure}: every later write and sync is refused, and the caller
     * fails stop (ADR 0007), because the page cache can no longer be trusted.
     */
    synchronized void syncWal(SyncPoint point) throws IOException {
        ensureHealthy();
        try {
            beforeWrite.beforeSync(point);
            db.syncWal();
        } catch (RocksDBException | RuntimeException e) {
            failure = new StorageFailure("Point store WAL sync failed at " + point, e);
            throw failure;
        }
    }

    /** Records a committed Raft configuration or metadata entry. After the end of the group, only in memory. */
    synchronized void advance(long term, long index) throws IOException {
        if (ended != null) {
            pass(term, index);
            return;
        }
        ensureNext(term, index);
        try (var batch = new WriteBatch()) {
            var next = new State(term, index, state.watermark(), state.outcomeCount());
            stageProgress(batch, next);
            beforeWrite.beforeWrite(term, index, null);
            persist(batch, next);
        } catch (RocksDBException | IOException | RuntimeException e) {
            throw fence("Point progress failed at index " + index, e);
        }
    }

    /**
     * Turns the state at the last entry of a group into the one that the next group of the range begins with (ADR 0014
     * decision 5): the same data, retry outcomes and position under another identity. Only for a store that was built
     * from an image for this and that no group uses.
     */
    synchronized void beginSuccessor(Succession step, CheckpointManifest.Identity identity) throws IOException {
        ensureHealthy();
        if (ended == null || !ended.succession().equals(step) || passed != null) {
            throw new StorageErrors.CheckFailed("The image does not hold the end of the group " + step.ended()
                    + " with its successor " + step.successor());
        }
        if (!incarnation.equals(identity.incarnation()) || checkpointIdentity == null
                || checkpointIdentity.groupId().equals(identity.groupId())) {
            throw new StorageErrors.CheckFailed("The successor needs an identity of its own in the same cluster");
        }
        try (var batch = new WriteBatch()) {
            batch.delete(metadata, SUCCESSION_KEY);
            batch.put(metadata, CheckpointBinding.KEY, CheckpointBinding.encode(identity));
            db.write(writes, batch);
        } catch (RocksDBException failed) {
            throw fence("The state of the successor could not be written", failed);
        }
        checkpointIdentity = identity;
        ended = null;
    }

    /** Without the store's monitor, which an apply holds for its whole length. */
    void ensureHealthy() throws IOException {
        if (closed) {
            throw new StorageErrors.Inactive("Point store is closed");
        }
        var failed = failure;
        if (failed != null) {
            throw new StorageErrors.Inactive("Point store is fenced", failed);
        }
    }

    private void ensureNext(long term, long index) throws IOException {
        ensureHealthy();
        var last = passed == null ? new PointRecoveryWitness.Position(state.term(), state.index()) : passed;
        if (index < 0 || index != last.index() + 1 || term < 0 || term < last.term()) {
            throw fence("Noncontiguous point application at term " + term + ", index " + index, null);
        }
    }

    private IOException fence(String message, Exception cause) {
        failure = cause instanceof RocksDBException ? new StorageFailure(message, cause)
                : new StorageErrors.CheckFailed(message, cause);
        return failure;
    }

    private Applied bootstrap(WriteBatch batch, PointCommand.Bootstrap bootstrap)
            throws IOException, RocksDBException {
        if (!incarnation.equals(bootstrap.incarnation())) {
            throw new StorageErrors.CheckFailed("Committed bootstrap has a different cluster incarnation");
        }
        if (state.watermark() == UNINITIALIZED_WATERMARK && storedProfile == null) {
            // Only the first bootstrap fixes the profile; a later one keeps it, as it keeps the watermark.
            batch.put(metadata, PROFILE_KEY, new byte[] {bootstrap.profile().encode()});
            pendingProfile = bootstrap.profile();
        }
        long watermark = state.watermark() == UNINITIALIZED_WATERMARK
                ? bootstrap.sampleMillis()
                : state.watermark();
        return new Applied(PointResult.Ack.OK, watermark, state.outcomeCount());
    }

    /** The last entry of the group, unless something speaks against it. The successor begins with the state that it leaves. */
    private Applied end(WriteBatch batch, Succession succession, Membership membership)
            throws IOException, RocksDBException {
        requireBootstrap();
        if (membership == null) {
            throw new StorageErrors.CheckFailed("A group without a keyspace map has no successor");
        }
        PointResult result = membership.refusal(succession);
        if (result == null) {
            batch.put(metadata, SUCCESSION_KEY, succession.encode().toByteArray());
            pendingSuccession = succession;
            result = PointResult.Ack.OK;
        }
        return new Applied(result, state.watermark(), state.outcomeCount());
    }

    private Applied define(WriteBatch batch, io.github.hisardb.placement.CollectionDefinition definition)
            throws IOException, RocksDBException {
        requireBootstrap();
        PointResult result = definitions.refusal(definition);
        if (result == null) {
            var next = definitions.with(definition);
            if (next != definitions) {
                batch.put(metadata, Definitions.key(definition.number()), definition.encode().toByteArray());
                pendingDefinitions = next;
            }
            result = PointResult.Ack.OK;
        }
        return new Applied(result, state.watermark(), state.outcomeCount());
    }

    /** The collections that the group knows, as of the last entry that was applied. */
    Definitions definitions() {
        return definitions;
    }

    /** See {@link Definitions#requireCover}. */
    synchronized void requireDefinitions(Ownership ownership) throws IOException {
        ensureHealthy();
        if (ownership != null && ownership.numbered()) {
            definitions.requireCover(db, values, ownership.group());
        }
    }

    private void requireBootstrap() throws IOException {
        if (state.watermark() == UNINITIALIZED_WATERMARK) {
            throw new StorageErrors.CheckFailed("Point application requires a committed bootstrap");
        }
    }

    private void requireFit(ByteString key, boolean collections) throws Definitions.Mismatch {
        String objection = collections ? definitions.objection(key) : null;
        if (objection != null) {
            throw new Definitions.Mismatch(objection);
        }
    }

    private Applied applyMutation(WriteBatch batch, PointCommand.Mutation mutation, boolean collections)
            throws RocksDBException, IOException {
        requireBootstrap();
        requireFit(mutation.key(), collections);
        if (!incarnation.equals(mutation.incarnation())) {
            return new Applied(PointResult.Rejected.MUTATION_INCARNATION_MISMATCH,
                    state.watermark(), state.outcomeCount());
        }
        long watermark = Math.max(state.watermark(), mutation.sampleMillis());
        int outcomeCount = pruneExpired(batch, watermark);
        long expiration = mutation.timestampMillis() + RETENTION_MILLIS;
        if (expiration <= watermark) {
            return new Applied(PointResult.Rejected.MUTATION_EXPIRED, watermark, outcomeCount);
        }
        if (mutation.timestampMillis() > watermark + FUTURE_TOLERANCE_MILLIS) {
            return new Applied(PointResult.Rejected.MUTATION_TIMESTAMP_AHEAD, watermark, outcomeCount);
        }

        // The incarnation is fixed for this store. The final 16 bytes unambiguously delimit the ID.
        byte[] identity = mutation.key().concat(mutation.mutationId()).toByteArray();
        byte[] retained = db.get(outcomes, identity);
        if (retained != null) {
            validateFingerprint(retained);
            PointResult result = Arrays.equals(retained, mutation.fingerprint().toByteArray())
                    ? PointResult.Ack.OK
                    : PointResult.Rejected.MUTATION_ID_CONFLICT;
            return new Applied(result, watermark, outcomeCount);
        }
        if (outcomeCount == outcomeBudget) {
            return new Applied(PointResult.Rejected.RETRY_CAPACITY_EXHAUSTED, watermark, outcomeCount);
        }

        byte[] key = mutation.key().toByteArray();
        switch (mutation) {
            case PointCommand.Put put -> batch.put(values, key, put.value().toByteArray());
            case PointCommand.Delete ignored -> batch.delete(values, key);
        }
        batch.put(outcomes, identity, mutation.fingerprint().toByteArray());
        byte[] expiryKey = ByteBuffer.allocate(Long.BYTES + identity.length)
                .putLong(expiration).put(identity).array();
        batch.put(expiry, expiryKey, EMPTY);
        return new Applied(PointResult.Ack.OK, watermark, outcomeCount + 1);
    }

    private int pruneExpired(WriteBatch batch, long watermark) throws RocksDBException, IOException {
        int remaining = state.outcomeCount();
        // RocksDB's default unsigned byte ordering gives (expiry, identity) order for these keys.
        try (var iterator = db.newIterator(expiry)) {
            iterator.seek(oldestExpiry);
            // Whatever is added from now on expires after this watermark, and the watermark never decreases. So the
            // next search can start behind the watermark, or, if this one stops at its limit, at the entry it left.
            byte[] next = ByteBuffer.allocate(Long.BYTES).putLong(watermark + 1).array();
            for (int pruned = 0; iterator.isValid(); pruned++) {
                byte[] entry = iterator.key();
                if (entry.length <= Long.BYTES + ID_BYTES
                        || entry.length > Long.BYTES + ID_BYTES + PointCommand.MAX_STORED_KEY_BYTES) {
                    throw new StorageErrors.CheckFailed("Malformed point expiry entry");
                }
                var encoded = ByteBuffer.wrap(entry);
                long expiration = encoded.getLong();
                long timestamp = encoded.getLong(entry.length - ID_BYTES) >>> 16;
                if (expiration != timestamp + RETENTION_MILLIS || remaining == 0) {
                    throw new StorageErrors.CheckFailed("Inconsistent point expiry entry");
                }
                if (expiration > watermark) {
                    break;
                }
                if (pruned == MAX_PRUNED_PER_ATTEMPT) {
                    next = entry;
                    break;
                }
                byte[] identity = Arrays.copyOfRange(entry, Long.BYTES, entry.length);
                validateFingerprint(db.get(outcomes, identity));
                batch.delete(outcomes, identity);
                batch.delete(expiry, entry);
                remaining--;
                iterator.next();
            }
            iterator.status();
            oldestExpiry = next;
        }
        return remaining;
    }

    private static void validateFingerprint(byte[] fingerprint) throws IOException {
        if (fingerprint == null || fingerprint.length != FINGERPRINT_BYTES) {
            throw new StorageErrors.CheckFailed("Invalid point outcome fingerprint");
        }
    }

    private void stageProgress(WriteBatch batch, State next) throws RocksDBException {
        byte[] encoded = ByteBuffer.allocate(2 * Integer.BYTES + 3 * Long.BYTES + ID_BYTES)
                .putInt(FORMAT_VERSION).put(incarnation.toByteArray())
                .putLong(next.term()).putLong(next.index()).putLong(next.watermark())
                .putInt(next.outcomeCount()).array();
        batch.put(metadata, STATE_KEY, encoded);
        if (pendingCheckpointBinding != null) {
            batch.put(metadata, CheckpointBinding.KEY, pendingCheckpointBinding);
        }
    }

    private void persist(WriteBatch batch, State next) throws RocksDBException {
        db.write(writes, batch);
        state = next;
        if (pendingProfile != null) {
            storedProfile = pendingProfile;
            pendingProfile = null;
        }
        pendingCheckpointBinding = null;
        if (pendingSuccession != null) {
            ended = new Ended(pendingSuccession, next.index());
            pendingSuccession = null;
        }
        if (pendingDefinitions != null) {
            definitions = pendingDefinitions;
            pendingDefinitions = null;
        }
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            // Before the database: RocksDB.close frees it even under open snapshots and iterators. The state machine
            // has already ended this generation's views outside its monitor (closeViews), so this backstop finds no
            // borrower to wait for on those paths.
            compactor.close();
            pins.close();
            closed = true;
            writes.close();
            families.forEach(ColumnFamilyHandle::close);
            db.close();
            passes.close();
        }
    }
}
