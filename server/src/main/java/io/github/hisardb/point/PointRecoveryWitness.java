package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.READ;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.InfoLogLevel;
import org.rocksdb.Logger;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;
import org.rocksdb.WALRecoveryMode;

/**
 * Reads prior durable application positions while the caller owns the voter directory.
 * The prior stores provide positions only and are never reused for serving or replay.
 */
final class PointRecoveryWitness {
    private static final String GENESIS = StoreGenerations.GENESIS;
    private static final int FORMAT_VERSION = 1;
    private static final int STATE_BYTES = 2 * Integer.BYTES + 3 * Long.BYTES + PointCommand.IDENTITY_BYTES;
    private static final int MAX_OUTCOMES = 65_536;
    private static final byte[] STATE_KEY = ascii("point-state");
    private static final Pattern MANIFEST_POINTER = Pattern.compile("MANIFEST-[0-9]+\n");
    private static final System.Logger LOG = System.getLogger(PointRecoveryWitness.class.getName());

    record Position(long term, long index) {}

    private PointRecoveryWitness() {}

    /**
     * What a restart reads as witnesses: the positions of the witness ledger and of every old generation, and the
     * generations it read them from, which the restart retires once a new ledger holds their positions.
     */
    record Loaded(List<Position> positions, List<Path> generations) {
        Loaded {
            positions = List.copyOf(positions);
            generations = List.copyOf(generations);
        }
    }

    static List<Position> load(Path voterRoot, ByteString incarnation) throws IOException {
        return read(voterRoot, incarnation).positions();
    }

    /**
     * Reads the witness ledger, if present, and every old generation (ADR 0006 decisions 1 to 3). A voter directory
     * needs the ledger or its genesis generation: after the first restart retired the genesis, a missing ledger would
     * silently drop every earlier witness, so the start is refused.
     */
    static Loaded read(Path voterRoot, ByteString incarnation) throws IOException {
        if (!Files.isDirectory(voterRoot, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Missing or invalid voter directory");
        }
        if (incarnation == null || incarnation.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("A 16-byte incarnation is required");
        }
        RocksDB.loadLibrary();
        var ledger = WitnessLedger.read(voterRoot, incarnation);
        var generations = StoreGenerations.list(voterRoot);
        boolean genesis = generations.stream().anyMatch(path -> path.getFileName().toString().equals(GENESIS));
        if (ledger.isEmpty() && !genesis) {
            throw new StorageErrors.CheckFailed(
                    "The voter directory has neither a witness ledger nor its genesis generation");
        }
        var positions = new ArrayList<Position>(ledger.orElse(List.of()));
        for (Path generation : generations) {
            boolean replay = !generation.getFileName().toString().equals(GENESIS);
            readGeneration(generation, incarnation, replay, positions, false, null, null);
        }
        positions.sort(Comparator.comparingLong(Position::index));
        Position previous = null;
        for (Position position : positions) {
            if (previous != null && (position.term() < previous.term()
                    || (position.index() == previous.index() && position.term() != previous.term()))) {
                throw new StorageErrors.CheckFailed("Prior point generations disagree on their durable Raft positions");
            }
            previous = position;
        }
        return new Loaded(positions, generations);
    }

    /** Reads the durable position and validates the binding without modifying the image. Legacy images lack a binding. */
    static Position readCheckpointPosition(Path checkpoint, ByteString incarnation,
            CheckpointManifest.Identity expectedBinding) throws IOException {
        if (incarnation == null || incarnation.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("A 16-byte incarnation is required");
        }
        RocksDB.loadLibrary();
        var positions = new ArrayList<Position>();
        return readCheckpoint(checkpoint, incarnation, expectedBinding).position();
    }

    /**
     * Requires that the state in {@code data} fits its collections, before a voter takes it from another one (ADR 0016
     * decision 6). A group of a map without collections has nothing to check. Nothing is modified.
     */
    static void requireDefinitions(Path data, Ownership ownership) throws IOException {
        if (ownership == null || !ownership.numbered()) {
            return;
        }
        RocksDB.loadLibrary();
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var logger = new SilentLogger(); var options = RocksPointStore.writableOptions();
                var familyOptions = new ColumnFamilyOptions()) {
            // A few searches, so the tables are not all opened.
            options.setLogger(logger).setParanoidChecks(true).setMaxOpenFiles(16)
                    .setWalRecoveryMode(WALRecoveryMode.AbsoluteConsistency);
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor(ascii("values"), familyOptions));
            try (var db = RocksDB.openReadOnly(options, data.toString(), descriptors, handles)) {
                try {
                    Definitions.read(db, handles.getFirst()).requireCover(db, handles.get(1), ownership.group());
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        } catch (RocksDBException failure) {
            throw new IOException("Could not compare the image with its collections: " + data, failure);
        }
    }

    /** The step that ended the group, if the state in {@code data} holds it. Nothing is verified or modified. */
    static java.util.Optional<Succession> readEnd(Path data) throws IOException {
        RocksDB.loadLibrary();
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var logger = new SilentLogger(); var options = RocksPointStore.writableOptions();
                var familyOptions = new ColumnFamilyOptions()) {
            // One key is read, so the tables are not all opened.
            options.setLogger(logger).setParanoidChecks(true).setMaxOpenFiles(16)
                    .setWalRecoveryMode(WALRecoveryMode.AbsoluteConsistency);
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions));
            try (var db = RocksDB.openReadOnly(options, data.toString(), descriptors, handles)) {
                try {
                    return RocksPointStore.readEnd(db, handles.getFirst());
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        } catch (RocksDBException failure) {
            throw new IOException("Could not read the end of the group from " + data, failure);
        }
    }

    /**
     * What a read-only open of a checkpoint shows: its durable position and the whole-file checksum RocksDB recorded
     * for each table that has one, keyed by file name (ADR 0009 decision B4).
     */
    record CheckpointRead(Position position, java.util.Map<String, byte[]> fileChecksums) {}

    /** Like {@link #readCheckpointPosition}, and also collects the tables' recorded checksums from the same open. */
    static CheckpointRead readCheckpoint(Path checkpoint, ByteString incarnation,
            CheckpointManifest.Identity expectedBinding) throws IOException {
        if (incarnation == null || incarnation.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("A 16-byte incarnation is required");
        }
        RocksDB.loadLibrary();
        var positions = new ArrayList<Position>();
        var checksums = new java.util.HashMap<String, byte[]>();
        readGeneration(checkpoint, incarnation, false, positions, true, expectedBinding, checksums);
        if (positions.size() != 1) {
            throw new StorageErrors.CheckFailed("A checkpoint requires exactly one point-state marker");
        }
        return new CheckpointRead(positions.getFirst(), java.util.Map.copyOf(checksums));
    }

    private static void readGeneration(Path directory, ByteString incarnation, boolean replay,
            List<Position> positions, boolean checkBinding, CheckpointManifest.Identity expectedBinding,
            java.util.Map<String, byte[]> checksums)
            throws IOException {
        if (!Files.isDirectory(directory, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed(
                    "Missing or invalid prior point generation: " + directory.getFileName());
        }
        Path current = directory.resolve("CURRENT");
        try (var entries = Files.newDirectoryStream(directory)) {
            var files = entries.iterator();
            if (replay && !files.hasNext()) {
                // The process may have stopped between allocating the generation and opening RocksDB.
                return;
            }
            while (files.hasNext()) {
                if (!Files.isRegularFile(files.next(), NOFOLLOW_LINKS)) {
                    throw new StorageErrors.CheckFailed(
                            "Unexpected file type in prior point generation: " + directory.getFileName());
                }
            }
        }
        requireManifest(directory, current);
        try {
            readMarker(directory, incarnation, WALRecoveryMode.AbsoluteConsistency, positions, checkBinding,
                    expectedBinding, checksums);
            return;
        } catch (RocksDBException failure) {
            boolean corruption = failure.getStatus() != null && failure.getStatus().getCode() == Status.Code.Corruption;
            if (checkBinding || !corruption) {
                throw new IOException("Could not read prior point generation: " + directory.getFileName(), failure);
            }
            // ADR 0006 decision 3, amended by ADR 0010 decision 4: the strict read also refuses the unsynced tail that a
            // crash or a power loss leaves, in any WAL file not yet synced. Accept the generation only if every WAL
            // file is intact up to the synced size its MANIFEST records.
            WalFraming.Verdict verdict;
            try {
                verdict = WalFraming.check(directory);
            } catch (IOException unreadable) {
                unreadable.addSuppressed(failure);
                throw new IOException("Could not read prior point generation: " + directory.getFileName(), unreadable);
            }
            if (!(verdict instanceof WalFraming.Verdict.Prefix tail)) {
                throw new IOException("Could not read prior point generation: " + directory.getFileName()
                        + " (WAL framing: " + verdict + ")", failure);
            }
            int before = positions.size();
            try {
                readMarker(directory, incarnation, WALRecoveryMode.PointInTimeRecovery, positions, false, null, null);
            } catch (RocksDBException fallback) {
                fallback.addSuppressed(failure);
                throw new IOException("Could not read prior point generation: " + directory.getFileName(), fallback);
            }
            String accepted = positions.size() > before ? positions.getLast().term() + ":" + positions.getLast().index()
                    : "none";
            LOG.log(System.Logger.Level.WARNING, "Point generation " + directory.getFileName() + " has an unsynced WAL tail"
                    + " in " + tail.file().getFileName() + " from offset " + tail.offset() + " of " + tail.length()
                    + " bytes; its witness is the last intact position, " + accepted + " (" + failure.getMessage() + ")");
        }
    }

    private static void readMarker(Path directory, ByteString incarnation, WALRecoveryMode mode, List<Position> positions,
            boolean checkBinding, CheckpointManifest.Identity expectedBinding, java.util.Map<String, byte[]> checksums)
            throws IOException, RocksDBException {
        var handles = new ArrayList<ColumnFamilyHandle>();
        // The store's options: a read-only open of a MANIFEST that tracks WALs crashes RocksDB 9.10.0 when tracking is
        // off (DBImpl::Recover clears the tracked WALs through a null recovery context).
        try (var logger = new SilentLogger(); var options = RocksPointStore.writableOptions();
                var familyOptions = new ColumnFamilyOptions(); var reads = new ReadOptions().setVerifyChecksums(true)) {
            options.setLogger(logger).setParanoidChecks(true).setWalRecoveryMode(mode);
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor(ascii("values"), familyOptions),
                    new ColumnFamilyDescriptor(ascii("outcomes"), familyOptions),
                    new ColumnFamilyDescriptor(ascii("expiry"), familyOptions));
            try (var db = RocksDB.openReadOnly(options, directory.toString(), descriptors, handles)) {
                try {
                    byte[] marker = new byte[STATE_BYTES];
                    int length = db.get(handles.getFirst(), reads, STATE_KEY, marker);
                    if (length == RocksDB.NOT_FOUND) {
                        if (db.getLatestSequenceNumber() != 0) {
                            throw new StorageErrors.CheckFailed(
                                    "A previously written point generation has no state marker");
                        }
                    } else {
                        Position position = decode(marker, length, incarnation);
                        if (checkBinding) {
                            byte[] binding = new byte[CheckpointBinding.ENCODED_BYTES];
                            int bindingLength = db.get(handles.getFirst(), reads, CheckpointBinding.KEY, binding);
                            if (expectedBinding != null) {
                                CheckpointBinding.requireMatches(binding, bindingLength, expectedBinding,
                                        position.index());
                            } else if (bindingLength != RocksDB.NOT_FOUND) {
                                throw new StorageErrors.CheckFailed(
                                        "A legacy checkpoint cannot contain an embedded binding");
                            }
                        }
                        positions.add(position);
                        if (checksums != null) {
                            for (var file : db.getLiveFilesMetaData()) {
                                byte[] checksum = file.fileChecksum();
                                if (checksum != null && checksum.length > 0) {
                                    String name = file.fileName();
                                    checksums.put(name.startsWith("/") ? name.substring(1) : name, checksum);
                                }
                            }
                        }
                    }
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }
    }

    private static void requireManifest(Path directory, Path current) throws IOException {
        if (!Files.isRegularFile(current, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed(
                    "Missing or invalid CURRENT in prior point generation: " + directory.getFileName());
        }
        try (var input = Files.newInputStream(current, READ, NOFOLLOW_LINKS)) {
            String target = new String(input.readNBytes(64), StandardCharsets.US_ASCII);
            if (!MANIFEST_POINTER.matcher(target).matches() || input.read() != -1
                    || !Files.isRegularFile(directory.resolve(target.stripTrailing()), NOFOLLOW_LINKS)) {
                throw new StorageErrors.CheckFailed(
                        "Invalid manifest pointer in prior point generation: " + directory.getFileName());
            }
        }
    }

    private static Position decode(byte[] marker, int length, ByteString incarnation) throws IOException {
        if (length != STATE_BYTES) {
            throw new StorageErrors.CheckFailed("Invalid prior point-state marker length");
        }
        var fields = ByteBuffer.wrap(marker);
        if (fields.getInt() != FORMAT_VERSION) {
            throw new StorageErrors.CheckFailed("Unsupported prior point-state marker version");
        }
        byte[] identity = new byte[PointCommand.IDENTITY_BYTES];
        fields.get(identity);
        if (!incarnation.equals(ByteString.copyFrom(identity))) {
            throw new StorageErrors.CheckFailed("Prior point-state marker has a different incarnation");
        }
        long term = fields.getLong();
        long index = fields.getLong();
        long watermark = fields.getLong();
        int outcomes = fields.getInt();
        if (term <= 0 || index < 0 || watermark < -1 || watermark > PointCommand.MAX_TIMESTAMP_MILLIS
                || outcomes < 0 || outcomes > MAX_OUTCOMES || (watermark == -1 && outcomes != 0)) {
            throw new StorageErrors.CheckFailed("Invalid fields in prior point-state marker");
        }
        return new Position(term, index);
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    // Defensive: keeps native diagnostics out of the directory. A reviewer could not reproduce LOG creation by a
    // read-only open on RocksDB 9.10.0 on macOS, so this is not known to be required.
    private static final class SilentLogger extends Logger {
        SilentLogger() {
            super(InfoLogLevel.ERROR_LEVEL);
        }

        @Override
        protected void log(InfoLogLevel level, String message) {
            // Native errors are returned to the open or read caller.
        }
    }
}
