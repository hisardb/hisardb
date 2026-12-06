package io.github.sefamertkaya.hisardb.point;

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
import org.rocksdb.DBOptions;
import org.rocksdb.InfoLogLevel;
import org.rocksdb.Logger;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WALRecoveryMode;

/**
 * Reads prior durable application positions while the caller owns the voter directory.
 * The prior stores provide positions only and are never reused for serving or replay.
 */
final class PointRecoveryWitness {
    private static final String GENESIS = "points";
    private static final String REPLAY_PREFIX = "points-replay-";
    private static final int FORMAT_VERSION = 1;
    private static final int STATE_BYTES = 2 * Integer.BYTES + 3 * Long.BYTES + PointCommand.IDENTITY_BYTES;
    private static final int MAX_OUTCOMES = 65_536;
    private static final byte[] STATE_KEY = ascii("point-state");
    private static final Pattern MANIFEST_POINTER = Pattern.compile("MANIFEST-[0-9]+\n");

    record Position(long term, long index) {}

    private PointRecoveryWitness() {}

    static List<Position> load(Path voterRoot, ByteString incarnation) throws IOException {
        if (!Files.isDirectory(voterRoot, NOFOLLOW_LINKS)) {
            throw new IOException("Missing or invalid voter directory");
        }
        if (incarnation == null || incarnation.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("A 16-byte incarnation is required");
        }
        RocksDB.loadLibrary();
        var positions = new ArrayList<Position>();
        readGeneration(voterRoot.resolve(GENESIS), incarnation, false, positions, false, null);
        try (var candidates = Files.newDirectoryStream(voterRoot, REPLAY_PREFIX + "*")) {
            for (Path generation : candidates) {
                readGeneration(generation, incarnation, true, positions, false, null);
            }
        }
        positions.sort(Comparator.comparingLong(Position::index));
        Position previous = null;
        for (Position position : positions) {
            if (previous != null && (position.term() < previous.term()
                    || (position.index() == previous.index() && position.term() != previous.term()))) {
                throw new IOException("Prior point generations disagree on their durable Raft positions");
            }
            previous = position;
        }
        return List.copyOf(positions);
    }

    /** Reads the durable position and validates the binding without modifying the image. Legacy images lack a binding. */
    static Position readCheckpointPosition(Path checkpoint, ByteString incarnation,
            CheckpointManifest.Identity expectedBinding) throws IOException {
        if (incarnation == null || incarnation.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("A 16-byte incarnation is required");
        }
        RocksDB.loadLibrary();
        var positions = new ArrayList<Position>();
        readGeneration(checkpoint, incarnation, false, positions, true, expectedBinding);
        if (positions.size() != 1) {
            throw new IOException("A checkpoint requires exactly one point-state marker");
        }
        return positions.getFirst();
    }

    private static void readGeneration(Path directory, ByteString incarnation, boolean replay,
            List<Position> positions, boolean checkBinding, CheckpointManifest.Identity expectedBinding)
            throws IOException {
        if (!Files.isDirectory(directory, NOFOLLOW_LINKS)) {
            throw new IOException("Missing or invalid prior point generation: " + directory.getFileName());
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
                    throw new IOException("Unexpected file type in prior point generation: " + directory.getFileName());
                }
            }
        }
        requireManifest(directory, current);
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var logger = new SilentLogger(); var options = new DBOptions();
                var familyOptions = new ColumnFamilyOptions(); var reads = new ReadOptions().setVerifyChecksums(true)) {
            options.setLogger(logger).setParanoidChecks(true).setWalRecoveryMode(WALRecoveryMode.AbsoluteConsistency);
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
                            throw new IOException("A previously written point generation has no state marker");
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
                                throw new IOException("A legacy checkpoint cannot contain an embedded binding");
                            }
                        }
                        positions.add(position);
                    }
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        } catch (RocksDBException failure) {
            throw new IOException("Could not read prior point generation: " + directory.getFileName(), failure);
        }
    }

    private static void requireManifest(Path directory, Path current) throws IOException {
        if (!Files.isRegularFile(current, NOFOLLOW_LINKS)) {
            throw new IOException("Missing or invalid CURRENT in prior point generation: " + directory.getFileName());
        }
        try (var input = Files.newInputStream(current, READ, NOFOLLOW_LINKS)) {
            String target = new String(input.readNBytes(64), StandardCharsets.US_ASCII);
            if (!MANIFEST_POINTER.matcher(target).matches() || input.read() != -1
                    || !Files.isRegularFile(directory.resolve(target.stripTrailing()), NOFOLLOW_LINKS)) {
                throw new IOException("Invalid manifest pointer in prior point generation: " + directory.getFileName());
            }
        }
    }

    private static Position decode(byte[] marker, int length, ByteString incarnation) throws IOException {
        if (length != STATE_BYTES) {
            throw new IOException("Invalid prior point-state marker length");
        }
        var fields = ByteBuffer.wrap(marker);
        if (fields.getInt() != FORMAT_VERSION) {
            throw new IOException("Unsupported prior point-state marker version");
        }
        byte[] identity = new byte[PointCommand.IDENTITY_BYTES];
        fields.get(identity);
        if (!incarnation.equals(ByteString.copyFrom(identity))) {
            throw new IOException("Prior point-state marker has a different incarnation");
        }
        long term = fields.getLong();
        long index = fields.getLong();
        long watermark = fields.getLong();
        int outcomes = fields.getInt();
        if (term <= 0 || index < 0 || watermark < -1 || watermark > PointCommand.MAX_TIMESTAMP_MILLIS
                || outcomes < 0 || outcomes > MAX_OUTCOMES || (watermark == -1 && outcomes != 0)) {
            throw new IOException("Invalid fields in prior point-state marker");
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
