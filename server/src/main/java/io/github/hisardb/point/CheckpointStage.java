package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.CheckpointManifest.FileEntry;
import io.github.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;

/**
 * Builds and validates an unpublished checkpoint stage. A stage is a directory holding the RocksDB checkpoint and a
 * manifest. The manifest is written last, so a directory without a valid manifest is never eligible. This class does
 * not publish a stage or make it a recovery base.
 */
final class CheckpointStage {
    static final String DATA = "checkpoint";
    static final String MANIFEST = "manifest";
    private static final int MAX_MANIFEST_BYTES = 1 << 20;
    private static final int READ_BUFFER_BYTES = 64 * 1024;
    private static final Pattern STAGE_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");

    /**
     * A stage whose files, manifest and embedded marker agreed at the time of verification. The {@code stamps} are those
     * of the files when they were read.
     */
    record Staged(Path directory, CheckpointManifest manifest, Map<String, Stamp> stamps) {
        Staged {
            stamps = Map.copyOf(stamps);
        }

        Path data() {
            return directory.resolve(DATA);
        }
    }

    /** A file's identity, size and modification time, which a metadata fence compares (ADR 0009 decision B2). */
    record Stamp(Object fileKey, long size, FileTime modified) {}

    /** A RocksDB checkpoint of the applied prefix in a new stage, not yet hashed or sealed by a manifest. */
    record Captured(Path directory, PointRecoveryWitness.Position position) {}

    /**
     * A stage whose manifest was written from one read of each new file and the reused digests of shared tables. The
     * stamps are what the fences compare until publication. {@code hashedBytes} were read, {@code reusedBytes} were not.
     * {@code readAt} has the time ({@link System#nanoTime}) at which the read of each new file began.
     */
    record Sealed(Path directory, CheckpointManifest manifest, Map<String, Stamp> stamps, long hashedBytes,
            long reusedBytes, Map<String, Long> readAt) {
        Sealed {
            stamps = Map.copyOf(stamps);
            readAt = Map.copyOf(readAt);
        }
    }

    /** A sealing that stopped because its owner asked it to, for example an install. Nothing failed. */
    static final class Cancelled extends IOException implements StorageErrors.Classified {
        Cancelled() {
            super("Checkpoint sealing was cancelled");
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }
    }

    /** Observes which files a sealing reads, so tests can show that a shared table is not read. */
    @FunctionalInterface
    interface ReadObserver {
        ReadObserver NONE = name -> {};

        void reading(String name) throws IOException;
    }

    private CheckpointStage() {}

    /**
     * Creates the RocksDB checkpoint of the store's applied prefix in {@code stagingRoot/name}. The store monitor keeps
     * application out only for this call. Nothing is hashed or synced yet. On failure the partial stage is removed.
     */
    static Captured capture(RocksPointStore store, Path stagingRoot, String name) throws IOException {
        if (!STAGE_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid stage name");
        }
        if (!Files.isDirectory(stagingRoot, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Missing or invalid staging directory");
        }
        Path stage = stagingRoot.resolve(name);
        Files.createDirectory(stage);
        try {
            return new Captured(stage, store.checkpointTo(stage.resolve(DATA)));
        } catch (IOException | RuntimeException | Error failure) {
            try {
                deleteTree(stage);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Hashes, syncs and seals a captured stage with one read of each file that is not shared with {@code reference}
     * (ADR 0009 decision B). A {@code *.sst} file that is the same inode, with the same size, as a file of the pinned
     * published image {@code reference} takes that file's digest from its manifest without being read. Every other file
     * is read once for SHA-256 and CRC32C, with its stamp taken before and after the read, and then synced. A table
     * whose CRC32C differs from the value RocksDB recorded when it wrote the table fails with {@link
     * StorageErrors.Damaged}. After the read-only open that checks the position marker, every file must still match its
     * stamp. The manifest is written last. The caller keeps {@code reference} pinned until the stage is published or
     * dropped, and removes the stage after a failure.
     */
    static Sealed seal(Captured captured, Path stagingRoot, Identity identity, long maxBytes,
            CheckpointPublisher.Published reference, java.util.function.BooleanSupplier cancelled,
            ReadObserver observer) throws IOException {
        if (maxBytes < 1) {
            throw new IllegalArgumentException("Invalid size limit");
        }
        Path stage = captured.directory();
        Path data = stage.resolve(DATA);
        List<String> sorted = names(data).stream().sorted(Comparator.naturalOrder()).toList();
        long total = 0;
        for (String name : sorted) {
            Path file = data.resolve(name);
            requireRegular(file);
            total += Files.size(file);
        }
        if (total > maxBytes || sorted.size() > CheckpointManifest.MAX_FILES) {
            throw new StorageErrors.CheckFailed("Checkpoint exceeds its file or size limit");
        }
        if (sorted.isEmpty()) {
            throw new StorageErrors.CheckFailed("Checkpoint contains no files");
        }
        Map<String, FileEntry> shared = new HashMap<>();
        if (reference != null) {
            for (FileEntry entry : reference.manifest().files()) {
                shared.put(entry.name(), entry);
            }
        }
        var files = new ArrayList<FileEntry>();
        var stamps = new HashMap<String, Stamp>();
        var crcs = new HashMap<String, Integer>();
        var readAt = new HashMap<String, Long>();
        long hashed = 0;
        long reused = 0;
        for (String name : sorted) {
            if (cancelled.getAsBoolean()) {
                throw new Cancelled();
            }
            Path file = data.resolve(name);
            Stamp before = stamp(file);
            FileEntry previous = name.endsWith(".sst") ? shared.get(name) : null;
            if (previous != null && before.fileKey() != null && previous.length() == before.size()
                    && Files.isSameFile(file, reference.data().resolve(name))) {
                files.add(previous);
                stamps.put(name, before);
                reused += before.size();
                continue;
            }
            observer.reading(name);
            readAt.put(name, System.nanoTime());
            var sums = sums(file, before.size());
            if (!before.equals(stamp(file))) {
                throw new StorageErrors.CheckFailed("Checkpoint file changed while it was hashed: " + name);
            }
            force(file);
            try {
                files.add(new FileEntry(name, before.size(), ByteString.copyFrom(sums.sha256())));
            } catch (IllegalArgumentException e) {
                throw new StorageErrors.CheckFailed("Unexpected checkpoint file name: " + name, e);
            }
            stamps.put(name, before);
            crcs.put(name, sums.crc32c());
            hashed += before.size();
        }
        force(data);
        var read = PointRecoveryWitness.readCheckpoint(data, identity.incarnation(), identity);
        if (read.position().term() != captured.position().term()
                || read.position().index() != captured.position().index()) {
            throw new StorageErrors.CheckFailed("The embedded point-state marker differs from the captured position");
        }
        for (var crc : crcs.entrySet()) {
            byte[] recorded = read.fileChecksums().get(crc.getKey());
            // RocksDB's FileChecksumGenCrc32c stores the standard CRC32C as four big-endian bytes.
            if (recorded != null && (recorded.length != Integer.BYTES
                    || ByteBuffer.wrap(recorded).getInt() != crc.getValue())) {
                throw new StorageErrors.Damaged("Checkpoint table " + crc.getKey()
                        + " differs from the checksum RocksDB recorded when it wrote it");
            }
        }
        requireStamps(data, stamps, "Opening the checkpoint changed its files");
        var manifest = CheckpointManifest.current(identity, captured.position().term(), captured.position().index(),
                files);
        try (var out = FileChannel.open(stage.resolve(MANIFEST), CREATE_NEW, WRITE)) {
            ByteBuffer encoded = ByteBuffer.wrap(manifest.encode());
            while (encoded.hasRemaining()) {
                out.write(encoded);
            }
            out.force(true);
        }
        force(stage);
        force(stagingRoot);
        return new Sealed(stage, manifest, stamps, hashed, reused, readAt);
    }

    /**
     * The metadata fence of a sealed stage or of the image it became (ADR 0009 decision B2): exactly the data directory
     * and the manifest, the manifest the sealing wrote, and every file with the stamp it had when it was hashed or
     * matched. It reads no table.
     */
    static void checkSealed(Path stage, Identity identity, Sealed sealed) throws IOException {
        checkStamps(stage, identity, sealed.manifest(), sealed.stamps());
    }

    /** The same for an image whose files were read, or matched, when they had these stamps. */
    static void checkStamps(Path stage, Identity identity, CheckpointManifest manifest, Map<String, Stamp> stamps)
            throws IOException {
        requireDirectory(stage);
        if (!names(stage).equals(Set.of(DATA, MANIFEST))) {
            throw new StorageErrors.CheckFailed("A checkpoint stage requires exactly a data directory and a manifest");
        }
        if (!readManifest(stage, identity).equals(manifest)) {
            throw new StorageErrors.CheckFailed("The stage's manifest differs from the one it was sealed with");
        }
        Path data = stage.resolve(DATA);
        requireDirectory(data);
        requireStamps(data, stamps, "A checkpoint file changed after it was hashed");
    }

    private static void requireStamps(Path data, Map<String, Stamp> stamps, String message) throws IOException {
        if (!names(data).equals(stamps.keySet())) {
            throw new StorageErrors.CheckFailed(message);
        }
        for (var entry : stamps.entrySet()) {
            Path file = data.resolve(entry.getKey());
            requireRegular(file);
            if (!entry.getValue().equals(stamp(file))) {
                throw new StorageErrors.CheckFailed(message + ": " + entry.getKey());
            }
        }
    }

    private static Stamp stamp(Path file) throws IOException {
        var attributes = Files.readAttributes(file, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isRegularFile()) {
            throw new StorageErrors.CheckFailed("Expected a regular file that is not a link: " + file.getFileName());
        }
        return new Stamp(attributes.fileKey(), attributes.size(), attributes.lastModifiedTime());
    }

    private record Sums(byte[] sha256, int crc32c) {}

    private static Sums sums(Path file, long expectedLength) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", e);
        }
        var crc = new CRC32C();
        long read = 0;
        try (InputStream in = Files.newInputStream(file, READ, NOFOLLOW_LINKS)) {
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                digest.update(buffer, 0, n);
                crc.update(buffer, 0, n);
                read += n;
            }
        }
        if (read != expectedLength) {
            throw new StorageErrors.CheckFailed("Checkpoint file changed while it was hashed: " + file.getFileName());
        }
        return new Sums(digest.digest(), (int) crc.getValue());
    }

    /**
     * Captures the store's applied prefix into {@code stagingRoot/name}. The store accepts no applied entries while
     * RocksDB creates the checkpoint. Hashing, syncing and verification run afterward against the immutable image.
     * On any failure the partial stage is removed and the live store is left as it was.
     */
    static Staged stage(RocksPointStore store, Path stagingRoot, String name, Identity identity, long maxBytes)
            throws IOException {
        if (!STAGE_NAME.matcher(name).matches() || maxBytes < 1) {
            throw new IllegalArgumentException("Invalid stage name or size limit");
        }
        if (!Files.isDirectory(stagingRoot, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Missing or invalid staging directory");
        }
        Path stage = stagingRoot.resolve(name);
        Files.createDirectory(stage);
        try {
            PointRecoveryWitness.Position captured = store.checkpointTo(stage.resolve(DATA));
            List<FileEntry> files = inventory(stage.resolve(DATA), maxBytes, () -> false).files();
            for (FileEntry file : files) {
                force(stage.resolve(DATA).resolve(file.name()));
            }
            force(stage.resolve(DATA));
            var manifest = CheckpointManifest.current(identity, captured.term(), captured.index(), files);
            try (var out = FileChannel.open(stage.resolve(MANIFEST), CREATE_NEW, WRITE)) {
                ByteBuffer encoded = ByteBuffer.wrap(manifest.encode());
                while (encoded.hasRemaining()) {
                    out.write(encoded);
                }
                out.force(true);
            }
            force(stage);
            force(stagingRoot);
            Staged verified = verify(stage, identity, maxBytes);
            if (!verified.manifest().equals(manifest)) {
                throw new StorageErrors.CheckFailed("Staged checkpoint differs from the captured manifest");
            }
            return verified;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                deleteTree(stage);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Validates a stage against the identity this node expects. It checks the manifest digest, formats, inventory and
     * every file hash before opening the checkpoint, then requires the embedded marker to equal the manifest position
     * and compares the stamps of the files, which shows that opening them changed nothing. So every file is read once.
     * The manifest's total size and the hashed bytes are bounded by {@code maxBytes}. The result describes the stage only
     * at the time of verification.
     */
    static Staged verify(Path stage, Identity expected, long maxBytes) throws IOException {
        return verify(stage, expected, maxBytes, () -> false);
    }

    /** {@code givenUp} is asked before each file, because reading a large image takes long. */
    static Staged verify(Path stage, Identity expected, long maxBytes, BooleanSupplier givenUp) throws IOException {
        return verifyPublished(stage, expected, null, maxBytes, givenUp);
    }

    /** A pointer-owning caller may supply the exact legacy identity for an already published image. */
    static Staged verifyPublished(Path stage, Identity expected, Identity legacy, long maxBytes) throws IOException {
        return verifyPublished(stage, expected, legacy, maxBytes, () -> false);
    }

    private static Staged verifyPublished(Path stage, Identity expected, Identity legacy, long maxBytes,
            BooleanSupplier givenUp) throws IOException {
        requireDirectory(stage);
        Set<String> entries = names(stage);
        if (!entries.equals(Set.of(DATA, MANIFEST))) {
            throw new StorageErrors.BaseDamaged("A checkpoint stage requires exactly a data directory and a manifest");
        }
        CheckpointManifest manifest = readManifest(stage, expected, legacy);
        if (manifest.totalBytes() > maxBytes) {
            throw new StorageErrors.CheckFailed("Checkpoint manifest exceeds the size limit");
        }
        Path data = stage.resolve(DATA);
        requireDirectory(data);
        var actual = inventory(data, maxBytes, givenUp);
        if (!actual.files().equals(manifest.files())) {
            var damaged = new HashMap<String, Stamp>();
            for (FileEntry file : actual.files()) {
                if (!manifest.files().contains(file)) {
                    damaged.put(file.name(), actual.stamps().get(file.name()));
                }
            }
            throw new StorageErrors.BaseDamaged("Checkpoint files differ from the manifest inventory: "
                    + differing(actual.files(), manifest.files()), damaged);
        }
        var position = PointRecoveryWitness.readCheckpointPosition(data, expected.incarnation(),
                manifest.isLegacy() ? null : expected);
        if (position.term() != manifest.term() || position.index() != manifest.index()) {
            throw new StorageErrors.CheckFailed("Manifest position disagrees with the embedded point-state marker");
        }
        requireStamps(data, actual.stamps(), "Opening the checkpoint changed its files");
        return new Staged(stage, manifest, actual.stamps());
    }

    /** Names the files whose entries differ between two inventories, at most eight, for an operator's message. */
    private static String differing(List<FileEntry> actual, List<FileEntry> expected) {
        var names = new java.util.TreeSet<String>();
        var actualSet = Set.copyOf(actual);
        var expectedSet = Set.copyOf(expected);
        actual.stream().filter(entry -> !expectedSet.contains(entry)).forEach(entry -> names.add(entry.name()));
        expected.stream().filter(entry -> !actualSet.contains(entry)).forEach(entry -> names.add(entry.name()));
        var shown = names.stream().limit(8).toList();
        return String.join(", ", shown) + (names.size() > shown.size() ? " and " + (names.size() - shown.size())
                + " more" : "");
    }

    /**
     * Reads and checks only the manifest of a stage: its digest, identity and supported formats. This is the cheap
     * pre-check before any file is hashed. It proves nothing about the files.
     */
    static CheckpointManifest readManifest(Path stage, Identity expected) throws IOException {
        return readManifest(stage, expected, null);
    }

    private static CheckpointManifest readManifest(Path stage, Identity expected, Identity legacy) throws IOException {
        Path manifestPath = stage.resolve(MANIFEST);
        requireRegular(manifestPath);
        if (Files.size(manifestPath) > MAX_MANIFEST_BYTES) {
            throw new StorageErrors.CheckFailed("Checkpoint manifest is too large");
        }
        CheckpointManifest manifest = CheckpointManifest.decode(Files.readAllBytes(manifestPath));
        if (manifest.isLegacy() && legacy == null) {
            throw new StorageErrors.CheckFailed("Legacy checkpoint manifests require an existing published pointer");
        }
        if (!manifest.identity().equals(manifest.isLegacy() ? legacy : expected)) {
            throw new StorageErrors.CheckFailed(
                    "Checkpoint belongs to a different group, incarnation or voter configuration");
        }
        if (manifest.stateFormat() != RocksPointStore.FORMAT_VERSION
                || (manifest.commandVersion() != PointCommandCodec.VERSION
                        // An earlier build's base: same image layout, no profile key, so both switches count off.
                        && manifest.commandVersion() != PointCommandCodec.VERSION_WITHOUT_PROFILE)
                || !CheckpointManifest.BYTEWISE_COMPARATOR.equals(manifest.comparator())) {
            throw new StorageErrors.CheckFailed("Unsupported checkpoint state format, command version or comparator");
        }
        if (!manifest.isLegacy()
                && manifest.configurationIndex() != CheckpointManifest.FIXED_CONFIGURATION_INDEX) {
            throw new StorageErrors.CheckFailed("Unsupported checkpoint configuration index");
        }
        return manifest;
    }

    /** Forces every file of a checkpoint image, its data directory and the image directory itself. */
    static void syncImage(Path image) throws IOException {
        syncImage(image, () -> false);
    }

    /** {@code givenUp} is asked before each file. */
    static void syncImage(Path image, BooleanSupplier givenUp) throws IOException {
        Path data = image.resolve(DATA);
        for (String name : names(data)) {
            requireWanted(givenUp);
            force(data.resolve(name));
        }
        force(data);
        force(image.resolve(MANIFEST));
        force(image);
    }

    /** Removes a stage without following links. Callers use it only for unpublished stages. */
    static void deleteTree(Path directory) throws IOException {
        if (!Files.exists(directory, NOFOLLOW_LINKS)) {
            return;
        }
        Files.walkFileTree(directory, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException failure) throws IOException {
                if (failure != null) {
                    throw failure;
                }
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static void requireWanted(BooleanSupplier givenUp) throws IOException {
        if (givenUp.getAsBoolean()) {
            throw new RatisPointNode.UnavailableException("The image is not wanted any more");
        }
    }

    private record Inventory(List<FileEntry> files, Map<String, Stamp> stamps) {}

    private static Inventory inventory(Path data, long maxBytes, BooleanSupplier givenUp) throws IOException {
        List<String> sorted = names(data).stream().sorted(Comparator.naturalOrder()).toList();
        // Check the limits from the sizes alone first, so an oversized checkpoint fails before any file is hashed.
        long total = 0;
        int count = 0;
        for (String name : sorted) {
            try {
                total += stamp(data.resolve(name)).size();
            } catch (IOException failed) {
                if (StorageErrors.isIoError(failed)) {
                    throw new StorageErrors.Unreadable(name, null, failed);
                }
                throw failed;
            }
            if (total > maxBytes || count++ == CheckpointManifest.MAX_FILES) {
                throw new StorageErrors.CheckFailed("Checkpoint exceeds its file or size limit");
            }
        }
        var files = new ArrayList<FileEntry>();
        var stamps = new HashMap<String, Stamp>();
        total = 0;
        for (String name : sorted) {
            requireWanted(givenUp);
            Path file = data.resolve(name);
            Stamp before = null;
            try {
                before = stamp(file);
                long length = before.size();
                total += length;
                if (total > maxBytes || files.size() == CheckpointManifest.MAX_FILES) {
                    throw new StorageErrors.CheckFailed("Checkpoint exceeds its file or size limit");
                }
                files.add(new FileEntry(name, length, ByteString.copyFrom(digest(file, length))));
                if (!before.equals(stamp(file))) {
                    throw new StorageErrors.CheckFailed("Checkpoint file changed while it was hashed: " + name);
                }
            } catch (IllegalArgumentException e) {
                throw new StorageErrors.CheckFailed("Unexpected checkpoint file name: " + name, e);
            } catch (IOException failed) {
                if (StorageErrors.isIoError(failed)) {
                    throw new StorageErrors.Unreadable(name, before, failed);
                }
                throw failed;
            }
            stamps.put(name, before);
        }
        if (files.isEmpty()) {
            throw new StorageErrors.CheckFailed("Checkpoint contains no files");
        }
        return new Inventory(files, stamps);
    }

    private static Set<String> names(Path directory) throws IOException {
        try (var entries = Files.newDirectoryStream(directory)) {
            var names = new java.util.TreeSet<String>();
            for (Path entry : entries) {
                names.add(entry.getFileName().toString());
            }
            return names;
        }
    }

    private static byte[] digest(Path file, long expectedLength) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", e);
        }
        long read = 0;
        try (InputStream in = Files.newInputStream(file, READ, NOFOLLOW_LINKS)) {
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                digest.update(buffer, 0, n);
                read += n;
            }
        }
        if (read != expectedLength) {
            throw new StorageErrors.CheckFailed("Checkpoint file changed while it was hashed: " + file.getFileName());
        }
        return digest.digest();
    }

    private static void requireDirectory(Path path) throws IOException {
        if (!Files.isDirectory(path, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Expected a directory that is not a link: " + path.getFileName());
        }
    }

    private static void requireRegular(Path path) throws IOException {
        if (!Files.isRegularFile(path, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Expected a regular file that is not a link: " + path.getFileName());
        }
    }

    private static void force(Path path) throws IOException {
        try (var channel = FileChannel.open(path, READ)) {
            channel.force(true);
        }
    }
}
