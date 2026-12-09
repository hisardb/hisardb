package io.github.sefamertkaya.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.FileEntry;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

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

    /** A stage whose files, manifest and embedded marker agreed at the time of verification. */
    record Staged(Path directory, CheckpointManifest manifest) {
        Path data() {
            return directory.resolve(DATA);
        }
    }

    private CheckpointStage() {}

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
            List<FileEntry> files = inventory(stage.resolve(DATA), maxBytes);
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
     * and re-hashes the files to show that opening them changed nothing. The manifest's total size and the hashed bytes
     * are bounded by {@code maxBytes}. The result describes the stage only at the time of verification.
     */
    static Staged verify(Path stage, Identity expected, long maxBytes) throws IOException {
        return verifyPublished(stage, expected, null, maxBytes);
    }

    /** A pointer-owning caller may supply the exact legacy identity for an already published image. */
    static Staged verifyPublished(Path stage, Identity expected, Identity legacy, long maxBytes) throws IOException {
        requireDirectory(stage);
        Set<String> entries = names(stage);
        if (!entries.equals(Set.of(DATA, MANIFEST))) {
            throw new StorageErrors.CheckFailed("A checkpoint stage requires exactly a data directory and a manifest");
        }
        CheckpointManifest manifest = readManifest(stage, expected, legacy);
        if (manifest.totalBytes() > maxBytes) {
            throw new StorageErrors.CheckFailed("Checkpoint manifest exceeds the size limit");
        }
        Path data = stage.resolve(DATA);
        requireDirectory(data);
        List<FileEntry> actual = inventory(data, maxBytes);
        if (!actual.equals(manifest.files())) {
            throw new StorageErrors.CheckFailed("Checkpoint files differ from the manifest inventory");
        }
        var position = PointRecoveryWitness.readCheckpointPosition(data, expected.incarnation(),
                manifest.isLegacy() ? null : expected);
        if (position.term() != manifest.term() || position.index() != manifest.index()) {
            throw new StorageErrors.CheckFailed("Manifest position disagrees with the embedded point-state marker");
        }
        if (!inventory(data, maxBytes).equals(manifest.files())) {
            throw new StorageErrors.CheckFailed("Opening the checkpoint changed its files");
        }
        return new Staged(stage, manifest);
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
        Path data = image.resolve(DATA);
        for (String name : names(data)) {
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

    private static List<FileEntry> inventory(Path data, long maxBytes) throws IOException {
        List<String> sorted = names(data).stream().sorted(Comparator.naturalOrder()).toList();
        // Check the limits from the sizes alone first, so an oversized checkpoint fails before any file is hashed.
        long total = 0;
        int count = 0;
        for (String name : sorted) {
            Path file = data.resolve(name);
            requireRegular(file);
            total += Files.size(file);
            if (total > maxBytes || count++ == CheckpointManifest.MAX_FILES) {
                throw new StorageErrors.CheckFailed("Checkpoint exceeds its file or size limit");
            }
        }
        var files = new ArrayList<FileEntry>();
        total = 0;
        for (String name : sorted) {
            Path file = data.resolve(name);
            requireRegular(file);
            long length = Files.size(file);
            total += length;
            if (total > maxBytes || files.size() == CheckpointManifest.MAX_FILES) {
                throw new StorageErrors.CheckFailed("Checkpoint exceeds its file or size limit");
            }
            try {
                files.add(new FileEntry(name, length, ByteString.copyFrom(digest(file, length))));
            } catch (IllegalArgumentException e) {
                throw new StorageErrors.CheckFailed("Unexpected checkpoint file name: " + name, e);
            }
        }
        if (files.isEmpty()) {
            throw new StorageErrors.CheckFailed("Checkpoint contains no files");
        }
        return files;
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
