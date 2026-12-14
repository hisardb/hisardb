package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointResult.Ack.OK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** ADR 0009 decision B: one read per new file, reused digests of shared tables, metadata fences and CRC32C. */
class CheckpointSealTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString GROUP = hex("0102030405060708090a0b0c0d0e0f10");
    private static final ByteString VOTERS = ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {1}));
    private static final Identity IDENTITY = new Identity(GROUP, INCARNATION, VOTERS);
    private static final long TIME = 10_000;
    private static final long LIMIT = 64L << 20;

    @TempDir
    Path temp;

    private RocksPointStore store;
    private CheckpointPublisher publisher;
    private long index;
    private int stages;

    @BeforeEach
    void open() throws Exception {
        store = RocksPointStore.create(temp.resolve("live"), INCARNATION);
        store.bindCheckpointIdentity(IDENTITY);
        store.advance(1, 0);
        assertEquals(OK, store.apply(1, ++index, new PointCommand.Bootstrap(INCARNATION, TIME)));
        publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT);
    }

    @AfterEach
    void close() throws Exception {
        publisher.close();
        store.close();
    }

    @Test
    void aSecondCheckpointReadsOnlyTheFilesItDoesNotShareWithThePublishedImage() throws Exception {
        write(20);
        var first = publishOnce(new ArrayList<>());
        assertEquals(0, first.sealed().reusedBytes(), "nothing to reuse before the first base");

        write(20);
        var reads = new ArrayList<String>();
        // Keep the first image while comparing inodes: a publication prunes the image it supersedes.
        var keep = publisher.pin();
        var second = publishOnce(reads);
        var shared = sharedTables(first.published(), second.published());
        keep.close();
        assertFalse(shared.isEmpty(), "the second image shares the first image's tables");
        for (String name : shared) {
            assertFalse(reads.contains(name), "a shared table is not read: " + name);
        }
        assertTrue(reads.stream().anyMatch(name -> name.startsWith("MANIFEST-")), "copied metadata is read");
        assertTrue(second.sealed().reusedBytes() > 0);
        assertTrue(second.sealed().hashedBytes() > 0);
        // The reused digests are those of the bytes: the full verification, which every use runs, accepts the image.
        CheckpointStage.verify(second.published().directory(), IDENTITY, LIMIT);
    }

    @Test
    void aTableCopiedInsteadOfLinkedIsReadAgain() throws Exception {
        write(20);
        var first = publishOnce(new ArrayList<>());
        write(20);
        var captured = capture();
        var shared = sharedTables(first.published(), captured.directory().resolve(CheckpointStage.DATA));
        String table = shared.first();
        Path file = captured.directory().resolve(CheckpointStage.DATA).resolve(table);
        Path copy = file.resolveSibling(table + ".copy");
        Files.copy(file, copy);
        Files.move(copy, file, StandardCopyOption.REPLACE_EXISTING);

        var reads = new ArrayList<String>();
        try (var pin = publisher.pin()) {
            CheckpointStage.seal(captured, publisher.stagingDirectory(), IDENTITY, LIMIT, pin.published(), () -> false,
                    reads::add);
        }
        assertTrue(reads.contains(table), "a table with another inode is hashed");
    }

    @Test
    void aSharedTableDamagedAfterItsPublicationIsCaughtAtTheNextUseNotRecertified() throws Exception {
        write(20);
        var first = publishOnce(new ArrayList<>());
        write(20);
        var captured = capture();
        // Damage a shared inode as the device would: same size, the modification time put back.
        // The largest shared table holds values, which the marker read does not touch; RocksDB's own block checksums
        // would catch damage in the table the marker read opens.
        String table = sharedTables(first.published(), captured.directory().resolve(CheckpointStage.DATA)).stream()
                .max((a, b) -> Long.compare(size(first.published().data().resolve(a)),
                        size(first.published().data().resolve(b)))).orElseThrow();
        Path image = first.published().data().resolve(table);
        FileTime modified = Files.getLastModifiedTime(image);
        byte[] bytes = Files.readAllBytes(image);
        bytes[bytes.length / 2] ^= 0x01;
        Files.write(image, bytes);
        Files.setLastModifiedTime(image, modified);

        var second = sealAndPublish(captured, new ArrayList<>());
        var failure = assertThrows(IOException.class,
                () -> CheckpointStage.verify(second.published().directory(), IDENTITY, LIMIT));
        assertTrue(failure.getMessage().contains("differ from the manifest"), failure.getMessage());
    }

    @Test
    void aFileChangedAfterItWasHashedFailsThePublicationClosed() throws Exception {
        write(20);
        var sealed = sealOnly();
        Path manifestFile = metadataFile(sealed.directory());
        Files.write(manifestFile, new byte[] {1}, java.nio.file.StandardOpenOption.APPEND);
        var failure = assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), sealed));
        assertTrue(failure.getMessage().contains("changed after it was hashed"), failure.getMessage());
        assertTrue(publisher.current().isEmpty());

        var touched = sealOnly();
        Path file = metadataFile(touched.directory());
        Files.setLastModifiedTime(file, FileTime.fromMillis(Files.getLastModifiedTime(file).toMillis() + 5_000));
        assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), touched));

        var extra = sealOnly();
        Files.writeString(extra.directory().resolve(CheckpointStage.DATA).resolve("stray.sst"), "x");
        assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), extra));
        assertTrue(publisher.current().isEmpty());
    }

    @Test
    void aNewTableThatDiffersFromRocksDbsRecordedChecksumIsDamage() throws Exception {
        write(20);
        var captured = capture();
        Path table;
        try (Stream<Path> files = Files.list(captured.directory().resolve(CheckpointStage.DATA))) {
            table = files.filter(path -> path.getFileName().toString().endsWith(".sst"))
                    .max((a, b) -> Long.compare(size(a), size(b))).orElseThrow();
        }
        FileTime modified = Files.getLastModifiedTime(table);
        byte[] bytes = Files.readAllBytes(table);
        bytes[bytes.length / 3] ^= 0x01;
        Files.write(table, bytes);
        Files.setLastModifiedTime(table, modified);
        var failure = assertThrows(IOException.class, () -> CheckpointStage.seal(captured, publisher.stagingDirectory(),
                IDENTITY, LIMIT, null, () -> false, CheckpointStage.ReadObserver.NONE));
        assertInstanceOf(StorageErrors.Damaged.class, failure, failure.toString());
        assertTrue(StorageErrors.isDamaged(failure));
    }

    @Test
    void theReadOnlyOpenReportsRocksDbsChecksumsForNewTables() throws Exception {
        write(5);
        var captured = capture();
        var read = PointRecoveryWitness.readCheckpoint(captured.directory().resolve(CheckpointStage.DATA), INCARNATION,
                IDENTITY);
        try (Stream<Path> files = Files.list(captured.directory().resolve(CheckpointStage.DATA))) {
            var tables = files.map(path -> path.getFileName().toString()).filter(name -> name.endsWith(".sst"))
                    .toList();
            assertFalse(tables.isEmpty());
            for (String name : tables) {
                assertEquals(4, read.fileChecksums().get(name).length, "a CRC32C for " + name);
            }
        }
    }

    @Test
    void aCancelledSealingStopsBeforeReadingAnyFile() throws Exception {
        write(5);
        var captured = capture();
        var reads = new ArrayList<String>();
        assertThrows(CheckpointStage.Cancelled.class, () -> CheckpointStage.seal(captured,
                publisher.stagingDirectory(), IDENTITY, LIMIT, null, () -> true, reads::add));
        assertTrue(reads.isEmpty());
    }

    private record Round(CheckpointStage.Sealed sealed, CheckpointPublisher.Published published) {}

    private Round publishOnce(List<String> reads) throws IOException {
        return sealAndPublish(capture(), reads);
    }

    private Round sealAndPublish(CheckpointStage.Captured captured, List<String> reads) throws IOException {
        var ticket = publisher.begin();
        try (var pin = publisher.current().isPresent() ? publisher.pin() : null) {
            var sealed = CheckpointStage.seal(captured, publisher.stagingDirectory(), IDENTITY, LIMIT,
                    pin == null ? null : pin.published(), () -> false, reads::add);
            return new Round(sealed, publisher.publish(ticket, sealed));
        }
    }

    private CheckpointStage.Sealed sealOnly() throws IOException {
        return CheckpointStage.seal(capture(), publisher.stagingDirectory(), IDENTITY, LIMIT, null, () -> false,
                CheckpointStage.ReadObserver.NONE);
    }

    private CheckpointStage.Captured capture() throws IOException {
        return CheckpointStage.capture(store, publisher.stagingDirectory(), "s" + ++stages);
    }

    private void write(int count) throws IOException {
        for (int i = 0; i < count; i++) {
            long at = ++index;
            byte[] value = new byte[4096];
            new java.util.Random(at).nextBytes(value);
            var put = new PointCommand.Put(ByteString.copyFromUtf8("key-" + at), ByteString.copyFrom(value),
                    INCARNATION, ByteString.copyFrom(ByteBuffer.allocate(16).putLong(TIME << 16 | 0x7000L)
                            .putLong(Long.MIN_VALUE | at).array()), TIME);
            assertEquals(OK, store.apply(1, at, put));
        }
    }

    private static TreeSet<String> sharedTables(CheckpointPublisher.Published image, CheckpointPublisher.Published other)
            throws IOException {
        return sharedTables(image, other.data());
    }

    private static TreeSet<String> sharedTables(CheckpointPublisher.Published image, Path otherData)
            throws IOException {
        var shared = new TreeSet<String>();
        for (var entry : image.manifest().files()) {
            Path mine = image.data().resolve(entry.name());
            Path theirs = otherData.resolve(entry.name());
            if (entry.name().endsWith(".sst") && Files.exists(theirs) && Files.isSameFile(mine, theirs)) {
                shared.add(entry.name());
            }
        }
        return shared;
    }

    private static Path metadataFile(Path stage) throws IOException {
        try (Stream<Path> files = Files.list(stage.resolve(CheckpointStage.DATA))) {
            return files.filter(path -> path.getFileName().toString().startsWith("MANIFEST-")).findFirst()
                    .orElseThrow();
        }
    }

    private static long size(Path path) {
        try {
            return Files.size(path);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static ByteString hex(String encoded) {
        return ByteString.copyFrom(HexFormat.of().parseHex(encoded));
    }
}
