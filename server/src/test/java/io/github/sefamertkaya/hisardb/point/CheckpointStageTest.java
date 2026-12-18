package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointResult.Ack.OK;
import static io.github.sefamertkaya.hisardb.point.PointStoreInspection.readMarker;
import static io.github.sefamertkaya.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.FileEntry;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.List;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CheckpointStageTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString GROUP = hex("0102030405060708090a0b0c0d0e0f10");
    private static final ByteString VOTERS = ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {1}));
    private static final Identity IDENTITY = new Identity(GROUP, INCARNATION, VOTERS);
    private static final ByteString KEY = hex("00ff");
    private static final ByteString LATER_KEY = hex("00ff01");
    private static final ByteString VALUE = hex("80");
    private static final long TIME = 10_000;
    private static final long LIMIT = 64L << 20;

    @TempDir
    Path temp;

    private Path staging;

    @BeforeEach
    void createStagingRoot() throws IOException {
        staging = Files.createDirectory(temp.resolve("staging"));
    }

    @Test
    void stageCapturesTheAppliedPrefixWhileTheLiveStoreKeepsAdvancing() throws Exception {
        var first = put(KEY, VALUE, 1);
        var later = put(LATER_KEY, VALUE, 2);
        try (var store = populated(first)) {
            var staged = CheckpointStage.stage(store, staging, "s1", IDENTITY, LIMIT);
            assertEquals(1, staged.manifest().term());
            assertEquals(2, staged.manifest().index());
            assertEquals(IDENTITY, staged.manifest().identity());

            // The store continues to serve and advance, and the stage still describes only its captured prefix.
            assertEquals(OK, store.apply(1, 3, later));
            store.advance(1, 4);

            readStore(staged.data(), (db, families) -> {
                var marker = readMarker(db, families.get(0));
                marker.getInt();
                marker.position(marker.position() + PointCommand.IDENTITY_BYTES);
                assertEquals(1, marker.getLong(), "staged term");
                assertEquals(2, marker.getLong(), "staged index");
                assertArrayEquals(VALUE.toByteArray(), db.get(families.get(1), KEY.toByteArray()));
                assertArrayEquals(first.fingerprint().toByteArray(),
                        db.get(families.get(2), first.key().concat(first.mutationId()).toByteArray()));
                assertNull(db.get(families.get(1), LATER_KEY.toByteArray()), "later write must not be staged");
            });
            assertEquals(staged.manifest(), CheckpointStage.verify(staged.directory(), IDENTITY, LIMIT).manifest());

            // Ordered application was quiesced, so the flush leaves no unflushed WAL content in the image.
            try (Stream<Path> files = Files.list(staged.data())) {
                assertTrue(files.filter(path -> path.getFileName().toString().endsWith(".log"))
                        .allMatch(path -> sizeOf(path) == 0), "a staged WAL file must be empty");
            }
        }
    }

    @Test
    void verifyDoesNotChangeTheStagedFiles() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            var staged = CheckpointStage.stage(store, staging, "s1", IDENTITY, LIMIT);
            var before = listing(staged.data());
            CheckpointStage.verify(staged.directory(), IDENTITY, LIMIT);
            CheckpointStage.verify(staged.directory(), IDENTITY, LIMIT);
            assertEquals(before, listing(staged.data()));
        }
    }

    @Test
    void rejectsCorruptTruncatedExtraMissingAndLinkedFiles() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            // MANIFEST files are copied by RocksDB. Hard-linked SST and OPTIONS files are never edited because they are
            // shared with the live store.
            Path corrupt = stage(store, "corrupt");
            flipByte(copiedFile(corrupt));
            assertRejected(corrupt, "differ from the manifest");

            Path truncated = stage(store, "truncated");
            try (var channel = java.nio.channels.FileChannel.open(copiedFile(truncated),
                    java.nio.file.StandardOpenOption.WRITE)) {
                channel.truncate(channel.size() - 1);
            }
            assertRejected(truncated, "differ from the manifest");

            Path extra = stage(store, "extra");
            Files.writeString(extra.resolve(CheckpointStage.DATA).resolve("stray.sst"), "x");
            assertRejected(extra, "differ from the manifest");

            Path missing = stage(store, "missing");
            Files.delete(copiedFile(missing));
            assertRejected(missing, "differ from the manifest");

            Path linked = stage(store, "linked");
            Path victim = copiedFile(linked);
            Path original = Files.move(victim, temp.resolve("moved-options"));
            Files.createSymbolicLink(victim, original);
            assertRejected(linked, "not a link");

            Path nested = stage(store, "nested");
            Files.createDirectory(nested.resolve(CheckpointStage.DATA).resolve("nested"));
            assertRejected(nested, "regular file");
        }
    }

    @Test
    void rejectsDamagedAndIncompleteStageStructure() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            Path tampered = stage(store, "tampered");
            flipByte(tampered.resolve(CheckpointStage.MANIFEST));
            assertRejected(tampered, "digest");

            Path trailing = stage(store, "trailing");
            Files.write(trailing.resolve(CheckpointStage.MANIFEST), new byte[] {0},
                    java.nio.file.StandardOpenOption.APPEND);
            assertRejected(trailing, "digest");

            Path truncated = stage(store, "short-manifest");
            Files.write(truncated.resolve(CheckpointStage.MANIFEST), new byte[10]);
            assertRejected(truncated, "manifest");

            Path noManifest = stage(store, "no-manifest");
            Files.delete(noManifest.resolve(CheckpointStage.MANIFEST));
            assertRejected(noManifest, "exactly a data directory and a manifest");

            Path stray = stage(store, "stray");
            Files.writeString(stray.resolve("notes"), "x");
            assertRejected(stray, "exactly a data directory and a manifest");
        }
    }

    @Test
    void rejectsWrongIdentityFormatAndPositionEvenWithAValidDigest() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            Path stage = stage(store, "base");
            var good = CheckpointStage.verify(stage, IDENTITY, LIMIT).manifest();

            assertThrows(IOException.class, () -> verifyAs(stage,
                    new Identity(hex("0102030405060708090a0b0c0d0e0f11"), INCARNATION, VOTERS)));
            assertThrows(IOException.class, () -> verifyAs(stage,
                    new Identity(GROUP, hex("ff009b6fa72149c3a2057812b978887b"), VOTERS)));
            assertThrows(IOException.class, () -> verifyAs(stage,
                    new Identity(GROUP, INCARNATION, ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {2})))));

            rewrite(stage, new CheckpointManifest(good.identity(), good.stateFormat() + 1, good.commandVersion(),
                    good.comparator(), good.term(), good.index(), good.files()));
            assertRejected(stage, "Unsupported");
            rewrite(stage, new CheckpointManifest(good.identity(), good.stateFormat(), good.commandVersion() + 1,
                    good.comparator(), good.term(), good.index(), good.files()));
            assertRejected(stage, "Unsupported");
            // M1-08: an earlier build's base (command version 1) has the same layout and is still accepted.
            rewrite(stage, new CheckpointManifest(good.identity(), good.stateFormat(),
                    PointCommandCodec.VERSION_WITHOUT_PROFILE, good.comparator(), good.term(), good.index(), good.files()));
            verifyAs(stage, good.identity());
            rewrite(stage, new CheckpointManifest(good.identity(), good.stateFormat(), good.commandVersion(),
                    "reverse-bytewise", good.term(), good.index(), good.files()));
            assertRejected(stage, "Unsupported");

            // A manifest that claims a later or different position than the embedded marker is not trusted.
            rewrite(stage, new CheckpointManifest(good.identity(), good.stateFormat(), good.commandVersion(),
                    good.comparator(), good.term(), good.index() + 1, good.files()));
            assertRejected(stage, "disagrees");
            rewrite(stage, new CheckpointManifest(good.identity(), good.stateFormat(), good.commandVersion(),
                    good.comparator(), good.term() + 1, good.index(), good.files()));
            assertRejected(stage, "disagrees");

            rewrite(stage, good);
            assertDoesNotThrow(() -> CheckpointStage.verify(stage, IDENTITY, LIMIT));
        }
    }

    @Test
    void failedAttemptsLeaveNoStageAndDoNotDisturbTheLiveStore() throws Exception {
        try (var empty = RocksPointStore.create(temp.resolve("empty"), INCARNATION)) {
            assertThrows(IOException.class, () -> CheckpointStage.stage(empty, staging, "none", IDENTITY, LIMIT));
            assertFalse(Files.exists(staging.resolve("none")));
        }
        try (var store = populated(put(KEY, VALUE, 1))) {
            assertThrows(IOException.class, () -> CheckpointStage.stage(store, staging, "tiny", IDENTITY, 1));
            assertFalse(Files.exists(staging.resolve("tiny")), "a stage over its size limit must be removed");
            assertDoesNotThrow(store::ensureHealthy);
            assertEquals(OK, store.apply(1, 3, put(LATER_KEY, VALUE, 2)));

            Path kept = stage(store, "kept");
            assertThrows(FileAlreadyExistsException.class,
                    () -> CheckpointStage.stage(store, staging, "kept", IDENTITY, LIMIT));
            assertDoesNotThrow(() -> CheckpointStage.verify(kept, IDENTITY, LIMIT), "an existing stage is not replaced");

            assertThrows(IllegalArgumentException.class,
                    () -> CheckpointStage.stage(store, staging, "../escape", IDENTITY, LIMIT));
            assertThrows(IOException.class,
                    () -> CheckpointStage.stage(store, temp.resolve("missing-root"), "x", IDENTITY, LIMIT));
        }
    }

    @Test
    void fencedAndClosedStoresCannotBeCheckpointed() throws Exception {
        var first = put(KEY, VALUE, 1);
        try (var store = RocksPointStore.create(temp.resolve("fenced"), INCARNATION, (term, index, command) -> {
            if (index == 3) {
                throw new IOException("injected storage failure");
            }
        })) {
            store.bindCheckpointIdentity(IDENTITY);
            store.advance(1, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(OK, store.apply(1, 2, first));
            assertThrows(IOException.class, () -> store.apply(1, 3, put(LATER_KEY, VALUE, 2)));
            assertThrows(IOException.class, () -> CheckpointStage.stage(store, staging, "fenced", IDENTITY, LIMIT));
            assertFalse(Files.exists(staging.resolve("fenced")));
        }
        var closed = populated(first, "closed");
        closed.close();
        assertThrows(IOException.class, () -> CheckpointStage.stage(closed, staging, "closed", IDENTITY, LIMIT));
        assertFalse(Files.exists(staging.resolve("closed")));
    }

    @Test
    void manifestEncodingIsCanonicalAndStrict() throws Exception {
        var entries = List.of(new FileEntry("CURRENT", 16, ByteString.copyFrom(CheckpointManifest.sha256(new byte[0]))),
                new FileEntry("MANIFEST-000005", 7, ByteString.copyFrom(CheckpointManifest.sha256(new byte[1]))));
        var manifest = CheckpointManifest.current(IDENTITY, 3, 42, entries);
        assertEquals(manifest, CheckpointManifest.decode(manifest.encode()));
        assertArrayEquals(manifest.encode(), CheckpointManifest.decode(manifest.encode()).encode());

        assertThrows(IllegalArgumentException.class,
                () -> CheckpointManifest.current(IDENTITY, 3, 42, List.of(entries.get(1), entries.get(0))));
        assertThrows(IllegalArgumentException.class,
                () -> CheckpointManifest.current(IDENTITY, 3, 42, List.of(entries.get(0), entries.get(0))));
        assertThrows(IllegalArgumentException.class, () -> CheckpointManifest.current(IDENTITY, 3, 42, List.of()));
        assertThrows(IllegalArgumentException.class, () -> new FileEntry("../escape", 1, entries.get(0).sha256()));
        assertThrows(IllegalArgumentException.class, () -> new FileEntry("a/b", 1, entries.get(0).sha256()));
        assertThrows(IllegalArgumentException.class, () -> new FileEntry(".hidden", 1, entries.get(0).sha256()));
        assertThrows(IllegalArgumentException.class, () -> new FileEntry("ok", -1, entries.get(0).sha256()));
        assertThrows(IllegalArgumentException.class, () -> new Identity(GROUP, INCARNATION, ByteString.EMPTY));

        byte[] encoded = manifest.encode();
        for (int cut : new int[] {0, 1, 31, 32, encoded.length - 33, encoded.length - 1}) {
            byte[] shortened = java.util.Arrays.copyOf(encoded, cut);
            assertThrows(IOException.class, () -> CheckpointManifest.decode(shortened), "length " + cut);
        }
    }

    @Test
    void checkpointWaitsForAnInFlightApplyAndCapturesItsPosition() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var gated = put(LATER_KEY, VALUE, 2);
        try (var store = RocksPointStore.create(temp.resolve("gated"), INCARNATION, (term, index, command) -> {
            if (index == 3) {
                entered.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
        })) {
            store.bindCheckpointIdentity(IDENTITY);
            store.advance(1, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(OK, store.apply(1, 2, put(KEY, VALUE, 1)));

            var applying = new Thread(() -> {
                try {
                    store.apply(1, 3, gated);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });
            applying.start();
            assertTrue(entered.await(30, TimeUnit.SECONDS));

            var staged = new AtomicReference<CheckpointStage.Staged>();
            var failure = new AtomicReference<Throwable>();
            var staging = new Thread(() -> {
                try {
                    staged.set(CheckpointStage.stage(store, this.staging, "gated", IDENTITY, LIMIT));
                } catch (Throwable e) {
                    failure.set(e);
                }
            });
            staging.start();
            staging.join(1_000);
            assertTrue(staging.isAlive(), "the checkpoint must wait for the apply that holds the store");
            assertNull(staged.get());

            release.countDown();
            applying.join(30_000);
            staging.join(30_000);
            assertNull(failure.get());
            assertEquals(3, staged.get().manifest().index(), "the stage includes the completed apply and no later one");
            readStore(staged.get().data(), (db, families) ->
                    assertArrayEquals(VALUE.toByteArray(), db.get(families.get(1), LATER_KEY.toByteArray())));
        }
    }

    @Test
    void stageAtAMetadataOnlyIndexAndAfterAFailedRocksCheckpoint() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            store.advance(2, 3);
            var staged = CheckpointStage.stage(store, staging, "meta", IDENTITY, LIMIT);
            assertEquals(2, staged.manifest().term());
            assertEquals(3, staged.manifest().index());

            // RocksDB refuses an existing target. That failure must neither fence nor poison later attempts.
            Path existing = Files.createDirectory(temp.resolve("existing-target"));
            assertThrows(IOException.class, () -> store.checkpointTo(existing));
            assertDoesNotThrow(store::ensureHealthy);
            assertEquals(OK, store.apply(2, 4, put(LATER_KEY, VALUE, 2)));
            assertEquals(4, CheckpointStage.stage(store, staging, "after-failure", IDENTITY, LIMIT)
                    .manifest().index());
        }
    }

    @Test
    void stageRejectsAnIdentityThatDoesNotMatchTheStoreAndRemovesIt() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            var wrong = new Identity(GROUP, hex("ff009b6fa72149c3a2057812b978887b"), VOTERS);
            assertThrows(IOException.class, () -> CheckpointStage.stage(store, staging, "wrong", wrong, LIMIT));
            assertFalse(Files.exists(staging.resolve("wrong")));
            assertDoesNotThrow(store::ensureHealthy);
        }
    }

    @Test
    void rejectsLinkedTopLevelEntriesAndOversizedStages() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            Path linkedData = stage(store, "linked-data");
            Path moved = Files.move(linkedData.resolve(CheckpointStage.DATA), temp.resolve("moved-data"));
            Files.createSymbolicLink(linkedData.resolve(CheckpointStage.DATA), moved);
            assertRejected(linkedData, "not a link");

            Path linkedManifest = stage(store, "linked-manifest");
            Path movedManifest = Files.move(linkedManifest.resolve(CheckpointStage.MANIFEST),
                    temp.resolve("moved-manifest"));
            Files.createSymbolicLink(linkedManifest.resolve(CheckpointStage.MANIFEST), movedManifest);
            assertRejected(linkedManifest, "not a link");

            Path ok = stage(store, "bounded");
            long total = CheckpointStage.verify(ok, IDENTITY, LIMIT).manifest().totalBytes();
            assertThrows(IOException.class, () -> CheckpointStage.verify(ok, IDENTITY, total - 1));
            assertDoesNotThrow(() -> CheckpointStage.verify(ok, IDENTITY, total));
        }
    }

    @Test
    void parserRejectsMalformedBodiesThatCarryAValidDigest() throws Exception {
        byte[] good = CheckpointManifest.current(IDENTITY, 3, 42, List.of(new FileEntry("CURRENT", 16,
                ByteString.copyFrom(CheckpointManifest.sha256(new byte[0]))))).encode();
        byte[] body = java.util.Arrays.copyOf(good, good.length - CheckpointManifest.DIGEST_BYTES);
        assertDoesNotThrow(() -> CheckpointManifest.decode(sealed(body)));

        assertParseFailure(mutated(body, 0, (byte) 0x49), "bad magic");
        assertParseFailure(mutated(body, 7, (byte) 3), "unsupported version");
        // The comparator length is a two-byte field at offset 16.
        assertParseFailure(mutated(body, 17, (byte) 65), "comparator longer than its limit");
        assertParseFailure(java.util.Arrays.copyOf(body, body.length - 1), "body one byte short");
        assertParseFailure(java.util.Arrays.copyOf(body, body.length + 1), "trailing byte inside the digested body");
        // The file count is the four bytes after the two eight-byte positions.
        int countOffset = 4 + 4 + 4 + 4 + 2 + CheckpointManifest.BYTEWISE_COMPARATOR.length() + 16 + 16 + 32 + 16;
        assertParseFailure(mutated(body, countOffset + 3, (byte) 0), "zero files");
        assertParseFailure(mutated(body, countOffset + 2, (byte) 0x20), "count above the limit");
        assertParseFailure(mutated(body, countOffset + 3, (byte) 2), "count larger than the encoded entries");
        assertParseFailure(mutated(body, countOffset + 5, (byte) 0), "zero-length file name");
        assertParseFailure(mutated(body, countOffset + 6, (byte) '/'), "path separator in a file name");

        assertThrows(IllegalArgumentException.class, () -> CheckpointManifest.current(IDENTITY, 3, 42,
                List.of(new FileEntry("a", Long.MAX_VALUE, entry().sha256()),
                        new FileEntry("b", Long.MAX_VALUE, entry().sha256()))));
        assertThrows(IllegalArgumentException.class, () -> new CheckpointManifest(IDENTITY, 1, 1,
                "bytewise\u00e9", 3, 42, List.of(entry())));
        assertThrows(IllegalArgumentException.class, () -> new CheckpointManifest(IDENTITY, 1, 1,
                "x".repeat(65), 3, 42, List.of(entry())));
    }

    private static FileEntry entry() {
        return new FileEntry("CURRENT", 16, ByteString.copyFrom(CheckpointManifest.sha256(new byte[0])));
    }

    @Test
    void checksEmbeddedGroupAndVotersEvenWithACompleteValidInventory() throws Exception {
        var wrongGroup = new Identity(hex("0102030405060708090a0b0c0d0e0f11"), INCARNATION, VOTERS);
        var wrongVoters = new Identity(GROUP, INCARNATION, ByteString.copyFrom(CheckpointManifest.sha256(new byte[]{2})));
        for (Identity foreign : List.of(wrongGroup, wrongVoters)) {
            String name = foreign == wrongGroup ? "foreign-group" : "foreign-voters";
            try (var store = populated(put(KEY, VALUE, 1), name, foreign)) {
                var stage = CheckpointStage.stage(store, staging, name, foreign, LIMIT);
                var actual = stage.manifest();
                rewrite(stage.directory(), CheckpointManifest.current(IDENTITY, actual.term(), actual.index(),
                        actual.files()));
                assertRejected(stage.directory(), "binding");
            }
        }
    }

    @Test
    void rejectsADifferentApplicableConfigurationIndexEvenWithMatchingFiles() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            var stage = CheckpointStage.stage(store, staging, "wrong-anchor", IDENTITY, LIMIT);
            var good = stage.manifest();
            rewrite(stage.directory(), new CheckpointManifest(good.identity(), good.stateFormat(),
                    good.commandVersion(), good.comparator(), good.term(), good.index(), good.files(), 1));
            assertRejected(stage.directory(), "configuration index");
        }
    }

    @Test
    void voterDigestIsOrderIndependentAndIncludesPeerOptions() {
        var group = RaftGroupId.randomId();
        var first = RaftPeer.newBuilder().setId("a").setAddress("127.0.0.1:1").build();
        var second = RaftPeer.newBuilder().setId("b").setAddress("127.0.0.1:2").build();
        var expected = LocalCheckpoints.identity(RaftGroup.valueOf(group, first, second), INCARNATION);
        assertEquals(expected, LocalCheckpoints.identity(RaftGroup.valueOf(group, second, first), INCARNATION));
        var different = RaftPeer.newBuilder(second).setPriority(1).build();
        assertFalse(expected.equals(LocalCheckpoints.identity(RaftGroup.valueOf(group, first, different),
                INCARNATION)));
    }

    @Test
    void rejectsAnImageTheNativeEngineCannotOpenEvenWhenItsInventoryMatches() throws Exception {
        try (var store = populated(put(KEY, VALUE, 1))) {
            var stage = CheckpointStage.stage(store, staging, "unreadable", IDENTITY, LIMIT);
            Path broken = copiedFile(stage.directory());
            byte[] garbage = {1, 2, 3};
            Files.write(broken, garbage);
            var actual = stage.manifest();
            var inventory = actual.files().stream().map(file -> file.name().equals(broken.getFileName().toString())
                    ? new FileEntry(file.name(), garbage.length, ByteString.copyFrom(CheckpointManifest.sha256(garbage)))
                    : file).toList();
            rewrite(stage.directory(), CheckpointManifest.current(IDENTITY, actual.term(), actual.index(), inventory));
            var rejected = assertThrows(IOException.class, () -> verifyAs(stage.directory(), IDENTITY));
            assertTrue(rejected.getCause() instanceof org.rocksdb.RocksDBException, rejected::toString);
        }
    }

    private static byte[] mutated(byte[] body, int offset, byte value) {
        byte[] copy = body.clone();
        copy[offset] = value;
        return copy;
    }

    private static byte[] sealed(byte[] body) {
        return ByteBuffer.allocate(body.length + CheckpointManifest.DIGEST_BYTES).put(body)
                .put(CheckpointManifest.sha256(body)).array();
    }

    private static void assertParseFailure(byte[] body, String why) {
        assertThrows(IOException.class, () -> CheckpointManifest.decode(sealed(body)), why);
    }

    private RocksPointStore populated(PointCommand.Put first) throws Exception {
        return populated(first, "live");
    }

    private RocksPointStore populated(PointCommand.Put first, String name) throws Exception {
        return populated(first, name, IDENTITY);
    }

    private RocksPointStore populated(PointCommand.Put first, String name, Identity identity) throws Exception {
        var store = RocksPointStore.create(temp.resolve(name), INCARNATION);
        try {
            store.bindCheckpointIdentity(identity);
            store.advance(1, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(OK, store.apply(1, 2, first));
            return store;
        } catch (Exception | Error failure) {
            store.close();
            throw failure;
        }
    }

    private Path stage(RocksPointStore store, String name) throws IOException {
        return CheckpointStage.stage(store, staging, name, IDENTITY, LIMIT).directory();
    }

    private static CheckpointStage.Staged verifyAs(Path stage, Identity identity) throws IOException {
        return CheckpointStage.verify(stage, identity, LIMIT);
    }

    private static void assertRejected(Path stage, String fragment) {
        var failure = assertThrows(IOException.class, () -> CheckpointStage.verify(stage, IDENTITY, LIMIT));
        assertNotNull(failure.getMessage());
        assertTrue(failure.getMessage().contains(fragment),
                "Expected '" + fragment + "' in: " + failure.getMessage());
        if (fragment.equals("Unsupported")) {
            // ADR 0011 acceptance test 3: a format this build cannot read is not damage, so it never starts a rebuild.
            assertFalse(failure instanceof StorageErrors.BaseDamaged, failure.toString());
        }
    }

    private static Path copiedFile(Path stage) throws IOException {
        try (Stream<Path> files = Files.list(stage.resolve(CheckpointStage.DATA))) {
            return files.filter(path -> path.getFileName().toString().startsWith("MANIFEST-")).findFirst()
                    .orElseThrow(() -> new AssertionError("RocksDB did not write a MANIFEST file"));
        }
    }

    private static void flipByte(Path file) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length / 2] ^= 0x01;
        Files.write(file, bytes);
    }

    private static void rewrite(Path stage, CheckpointManifest manifest) throws IOException {
        Files.write(stage.resolve(CheckpointStage.MANIFEST), manifest.encode());
    }

    private static List<String> listing(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.map(path -> path.getFileName() + ":" + sizeOf(path)).sorted().toList();
        }
    }

    private static long sizeOf(Path path) {
        try {
            return Files.size(path);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static PointCommand.Put put(ByteString key, ByteString value, int sequence) {
        return new PointCommand.Put(key, value, INCARNATION, id(TIME, sequence), TIME);
    }

    private static ByteString id(long timestamp, int sequence) {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(timestamp << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | sequence)
                .array());
    }

    private static ByteString hex(String encoded) {
        return ByteString.copyFrom(HexFormat.of().parseHex(encoded));
    }
}
