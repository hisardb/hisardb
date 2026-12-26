package io.github.hisardb.point;

import static io.github.hisardb.point.PointResult.Ack.OK;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.CheckpointManifest.Identity;
import io.github.hisardb.point.CheckpointPublisher.Cut;
import io.github.hisardb.point.CheckpointPublisher.PublicationRejectedException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CheckpointPublisherTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString GROUP = hex("0102030405060708090a0b0c0d0e0f10");
    private static final ByteString VOTERS = ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {1}));
    static final Identity IDENTITY = new Identity(GROUP, INCARNATION, VOTERS);
    private static final long TIME = 10_000;
    static final long LIMIT = 64L << 20;

    @TempDir
    Path temp;

    private final List<AutoCloseable> open = new ArrayList<>();

    @AfterEach
    void closeResources() throws Exception {
        for (int i = open.size() - 1; i >= 0; i--) {
            open.get(i).close();
        }
    }

    /** A live store that tracks the next index so tests can advance it. */
    private final class Chain {
        final RocksPointStore store;
        final long term;
        long next;

        Chain(String name, long term) throws Exception {
            this(name, term, IDENTITY);
        }

        Chain(String name, long term, Identity identity) throws Exception {
            this.store = RocksPointStore.create(temp.resolve(name), INCARNATION);
            open.add(store);
            this.store.bindCheckpointIdentity(identity);
            this.term = term;
            store.advance(term, 0);
            assertEquals(OK, store.apply(term, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            next = 2;
        }

        Chain through(long index) throws Exception {
            while (next <= index) {
                var key = ByteString.copyFrom(ByteBuffer.allocate(8).putLong(next).array());
                var put = new PointCommand.Put(key, hex("80"), INCARNATION, id(next), TIME);
                assertEquals(OK, store.apply(term, next, put));
                next++;
            }
            return this;
        }

        CheckpointStage.Sealed seal(CheckpointPublisher publisher, String name) throws IOException {
            return CheckpointStage.seal(CheckpointStage.capture(store, publisher.stagingDirectory(), name),
                    publisher.stagingDirectory(), IDENTITY, LIMIT, null, () -> false,
                    CheckpointStage.ReadObserver.NONE);
        }

        Path stage(CheckpointPublisher publisher, String name) throws IOException {
            return CheckpointStage.stage(store, publisher.stagingDirectory(), name, IDENTITY, LIMIT).directory();
        }
    }

    @Test
    void reopensARealUnboundV1BaseOnlyThroughItsLocalPublishedPointer() throws Exception {
        var legacyIdentity = new Identity(GROUP, INCARNATION,
                ByteString.copyFrom(CheckpointManifest.sha256(new byte[]{9})));
        Path root = temp.resolve("legacy");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            assertTrue(publisher.current().isEmpty());
        }
        Path image = Files.createDirectory(root.resolve(CheckpointPublisher.IMAGES).resolve("s-legacy"));
        Path data = image.resolve(CheckpointStage.DATA);
        try (var old = RocksPointStore.create(temp.resolve("old-unbound"), INCARNATION)) {
            old.advance(1, 0);
            assertEquals(OK, old.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            old.checkpointTo(data);
        }
        var inventory = new ArrayList<CheckpointManifest.FileEntry>();
        try (var files = Files.list(data)) {
            for (Path file : files.sorted().toList()) {
                byte[] bytes = Files.readAllBytes(file);
                inventory.add(new CheckpointManifest.FileEntry(file.getFileName().toString(), bytes.length,
                        ByteString.copyFrom(CheckpointManifest.sha256(bytes))));
            }
        }
        var legacy = new CheckpointManifest(legacyIdentity, RocksPointStore.FORMAT_VERSION, PointCommandCodec.VERSION,
                CheckpointManifest.BYTEWISE_COMPARATOR, 1, 1, inventory, -1);
        byte[] bytes = legacy.encode();
        Files.write(image.resolve(CheckpointStage.MANIFEST), bytes);
        var published = new CheckpointPublisher.Published(1, 1, "s-legacy", image, legacy);
        Files.write(root.resolve(CheckpointPublisher.POINTER),
                CheckpointPublisher.encodePointer(published, CheckpointManifest.sha256(bytes)));

        assertThrows(IOException.class, () -> CheckpointStage.verify(image, legacyIdentity, LIMIT));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
        Path missingBinding = temp.resolve("missing-v2-binding");
        assertThrows(IOException.class, () -> RocksPointStore.restore(missingBinding, data, INCARNATION, 1, 1,
                (term, index, command) -> {}, Files::createLink, null, IDENTITY, false,
                StoreMemory.DEFAULTS));
        assertFalse(Files.exists(missingBinding));
        try (var publisher = CheckpointPublisher.open(root, IDENTITY, legacyIdentity, LIMIT, cut -> {}, false, null);
                var restored = CheckpointRestore.restore(publisher, temp.resolve("from-v1"), IDENTITY, LIMIT,
                        (term, index, command) -> {})) {
            assertEquals(legacy, publisher.current().orElseThrow().manifest());
            restored.advance(1, 2);
            var next = CheckpointStage.stage(restored, publisher.stagingDirectory(), "bound", IDENTITY, LIMIT);
            assertEquals(0, publisher.publish(publisher.begin(), next.directory()).manifest().configurationIndex());
        }
    }

    /**
     * ADR 0011 decision 2 and acceptance test 3: only damage to a base's content is {@link StorageErrors.BaseDamaged},
     * which alone lets a voter rebuild; an identity mismatch, a size limit and a broken layout are not.
     */
    @Test
    void onlyDamageToABasesContentIsClassifiedAsBaseDamaged() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path good = temp.resolve("good");
        String image;
        try (var publisher = CheckpointPublisher.create(good, IDENTITY, LIMIT)) {
            image = publisher.publish(publisher.begin(), chain.stage(publisher, "s5")).imageName();
        }
        assertEquals(new PointRecoveryWitness.Position(1, 5), CheckpointPublisher.pointerPosition(good).orElseThrow());
        var damages = new java.util.LinkedHashMap<String, Damage>();
        damages.put("pointer", root -> flip(root.resolve(CheckpointPublisher.POINTER)));
        damages.put("manifest", root -> flip(imageOf(root, image).resolve(CheckpointStage.MANIFEST)));
        damages.put("file content", root -> flip(anyFile(imageOf(root, image))));
        damages.put("missing file", root -> Files.delete(anyFile(imageOf(root, image))));
        damages.put("extra file", root -> Files.writeString(imageOf(root, image).resolve(CheckpointStage.DATA)
                .resolve("000099.sst"), "extra"));
        damages.put("missing image", root -> deleteTree(imageOf(root, image)));
        int variant = 0;
        for (var damage : damages.entrySet()) {
            Path root = copy(good, temp.resolve("damaged-" + variant++));
            damage.getValue().apply(root);
            var failure = assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
            assertTrue(failure instanceof StorageErrors.BaseDamaged, damage.getKey() + ": " + failure);
        }
        Path damagedPointer = copy(good, temp.resolve("damaged-pointer"));
        flip(damagedPointer.resolve(CheckpointPublisher.POINTER));
        assertTrue(CheckpointPublisher.pointerPosition(damagedPointer).isEmpty());

        var otherVoters = new Identity(GROUP, INCARNATION, ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {7})));
        var identity = assertThrows(IOException.class, () -> CheckpointPublisher.open(good, otherVoters, LIMIT));
        assertFalse(identity instanceof StorageErrors.BaseDamaged, identity.toString());
        var size = assertThrows(IOException.class, () -> CheckpointPublisher.open(good, IDENTITY, 1));
        assertFalse(size instanceof StorageErrors.BaseDamaged, size.toString());
        Path noLock = copy(good, temp.resolve("no-lock"));
        Files.delete(noLock.resolve(CheckpointPublisher.LOCK_FILE));
        var layout = assertThrows(IOException.class, () -> CheckpointPublisher.open(noLock, IDENTITY, LIMIT));
        assertFalse(layout instanceof StorageErrors.BaseDamaged, layout.toString());
        try (var reopened = CheckpointPublisher.open(good, IDENTITY, LIMIT)) {
            assertEquals(5, reopened.current().orElseThrow().index());
        }
    }

    @FunctionalInterface
    private interface Damage {
        void apply(Path root) throws IOException;
    }

    private static Path imageOf(Path root, String image) {
        return root.resolve(CheckpointPublisher.IMAGES).resolve(image);
    }

    private static Path anyFile(Path image) throws IOException {
        try (var files = Files.list(image.resolve(CheckpointStage.DATA))) {
            return files.filter(file -> file.getFileName().toString().endsWith(".sst")).findFirst().orElseThrow();
        }
    }

    private static void flip(Path file) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length / 2] ^= 0x10;
        // A new inode: the original may be hard-linked into the live store or the good root.
        Files.delete(file);
        Files.write(file, bytes);
    }

    private static void deleteTree(Path directory) throws IOException {
        CheckpointStage.deleteTree(directory);
    }

    private static Path copy(Path from, Path to) throws IOException {
        try (var paths = Files.walk(from)) {
            for (Path path : paths.toList()) {
                Files.copy(path, to.resolve(from.relativize(path).toString()));
            }
        }
        return to;
    }

    @Test
    void publishesDurablyAndReopensToTheSameBase() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path root = temp.resolve("root");
        CheckpointPublisher.Published published;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            assertTrue(publisher.current().isEmpty());
            published = publisher.publish(publisher.begin(), chain.stage(publisher, "s5"));
            assertEquals(5, published.index());
            assertEquals(1, published.term());
            assertEquals(published, publisher.current().orElseThrow());
            assertTrue(Files.isRegularFile(root.resolve(CheckpointPublisher.POINTER)));
            assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER_TMP)));
            assertEquals(List.of(published.imageName()), publisher.imageNames());
        }
        try (var reopened = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            var again = reopened.current().orElseThrow();
            assertEquals(published.index(), again.index());
            assertEquals(published.term(), again.term());
            assertEquals(published.imageName(), again.imageName());
            assertEquals(published.manifest(), again.manifest());
        }
    }

    /** Damage that no stamp shows tells whether an image was read. */
    private static void damage(CheckpointPublisher.Published published, boolean keepStamp) throws IOException {
        Path table = published.data().resolve(published.manifest().files().stream().map(CheckpointManifest.FileEntry::name)
                .filter(name -> name.endsWith(".sst")).findFirst().orElseThrow());
        var modified = Files.getLastModifiedTime(table);
        flipByte(table);
        Files.setLastModifiedTime(table, keepStamp ? modified
                : java.nio.file.attribute.FileTime.fromMillis(modified.toMillis() + 5_000));
    }

    private static CheckpointPublisher open(Path root, CheckpointPublisher.Evidence evidence) throws IOException {
        return CheckpointPublisher.open(root, IDENTITY, null, LIMIT, cut -> {}, false, evidence);
    }

    /** The open read all of it, so the first use compares the stamps. Every later use reads it again. */
    @Test
    void anImageThatWasJustReadIsNotReadForItsFirstUse() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            publisher.publish(publisher.begin(), chain.stage(publisher, "s5"));
        }
        try (var publisher = open(root, null); var pin = publisher.pin()) {
            damage(pin.published(), true);
            pin.verify(IDENTITY, LIMIT);
            assertThrows(StorageErrors.BaseDamaged.class, () -> pin.verify(IDENTITY, LIMIT));
            damage(pin.published(), true);
            pin.verify(IDENTITY, LIMIT);
        }
        try (var publisher = open(root, null); var pin = publisher.pin()) {
            damage(pin.published(), false);
            assertThrows(StorageErrors.CheckFailed.class, () -> pin.verify(IDENTITY, LIMIT));
        }
    }

    /** One that this process sealed was not read as a whole, so its first use reads it. */
    @Test
    void aSealedImageIsReadForItsFirstUse() throws Exception {
        var chain = new Chain("live", 1).through(5);
        try (var publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT)) {
            publisher.publish(publisher.begin(), chain.seal(publisher, "s5"));
            try (var pin = publisher.pin()) {
                damage(pin.published(), true);
                assertThrows(StorageErrors.BaseDamaged.class, () -> pin.verify(IDENTITY, LIMIT));
            }
        }
    }

    /** The owner that wrote an image tells the next one of the same process. A change of a file is found all the same. */
    @Test
    void anOwnerWithEvidenceOfTheImageDoesNotReadIt() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path root = temp.resolve("root");
        final CheckpointPublisher.Published published;
        final CheckpointPublisher.Evidence evidence;
        final CheckpointPublisher.Evidence older;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            assertNull(publisher.evidence());
            publisher.publish(publisher.begin(), chain.seal(publisher, "s5"));
            older = publisher.evidence();
            published = publisher.publish(publisher.begin(), chain.through(9).seal(publisher, "s9"));
            evidence = publisher.evidence();
        }
        damage(published, true);
        try (var publisher = open(root, evidence)) {
            assertEquals(published, publisher.current().orElseThrow());
            assertEquals(evidence, publisher.evidence());
            assertFalse(evidence.allRead());
            assertTrue(publisher.openedUnread());
            try (var pin = publisher.pin()) {
                assertThrows(RatisPointNode.UnavailableException.class, () -> pin.read(() -> true));
                assertThrows(StorageErrors.BaseDamaged.class, () -> pin.read(() -> false));
            }
        }
        assertThrows(StorageErrors.BaseDamaged.class, () -> open(root, null));
        assertThrows(StorageErrors.BaseDamaged.class, () -> open(root, older), "it is about another image");
        assertThrows(StorageErrors.BaseDamaged.class, () -> open(root, new CheckpointPublisher.Evidence(evidence.image(),
                older.manifestDigest(), evidence.stamps(), false)), "it is about another manifest");
        damage(published, true);
        try (var publisher = open(root, evidence)) {
            assertEquals(published, publisher.current().orElseThrow());
            try (var pin = publisher.pin()) {
                pin.read(() -> false);
            }
        }
        try (var publisher = open(root, null)) {
            assertFalse(publisher.openedUnread());
            assertTrue(publisher.evidence().allRead());
        }
        damage(published, false);
        assertThrows(StorageErrors.BaseDamaged.class, () -> open(root, evidence), "a stamp differs");
    }

    /** The next owner may delete an image that somebody still reads for an owner that is closed. */
    @Test
    void anImageThatGoesWithItsOwnerIsNoFailureOfTheDevice() throws Exception {
        for (boolean closed : new boolean[] {true, false}) {
            var chain = new Chain("live-" + closed, 1).through(5);
            try (var publisher = CheckpointPublisher.create(temp.resolve("root-" + closed), IDENTITY, LIMIT)) {
                var published = publisher.publish(publisher.begin(), chain.seal(publisher, "s5"));
                var pin = publisher.pin();
                var asked = new java.util.concurrent.atomic.AtomicBoolean();
                java.util.function.BooleanSupplier goes = () -> {
                    if (asked.compareAndSet(false, true)) {
                        try {
                            if (closed) {
                                publisher.close();
                            }
                            CheckpointStage.deleteTree(published.directory());
                        } catch (IOException failed) {
                            throw new java.io.UncheckedIOException(failed);
                        }
                    }
                    return false;
                };
                var failed = assertThrows(IOException.class, () -> pin.read(goes));
                assertEquals(!closed, StorageErrors.isIoError(failed), failed.toString());
            }
        }
    }

    @Test
    void laterPublicationSupersedesAndAPinKeepsTheOlderImage() throws Exception {
        var chain = new Chain("live", 1).through(4);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            var first = publisher.publish(publisher.begin(), chain.stage(publisher, "s4"));
            var pin = publisher.pin();
            chain.through(9);
            var second = publisher.publish(publisher.begin(), chain.stage(publisher, "s9"));
            assertEquals(9, second.index());
            assertEquals(List.of(first.imageName(), second.imageName()).stream().sorted().toList(),
                    publisher.imageNames(), "a pinned image must stay while it is superseded");
            pin.close();
            pin.close();
            chain.through(12);
            var third = publisher.publish(publisher.begin(), chain.stage(publisher, "s12"));
            assertEquals(List.of(third.imageName()), publisher.imageNames(),
                    "after the pin is released, the next publication removes superseded images");
        }
    }

    @Test
    void openCanKeepSupersededImagesUntilTheCallerPrunes() throws Exception {
        var chain = new Chain("live", 1).through(4);
        Path root = temp.resolve("root");
        CheckpointPublisher.Published first;
        CheckpointPublisher.Published second;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            first = publisher.publish(publisher.begin(), chain.stage(publisher, "s4"));
            var pin = publisher.pin();
            chain.through(9);
            second = publisher.publish(publisher.begin(), chain.stage(publisher, "s9"));
            // The pin is dropped with the owner, as it is in a crash, leaving both images on disk.
            assertEquals(2, publisher.imageNames().size(), "the pin keeps the superseded image until the owner ends");
        }
        try (var reopened = CheckpointPublisher.open(root, IDENTITY, LIMIT, cut -> {}, false)) {
            assertEquals(second.index(), reopened.current().orElseThrow().index());
            assertEquals(2, reopened.imageNames().size(), "opening without pruning keeps the superseded image");
            reopened.pruneSuperseded();
            assertEquals(List.of(second.imageName()), reopened.imageNames());
        }
        assertEquals(4, first.index());
    }

    @Test
    void aDelayedLowerPublisherCannotReplaceAHigherBase() throws Exception {
        var chain = new Chain("live", 1).through(4);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            var delayedTicket = publisher.begin();
            Path delayed = chain.stage(publisher, "delayed-low");
            chain.through(9);
            var high = publisher.publish(publisher.begin(), chain.stage(publisher, "high"));

            var rejected = assertThrows(PublicationRejectedException.class,
                    () -> publisher.publish(delayedTicket, delayed));
            assertTrue(rejected.getMessage().contains("below"));
            assertEquals(high, publisher.current().orElseThrow());
            assertTrue(Files.isDirectory(delayed), "the caller decides what to do with a rejected stage");
        }
        try (var reopened = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertEquals(9, reopened.current().orElseThrow().index());
            try (Stream<Path> staged = Files.list(reopened.stagingDirectory())) {
                assertEquals(0, staged.count(), "unpublished stages are removed on open");
            }
        }
    }

    /**
     * ADR 0009 decision E: a sealed stage may replace the image at its own position. The pointer names the new image,
     * a pin keeps the old one whole, and a restart at every cut opens exactly one of the two, complete.
     */
    @Test
    void aReplacementAtTheSamePositionSwitchesTheImageAndEveryCutRestartsFromOneWholeImage() throws Exception {
        var chain = new Chain("live", 1).through(6);
        Path root = temp.resolve("root");
        var snapshots = new java.util.EnumMap<Cut, Path>(Cut.class);
        var holder = new AtomicReference<Path>();
        String oldImage;
        String newImage;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, cut -> {
            if (holder.get() != null) {
                snapshot(root, holder.get().resolve(cut.name()));
                snapshots.put(cut, holder.get().resolve(cut.name()));
            }
        })) {
            var first = publisher.publish(publisher.begin(), chain.seal(publisher, "a"), true);
            var discarded = publisher.publish(publisher.begin(), chain.seal(publisher, "b"));
            assertEquals(first, discarded, "without the flag an equal position keeps the published image");

            try (var pin = publisher.pin()) {
                PointStoreInspection.compact(chain.store);
                var sealed = chain.seal(publisher, "c");
                holder.set(Files.createDirectory(temp.resolve("snapshots")));
                var second = publisher.publish(publisher.begin(), sealed, true);
                holder.set(null);
                assertEquals(first.index(), second.index());
                assertEquals(first.term(), second.term());
                assertFalse(first.imageName().equals(second.imageName()), "another image at the same position");
                assertEquals(second, publisher.current().orElseThrow());
                assertEquals(2, publisher.imageNames().size(), "a pinned image outlives its replacement");
                assertEquals(first, pin.verify(IDENTITY, LIMIT), "the pin still names and verifies the old image");
                oldImage = first.imageName();
                newImage = second.imageName();
            }
            assertEquals(List.of(newImage), publisher.imageNames(), "the replaced image goes with its last pin");

            var otherHistory = new Chain("other", 2).through(6);
            assertThrows(PublicationRejectedException.class,
                    () -> publisher.publish(publisher.begin(), otherHistory.seal(publisher, "conflict"), true),
                    "another term at the same index is never a replacement");
            var older = new Chain("older", 1).through(5);
            assertThrows(PublicationRejectedException.class,
                    () -> publisher.publish(publisher.begin(), older.seal(publisher, "older"), true));
            assertEquals(newImage, publisher.current().orElseThrow().imageName());
        }
        assertEquals(Cut.values().length, snapshots.size());
        for (Cut cut : Cut.values()) {
            try (var restarted = CheckpointPublisher.open(snapshots.get(cut), IDENTITY, LIMIT)) {
                boolean switched = cut == Cut.POINTER_SWITCHED || cut == Cut.DIRECTORY_SYNCED;
                var base = restarted.current().orElseThrow();
                assertEquals(switched ? newImage : oldImage, base.imageName(), cut.name());
                assertEquals(6, base.index(), cut.name());
                assertEquals(List.of(base.imageName()), restarted.imageNames(), "only one image remains after " + cut);
            }
        }
    }

    /** A pointer that names the other image at the same position is refused: the manifest digest tells them apart. */
    @Test
    void aPointerToTheOtherImageAtTheSamePositionIsRefused() throws Exception {
        var chain = new Chain("live", 1).through(6);
        Path root = temp.resolve("root");
        Path oldImage;
        Path newImage;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            var first = publisher.publish(publisher.begin(), chain.seal(publisher, "a"));
            var pin = publisher.pin();
            // A compaction gives the second image other files for the same prefix.
            PointStoreInspection.compact(chain.store);
            var second = publisher.publish(publisher.begin(), chain.seal(publisher, "b"), true);
            assertEquals(first.index(), second.index());
            assertFalse(first.manifest().equals(second.manifest()), "the two images have different manifests");
            oldImage = first.directory();
            newImage = second.directory();
            assertEquals(first, pin.published());
        }
        // Swap the directories under the pointer's back: same name, same position, other content.
        Path aside = temp.resolve("aside");
        Files.move(newImage, aside);
        Files.move(oldImage, newImage);
        var failure = assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
        assertTrue(failure.getMessage().contains("does not match its checkpoint image"), failure.getMessage());
    }

    @Test
    void anIdenticalPositionReusesThePublishedImageAndAConflictingTermIsRejected() throws Exception {
        var chain = new Chain("live", 1).through(6);
        var otherHistory = new Chain("other", 2).through(6);
        try (var publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT)) {
            var first = publisher.publish(publisher.begin(), chain.stage(publisher, "a"));
            Path duplicate = chain.stage(publisher, "b");
            var again = publisher.publish(publisher.begin(), duplicate);
            assertEquals(first, again);
            assertFalse(Files.exists(duplicate), "a duplicate stage is discarded");
            assertEquals(1, publisher.imageNames().size());

            Path conflicting = otherHistory.stage(publisher, "conflict");
            var failure = assertThrows(PublicationRejectedException.class,
                    () -> publisher.publish(publisher.begin(), conflicting));
            assertTrue(failure.getMessage().contains("term"));
            assertEquals(first, publisher.current().orElseThrow());
        }
    }

    @Test
    void retiredAndForeignTicketsCannotPublish() throws Exception {
        var chain = new Chain("live", 1).through(5);
        try (var publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT);
                var other = CheckpointPublisher.create(temp.resolve("other-root"), IDENTITY, LIMIT)) {
            var ticket = publisher.begin();
            Path stage = chain.stage(publisher, "s5");
            publisher.retire();
            assertThrows(PublicationRejectedException.class, () -> publisher.publish(ticket, stage));
            assertThrows(PublicationRejectedException.class, () -> publisher.publish(other.begin(), stage));
            assertThrows(PublicationRejectedException.class, () -> publisher.publish(null, stage));
            assertTrue(publisher.current().isEmpty());
            assertEquals(List.of(), publisher.imageNames());

            assertEquals(5, publisher.publish(publisher.begin(), stage).index(), "a new ticket may publish the stage");
        }
    }

    @Test
    void retirementDuringPublicationIsCaughtRightBeforeTheSwitch() throws Exception {
        var chain = new Chain("live", 1).through(5);
        var holder = new AtomicReference<CheckpointPublisher>();
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, cut -> {
            if (cut == Cut.POINTER_STAGED) {
                // The monitor is reentrant, so this models a retirement that lands after the pointer was staged.
                holder.get().retire();
            }
        })) {
            holder.set(publisher);
            Path stage = chain.stage(publisher, "s5");
            assertThrows(PublicationRejectedException.class, () -> publisher.publish(publisher.begin(), stage));
            assertTrue(publisher.current().isEmpty());
            assertEquals(List.of(), publisher.imageNames(), "the moved image is removed");
            assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER_TMP)));
            assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER)));
            assertDoesNotThrow(publisher::begin, "a failure before the switch does not fence the owner");
        }
    }

    @Test
    void stagesFromOutsideTheStagingDirectoryOrWithDamageAreRejected() throws Exception {
        var chain = new Chain("live", 1).through(5);
        try (var publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT)) {
            var outside = Files.createDirectory(temp.resolve("elsewhere"));
            var misplaced = CheckpointStage.stage(chain.store, outside, "s5", IDENTITY, LIMIT).directory();
            assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), misplaced));

            Path damaged = chain.stage(publisher, "damaged");
            flipByte(copiedFile(damaged));
            assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), damaged));
            assertTrue(publisher.current().isEmpty());
            assertEquals(List.of(), publisher.imageNames());
            assertDoesNotThrow(publisher::begin);

            var wrongIdentity = new Identity(GROUP, INCARNATION,
                    ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {9})));
            var other = new Chain("foreign-live", 1, wrongIdentity).through(5);
            Path foreign = CheckpointStage.stage(other.store, publisher.stagingDirectory(), "foreign", wrongIdentity,
                    LIMIT).directory();
            assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), foreign));
        }
    }

    /**
     * Each cut copies the whole root at that instant. Opening the copy is what a process restarted at that point sees,
     * without relying on the publisher's own cleanup.
     */
    @Test
    void everyCutPointRestartsFromTheLastDurableDecision() throws Exception {
        var chain = new Chain("live", 1).through(4);
        Path root = temp.resolve("root");
        var snapshots = new java.util.EnumMap<Cut, Path>(Cut.class);
        var holder = new AtomicReference<Path>();
        long firstIndex;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, cut -> {
            if (holder.get() != null) {
                snapshot(root, holder.get().resolve(cut.name()));
                snapshots.put(cut, holder.get().resolve(cut.name()));
            }
        })) {
            firstIndex = publisher.publish(publisher.begin(), chain.stage(publisher, "s4")).index();
            chain.through(9);
            Path second = chain.stage(publisher, "s9");
            holder.set(Files.createDirectory(temp.resolve("snapshots")));
            publisher.publish(publisher.begin(), second);
        }
        assertEquals(Cut.values().length, snapshots.size());
        for (Cut cut : Cut.values()) {
            try (var restarted = CheckpointPublisher.open(snapshots.get(cut), IDENTITY, LIMIT)) {
                boolean switched = cut == Cut.POINTER_SWITCHED || cut == Cut.DIRECTORY_SYNCED;
                assertEquals(switched ? 9 : firstIndex, restarted.current().orElseThrow().index(), cut.name());
                assertEquals(1, restarted.imageNames().size(), "only the selected base remains after " + cut);
                try (Stream<Path> staged = Files.list(restarted.stagingDirectory())) {
                    assertEquals(0, staged.count(), cut.name());
                }
                assertFalse(Files.exists(snapshots.get(cut).resolve(CheckpointPublisher.POINTER_TMP)), cut.name());
            }
        }
    }

    @Test
    void aCrashBeforeTheFirstSwitchLeavesNoBaseAndKeepsTheImages() throws Exception {
        var chain = new Chain("live", 1).through(4);
        Path root = temp.resolve("root");
        Path snapshot = temp.resolve("snapshot");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, cut -> {
            if (cut == Cut.POINTER_STAGED) {
                snapshot(root, snapshot);
            }
        })) {
            publisher.publish(publisher.begin(), chain.stage(publisher, "s4"));
        }
        try (var restarted = CheckpointPublisher.open(snapshot, IDENTITY, LIMIT)) {
            assertTrue(restarted.current().isEmpty(), "an unswitched image is never a base");
            assertEquals(1, restarted.imageNames().size(), "evidence is kept when no pointer decides");
            var later = chain.through(8);
            var published = restarted.publish(restarted.begin(), later.stage(restarted, "s8"));
            assertEquals(List.of(published.imageName()), restarted.imageNames().stream()
                    .filter(published.imageName()::equals).toList());
            assertEquals(1, restarted.imageNames().size(), "the first switch removes the unreferenced image");
        }
    }

    @Test
    void anUncertainSwitchFencesTheOwnerAndARestartValidatesTheSurvivingPointer() throws Exception {
        for (Cut cut : List.of(Cut.POINTER_SWITCHED, Cut.DIRECTORY_SYNCED)) {
            var chain = new Chain("live-" + cut, 1).through(4);
            Path root = temp.resolve("root-" + cut);
            var armed = new AtomicReference<Boolean>(false);
            var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, hookCut -> {
                if (armed.get() && hookCut == cut) {
                    throw new IOException("injected failure at " + hookCut);
                }
            });
            var first = publisher.publish(publisher.begin(), chain.stage(publisher, "s4"));
            chain.through(8);
            Path stage = chain.stage(publisher, "s8");
            armed.set(true);
            var failure = assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), stage));
            assertTrue(failure.getMessage().contains("uncertain"));
            assertThrows(IOException.class, publisher::current, "no purge may rely on an uncertain publication");
            assertThrows(IOException.class, publisher::begin);
            assertThrows(IOException.class, publisher::pin);
            assertThrows(IOException.class, () -> publisher.publish(null, stage));
            publisher.retire();
            publisher.close();
            try (var restarted = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
                // The rename completed before either cut, so the surviving pointer names the new base.
                assertEquals(8, restarted.current().orElseThrow().index(), cut.name());
                assertTrue(first.index() < 8);
                assertEquals(1, restarted.imageNames().size());
            }
        }
    }

    @Test
    void damagedOrMismatchedPublicationStateFailsClosed() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            publisher.publish(publisher.begin(), chain.stage(publisher, "s5"));
        }
        Path pointer = root.resolve(CheckpointPublisher.POINTER);
        byte[] good = Files.readAllBytes(pointer);

        byte[] flipped = good.clone();
        flipped[good.length / 2] ^= 1;
        assertOpenFails(root, pointer, flipped);
        assertOpenFails(root, pointer, java.util.Arrays.copyOf(good, good.length - 1));
        Files.write(pointer, new byte[5_000]);
        assertTrue(assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT))
                .getMessage().contains("small regular file"));
        assertOpenFails(root, pointer, new byte[0]);

        Files.write(pointer, good);
        try (var ok = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertEquals(5, ok.current().orElseThrow().index());
        }

        var wrong = new Identity(GROUP, INCARNATION, ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {7})));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, wrong, LIMIT));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, 1));

        Path image;
        try (Stream<Path> images = Files.list(root.resolve(CheckpointPublisher.IMAGES))) {
            image = images.findFirst().orElseThrow();
        }
        byte[] manifest = Files.readAllBytes(image.resolve(CheckpointStage.MANIFEST));
        flipByte(image.resolve(CheckpointStage.MANIFEST));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
        Files.write(image.resolve(CheckpointStage.MANIFEST), manifest);

        flipByte(copiedFile(image));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
        flipByte(copiedFile(image));

        Path moved = Files.move(image, temp.resolve("moved-image"));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT), "missing image");
        Files.move(moved, image);

        Files.delete(pointer);
        Files.createSymbolicLink(pointer, temp.resolve("moved-pointer-target"));
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
        Files.delete(pointer);
        Files.write(pointer, good);
        try (var recovered = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertEquals(5, recovered.current().orElseThrow().index());
        }

        // A lost pointer is not evidence of an empty history, so the image stays where it is.
        Files.delete(pointer);
        try (var lost = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertTrue(lost.current().isEmpty());
            assertEquals(1, lost.imageNames().size());
        }
    }

    @Test
    void aSecondOwnerIsRefusedWhileTheFirstIsOpen() throws Exception {
        Path root = temp.resolve("root");
        try (var first = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            var failure = assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
            assertTrue(failure.getMessage().contains("owned"));
            assertThrows(IOException.class, () -> CheckpointPublisher.create(root, IDENTITY, LIMIT));
            assertDoesNotThrow(first::begin);
        }
        try (var next = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertDoesNotThrow(next::begin);
        }
        var closed = CheckpointPublisher.open(root, IDENTITY, LIMIT);
        closed.close();
        closed.close();
        assertThrows(IOException.class, closed::begin);
    }

    @Test
    void concurrentPublishersEndAtTheHighestPosition() throws Exception {
        var chain = new Chain("live", 1).through(3);
        for (int round = 0; round < 4; round++) {
            Path root = temp.resolve("root-" + round);
            try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
                Path low = chain.stage(publisher, "low");
                chain.through(chain.next + 4);
                Path high = chain.stage(publisher, "high");
                var lowTicket = publisher.begin();
                var highTicket = publisher.begin();
                var start = new CountDownLatch(1);
                var failures = new AtomicReference<List<Throwable>>(new java.util.concurrent.CopyOnWriteArrayList<>());
                var threads = List.of(
                        new Thread(() -> run(start, failures, () -> publisher.publish(lowTicket, low))),
                        new Thread(() -> run(start, failures, () -> publisher.publish(highTicket, high))));
                threads.forEach(Thread::start);
                start.countDown();
                for (Thread thread : threads) {
                    thread.join(60_000);
                }
                failures.get().forEach(failure -> assertInstanceOf(PublicationRejectedException.class, failure));
                assertEquals(chain.next - 1, publisher.current().orElseThrow().index());
                assertEquals(1, publisher.imageNames().size());
            }
            try (var reopened = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
                assertEquals(chain.next - 1, reopened.current().orElseThrow().index());
            }
        }
    }

    @Test
    void aPointerThatDoesNotMatchItsImageFailsClosedEvenWhenItsOwnDigestIsValid() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path root = temp.resolve("root");
        CheckpointPublisher.Published published;
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            published = publisher.publish(publisher.begin(), chain.stage(publisher, "s5"));
        }
        Path pointer = root.resolve(CheckpointPublisher.POINTER);
        byte[] manifestDigest = CheckpointManifest.sha256(
                Files.readAllBytes(published.directory().resolve(CheckpointStage.MANIFEST)));
        var image = published.directory();
        var manifest = published.manifest();

        byte[] genuine = CheckpointPublisher.encodePointer(published, manifestDigest);
        Files.write(pointer, genuine);
        try (var ok = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertEquals(5, ok.current().orElseThrow().index());
        }

        var forgedPositions = List.of(
                new CheckpointPublisher.Published(published.term(), published.index() + 1, published.imageName(),
                        image, manifest),
                new CheckpointPublisher.Published(published.term() + 1, published.index(), published.imageName(),
                        image, manifest),
                new CheckpointPublisher.Published(published.term(), published.index(), "image-missing", image, manifest),
                new CheckpointPublisher.Published(published.term(), published.index(), "..", image, manifest),
                new CheckpointPublisher.Published(published.term(), published.index(), "a/b", image, manifest),
                new CheckpointPublisher.Published(published.term(), published.index(), "x".repeat(129), image, manifest));
        for (var forged : forgedPositions) {
            try {
                Files.write(pointer, CheckpointPublisher.encodePointer(forged, manifestDigest));
            } catch (IllegalArgumentException | java.nio.BufferOverflowException e) {
                continue;
            }
            assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT),
                    forged.imageName() + "@" + forged.index());
        }

        byte[] otherDigest = CheckpointManifest.sha256(new byte[] {4});
        Files.write(pointer, CheckpointPublisher.encodePointer(published, otherDigest));
        assertTrue(assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT))
                .getMessage().contains("does not match"));

        for (int field : new int[] {0, 7}) {
            byte[] body = java.util.Arrays.copyOf(genuine, genuine.length - CheckpointManifest.DIGEST_BYTES);
            body[field] ^= 0x7f;
            Files.write(pointer, ByteBuffer.allocate(genuine.length).put(body)
                    .put(CheckpointManifest.sha256(body)).array());
            assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT), "field " + field);
        }

        // A different but internally valid image under the pointed-to name is not the published one.
        var otherChain = new Chain("other-live", 1).through(8);
        Path otherRoot = temp.resolve("other-root");
        Path otherImage;
        try (var other = CheckpointPublisher.create(otherRoot, IDENTITY, LIMIT)) {
            otherImage = other.publish(other.begin(), otherChain.stage(other, "s8")).directory();
        }
        Files.write(pointer, genuine);
        Path moved = Files.move(image, temp.resolve("original-image"));
        snapshot(otherImage, image);
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
        CheckpointStage.deleteTree(image);
        Files.move(moved, image);
        try (var restored = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertEquals(5, restored.current().orElseThrow().index());
        }
    }

    @Test
    void aStageAlteredAfterItsManifestWasCheckedNeverReachesThePointer() throws Exception {
        var chain = new Chain("live", 1).through(5);
        var stageHolder = new AtomicReference<Path>();
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, cut -> {
            if (cut == Cut.MANIFEST_CHECKED) {
                // Models a writer that still reaches the staging directory after the cheap checks.
                try {
                    flipByte(copiedFile(stageHolder.get()));
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
        })) {
            Path stage = chain.stage(publisher, "s5");
            stageHolder.set(stage);
            assertThrows(IOException.class, () -> publisher.publish(publisher.begin(), stage));
            assertTrue(publisher.current().isEmpty());
            assertEquals(List.of(), publisher.imageNames());
            assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER)));
            assertDoesNotThrow(publisher::begin);
        }
    }

    @Test
    void aLowerTermAtAHigherIndexAndAnOversizedStageAreRejected() throws Exception {
        var high = new Chain("live-high-term", 2).through(6);
        var low = new Chain("live-low-term", 1).through(9);
        try (var publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT)) {
            publisher.publish(publisher.begin(), high.stage(publisher, "term2"));
            var failure = assertThrows(PublicationRejectedException.class,
                    () -> publisher.publish(publisher.begin(), low.stage(publisher, "term1")));
            assertTrue(failure.getMessage().contains("term"));
            assertEquals(6, publisher.current().orElseThrow().index());
        }
        try (var small = CheckpointPublisher.create(temp.resolve("small-root"), IDENTITY, 1_000)) {
            Path stage = CheckpointStage.stage(low.store, small.stagingDirectory(), "big", IDENTITY, LIMIT).directory();
            assertThrows(IOException.class, () -> small.publish(small.begin(), stage));
            assertTrue(small.current().isEmpty());
            assertEquals(List.of(), small.imageNames());
        }
    }

    @Test
    void staleLeftoversAndUnsafeDirectoriesAreHandled() throws Exception {
        var chain = new Chain("live", 1).through(5);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            // A stale pointer.tmp, even a directory, never blocks or leaks into a publication.
            Path tmp = Files.createDirectory(root.resolve(CheckpointPublisher.POINTER_TMP));
            Files.writeString(tmp.resolve("junk"), "x");
            var published = publisher.publish(publisher.begin(), chain.stage(publisher, "s5"));
            assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER_TMP)));

            // A RocksDB checkpoint.tmp left by a crash inside a stage is removed with the stage on open.
            Path orphan = Files.createDirectories(publisher.stagingDirectory().resolve("crashed")
                    .resolve("checkpoint.tmp"));
            Files.writeString(orphan.resolve("000001.sst"), "x");
            assertFalse(publisher.hasUnreferencedImages());
            publisher.close();
            try (var reopened = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
                assertEquals(published.index(), reopened.current().orElseThrow().index());
                try (Stream<Path> staged = Files.list(reopened.stagingDirectory())) {
                    assertEquals(0, staged.count());
                }
            }
        }
        Path linkedRoot = temp.resolve("linked-root");
        try (var created = CheckpointPublisher.create(linkedRoot, IDENTITY, LIMIT)) {
            assertTrue(created.current().isEmpty());
        }
        Path victim = Files.createDirectory(temp.resolve("victim"));
        Files.writeString(victim.resolve("precious"), "keep");
        Path staging = linkedRoot.resolve(CheckpointPublisher.STAGING);
        Files.delete(staging);
        Files.createSymbolicLink(staging, victim);
        assertThrows(IOException.class, () -> CheckpointPublisher.open(linkedRoot, IDENTITY, LIMIT));
        assertTrue(Files.exists(victim.resolve("precious")), "a linked staging directory must never be emptied");
        // The failed open released the lock again.
        Files.delete(staging);
        Files.createDirectory(staging);
        try (var repaired = CheckpointPublisher.open(linkedRoot, IDENTITY, LIMIT)) {
            assertDoesNotThrow(repaired::begin);
        }
    }

    @Test
    void retirementDoesNotWaitForAPublicationInFlight() throws Exception {
        var chain = new Chain("live", 1).through(5);
        var holder = new AtomicReference<CheckpointPublisher>();
        var retiredWhileBlocked = new AtomicReference<Boolean>();
        try (var publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT, cut -> {
            if (cut == Cut.POINTER_STAGED) {
                var retirer = new Thread(() -> holder.get().retire());
                retirer.start();
                try {
                    retirer.join(10_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                retiredWhileBlocked.set(!retirer.isAlive());
            }
        })) {
            holder.set(publisher);
            Path stage = chain.stage(publisher, "s5");
            assertThrows(PublicationRejectedException.class, () -> publisher.publish(publisher.begin(), stage));
            assertEquals(Boolean.TRUE, retiredWhileBlocked.get(), "retire() must not wait for the publishing thread");
            assertTrue(publisher.current().isEmpty());
        }
    }

    @Test
    void whenTheHigherPublisherWinsTheRaceTheLowerOneIsRejected() throws Exception {
        var chain = new Chain("live", 1).through(3);
        var holder = new AtomicReference<CheckpointPublisher>();
        var highInside = new CountDownLatch(1);
        var releaseHigh = new CountDownLatch(1);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT, cut -> {
            if (cut == Cut.IMAGE_SYNCED && highInside.getCount() > 0) {
                highInside.countDown();
                try {
                    releaseHigh.await(30, java.util.concurrent.TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            holder.set(publisher);
            Path low = chain.stage(publisher, "low");
            chain.through(8);
            Path high = chain.stage(publisher, "high");
            var lowTicket = publisher.begin();
            var highTicket = publisher.begin();
            var failures = new AtomicReference<List<Throwable>>(new java.util.concurrent.CopyOnWriteArrayList<>());
            var highThread = new Thread(() -> run(new CountDownLatch(0), failures,
                    () -> publisher.publish(highTicket, high)));
            highThread.start();
            assertTrue(highInside.await(30, java.util.concurrent.TimeUnit.SECONDS));
            var lowThread = new Thread(() -> run(new CountDownLatch(0), failures,
                    () -> publisher.publish(lowTicket, low)));
            lowThread.start();
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
            while (lowThread.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(Thread.State.BLOCKED, lowThread.getState(), "the second publisher waits for the owner");
            releaseHigh.countDown();
            highThread.join(60_000);
            lowThread.join(60_000);
            assertFalse(highThread.isAlive() || lowThread.isAlive());
            assertEquals(1, failures.get().size());
            assertInstanceOf(PublicationRejectedException.class, failures.get().getFirst());
            assertEquals(8, publisher.current().orElseThrow().index());
        }
    }

    @Test
    void aPinCanBeReleasedFromAnotherThreadAndAnOwnerInAnotherProcessIsExcluded() throws Exception {
        var chain = new Chain("live", 1).through(4);
        Path root = temp.resolve("root");
        try (var publisher = CheckpointPublisher.create(root, IDENTITY, LIMIT)) {
            publisher.publish(publisher.begin(), chain.stage(publisher, "s4"));
            var pin = publisher.pin();
            var releaser = new Thread(pin::close);
            releaser.start();
            releaser.join(30_000);
            assertFalse(releaser.isAlive());
        }
        String javaBinary = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var child = new ProcessBuilder(javaBinary, "--enable-native-access=ALL-UNNAMED", "-cp",
                System.getProperty("java.class.path"), CheckpointPublisherLockHolder.class.getName(), root.toString())
                .redirectErrorStream(true).start();
        try {
            var output = new java.io.BufferedReader(new java.io.InputStreamReader(child.getInputStream(),
                    java.nio.charset.StandardCharsets.US_ASCII));
            assertEquals("locked", output.readLine(), "the child process must take ownership");
            var failure = assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
            assertTrue(failure.getMessage().contains("another process"), failure.getMessage());
        } finally {
            child.getOutputStream().close();
            assertTrue(child.waitFor(30, java.util.concurrent.TimeUnit.SECONDS));
        }
        try (var after = CheckpointPublisher.open(root, IDENTITY, LIMIT)) {
            assertEquals(4, after.current().orElseThrow().index());
        }
    }

    private interface Action {
        void run() throws IOException;
    }

    private static void run(CountDownLatch start, AtomicReference<List<Throwable>> failures, Action action) {
        try {
            start.await();
            action.run();
        } catch (Throwable failure) {
            failures.get().add(failure);
        }
    }

    private void assertOpenFails(Path root, Path pointer, byte[] contents) throws IOException {
        Files.write(pointer, contents);
        assertThrows(IOException.class, () -> CheckpointPublisher.open(root, IDENTITY, LIMIT));
    }

    private static void snapshot(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                Path destination = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(path, destination);
                }
            }
        }
    }

    private static Path copiedFile(Path stage) throws IOException {
        // MANIFEST files are copied by RocksDB, whereas SST and OPTIONS files are hard-linked to the live store.
        try (Stream<Path> files = Files.list(stage.resolve(CheckpointStage.DATA))) {
            return files.filter(path -> path.getFileName().toString().startsWith("MANIFEST-")).findFirst()
                    .orElseThrow(() -> new AssertionError("RocksDB did not write a MANIFEST file"));
        }
    }

    private static void flipByte(Path file) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length / 2] ^= 0x01;
        Files.write(file, bytes, StandardOpenOption.TRUNCATE_EXISTING);
    }

    private static ByteString id(long sequence) {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(TIME << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | sequence)
                .array());
    }

    private static ByteString hex(String encoded) {
        return ByteString.copyFrom(HexFormat.of().parseHex(encoded));
    }

    /** As in VoterGenesisTest: the lock of a publisher that could not be closed ends only with the process. */
    @Test
    void aPublisherThatWasNeverClosedKeepsItsLock() throws Exception {
        Path root = temp.resolve("root");
        var collected = new java.lang.ref.WeakReference<>(new Object());
        CheckpointPublisher.create(root, IDENTITY, LIMIT);
        while (collected.get() != null) {
            System.gc();
        }
        for (int i = 0; i < 5; i++) {
            System.gc();
            Thread.sleep(50);
        }
        assertEquals(2, VoterGenesisTest.probeOtherProcess(root.resolve(CheckpointPublisher.LOCK_FILE)));
    }
}
