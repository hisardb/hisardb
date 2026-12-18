package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteOptions;

class CheckpointRestoreTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString GROUP = hex("0102030405060708090a0b0c0d0e0f10");
    private static final ByteString VOTERS = ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {1}));
    private static final Identity IDENTITY = new Identity(GROUP, INCARNATION, VOTERS);
    private static final long LIMIT = 64L << 20;
    private static final long START = 10_000;
    private static final long STEP_MILLIS = 10_000;
    private static final int LAST = 60;
    private static final int BASE = 30;

    @TempDir
    Path temp;

    private final List<AutoCloseable> open = new ArrayList<>();

    @AfterEach
    void closeResources() throws Exception {
        for (int i = open.size() - 1; i >= 0; i--) {
            open.get(i).close();
        }
    }

    /** One committed log position: either a point command or a metadata-only entry. */
    private record Entry(long term, long index, PointCommand command) {}

    /**
     * A deterministic history with metadata entries, reads, overwrites, deletes, retained and expired retries, a term
     * change and a clock that moves past the retention window so outcomes are pruned.
     */
    private static List<Entry> history() {
        var entries = new ArrayList<Entry>();
        var commands = new java.util.HashMap<Integer, PointCommand.Mutation>();
        entries.add(new Entry(1, 0, null));
        entries.add(new Entry(1, 1, new PointCommand.Bootstrap(INCARNATION, START)));
        for (int i = 2; i <= LAST; i++) {
            long term = i <= 25 ? 1 : 2;
            long time = START + (long) i * STEP_MILLIS;
            PointCommand command;
            if (i % 7 == 0) {
                command = null;
            } else if (i % 6 == 0) {
                command = new PointCommand.Get(key(i % 4));
            } else if (i % 11 == 0) {
                command = commands.get(i - 3);
            } else if (i % 13 == 0) {
                command = commands.get(i - 20);
            } else if (i % 5 == 0) {
                var delete = new PointCommand.Delete(key(i % 4), INCARNATION, id(time, i), time);
                commands.put(i, delete);
                command = delete;
            } else {
                var put = new PointCommand.Put(key(i % 4), value(i), INCARNATION, id(time, i), time);
                commands.put(i, put);
                command = put;
            }
            entries.add(new Entry(term, i, command));
        }
        return entries;
    }

    private static PointResult applyTo(RocksPointStore store, Entry entry) throws IOException {
        if (entry.command() == null) {
            store.advance(entry.term(), entry.index());
            return null;
        }
        return store.apply(entry.term(), entry.index(), entry.command());
    }

    private RocksPointStore boundStore(String name) throws IOException {
        var store = track(RocksPointStore.create(temp.resolve(name), INCARNATION));
        store.bindCheckpointIdentity(IDENTITY);
        return store;
    }

    @Test
    void aRestoredGenerationPlusTheSuffixEqualsAStoreThatAppliedTheWholeHistory() throws Exception {
        var script = history();
        var reference = boundStore("reference");
        var live = boundStore("live");
        var publisher = track(CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT));
        var referenceResults = new ArrayList<PointResult>();
        for (Entry entry : script) {
            referenceResults.add(applyTo(reference, entry));
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        var published = publisher.publish(publisher.begin(), CheckpointStage.stage(live, publisher.stagingDirectory(),
                "base", IDENTITY, LIMIT).directory());
        assertEquals(BASE, published.index());
        assertTrue(script.stream().anyMatch(entry -> entry.command() instanceof PointCommand.Mutation
                && entry.index() > 15 && entry.index() <= BASE), "the base must hold retry state");

        Path generation = temp.resolve("restored");
        var restored = track(CheckpointRestore.restore(publisher, generation, IDENTITY, LIMIT,
                (term, index, command) -> {}));
        assertEquals(java.util.Optional.of(ClusterProfile.REFERENCE), restored.committedProfile(),
                "the base carries the profile of the committed bootstrap");
        for (Entry entry : script) {
            if (entry.index() > BASE) {
                assertEquals(referenceResults.get((int) entry.index()), applyTo(restored, entry),
                        "result at index " + entry.index());
            }
        }
        reference.close();
        restored.close();
        var expected = dump(temp.resolve("reference"));
        var actual = dump(generation);
        assertEquals(expected.keySet(), actual.keySet());
        for (String family : expected.keySet()) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        assertFalse(expected.get("outcomes").isEmpty(), "the comparison must include retry state");
        assertNotEquals(expected.get("default"), dump(temp.resolve("live")).get("default"),
                "the live store at the base is a different state, so the comparison is not vacuous");
    }

    @Test
    void restoringAndWritingNeverChangesThePublishedImage() throws Exception {
        var script = history();
        var live = boundStore("live");
        var publisher = track(CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT));
        for (Entry entry : script) {
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        var published = publisher.publish(publisher.begin(), CheckpointStage.stage(live, publisher.stagingDirectory(),
                "base", IDENTITY, LIMIT).directory());
        var before = fingerprint(published.directory());

        var restored = track(CheckpointRestore.restore(publisher, temp.resolve("restored"), IDENTITY, LIMIT,
                (term, index, command) -> {}));
        try (Stream<Path> tables = Files.list(published.data())) {
            var imageTables = tables.filter(path -> path.getFileName().toString().endsWith(".sst")).toList();
            assertFalse(imageTables.isEmpty(), "the base must hold table files");
            for (Path table : imageTables) {
                assertTrue(Files.isSameFile(table, temp.resolve("restored").resolve(table.getFileName())),
                        "table files are hard-linked, not copied: " + table.getFileName());
            }
        }
        for (Entry entry : script) {
            if (entry.index() > BASE) {
                applyTo(restored, entry);
            }
        }
        restored.close();
        assertEquals(before, fingerprint(published.directory()), "after open and writes");
        // Flush and full compaction rewrite the generation's tables and unlink the obsolete linked ones.
        flushAndCompact(temp.resolve("restored"));
        assertEquals(before, fingerprint(published.directory()), "after flush and compaction");
        assertDoesNotThrow(() -> CheckpointStage.verify(published.directory(), IDENTITY, LIMIT));

        // The pin taken for the restore is gone, so a later publication removes the older image.
        for (Entry entry : script) {
            if (entry.index() > BASE) {
                applyTo(live, entry);
            }
        }
        var later = publisher.publish(publisher.begin(), CheckpointStage.stage(live, publisher.stagingDirectory(),
                "later", IDENTITY, LIMIT).directory());
        assertEquals(List.of(later.imageName()), publisher.imageNames());
    }

    @Test
    void restoreRejectsAWrongPositionIncarnationOrOccupancyAndRemovesTheGeneration() throws Exception {
        var live = boundStore("live");
        for (Entry entry : history()) {
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        Path data = CheckpointStage.stage(live, Files.createDirectory(temp.resolve("staging")), "s", IDENTITY, LIMIT)
                .data();
        var other = hex("ff009b6fa72149c3a2057812b978887b");

        for (var attempt : List.of(
                new long[] {1, BASE}, new long[] {2, BASE - 1}, new long[] {2, BASE + 1}, new long[] {0, 0})) {
            Path target = temp.resolve("target-" + attempt[0] + "-" + attempt[1]);
            assertThrows(IOException.class, () -> RocksPointStore.restore(target, data, INCARNATION, attempt[0],
                    attempt[1], (term, index, command) -> {}), attempt[0] + "/" + attempt[1]);
            assertFalse(Files.exists(target), "a failed restore removes its generation");
        }
        try (var accepted = RocksPointStore.restore(temp.resolve("accepted"), data, INCARNATION, 2, BASE,
                (term, index, command) -> {})) {
            assertDoesNotThrow(accepted::ensureHealthy);
        }
        Path wrongIncarnation = temp.resolve("wrong-incarnation");
        assertThrows(IOException.class, () -> RocksPointStore.restore(wrongIncarnation, data, other, 2, BASE,
                (term, index, command) -> {}));
        assertFalse(Files.exists(wrongIncarnation));

        // A marker whose occupancy counter claims retained outcomes that the families do not hold.
        Path lying = rawStore("lying", marker(1, 5, START, 3));
        Path lyingTarget = temp.resolve("lying-target");
        var failure = assertThrows(IOException.class, () -> RocksPointStore.restore(lyingTarget, lying, INCARNATION,
                1, 5, (term, index, command) -> {}));
        assertTrue(failure.getMessage().contains("occupancy"), failure.getMessage());
        assertFalse(Files.exists(lyingTarget));

        Path tooLow = rawStore("too-low", marker(1, 5, START, 0), 1, 1);
        assertThrows(IOException.class, () -> RocksPointStore.restore(temp.resolve("too-low-target"), tooLow,
                INCARNATION, 1, 5, (term, index, command) -> {}));
        Path expiryOnly = rawStore("expiry-only", marker(1, 5, START, 1), 1, 0);
        assertThrows(IOException.class, () -> RocksPointStore.restore(temp.resolve("expiry-target"), expiryOnly,
                INCARNATION, 1, 5, (term, index, command) -> {}));
        Path matching = rawStore("matching", marker(1, 5, START, 1), 1, 1);
        try (var store = RocksPointStore.restore(temp.resolve("matching-target"), matching, INCARNATION, 1, 5,
                (term, index, command) -> {})) {
            assertDoesNotThrow(store::ensureHealthy);
        }

        Path honest = rawStore("honest", marker(1, 5, START, 0));
        try (var store = RocksPointStore.restore(temp.resolve("honest-target"), honest, INCARNATION, 1, 5,
                (term, index, command) -> {})) {
            assertDoesNotThrow(store::ensureHealthy);
        }
        Path missing = rawStore("missing-marker", null);
        assertThrows(IOException.class, () -> RocksPointStore.restore(temp.resolve("missing-target"), missing,
                INCARNATION, 1, 5, (term, index, command) -> {}));
        assertThrows(IOException.class, () -> RocksPointStore.restore(temp.resolve("absent-target"),
                temp.resolve("no-such-dir"), INCARNATION, 1, 5, (term, index, command) -> {}));
    }

    @Test
    void aFilesystemWithoutLinksFallsBackToACopyWithTheSameState() throws Exception {
        var script = history();
        var live = boundStore("live");
        for (Entry entry : script) {
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        Path data = CheckpointStage.stage(live, Files.createDirectory(temp.resolve("staging")), "s", IDENTITY, LIMIT)
                .data();
        int[] attempts = {0};
        var restored = track(RocksPointStore.restore(temp.resolve("copied"), data, INCARNATION, 2, BASE,
                (term, index, command) -> {}, (link, existing) -> {
                    attempts[0]++;
                    throw new UnsupportedOperationException("links are not available");
                }));
        assertTrue(attempts[0] > 0, "the linker must have been tried");
        // ADR 0007: an I/O failure of the link is a storage failure, and a copy would hide it.
        assertThrows(IOException.class, () -> RocksPointStore.restore(temp.resolve("refused"), data, INCARNATION, 2,
                BASE, (term, index, command) -> {}, (link, existing) -> {
                    throw new java.nio.file.FileSystemException(link.toString(), null, "Read-only file system");
                }));
        assertFalse(Files.exists(temp.resolve("refused")), "a refused restore leaves no generation");
        try (Stream<Path> tables = Files.list(data)) {
            for (Path table : tables.filter(path -> path.getFileName().toString().endsWith(".sst")).toList()) {
                Path copy = temp.resolve("copied").resolve(table.getFileName());
                assertFalse(Files.isSameFile(table, copy), "a fallback copy has its own inode");
                assertEquals(Files.size(table), Files.size(copy));
            }
        }
        for (Entry entry : script) {
            if (entry.index() > BASE) {
                applyTo(restored, entry);
            }
        }
        var reference = boundStore("reference");
        for (Entry entry : script) {
            applyTo(reference, entry);
        }
        reference.close();
        restored.close();
        assertEquals(dump(temp.resolve("reference")), dump(temp.resolve("copied")));
    }

    @Test
    void aStagedRestoreAppearsUnderItsFinalNameOnlyWhenComplete() throws Exception {
        var live = boundStore("live");
        for (Entry entry : history()) {
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        Path data = CheckpointStage.stage(live, Files.createDirectory(temp.resolve("staging")), "s", IDENTITY, LIMIT)
                .data();
        Path staging = temp.resolve("restore-staging");
        Path target = temp.resolve("generation");
        try (var store = RocksPointStore.restore(target, data, INCARNATION, 2, BASE, (term, index, command) -> {},
                Files::createLink, staging)) {
            assertDoesNotThrow(store::ensureHealthy);
            assertTrue(store.isBootstrapped());
        }
        assertTrue(Files.isDirectory(target));
        assertFalse(Files.exists(staging), "the staging name is gone after the rename");

        // An existing final directory is never replaced, even when it is empty, and nothing is left behind.
        Path occupied = Files.createDirectory(temp.resolve("occupied"));
        Path secondStaging = temp.resolve("restore-second");
        assertThrows(FileAlreadyExistsException.class, () -> RocksPointStore.restore(occupied, data, INCARNATION,
                2, BASE, (term, index, command) -> {}, Files::createLink, secondStaging));
        assertTrue(Files.isDirectory(occupied));
        assertFalse(Files.exists(secondStaging));

        // A validation failure removes both names.
        Path failed = temp.resolve("failed");
        Path failedStaging = temp.resolve("restore-failed");
        assertThrows(IOException.class, () -> RocksPointStore.restore(failed, data, INCARNATION, 2, BASE + 1,
                (term, index, command) -> {}, Files::createLink, failedStaging));
        assertFalse(Files.exists(failed));
        assertFalse(Files.exists(failedStaging));
    }

    @Test
    void anExistingTargetIsNeverTouchedAndTheSuffixMustBeContiguous() throws Exception {
        var live = boundStore("live");
        var publisher = track(CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT));
        var script = history();
        for (Entry entry : script) {
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        publisher.publish(publisher.begin(), CheckpointStage.stage(live, publisher.stagingDirectory(), "base",
                IDENTITY, LIMIT).directory());

        Path existing = Files.createDirectory(temp.resolve("existing"));
        Files.writeString(existing.resolve("precious"), "keep");
        assertThrows(FileAlreadyExistsException.class, () -> CheckpointRestore.restore(publisher, existing, IDENTITY,
                LIMIT, (term, index, command) -> {}));
        assertEquals("keep", Files.readString(existing.resolve("precious")));

        var restored = track(CheckpointRestore.restore(publisher, temp.resolve("restored"), IDENTITY, LIMIT,
                (term, index, command) -> {}));
        var skipping = script.get(BASE + 2);
        assertThrows(IOException.class, () -> applyTo(restored, skipping));
        assertThrows(IOException.class, restored::ensureHealthy, "a gap fences the restored generation");
    }

    @Test
    void restoreNeedsAPublishedHealthyBase() throws Exception {
        var live = boundStore("live");
        for (Entry entry : history()) {
            if (entry.index() <= BASE) {
                applyTo(live, entry);
            }
        }
        var publisher = track(CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT));
        Path none = temp.resolve("none");
        assertThrows(IOException.class, () -> CheckpointRestore.restore(publisher, none, IDENTITY, LIMIT,
                (term, index, command) -> {}));
        assertFalse(Files.exists(none));

        var published = publisher.publish(publisher.begin(), CheckpointStage.stage(live,
                publisher.stagingDirectory(), "base", IDENTITY, LIMIT).directory());

        var wrongIdentity = new Identity(GROUP, INCARNATION,
                ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {8})));
        Path foreign = temp.resolve("foreign-target");
        assertThrows(IOException.class, () -> CheckpointRestore.restore(publisher, foreign, wrongIdentity, LIMIT,
                (term, index, command) -> {}));
        assertFalse(Files.exists(foreign));

        // A flipped bit inside a table file is invisible to RocksDB's open, so only the hash can catch it. The file is
        // replaced rather than edited because checkpoint tables are hard links to the live store's files.
        Path table;
        try (Stream<Path> files = Files.list(published.data())) {
            table = files.filter(path -> path.getFileName().toString().endsWith(".sst")).findFirst().orElseThrow();
        }
        byte[] bytes = Files.readAllBytes(table);
        bytes[bytes.length / 2] ^= 1;
        Files.delete(table);
        Files.write(table, bytes);
        Path target = temp.resolve("damaged-target");
        assertThrows(IOException.class, () -> CheckpointRestore.restore(publisher, target, IDENTITY, LIMIT,
                (term, index, command) -> {}));
        assertFalse(Files.exists(target), "an unverifiable base is never copied");
    }

    private <T extends AutoCloseable> T track(T resource) {
        open.add(resource);
        return resource;
    }

    private Path rawStore(String name, byte[] stateMarker) throws Exception {
        return rawStore(name, stateMarker, 0, 0);
    }

    private Path rawStore(String name, byte[] stateMarker, int outcomeEntries, int expiryEntries) throws Exception {
        Path directory = temp.resolve(name);
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var options = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
                var familyOptions = new ColumnFamilyOptions();
                var writes = new WriteOptions().setSync(true)) {
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor("values".getBytes(StandardCharsets.US_ASCII), familyOptions),
                    new ColumnFamilyDescriptor("outcomes".getBytes(StandardCharsets.US_ASCII), familyOptions),
                    new ColumnFamilyDescriptor("expiry".getBytes(StandardCharsets.US_ASCII), familyOptions));
            try (var db = RocksDB.open(options, directory.toString(), descriptors, handles)) {
                try {
                    for (int i = 0; i < outcomeEntries; i++) {
                        db.put(handles.get(2), writes, new byte[] {(byte) i}, new byte[] {1});
                    }
                    for (int i = 0; i < expiryEntries; i++) {
                        db.put(handles.get(3), writes, new byte[] {(byte) i}, new byte[] {1});
                    }
                    if (stateMarker != null) {
                        db.put(handles.getFirst(), writes, "point-state".getBytes(StandardCharsets.US_ASCII),
                                stateMarker);
                    }
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }
        return directory;
    }

    private static void flushAndCompact(Path generation) throws Exception {
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var options = RocksPointStore.writableOptions().setCreateIfMissing(false);
                var familyOptions = new ColumnFamilyOptions();
                var flush = new org.rocksdb.FlushOptions().setWaitForFlush(true)) {
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor("values".getBytes(StandardCharsets.US_ASCII), familyOptions),
                    new ColumnFamilyDescriptor("outcomes".getBytes(StandardCharsets.US_ASCII), familyOptions),
                    new ColumnFamilyDescriptor("expiry".getBytes(StandardCharsets.US_ASCII), familyOptions));
            try (var db = RocksDB.open(options, generation.toString(), descriptors, handles)) {
                try {
                    db.flush(flush, handles);
                    for (ColumnFamilyHandle handle : handles) {
                        db.compactRange(handle);
                    }
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }
    }

    private static byte[] marker(long term, long index, long watermark, int outcomes) {
        return ByteBuffer.allocate(2 * Integer.BYTES + 3 * Long.BYTES + 16).putInt(RocksPointStore.FORMAT_VERSION)
                .put(INCARNATION.toByteArray()).putLong(term).putLong(index).putLong(watermark).putInt(outcomes)
                .array();
    }

    private static Map<String, Map<String, String>> dump(Path generation) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        readStore(generation, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HexFormat.of().formatHex(iterator.key()), HexFormat.of().formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                result.put(names[i], entries);
            }
        });
        return result;
    }

    private static Map<String, String> fingerprint(Path image) throws IOException {
        var result = new TreeMap<String, String>();
        try (Stream<Path> files = Files.walk(image)) {
            for (Path file : (Iterable<Path>) files::iterator) {
                if (Files.isRegularFile(file)) {
                    result.put(image.relativize(file).toString(), HexFormat.of().formatHex(
                            CheckpointManifest.sha256(Files.readAllBytes(file))) + ":" + Files.size(file) + ":"
                            + Files.getLastModifiedTime(file).toMillis());
                }
            }
        }
        return result;
    }

    private static ByteString key(int n) {
        return ByteString.copyFrom(new byte[] {0, (byte) n});
    }

    private static ByteString value(int n) {
        return ByteString.copyFrom(new byte[] {(byte) 0x80, (byte) n});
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
