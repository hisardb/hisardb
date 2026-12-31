package io.github.hisardb.point;

import static io.github.hisardb.point.PointResult.Ack.OK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** ADR 0016 decisions 4 and 6: the definitions that a group knows, and what they say about its commands and its rows. */
class DefinitionsTest {
    private static final ByteString CLUSTER = ByteString.copyFrom(new byte[16]);
    private static final int GROUP = 1;
    private static final Ownership OWN = new Ownership(1, ByteString.copyFrom(new byte[32]), new UUID(0, 1),
            ByteString.copyFrom(new byte[] {0, 1}), null, GROUP);
    static final CollectionDefinition ORDERS = ordered(1, 1);
    static final CollectionDefinition USERS = CollectionDefinition.hashed(2, identity(2), "users", 1);
    private static final CollectionDefinition LATER = ordered(5, 5);

    @TempDir
    Path directory;

    /** Of keys below "m" in group 0 and the others in group 1. */
    static CollectionDefinition ordered(int number, int identity) {
        return new CollectionDefinition(number, identity(identity), "ordered-" + number, Strategy.ORDERED,
                List.of(text("m")), List.of(0, GROUP));
    }

    static ByteString identity(int seed) {
        byte[] bytes = new byte[CollectionDefinition.IDENTITY_BYTES];
        bytes[15] = (byte) seed;
        bytes[14] = (byte) (seed >>> 8);
        return ByteString.copyFrom(bytes);
    }

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    private static PointCommand.Define define(CollectionDefinition definition) {
        return new PointCommand.Define(definition);
    }

    private static PointCommand.Put put(ByteString key, int suffix) {
        return new PointCommand.Put(key, text("v"), CLUSTER, PointFaultCluster.uuidV7(100, suffix), 100);
    }

    private RocksPointStore store(String name) throws IOException {
        var store = RocksPointStore.create(directory.resolve(name), CLUSTER);
        store.apply(1, 0, new PointCommand.Bootstrap(CLUSTER, 100));
        return store;
    }

    private static PointResult apply(RocksPointStore store, long index, PointCommand command) throws IOException {
        return store.apply(1, index, command, null, null, true);
    }

    @Test
    void aGroupLearnsADefinitionOnceAndForGood() throws Exception {
        Path image = directory.resolve("image");
        try (var store = store("first")) {
            assertEquals(List.of(), List.copyOf(store.definitions().all()));
            assertEquals(OK, apply(store, 1, define(LATER)));
            assertEquals(OK, apply(store, 2, define(ORDERS)));
            var before = store.definitions();
            assertEquals(OK, apply(store, 3, define(ORDERS)), "a retry");
            assertSame(before, store.definitions());
            assertEquals(PointResult.NotDefined.OTHER_COLLECTION, apply(store, 4, define(ordered(1, 9))));
            assertEquals(PointResult.NotDefined.OTHER_COLLECTION,
                    apply(store, 5, define(CollectionDefinition.hashed(5, LATER.identity(), "ordered-5", 2))));
            assertEquals(List.of(ORDERS, LATER), List.copyOf(store.definitions().all()));
            assertEquals(OK, apply(store, 6, put(ORDERS.stored(text("n")), 1)));
            store.checkpointTo(image);
        }
        try (var store = RocksPointStore.restore(directory.resolve("second"), image, CLUSTER, 1, 6, (t, i, c) -> {})) {
            assertEquals(List.of(ORDERS, LATER), List.copyOf(store.definitions().all()));
            store.requireDefinitions(OWN);
            assertEquals(new PointResult.Found(text("v")), apply(store, 7, new PointCommand.Get(ORDERS.stored(text("n")))));
        }
        PointRecoveryWitness.requireDefinitions(image, OWN);
        PointRecoveryWitness.requireDefinitions(image, null);
    }

    /** With whole tables, so that only the definition itself tells: a store and an image of it are both refused. */
    @Test
    void aDamagedOrMisplacedDefinitionIsRefused() throws Exception {
        byte[] good = ORDERS.encode().toByteArray();
        byte[] version = good.clone();
        version[0] = 99;
        for (byte[] value : List.of(version, java.util.Arrays.copyOf(good, good.length - 1), new byte[0],
                LATER.encode().toByteArray())) {
            Path image = Files.createTempDirectory(directory, "damaged").resolve("image");
            try (var store = store(image.resolveSibling("store").toString())) {
                apply(store, 1, define(ORDERS));
                var db = RocksPointStore.class.getDeclaredField("db");
                var metadata = RocksPointStore.class.getDeclaredField("metadata");
                db.setAccessible(true);
                metadata.setAccessible(true);
                byte[] key = java.nio.ByteBuffer.allocate(RocksPointStore.DEFINITION_PREFIX.length + 4)
                        .put(RocksPointStore.DEFINITION_PREFIX).putInt(ORDERS.number()).array();
                var handle = (org.rocksdb.ColumnFamilyHandle) metadata.get(store);
                assertTrue(java.util.Arrays.equals(good, ((org.rocksdb.RocksDB) db.get(store)).get(handle, key)));
                ((org.rocksdb.RocksDB) db.get(store)).put(handle, key, value);
                store.checkpointTo(image);
            }
            assertThrows(StorageErrors.CheckFailed.class, () -> PointRecoveryWitness.requireDefinitions(image, OWN));
            assertThrows(StorageErrors.CheckFailed.class, () -> RocksPointStore.restore(image.resolveSibling("again"),
                    image, CLUSTER, 1, 1, (t, i, c) -> {}).close());
        }
    }

    @Test
    void aGroupTakesNoMoreThanTheLimits() throws Exception {
        try (var store = store("many")) {
            for (int number = 1; number <= Definitions.MAX; number++) {
                assertEquals(OK, apply(store, number, define(ordered(number, number))));
            }
            assertEquals(PointResult.NotDefined.TOO_MANY, apply(store, 1_001, define(ordered(1_001, 1_001))));
            assertEquals(OK, apply(store, 1_002, define(ordered(7, 7))), "one that is known");
        }
        try (var store = store("large")) {
            var bounds = IntStream.range(0, 60).mapToObj(i -> ByteString.copyFrom(new byte[] {(byte) i})
                    .concat(ByteString.copyFrom(new byte[1_000]))).toList();
            PointResult result = OK;
            int number = 0;
            while (result == OK) {
                number++;
                result = apply(store, number, define(new CollectionDefinition(number, identity(number), "c", Strategy.ORDERED,
                        bounds, IntStream.rangeClosed(0, 60).boxed().toList())));
            }
            assertEquals(PointResult.NotDefined.TOO_LARGE, result);
            assertEquals(69, store.definitions().all().size(), "4 MiB of about 60 KiB each");
        }
    }

    /** The command has no effect, not even on the applied position, and the store takes nothing any more. */
    @ParameterizedTest
    @ValueSource(strings = {"get", "put", "delete"})
    void aCommandAgainstTheDefinitionsChangesNothing(String operation) throws Exception {
        var hashed = USERS.stored(text("user-1"), text("a"));
        // An unknown collection, a key of the other group with the number of this one, and another hash.
        var wrong = List.of(ordered(3, 3).stored(text("n")), hexKey(GROUP, 1, "a"),
                hashed.substring(0, 6).concat(ByteString.copyFrom(new byte[2])).concat(hashed.substring(8)));
        for (var key : wrong) {
            String name = "wrong-" + wrong.indexOf(key);
            try (var store = store(name)) {
                assertEquals(OK, apply(store, 1, define(ORDERS)));
                assertEquals(OK, apply(store, 2, define(USERS)));
                PointCommand command = switch (operation) {
                    case "get" -> new PointCommand.Get(key);
                    case "put" -> put(key, 1);
                    default -> new PointCommand.Delete(key, CLUSTER, PointFaultCluster.uuidV7(100, 1), 100);
                };
                assertThrows(Definitions.Mismatch.class, () -> apply(store, 3, command));
                assertThrows(StorageErrors.Inactive.class, () -> apply(store, 3, define(ordered(3, 3))));
            }
            PointStoreInspection.readStore(directory.resolve(name), (db, families) -> {
                var state = PointStoreInspection.readMarker(db, families.get(0));
                assertEquals(2, state.getLong(4 + 16 + 8), "the last applied entry");
                assertNull(db.get(families.get(1), key.toByteArray()));
            });
        }
    }

    /** Before the check come those that stop the process: a gap in the log and a missing bootstrap. */
    @Test
    void aGapOrAMissingBootstrapIsNoMismatch() throws Exception {
        var unknown = put(ORDERS.stored(text("n")), 1);
        try (var store = store("gap")) {
            assertTrue(!(assertThrows(IOException.class, () -> apply(store, 2, unknown)) instanceof Definitions.Mismatch));
        }
        try (var store = RocksPointStore.create(directory.resolve("empty"), CLUSTER)) {
            assertTrue(!(assertThrows(IOException.class, () -> apply(store, 0, unknown)) instanceof Definitions.Mismatch));
        }
    }

    /** The check of a store when it is opened, and of an image before it is taken. */
    @Test
    void rowsHaveToFitTheDefinitions() throws Exception {
        var good = List.of(ORDERS.stored(text("m")), ORDERS.stored(text("n")), ORDERS.stored(text("zz")),
                LATER.stored(text("m")));
        cover("nothing", List.of(), null);
        cover("good", good, null);
        cover("unknown", List.of(good.get(0), ordered(3, 3).stored(text("n")), good.get(3)), "does not know");
        cover("unknown last", List.of(good.get(0), ordered(9, 9).stored(text("n"))), "does not know");
        cover("before the part", List.of(hexKey(GROUP, 1, "a"), good.get(1)), "does not belong to this group by");
        cover("other group", List.of(hexKey(0, 1, "a"), good.get(1)), "A row does not belong to this group");
        cover("later group", List.of(good.get(1), hexKey(2, 1, "n")), "A row does not belong to this group");
        cover("highest group", List.of(good.get(1), hexKey(65_535, 1, "n")), "A row does not belong to this group");
    }

    /** The part of a group in the middle ends before the last key, so there the last row can be the wrong one. */
    @Test
    void theLastRowOfACollectionHasToFitToo() throws Exception {
        var three = new CollectionDefinition(1, identity(1), "three", Strategy.ORDERED, List.of(text("g"), text("p")),
                List.of(0, GROUP, 2));
        try (var store = store("three")) {
            apply(store, 1, define(three));
            store.apply(1, 2, put(three.stored(text("h")), 1));
            store.requireDefinitions(OWN);
            store.apply(1, 3, put(hexKey(GROUP, 1, "q"), 2));
            assertThrows(StorageErrors.CheckFailed.class, () -> store.requireDefinitions(OWN));
        }
    }

    private static ByteString hexKey(int group, int number, String key) {
        return ByteString.copyFrom(new byte[] {(byte) (group >>> 8), (byte) group, 0, 0, 0, (byte) number})
                .concat(text(key));
    }

    private void cover(String name, List<ByteString> keys, String refusal) throws Exception {
        Path image = directory.resolve(name + " image");
        try (var store = store(name)) {
            apply(store, 1, define(ORDERS));
            apply(store, 2, define(LATER));
            for (int i = 0; i < keys.size(); i++) {
                // Without the check of the commands, as a voter with wrong software would.
                store.apply(1, 3 + i, put(keys.get(i), i + 1));
            }
            store.checkpointTo(image);
            for (org.junit.jupiter.api.function.Executable check : List.<org.junit.jupiter.api.function.Executable>of(
                    () -> store.requireDefinitions(OWN), () -> PointRecoveryWitness.requireDefinitions(image, OWN))) {
                if (refusal == null) {
                    check.execute();
                } else {
                    var failed = assertThrows(StorageErrors.CheckFailed.class, check, name);
                    assertTrue(failed.getMessage().contains(refusal), failed.getMessage());
                }
            }
        } catch (Throwable failed) {
            throw new AssertionError(name, failed);
        }
    }

    @Test
    void aScanStaysInThePartOfOneCollection() {
        var known = Definitions.NONE.with(ORDERS).with(LATER);
        var part = ORDERS.interval(GROUP);
        assertNull(known.objection(new ScanQuery(part.lower(), part.upper(), 1), GROUP));
        assertNull(known.objection(new ScanQuery(ORDERS.stored(text("n")), ORDERS.stored(text("p")), 1), GROUP));
        for (var query : List.of(new ScanQuery(null, part.upper(), 1), new ScanQuery(part.lower(), null, 1),
                new ScanQuery(part.lower(), LATER.interval(GROUP).upper(), 1),
                new ScanQuery(hexKey(GROUP, 1, "a"), part.upper(), 1),
                new ScanQuery(ordered(3, 3).interval(GROUP).lower(), ordered(3, 3).interval(GROUP).upper(), 1))) {
            assertTrue(known.objection(query, GROUP) != null, query.toString());
        }
    }

    /** For a scan over several groups. Only a group without the collection may be read without its definition. */
    @Test
    void aGroupWithoutTheCollectionGivesAnEmptyPart() {
        var orders = new WholeScan(ORDERS, null, null, null, 1);
        var part = part(orders);
        assertNull(Definitions.NONE.objectionToView(part, GROUP));
        assertNull(Definitions.NONE.with(LATER).objectionToView(part, GROUP));
        assertNull(Definitions.NONE.with(ORDERS).objectionToView(part, GROUP));

        // The number belongs to another one here, or the same collection has another number.
        var other = new CollectionDefinition(ORDERS.number(), identity(99), "other", ORDERS.strategy(), ORDERS.bounds(),
                ORDERS.groups());
        assertTrue(Definitions.NONE.with(other).objectionToView(part, GROUP) != null);
        var moved = new CollectionDefinition(ORDERS.number() + 1, ORDERS.identity(), "orders", ORDERS.strategy(),
                ORDERS.bounds(), ORDERS.groups());
        assertTrue(Definitions.NONE.with(moved).objectionToView(part, GROUP) != null);

        // Without the definition the interval still has to stay below one number.
        var tooFar = new ScanQuery(part.lower(), hexKey(GROUP, ORDERS.number() + 1, "a"), 1, ORDERS.identity());
        assertTrue(Definitions.NONE.objectionToView(tooFar, GROUP) != null);
        assertTrue(Definitions.NONE.objectionToView(new ScanQuery(part.lower(), part.upper(), 1), GROUP) != null);
        assertTrue(Definitions.NONE.objectionToView(new ScanQuery(null, part.upper(), 1, ORDERS.identity()), GROUP) != null);
        assertTrue(Definitions.NONE.objectionToView(new ScanQuery(part.lower(), null, 1, ORDERS.identity()), GROUP) != null);
    }

    private static ScanQuery part(WholeScan scan) {
        var interval = scan.collection().interval(GROUP);
        return new ScanQuery(interval.lower(), interval.upper(), 1, scan.collection().identity());
    }
}
