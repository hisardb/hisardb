package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointResult.Ack.OK;
import static io.github.sefamertkaya.hisardb.point.PointResult.Rejected.MUTATION_EXPIRED;
import static io.github.sefamertkaya.hisardb.point.PointResult.Rejected.MUTATION_ID_CONFLICT;
import static io.github.sefamertkaya.hisardb.point.PointResult.Rejected.MUTATION_INCARNATION_MISMATCH;
import static io.github.sefamertkaya.hisardb.point.PointResult.Rejected.MUTATION_TIMESTAMP_AHEAD;
import static io.github.sefamertkaya.hisardb.point.PointResult.Rejected.RETRY_CAPACITY_EXHAUSTED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;

class RocksPointStoreTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString OTHER_INCARNATION = hex("ff009b6fa72149c3a2057812b978887b");
    private static final ByteString KEY = hex("00ff");
    private static final ByteString OTHER_KEY = hex("00ff00");
    private static final ByteString OLD = hex("80");
    private static final ByteString NEW = hex("fe00");
    private static final long TIME = 10_000;

    @TempDir
    Path temp;

    @Test
    void committedMarkerCapturesItsOwnValueAndMissingDiffersFromEmpty() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            store.advance(0, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(PointResult.Missing.KEY, store.apply(1, 2, new PointCommand.Get(KEY)));
            assertEquals(OK, store.apply(1, 3, put(ByteString.EMPTY, 1)));
            var captured = store.apply(1, 4, new PointCommand.Get(KEY));
            assertEquals(OK, store.apply(1, 5, delete(KEY, 2)));
            assertEquals(PointResult.Missing.KEY, store.apply(1, 6, new PointCommand.Get(KEY)));
            assertEquals(new PointResult.Found(ByteString.EMPTY), captured);
            assertEquals(OK, store.apply(1, 7, delete(KEY, 3)));
        }
    }

    @Test
    void matchingRetryPreservesLaterWriteAndRetiredIdCannotReenter() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            assertEquals(OK, store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME)));
            var first = put(OLD, 1);
            assertEquals(OK, store.apply(1, 1, first));
            assertEquals(OK, store.apply(1, 2, put(NEW, 2)));
            assertEquals(OK, store.apply(2, 3, first));
            assertEquals(MUTATION_ID_CONFLICT, store.apply(2, 4, put(NEW, 1)));
            assertEquals(MUTATION_ID_CONFLICT, store.apply(2, 5, delete(KEY, 1)));
            assertEquals(new PointResult.Found(NEW), store.apply(2, 6, new PointCommand.Get(KEY)));
            assertEquals(OK, store.apply(2, 7, new PointCommand.Put(OTHER_KEY, OLD, INCARNATION,
                    first.mutationId(), TIME)));

            long expiration = TIME + 60_000;
            assertEquals(MUTATION_ID_CONFLICT, store.apply(2, 8, new PointCommand.Put(KEY, NEW, INCARNATION,
                    first.mutationId(), expiration - 1)));
            assertEquals(MUTATION_EXPIRED, store.apply(2, 9, new PointCommand.Put(KEY, OLD, INCARNATION,
                    first.mutationId(), expiration)));
            assertEquals(MUTATION_EXPIRED, store.apply(3, 10, first));
            assertEquals(new PointResult.Found(NEW), store.apply(3, 11, new PointCommand.Get(KEY)));
        }
    }

    @Test
    void bootstrapAndWrongIncarnationCannotAdvanceWatermarkAfterInitialization() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME + 60_000)));
            assertEquals(MUTATION_INCARNATION_MISMATCH, store.apply(1, 2,
                    new PointCommand.Put(KEY, OLD, OTHER_INCARNATION, id(TIME, 1), TIME + 60_000)));
            assertEquals(OK, store.apply(1, 3, put(OLD, 1)));

            var exactlyAllowed = new PointCommand.Put(KEY, NEW, INCARNATION, id(TIME + 5_000, 2), TIME);
            var tooFarAhead = new PointCommand.Put(KEY, OLD, INCARNATION, id(TIME + 5_001, 3), TIME);
            assertEquals(OK, store.apply(1, 4, exactlyAllowed));
            assertEquals(MUTATION_TIMESTAMP_AHEAD, store.apply(1, 5, tooFarAhead));
            assertEquals(OK, store.apply(1, 6,
                    new PointCommand.Put(KEY, OLD, INCARNATION, tooFarAhead.mutationId(), TIME + 1)));
        }
    }

    @Test
    void capacityAcceptsDuplicatesAndCleanupPrunesAtMost256RowsPerAttempt() throws Exception {
        Path path = temp.resolve("quota");
        long expiration = TIME + 60_000;
        var fresh = new PointCommand.Put(KEY, NEW, INCARNATION, id(expiration, 0), expiration);
        try (var store = RocksPointStore.create(path, INCARNATION, 257)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            for (int sequence = 1; sequence <= 257; sequence++) {
                assertEquals(OK, store.apply(1, sequence, put(OLD, sequence)));
            }
            assertEquals(OK, store.apply(1, 258, put(OLD, 1)));
            assertEquals(RETRY_CAPACITY_EXHAUSTED, store.apply(1, 259, put(NEW, 258)));
            assertEquals(new PointResult.Found(OLD), store.apply(1, 260, new PointCommand.Get(KEY)));
            assertEquals(OK, store.apply(2, 261, fresh));
            assertEquals(new PointResult.Found(NEW), store.apply(2, 262, new PointCommand.Get(KEY)));
        }

        readStore(path, (db, families) -> {
            var marker = ByteBuffer.wrap(db.get(families.get(0), ascii("point-state")));
            assertEquals(1, marker.getInt());
            byte[] incarnation = new byte[16];
            marker.get(incarnation);
            assertArrayEquals(INCARNATION.toByteArray(), incarnation);
            assertEquals(2, marker.getLong());
            assertEquals(262, marker.getLong());
            assertEquals(expiration, marker.getLong());
            assertEquals(2, marker.getInt());
            assertEquals(0, marker.remaining());

            assertArrayEquals(NEW.toByteArray(), db.get(families.get(1), KEY.toByteArray()));
            assertNull(db.get(families.get(2), KEY.concat(id(TIME, 256)).toByteArray()));
            assertNotNull(db.get(families.get(2), KEY.concat(id(TIME, 257)).toByteArray()));
            assertArrayEquals(fresh.fingerprint().toByteArray(),
                    db.get(families.get(2), KEY.concat(fresh.mutationId()).toByteArray()));
            try (var iter = db.newIterator(families.get(3))) {
                iter.seekToFirst();
                assertTrue(iter.isValid());
                var oldest = ByteBuffer.wrap(iter.key());
                assertEquals(expiration, oldest.getLong());
                assertEquals(KEY.concat(id(TIME, 257)), ByteString.copyFrom(oldest));
                iter.next();
                assertTrue(iter.isValid());
                var newest = ByteBuffer.wrap(iter.key());
                assertEquals(expiration + 60_000, newest.getLong());
                assertEquals(KEY.concat(fresh.mutationId()), ByteString.copyFrom(newest));
                iter.next();
                assertFalse(iter.isValid());
                iter.status();
            }
        });
    }

    @Test
    void failedPositionFencesLaterDataAndMetadata() throws Exception {
        Path path = temp.resolve("gap");
        try (var store = RocksPointStore.create(path, INCARNATION)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            assertThrows(IOException.class, () -> store.apply(1, 2, put(OLD, 1)));
            assertThrows(IOException.class, () -> store.advance(1, 1));
            assertThrows(IOException.class, () -> store.apply(1, 1, put(OLD, 1)));
            assertThrows(IOException.class, store::ensureHealthy);
        }
        readStore(path, (db, families) -> {
            var marker = ByteBuffer.wrap(db.get(families.get(0), ascii("point-state")));
            assertEquals(0, marker.getLong(Integer.BYTES + 16 + Long.BYTES));
            assertNull(db.get(families.get(1), KEY.toByteArray()));
        });
        assertThrows(FileAlreadyExistsException.class, () -> RocksPointStore.create(path, INCARNATION));
    }

    @Test
    void missingOrConflictingBootstrapFencesTheGeneration() throws Exception {
        try (var uninitialized = RocksPointStore.create(temp.resolve("uninitialized"), INCARNATION);
                var conflicting = RocksPointStore.create(temp.resolve("conflicting"), INCARNATION)) {
            assertThrows(IOException.class, () -> uninitialized.apply(1, 0, new PointCommand.Get(KEY)));
            assertThrows(IOException.class, uninitialized::ensureHealthy);
            assertThrows(IOException.class, () -> conflicting.apply(1, 0,
                    new PointCommand.Bootstrap(OTHER_INCARNATION, TIME)));
            assertThrows(IOException.class, conflicting::ensureHealthy);
        }
    }

    private static PointCommand.Put put(ByteString value, int sequence) {
        return new PointCommand.Put(KEY, value, INCARNATION, id(TIME, sequence), TIME);
    }

    private static PointCommand.Delete delete(ByteString key, int sequence) {
        return new PointCommand.Delete(key, INCARNATION, id(TIME, sequence), TIME);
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

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    @FunctionalInterface
    private interface StoreCheck {
        void verify(RocksDB db, List<ColumnFamilyHandle> handles) throws Exception;
    }

    private static void readStore(Path path, StoreCheck check) throws Exception {
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var options = new DBOptions(); var familyOptions = new ColumnFamilyOptions()) {
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor(ascii("values"), familyOptions),
                    new ColumnFamilyDescriptor(ascii("outcomes"), familyOptions),
                    new ColumnFamilyDescriptor(ascii("expiry"), familyOptions));
            try (var db = RocksDB.openReadOnly(options, path.toString(), descriptors, handles)) {
                try {
                    check.verify(db, handles);
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }
    }
}
