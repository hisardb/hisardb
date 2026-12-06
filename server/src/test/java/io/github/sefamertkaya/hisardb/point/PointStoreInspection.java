package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/** Read-only assertions against a generation after its writer has closed. */
final class PointStoreInspection {
    private PointStoreInspection() {}

    static void assertCommittedPut(Path path, long term, long index, PointCommand.Put command) throws Exception {
        readStore(path, (db, families) -> {
            var marker = readMarker(db, families.get(0));
            assertEquals(1, marker.getInt(), "point store format");
            byte[] incarnation = new byte[PointCommand.IDENTITY_BYTES];
            marker.get(incarnation);
            assertArrayEquals(command.incarnation().toByteArray(), incarnation, "stored incarnation");
            long actualTerm = marker.getLong();
            long actualIndex = marker.getLong();
            assertTrue(actualIndex >= index, "durable position must include the Put");
            if (actualIndex == index) {
                assertEquals(term, actualTerm, "term at the Put position");
            } else {
                assertTrue(actualTerm >= term, "durable term cannot regress");
            }
            assertArrayEquals(command.value().toByteArray(), db.get(families.get(1), command.key().toByteArray()),
                    "persisted value");
            byte[] identity = command.key().concat(command.mutationId()).toByteArray();
            assertArrayEquals(command.fingerprint().toByteArray(), db.get(families.get(2), identity),
                    "persisted retry fingerprint");
        });
    }

    static ByteBuffer readMarker(RocksDB db, ColumnFamilyHandle metadata) throws RocksDBException {
        byte[] encoded = db.get(metadata, ascii("point-state"));
        assertNotNull(encoded, "persisted point marker");
        return ByteBuffer.wrap(encoded);
    }

    @FunctionalInterface
    interface StoreCheck {
        void verify(RocksDB db, List<ColumnFamilyHandle> handles) throws Exception;
    }

    static void readStore(Path path, StoreCheck check) throws Exception {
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

    static String hex(String ascii) {
        return java.util.HexFormat.of().formatHex(ascii(ascii));
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
