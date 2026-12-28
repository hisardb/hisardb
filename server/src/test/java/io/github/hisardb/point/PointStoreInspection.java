package io.github.hisardb.point;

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
        try (var options = RocksPointStore.writableOptions(); var familyOptions = new ColumnFamilyOptions()) {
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

    /** How many tables of the values wait at level 0. */
    static int level0Tables(RocksPointStore store) throws Exception {
        var values = (ColumnFamilyHandle) ((List<?>) field(store, "families")).get(1);
        return Integer.parseInt(((RocksDB) field(store, "db")).getProperty(values, "rocksdb.num-files-at-level0"));
    }

    /** Compacts a running voter's whole store, which replaces its tables, and returns once that is done. */
    static void compact(RatisPointNode node) throws Exception {
        compact((RocksPointStore) field(field(node, "stateMachine"), "store"));
    }

    static void compact(RocksPointStore store) throws Exception {
        var db = (RocksDB) field(store, "db");
        @SuppressWarnings("unchecked")
        var families = (List<ColumnFamilyHandle>) field(store, "families");
        try (var options = new org.rocksdb.CompactRangeOptions().setBottommostLevelCompaction(
                org.rocksdb.CompactRangeOptions.BottommostLevelCompaction.kForce)) {
            for (var family : families) {
                db.compactRange(family, null, null, options);
            }
        }
    }

    /**
     * Gives the values {@code tables} tables at level 0 and keeps RocksDB from compacting, but not from flushing, until
     * the returned handle is closed: the process has no thread for compactions meanwhile, unless another database is opened. The tables hold a key below every key the tests use.
     */
    static AutoCloseable holdLevel0Tables(RocksPointStore store, int tables) throws Exception {
        var db = (RocksDB) field(store, "db");
        var values = (ColumnFamilyHandle) ((List<?>) field(store, "families")).get(1);
        db.setOptions(values, org.rocksdb.MutableColumnFamilyOptions.builder().setDisableAutoCompactions(true).build());
        try (var flush = new org.rocksdb.FlushOptions().setWaitForFlush(true).setAllowWriteStall(true)) {
            while (Integer.parseInt(db.getProperty(values, "rocksdb.num-files-at-level0")) < tables) {
                db.put(values, new byte[] {0}, new byte[] {1});
                db.flush(flush, values);
            }
        }
        var env = org.rocksdb.Env.getDefault();
        env.setBackgroundThreads(0, org.rocksdb.Priority.LOW);
        db.setOptions(values, org.rocksdb.MutableColumnFamilyOptions.builder().setDisableAutoCompactions(false).build());
        return () -> env.setBackgroundThreads(1, org.rocksdb.Priority.LOW);
    }

    /** The directory of a running voter's live generation. */
    static Path liveStore(RatisPointNode node) throws Exception {
        return ((RocksPointStore) field(field(node, "stateMachine"), "store")).directory();
    }

    private static Object field(Object owner, String name) throws ReflectiveOperationException {
        var field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    /** The table bytes under {@code root}, a file with several hard links counted once: what tables take on disk. */
    static long tableBytes(Path root) throws java.io.IOException {
        var seen = new java.util.HashSet<Object>();
        long bytes = 0;
        try (var files = java.nio.file.Files.walk(root)) {
            for (Path file : (Iterable<Path>) files.filter(path -> path.toString().endsWith(".sst"))::iterator) {
                try {
                    var attributes = java.nio.file.Files.readAttributes(file,
                            java.nio.file.attribute.BasicFileAttributes.class);
                    if (seen.add(attributes.fileKey())) {
                        bytes += attributes.size();
                    }
                } catch (java.nio.file.NoSuchFileException deletedMeanwhile) {
                    // A compaction or a prune removed it.
                }
            }
        } catch (java.io.UncheckedIOException deletedMeanwhile) {
            return tableBytes(root);
        }
        return bytes;
    }

    static String hex(String ascii) {
        return java.util.HexFormat.of().formatHex(ascii(ascii));
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
