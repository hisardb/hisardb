package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.server.storage.RaftStorageMetadata;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RateLimiter;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteOptions;

/**
 * ADR 0007 (M1-27): a fail stop ends the process at once also while RocksDB compacts. A plain {@code Runtime.halt} waits
 * for the compaction and, because the values have a Java event listener, never ends.
 */
@Timeout(120)
class FailStopExitTest {
    @TempDir
    Path directory;

    /** From the node's own fail stop, and from the patched Ratis class that cannot persist the term and vote. */
    @ParameterizedTest
    @ValueSource(strings = {"node", "raft-meta"})
    void aFailStopDuringACompactionEndsTheProcessAtOnce(String source) throws Exception {
        Path console = directory.resolve("console");
        var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
                Child.class.getName(), directory.resolve("live").toString(), source)
                .redirectErrorStream(true).redirectOutput(console.toFile()).start();
        try {
            while (!Files.readString(console).contains("HisarDB fail stop")) {
                assertTrue(child.isAlive(), () -> read(console));
                TimeUnit.MILLISECONDS.sleep(5);
            }
            // The compaction itself would take more than a minute.
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), () -> "still running: " + read(console));
            assertEquals(FailStop.EXIT_STATUS, child.exitValue(), () -> read(console));
        } finally {
            child.destroyForcibly();
        }
    }

    private static String read(Path console) {
        try {
            return Files.readString(console);
        } catch (java.io.IOException unreadable) {
            return unreadable.toString();
        }
    }

    /** A voter's values options and listener, with a compaction too slow to end. */
    static final class Child {
        public static void main(String[] args) throws Exception {
            RocksDB.loadLibrary();
            var limiter = new RateLimiter(1L << 40);
            var options = RocksPointStore.writableOptions().setCreateIfMissing(true).setRateLimiter(limiter)
                    .setListeners(List.of(new ValueCompactor.Passes(Path.of(args[0]))));
            var families = new ArrayList<ColumnFamilyHandle>();
            var db = RocksDB.open(options, args[0], List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY,
                    RocksPointStore.valuesOptions().setWriteBufferSize(4 << 20).setDisableAutoCompactions(true))),
                    families);
            var random = new Random(1);
            var writes = new WriteOptions();
            byte[] value = new byte[4096];
            for (int i = 0; i < 16_384; i++) {
                random.nextBytes(value);
                db.put(families.getFirst(), writes, ("key-" + random.nextInt(100_000)).getBytes(), value);
            }
            limiter.setBytesPerSecond(1 << 20);
            db.enableAutoCompaction(families);
            while (db.getLongProperty("rocksdb.num-running-compactions") == 0) {
                TimeUnit.MILLISECONDS.sleep(1);
            }
            if (args[1].equals("node")) {
                FailStop.EXIT.stop("test", null);
            }
            // The parent directory does not exist, so the write fails.
            var type = Class.forName("org.apache.ratis.server.storage.RaftStorageMetadataFileImpl");
            var create = type.getDeclaredConstructor(File.class);
            create.setAccessible(true);
            var persist = type.getDeclaredMethod("persist", RaftStorageMetadata.class);
            persist.setAccessible(true);
            persist.invoke(create.newInstance(new File(args[0], "missing/raft-meta")),
                    RaftStorageMetadata.valueOf(1, org.apache.ratis.protocol.RaftPeerId.valueOf("n0")));
        }
    }
}
