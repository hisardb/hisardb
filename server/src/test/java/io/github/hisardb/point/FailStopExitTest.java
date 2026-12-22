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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.DBOptions;
import org.rocksdb.RateLimiter;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteOptions;

/**
 * ADR 0007 (M1-27): the process ends at once also while RocksDB compacts. By itself every end of a JVM waits for the
 * compaction and, because the values have a Java event listener, never comes.
 */
@Timeout(120)
class FailStopExitTest {
    @TempDir
    Path directory;

    @Test
    void aFailStopDuringACompactionEndsTheProcessAtOnce() throws Exception {
        endsAtOnce("node", FailStop.EXIT_STATUS);
    }

    /** From the patched Ratis class that cannot persist the term and vote. */
    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "Needs glibc's on_exit")
    void aHaltInsideRatisDuringACompactionEndsTheProcessAtOnce() throws Exception {
        endsAtOnce("raft-meta", FailStop.EXIT_STATUS);
    }

    /** Ratis ends the process so after an uncaught exception, or when its gRPC server cannot start. */
    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "Needs glibc's on_exit")
    void aSystemExitDuringACompactionEndsTheProcessAtOnce() throws Exception {
        endsAtOnce("system-exit", 3);
    }

    private void endsAtOnce(String source, int status) throws Exception {
        Path console = directory.resolve("console");
        var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
                Child.class.getName(), directory.resolve("live").toString(), source)
                .redirectErrorStream(true).redirectOutput(console.toFile()).start();
        try {
            while (!Files.readString(console).contains("Ending with")) {
                assertTrue(child.isAlive(), () -> read(console));
                TimeUnit.MILLISECONDS.sleep(5);
            }
            // The compaction itself takes about a minute.
            assertTrue(Files.readString(console).contains("Ending with 1 compaction"), () -> read(console));
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), () -> "still running: " + read(console));
            assertEquals(status, child.exitValue(), () -> read(console));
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
            var families = new ArrayList<ColumnFamilyHandle>();
            var db = open(args[0], RocksPointStore.writableOptions().setCreateIfMissing(true), true, families);
            var random = new Random(1);
            var writes = new WriteOptions();
            byte[] value = new byte[4096];
            for (int i = 0; i < 16_384; i++) {
                random.nextBytes(value);
                db.put(families.getFirst(), writes, ("key-" + random.nextInt(100_000)).getBytes(), value);
            }
            families.forEach(ColumnFamilyHandle::close);
            db.close();
            // Slow from the start: a limiter that starts fast does not become slow later.
            db = open(args[0], RocksPointStore.writableOptions().setRateLimiter(new RateLimiter(1 << 20))
                    .setListeners(List.of(new ValueCompactor.Passes(Path.of(args[0])))), false, families);
            ProcessExit.skipHandlers();
            while (db.getLongProperty("rocksdb.num-running-compactions") == 0) {
                TimeUnit.MILLISECONDS.sleep(1);
            }
            System.out.println("Ending with " + db.getLongProperty("rocksdb.num-running-compactions") + " compaction");
            if (args[1].equals("node")) {
                FailStop.EXIT.stop("test", null);
            }
            if (args[1].equals("system-exit")) {
                org.apache.ratis.util.ExitUtils.terminate(3, "test", null);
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

        private static RocksDB open(String directory, DBOptions options, boolean noCompactions,
                List<ColumnFamilyHandle> families) throws RocksDBException {
            families.clear();
            return RocksDB.open(options, directory, List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY,
                    RocksPointStore.valuesOptions().setWriteBufferSize(4 << 20)
                            .setDisableAutoCompactions(noCompactions))), families);
        }
    }
}
