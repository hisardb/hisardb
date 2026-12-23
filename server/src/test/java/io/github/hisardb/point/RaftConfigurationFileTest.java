package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;
import org.apache.ratis.server.storage.RaftStorageImpl;
import org.apache.ratis.server.storage.RaftStorageMetadata;
import org.apache.ratis.server.storage.StorageImplUtils;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The patched Raft storage (M1-47): several threads of a voter write {@code raft-meta.conf}, and a failed write leaves
 * it and {@code raft-meta} as they were.
 */
class RaftConfigurationFileTest {
    @TempDir
    Path directory;

    /** An applied entry has a term and the one of an install notification has none, so their lengths differ. */
    @Test
    @Timeout(120)
    void twoWritersDoNotMixTheirBytes() throws Exception {
        var applied = configuration(8, 1_890);
        var notified = configuration(0, 1_903);
        try (var threads = Executors.newFixedThreadPool(2)) {
            var storage = storage();
            Path file = directory.resolve("voter").resolve("current").resolve("raft-meta.conf");
            var barrier = new CyclicBarrier(2);
            for (int round = 0; round < 50; round++) {
                var writing = new ArrayList<Future<?>>();
                for (var entry : List.of(applied, notified)) {
                    writing.add(threads.submit(() -> {
                        barrier.await(20, TimeUnit.SECONDS);
                        storage.writeRaftConfiguration(entry);
                        return null;
                    }));
                }
                for (var each : writing) {
                    each.get(60, TimeUnit.SECONDS);
                }
                byte[] content = Files.readAllBytes(file);
                assertTrue(Set.of(applied, notified).contains(LogEntryProto.parseFrom(content)), "round " + round);
            }
            storage.close();
        }
    }

    /** The server's close does not wait for the thread of a notification. Another storage may own the directory then. */
    @Test
    void aClosedStorageWritesNothing() throws Exception {
        var storage = storage();
        Path current = directory.resolve("voter").resolve("current");
        storage.writeRaftConfiguration(configuration(8, 1_890));
        byte[] content = Files.readAllBytes(current.resolve("raft-meta.conf"));
        assertEquals(configuration(8, 1_890), LogEntryProto.parseFrom(content));
        storage.close();
        storage.writeRaftConfiguration(configuration(0, 1_903));
        assertArrayEquals(content, Files.readAllBytes(current.resolve("raft-meta.conf")));
        assertTrue(Files.notExists(current.resolve("raft-meta.conf.tmp")));
    }

    /** The close waits for a write in progress, so that nothing changes after it. */
    @Test
    @Timeout(120)
    void nothingChangesAfterTheClose() throws Exception {
        Path current = directory.resolve("voter").resolve("current");
        int late = 0;
        try (var threads = Executors.newFixedThreadPool(1)) {
            for (int round = 0; round < 40; round++) {
                var storage = storage();
                storage.writeRaftConfiguration(configuration(8, 1_890));
                var started = new CountDownLatch(1);
                var writing = threads.submit(() -> {
                    started.countDown();
                    storage.writeRaftConfiguration(configuration(0, 1_903));
                });
                assertTrue(started.await(20, TimeUnit.SECONDS));
                storage.close();
                byte[] content = Files.readAllBytes(current.resolve("raft-meta.conf"));
                boolean temporary = Files.exists(current.resolve("raft-meta.conf.tmp"));
                late += writing.isDone() ? 0 : 1;
                writing.get(20, TimeUnit.SECONDS);
                assertArrayEquals(content, Files.readAllBytes(current.resolve("raft-meta.conf")), "round " + round);
                assertTrue(!temporary, "round " + round);
            }
        }
        System.out.println("M1-47 the write ended after the close in " + late + " of 40 rounds");
    }

    /** No file of the child may grow over a KiB, which fails a write in the middle as a full volume does. */
    @Test
    @Timeout(120)
    void aFailedWriteLeavesTheFilesAsTheyWere() throws Exception {
        var process = new ProcessBuilder("/bin/bash", "-c", "ulimit -f 1 && exec \"$@\"", "bash",
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-XX:-UsePerfData", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                Child.class.getName(), directory.resolve("voter").toString()).redirectErrorStream(true).start();
        String console = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(70, process.waitFor(), "a vote that is not persisted stops the process: " + console);
        assertTrue(console.contains("CONFIGURATION WRITE RETURNED"), console);
        Path current = directory.resolve("voter").resolve("current");
        assertEquals(configuration(8, 1_890), LogEntryProto.parseFrom(Files.readAllBytes(
                current.resolve("raft-meta.conf"))));
        assertTrue(Files.readString(current.resolve("raft-meta")).contains("term=7"));
        assertTrue(Files.notExists(current.resolve("raft-meta.conf.tmp")));
        assertTrue(Files.notExists(current.resolve("raft-meta.tmp")));
    }

    static final class Child {
        public static void main(String[] arguments) throws Exception {
            var storage = storage(Path.of(arguments[0]));
            storage.getMetadataFile().persist(RaftStorageMetadata.valueOf(7, RaftPeerId.valueOf("point-0")));
            storage.writeRaftConfiguration(configuration(8, 1_890));
            String large = "x".repeat(3_000);
            var peer = RaftPeer.newBuilder().setId(large).setAddress("127.0.0.1:1").build().getRaftPeerProto();
            storage.writeRaftConfiguration(LogEntryProto.newBuilder().setTerm(9).setIndex(2_000)
                    .setConfigurationEntry(RaftConfigurationProto.newBuilder().addPeers(peer)).build());
            System.out.println("CONFIGURATION WRITE RETURNED");
            storage.getMetadataFile().persist(RaftStorageMetadata.valueOf(9, RaftPeerId.valueOf(large)));
        }
    }

    private RaftStorageImpl storage() throws Exception {
        return storage(directory.resolve("voter"));
    }

    private static RaftStorageImpl storage(Path directory) throws Exception {
        var storage = StorageImplUtils.newRaftStorage(directory.toFile(), SizeInBytes.valueOf(0),
                StartupOption.FORMAT, CorruptionPolicy.EXCEPTION);
        storage.initialize();
        return storage;
    }

    private static LogEntryProto configuration(long term, long index) {
        var peers = RaftConfigurationProto.newBuilder();
        for (int voter = 0; voter < 3; voter++) {
            peers.addPeers(RaftPeer.newBuilder().setId("point-" + voter).setAddress("127.0.0.1:1000" + voter).build()
                    .getRaftPeerProto());
        }
        return LogEntryProto.newBuilder().setTerm(term).setIndex(index).setConfigurationEntry(peers).build();
    }
}
