package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;
import org.apache.ratis.server.storage.RaftStorageImpl;
import org.apache.ratis.server.storage.StorageImplUtils;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The patched {@code RaftStorageImpl} (M1-47): several threads of a voter write {@code raft-meta.conf}. */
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

    private RaftStorageImpl storage() throws Exception {
        var storage = StorageImplUtils.newRaftStorage(directory.resolve("voter").toFile(), SizeInBytes.valueOf(0),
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
