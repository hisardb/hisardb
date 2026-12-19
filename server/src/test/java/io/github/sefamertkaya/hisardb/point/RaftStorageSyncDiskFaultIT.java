package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerProto;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.storage.RaftStorageImpl;
import org.apache.ratis.server.storage.RaftStorageMetadata;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * M1-22: the term and vote, and the configuration file, that Ratis writes survive a power loss right after the write.
 * Ratis replaces {@code raft-meta} and {@code raft-meta.conf} by renaming a synced temporary file over them, and acts
 * on the new term and vote right after (it replies to the vote request, or follows the new leader). Upstream never
 * syncs the directory, so a power loss before the next journal commit brings back the old files (M1-21); the patched
 * server syncs it. This drives the patched classes themselves through Ratis's storage API, on a device whose writeback
 * is held, so that only a sync makes anything durable, and then cuts power. Each file gets its own cut: a later write
 * whose sync commits the journal would carry an earlier rename with it.
 *
 * <p>A voter-level test cannot place the cut in that window: right after an election the new leader's first entry
 * is a configuration, and its write commits the journal, which carries the earlier rename with it.
 */
class RaftStorageSyncDiskFaultIT {
    @TempDir
    Path directory;

    @ParameterizedTest
    @CsvSource({"ext4, raft-meta", "ext4, raft-meta.conf", "ext4-fast_commit, raft-meta",
            "ext4-fast_commit, raft-meta.conf", "xfs, raft-meta", "xfs, raft-meta.conf"})
    @Timeout(300)
    void aRaftStorageFileSurvivesAPowerLossRightAfterItsWrite(String filesystem, String file) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 512, filesystem)) {
            Path root = mount.resolve("raft");
            var storage = RaftStorage.newBuilder().setDirectory(root.toFile())
                    .setOption(RaftStorage.StartupOption.FORMAT).setStorageFreeSpaceMin(SizeInBytes.ONE_MB)
                    .setLogCorruptionPolicy(CorruptionPolicy.EXCEPTION).build();
            storage.initialize();
            Path current = root.resolve("current");
            device.sync();
            var formatted = metadata(current.resolve("raft-meta"));
            System.out.println("M1-22 " + filesystem + " | raft-meta after format | " + formatted);

            var configuration = LogEntryProto.newBuilder().setTerm(7).setIndex(3)
                    .setConfigurationEntry(RaftConfigurationProto.newBuilder().addPeers(RaftPeerProto.newBuilder()
                            .setId(ByteString.copyFromUtf8("point-1")).setAddress("127.0.0.1:1")))
                    .build();
            try (var hold = device.holdWriteback()) {
                if (file.equals("raft-meta")) {
                    storage.getMetadataFile().persist(RaftStorageMetadata.valueOf(7, RaftPeerId.valueOf("point-1")));
                } else {
                    ((RaftStorageImpl) storage).writeRaftConfiguration(configuration);
                }
                storage.close();
                var cut = device.cut();
                System.out.printf("M1-22 %s | cut right after writing %s: %d sectors dropped%n", filesystem, file,
                        cut.droppedSectors());
            }
            var meta = metadata(current.resolve("raft-meta"));
            System.out.println("M1-22 " + filesystem + " | raft-meta after the cut | " + meta);
            Path conf = current.resolve("raft-meta.conf");
            var confAfter = Files.exists(conf) ? LogEntryProto.parseFrom(Files.readAllBytes(conf)) : null;
            System.out.println("M1-22 " + filesystem + " | raft-meta.conf after the cut | "
                    + (confAfter == null ? "absent" : "term " + confAfter.getTerm() + " index " + confAfter.getIndex()));

            if (file.equals("raft-meta")) {
                assertEquals("7", meta.getProperty("term"), "the term written before the cut survives it");
                assertEquals("point-1", meta.getProperty("votedFor"), "the vote written before the cut survives it");
            } else {
                assertTrue(confAfter != null && confAfter.equals(configuration),
                        "the configuration written before the cut survives it");
            }
        }
    }

    private static Properties metadata(Path file) throws Exception {
        var properties = new Properties();
        try (Reader reader = Files.newBufferedReader(file)) {
            properties.load(reader);
        }
        return properties;
    }
}
