package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.storage.RaftStorageDirectory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** M1-31: the startup sync of an open Raft segment on the device itself, with and without room for a copy. */
class RaftLogStartupCopyDiskFaultIT {
    private static final int MIB = 1 << 20;

    @TempDir
    Path directory;

    /**
     * The failed sync extends the segment, so it allocates blocks. Without room for a copy the start is refused, because
     * the device lacks the data. With room, what the segment showed survives a power loss.
     */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs"})
    @Timeout(300)
    void aSegmentWhoseFailedSyncNeededBlocksIsCopiedOrRefused(String filesystem) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem));
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 512, filesystem)) {
            var log = Log.create(mount.resolve("raft"));
            byte[] content = random(9 * MIB);
            write(log.segment, Arrays.copyOf(content, 8 * MIB), 0, true);
            device.sync();
            device.failWrites();
            try {
                assertThrows(IOException.class, () -> write(log.segment, Arrays.copyOfRange(content, 8 * MIB, 9 * MIB),
                        8 * MIB, true));
            } finally {
                device.healWrites();
            }
            assertArrayEquals(content, Files.readAllBytes(log.segment), "the page cache shows the data");
            assertTrue(DiskFaultDevice.bytesNotOnDevice(log.segment) > 0, "the device lacks it");

            Path ballast = fill(mount, 4 * MIB);
            var refused = assertThrows(IOException.class, () -> RatisLogRecovery.syncRetained(log.raft, log.group));
            assertEquals(StorageErrors.Kind.OUT_OF_SPACE, StorageErrors.classify(refused));
            assertEquals(List.of("log_inprogress_0"), log.files(), "the partial copy is gone");

            // Not a sync of the filesystem: that would report the failed write once more.
            resize(ballast, 0);
            RatisLogRecovery.syncRetained(log.raft, log.group);
            assertEquals(0, DiskFaultDevice.bytesNotOnDevice(log.segment));
            device.cut();
            assertEquals(List.of("log_inprogress_0"), log.files());
            assertArrayEquals(content, Files.readAllBytes(log.segment), "the data survives the power loss");
        }
    }

    /** ADR 0006: a voter that filled its volume restarts, because that is what frees space. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs"})
    @Timeout(300)
    void aHealthySegmentStaysWhenThereIsNoRoomForACopy(String filesystem) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem));
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 512, filesystem)) {
            var log = Log.create(mount.resolve("raft"));
            // The end is not aligned to a block, as after Ratis has cut the padding.
            byte[] content = random(8 * MIB + 17);
            write(log.segment, content, 0, false);
            fill(mount, 4 * MIB);
            for (int start = 0; start < 2; start++) {
                RatisLogRecovery.syncRetained(log.raft, log.group);
                assertEquals(List.of("log_inprogress_0"), log.files());
            }
            device.cut();
            assertArrayEquals(content, Files.readAllBytes(log.segment));
        }
    }

    /** The same with a whole voter, whose log volume has less room than its open segment. It serves and catches up. */
    @Test
    @Timeout(600)
    void aVoterRestartsWithLessRoomThanItsOpenSegment() throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            cluster.write(leader, 10);
            cluster.awaitCaughtUp(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            leader = cluster.awaitLeader(-1);
            for (int i = 0; i < 12; i++) {
                assertEquals(PutResponse.getDefaultInstance(), cluster.voter(leader).stub()
                        .withDeadlineAfter(30, TimeUnit.SECONDS).put(PutRequest.newBuilder()
                                .setKey(ByteString.copyFromUtf8("large"))
                                .setValue(ByteString.copyFrom(random(PointCommand.MAX_VALUE_BYTES - 1024)))
                                .setClusterIncarnation(cluster.incarnation)
                                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 2_000_000 + i))
                                .build()));
            }
            // The convergence check knows only the values of cluster.write.
            cluster.voter(leader).stub().withDeadlineAfter(30, TimeUnit.SECONDS).delete(DeleteRequest.newBuilder()
                    .setKey(ByteString.copyFromUtf8("large")).setClusterIncarnation(cluster.incarnation)
                    .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 3_000_000)).build());
            cluster.awaitCaughtUp(-1);
            cluster.voter(victim).stopGracefully();
            Path raft = cluster.voterPath(victim).resolve("raft");
            long segment;
            try (var files = Files.walk(raft)) {
                segment = Files.size(files.filter(file -> file.getFileName().toString().startsWith("log_inprogress_"))
                        .findFirst().orElseThrow());
            }
            // Enough for Ratis to preallocate and append, and too little for the copy.
            assertTrue(segment > 10 * MIB, "the open segment holds " + segment + " bytes");
            Path ballast = fill(raft, 8 * MIB);
            // The log check refuses a foreign file here. An open file keeps its space after its name is gone.
            try (var held = FileChannel.open(ballast, StandardOpenOption.READ)) {
                Files.delete(ballast);
                assertTrue(Files.getFileStore(raft).getUsableSpace() < segment, "the ballast still takes its space");
                cluster.recoverAndConverge(victim);
                assertTrue(held.isOpen());
            }
            assertTrue(cluster.voter(victim).console().contains("No room to copy the Raft log segment"),
                    cluster.voter(victim).console());
        }
    }

    private record Log(Path raft, RaftGroup group, Path segment) {
        static Log create(Path raft) throws IOException {
            var group = RaftGroup.valueOf(RaftGroupId.valueOf(UUID.randomUUID()),
                    RaftPeer.newBuilder().setId("n0").setAddress("127.0.0.1:1").build());
            Path current = Files.createDirectories(raft.resolve(group.getGroupId().getUuid().toString())
                    .resolve(RaftStorageDirectory.CURRENT_DIR_NAME));
            return new Log(raft, group, Files.createFile(current.resolve("log_inprogress_0")));
        }

        List<String> files() throws IOException {
            try (var files = Files.list(segment.getParent())) {
                return files.map(file -> file.getFileName().toString()).sorted().toList();
            }
        }
    }

    /**
     * Fills the volume and then frees {@code left} bytes. Stopping at a usable size is not enough: XFS preallocates
     * space for growing files, does not count it as usable, and gives it back when a write would otherwise fail.
     */
    private static Path fill(Path mount, long left) throws IOException {
        Path ballast = mount.resolve("ballast");
        byte[] chunk = random(MIB);
        try (var channel = FileChannel.open(ballast, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            var full = assertThrows(IOException.class, () -> {
                while (true) {
                    writeFully(channel, chunk, channel.size());
                    channel.force(true);
                }
            });
            assertEquals(StorageErrors.Kind.OUT_OF_SPACE, StorageErrors.classify(full));
        }
        resize(ballast, Files.size(ballast) - left);
        System.out.printf("M1-31 %d bytes usable after the ballast%n", Files.getFileStore(mount).getUsableSpace());
        return ballast;
    }

    private static void resize(Path file, long size) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(size);
            channel.force(true);
        }
    }

    private static void write(Path file, byte[] bytes, long position, boolean sync) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            writeFully(channel, bytes, position);
            if (sync) {
                channel.force(true);
            }
        }
    }

    private static void writeFully(FileChannel channel, byte[] bytes, long position) throws IOException {
        var buffer = ByteBuffer.wrap(bytes);
        while (buffer.hasRemaining()) {
            channel.write(buffer, position + buffer.position());
        }
    }

    private static byte[] random(int size) {
        byte[] bytes = new byte[size];
        new Random(size).nextBytes(bytes);
        return bytes;
    }
}
