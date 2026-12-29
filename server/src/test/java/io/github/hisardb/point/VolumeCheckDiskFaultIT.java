package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A voter runs only on an ext4 volume that keeps synced writes (ADR 0006, M2-10): real volumes, and what the kernel of
 * this machine shows of them. Runs only on Linux with passwordless sudo, through
 * {@code .github/workflows/disk-faults.yml}.
 */
class VolumeCheckDiskFaultIT {
    @TempDir
    Path directory;

    private RaftPeer local;
    private RaftGroup group;
    private final ByteString incarnation = PointFaultCluster.newIncarnation();
    private Path volume;
    private Path voter;

    @BeforeEach
    void mountPoint() throws Exception {
        DiskFaultDevice.requireAvailable();
        volume = Files.createDirectory(directory.resolve("volume"));
        voter = volume.resolve("voter");
        local = PointFaultCluster.newPeers().getFirst();
        group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
    }

    private DiskFaultDevice device(String filesystem) throws Exception {
        return DiskFaultDevice.create(directory.resolve("image"), volume, 512, filesystem);
    }

    private static void checked(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.VOLUME_CHECK_KEY, true);
        properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, 1 << 20);
        properties.setLong(RatisPointNode.STORAGE_HEADROOM_KEY, 1 << 20);
        properties.setBoolean(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, false);
        properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 100);
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
    }

    private RatisPointNode start() throws IOException {
        return RatisPointNode.start(voter, local.getId(), group, incarnation, index -> {}, (term, index, command) -> {},
                (sender, receiver) -> true, VolumeCheckDiskFaultIT::checked);
    }

    private RatisPointNode recover() throws IOException {
        return RatisPointNode.recover(voter, local.getId(), group, incarnation, (term, index, command) -> {},
                (sender, receiver) -> true, VolumeCheckDiskFaultIT::checked);
    }

    private void runs(RatisPointNode node) throws Exception {
        PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
        // Some samples.
        TimeUnit.MILLISECONDS.sleep(500);
        assertFalse(node.isFenced());
    }

    private void refusesANewVoter(String advice) throws IOException {
        String message = assertThrows(VolumeCheck.UnsafeVolume.class, this::start).getMessage();
        System.out.println("M2-10 refused: " + message);
        assertTrue(message.contains(advice) && message.contains(volume.toRealPath().toString()), message);
        try (var left = Files.list(volume)) {
            assertEquals(List.of(), left.toList(), "a refused new voter leaves nothing");
        }
    }

    @Test
    @Timeout(180)
    void ext4NeedsTheOptionAtEveryStartAndWhileTheVoterRuns() throws Exception {
        try (var device = device("ext4")) {
            device.mountWith("defaults");
            refusesANewVoter("dioread_lock");
            device.mountWith("nodelalloc");
            try (var node = start()) {
                runs(node);
            }
            device.mountWith("defaults");
            String restart = assertThrows(VolumeCheck.UnsafeVolume.class, this::recover).getMessage();
            assertTrue(restart.contains("dioread_lock"), restart);
            device.mountWith("dioread_lock");
            try (var node = recover()) {
                runs(node);
                device.remount("dioread_nolock");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!node.isFenced() && System.nanoTime() < deadline) {
                    TimeUnit.MILLISECONDS.sleep(50);
                }
                assertTrue(node.isFenced(), "the voter stops when the volume loses the option");
            }
            assertThrows(VolumeCheck.UnsafeVolume.class, this::recover);
            device.mountWith("dioread_lock");
            try (var node = recover()) {
                runs(node);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"dioread_lock", "nodelalloc"})
    @Timeout(180)
    void fastCommitsAreRefusedUntilTheyAreTurnedOff(String option) throws Exception {
        try (var device = device("ext4-fast_commit")) {
            device.mountWith(option);
            refusesANewVoter("^fast_commit");
            // Right after a mount the kernel has counted nothing yet.
            device.mountWith(option);
            refusesANewVoter("^fast_commit");
            device.setFeature("^fast_commit");
            try (var node = start()) {
                runs(node);
            }
            device.setFeature("fast_commit");
            assertThrows(VolumeCheck.UnsafeVolume.class, this::recover);
            device.setFeature("^fast_commit");
            try (var node = recover()) {
                runs(node);
            }
        }
    }

    @Test
    @Timeout(180)
    void theVolumeOfTheRaftLogCountsToo() throws Exception {
        Path otherVolume = Files.createDirectory(directory.resolve("other"));
        // The voter's device closes first: it holds the bind mount of the other one.
        try (var other = DiskFaultDevice.create(directory.resolve("other-image"), otherVolume, 128, "ext4");
                var device = device("ext4")) {
            try (var node = start()) {
                runs(node);
            }
            Path log = voter.resolve("raft");
            var copy = new ProcessBuilder("cp", "-a", log.toString(), otherVolume.resolve("raft").toString()).inheritIO().start();
            assertEquals(0, copy.waitFor());
            other.mountWith("defaults");
            device.bind(otherVolume.resolve("raft"), log);
            String message = assertThrows(VolumeCheck.UnsafeVolume.class, this::recover).getMessage();
            assertTrue(message.contains("dioread_lock"), message);
            other.remount("dioread_lock");
            try (var node = recover()) {
                runs(node);
            }
        }
    }

    @Test
    @Timeout(180)
    void xfsStartsAsBefore() throws Exception {
        Assumptions.assumeTrue(DiskFaultDevice.canMake("xfs"), "mkfs.xfs is not installed");
        try (var device = device("xfs"); var node = start()) {
            runs(node);
        }
    }

    /**
     * Why the rule covers fast commits (CVE-2026-157505): with the options that it asks for, a synced block comes back
     * as zeros after a crash. The commit cd169c27f0ab repairs that, so this only prints what the kernel of this machine
     * does; the voter refuses either way.
     */
    @ParameterizedTest
    @ValueSource(strings = {"dioread_lock", "nodelalloc"})
    @Timeout(120)
    void whatFastCommitsLoseAfterAPowerLoss(String option) throws Exception {
        try (var device = device("ext4-fast_commit"); var hold = device.holdWriteback()) {
            device.mountWith(option + ",commit=3600");
            Path file = volume.resolve("file");
            var allocate = new ProcessBuilder("fallocate", "-l", "32768", file.toString()).inheritIO().start();
            assertEquals(0, allocate.waitFor());
            device.sync();
            try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                for (int block : new int[] {0, 2}) {
                    var data = java.nio.ByteBuffer.allocate(4096);
                    java.util.Arrays.fill(data.array(), (byte) 'x');
                    assertEquals(4096, channel.write(data, block * 4096L));
                    channel.force(true);
                }
            }
            device.cut();
            byte[] after = Files.readAllBytes(file);
            System.out.println("M2-10 fast commits, " + option + ": block 0 " + (after[0] == 'x' ? "kept" : "LOST")
                    + ", block 2 " + (after[2 * 4096] == 'x' ? "kept" : "LOST"));
        }
    }
}
