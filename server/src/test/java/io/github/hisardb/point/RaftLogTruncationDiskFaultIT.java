package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * M1-43: {@link RaftLogTruncationTest} with a power loss at each stop, on a device that writes nothing back on its own.
 * Each step of the truncation must be durable before the next one: a short segment that gets its old name back would
 * be refused at every restart. Without a journal nothing but the syncs orders the steps.
 */
class RaftLogTruncationDiskFaultIT {
    @TempDir
    Path directory;

    static Stream<Arguments> stops() {
        return Stream.of("ext4", "ext4-nojournal", "xfs").flatMap(filesystem -> Stream.of(
                RaftLogTruncationTest.Stop.values()).map(stop -> Arguments.of(filesystem, stop)));
    }

    @ParameterizedTest
    @MethodSource("stops")
    @Timeout(300)
    void theLogOpensAgainAfterAPowerLoss(String filesystem, RaftLogTruncationTest.Stop stop) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 512, filesystem)) {
            Path raft = RaftLogTruncationTest.groupDirectory(mount);
            RaftLogTruncationTest.write(raft);
            device.sync();
            try (var hold = device.holdWriteback()) {
                RaftLogTruncationTest.truncate(raft, stop);
                System.out.printf("M1-43 %s %s | before the cut | %s%n", filesystem, stop,
                        RaftLogTruncationTest.segments(raft));
                device.cut();
            }
            if (filesystem.equals("ext4-nojournal")) {
                // The bitmaps lag behind without a journal: see PointRaftLogTruncationDiskFaultIT.
                System.out.println(device.repair());
            }
            stop.remove(raft.resolve("current"));
            var left = RaftLogTruncationTest.segments(raft);
            System.out.printf("M1-43 %s %s | after the cut | %s%n", filesystem, stop, left);
            assertEquals(stop.left, left, "every step before the stop is durable");
            RaftLogTruncationTest.requireUsable(raft, stop);
        }
    }

    /**
     * Why the log worker copies the entries it keeps: a file that is shortened in place can lose its end to a power loss
     * before it gets shorter. The file system zeroes the rest of the last block, and that block can reach the device
     * first.
     */
    @Test
    @Timeout(300)
    void aFileShortenedInPlaceCanHoldZerosInFrontOfItsOldEnd() throws Exception {
        DiskFaultDevice.requireAvailable();
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 512, "ext4")) {
            var old = new byte[5 * 4096];
            Arrays.fill(old, (byte) 7);
            Path file = Files.write(mount.resolve("segment"), old);
            device.sync();
            try (var hold = device.holdWriteback();
                    var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                channel.truncate(6_000);
                device.writePagesBack();
                channel.close();
                device.cut();
            }
            var left = Files.readAllBytes(file);
            int zeros = 0;
            for (byte value : left) {
                zeros += value == 0 ? 1 : 0;
            }
            System.out.printf("M1-43 shortened in place: %d bytes after the cut, %d of them zero, the last one %d%n",
                    left.length, zeros, left[left.length - 1]);
            assertEquals(old.length, left.length, "the old length is back");
            assertEquals(2 * 4096 - 6_000, zeros, "the rest of the block is zero");
        }
    }
}
