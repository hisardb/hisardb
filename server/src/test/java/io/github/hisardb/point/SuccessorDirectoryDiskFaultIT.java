package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The step of a voter to the next group with a power loss right after each durable step (ADR 0014 decision 5): the
 * device drops every write that was not synced by then. Runs only on Linux with passwordless sudo, through
 * {@code .github/workflows/disk-faults.yml}.
 */
class SuccessorDirectoryDiskFaultIT {
    @TempDir
    Path directory;

    @ParameterizedTest
    @CsvSource({"ext4, FILLED", "ext4, APPEARED", "ext4, RAISED", "xfs, FILLED", "xfs, APPEARED", "xfs, RAISED",
            "ext4-nojournal, FILLED", "ext4-nojournal, APPEARED", "ext4-nojournal, RAISED"})
    @Timeout(180)
    void aPowerLossAfterEachStepIsContinued(String filesystem, RangeDirectory.Step last) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("image"), mount, 512, filesystem)) {
            Path root = mount.resolve("range");
            try (var hold = device.holdWriteback(); var voter = new SuccessorDirectoryTest.Voter(root)) {
                device.sync();
                try (var range = voter.open(step -> {
                    if (step == last) {
                        try {
                            device.dropWrites();
                        } catch (InterruptedException interrupted) {
                            throw new IOException(interrupted);
                        }
                        throw new IOException("power loss");
                    }
                })) {
                    assertEquals("power loss",
                            assertThrows(IOException.class, () -> voter.succeed(range)).getMessage());
                }
                voter.release();
                System.out.println("M2B-03b " + filesystem + " " + last + " " + device.cut());
                if (filesystem.equals("ext4-nojournal")) {
                    // Without a journal the file system is checked before it is written to again.
                    System.out.println(device.repair());
                }

                voter.take();
                try (var range = voter.open(step -> {})) {
                    assertFalse(Files.exists(root.resolve("next-2")));
                    if (last == RangeDirectory.Step.FILLED) {
                        assertEquals(1, range.membership().number());
                        voter.succeed(range);
                    }
                    SuccessorDirectoryTest.requireSecondGroup(voter, range);
                }
            }
        }
    }
}
