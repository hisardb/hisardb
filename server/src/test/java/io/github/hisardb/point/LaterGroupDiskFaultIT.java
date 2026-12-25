package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A voter joins a later group of its range, with a power loss right after each durable step (ADR 0014 decision 5): the
 * device drops every write that was not synced by then. Runs only on Linux with passwordless sudo, through
 * {@code .github/workflows/disk-faults.yml}.
 */
class LaterGroupDiskFaultIT {
    @TempDir
    Path directory;

    static List<Arguments> cases() {
        var cases = new ArrayList<Arguments>();
        for (String filesystem : List.of("ext4", "xfs", "ext4-nojournal")) {
            for (var kind : LaterGroupDirectoryTest.Kind.values()) {
                for (var last : List.of(RangeDirectory.Step.FILLED, RangeDirectory.Step.APPEARED,
                        RangeDirectory.Step.RAISED)) {
                    cases.add(Arguments.of(filesystem, kind, last));
                }
            }
        }
        return cases;
    }

    @ParameterizedTest
    @MethodSource("cases")
    @Timeout(180)
    void aPowerLossAfterEachStepIsContinued(String filesystem, LaterGroupDirectoryTest.Kind kind,
            RangeDirectory.Step last) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        // The voter that has the state is on another node, so its disk is not the one that fails.
        Path others = Files.createDirectory(directory.resolve("others"));
        try (var device = DiskFaultDevice.create(directory.resolve("image"), mount, 512, filesystem)) {
            Path root = mount.resolve("range");
            try (var hold = device.holdWriteback();
                    var joining = new LaterGroupDirectoryTest.Joining(others, root, kind)) {
                device.sync();
                try (var range = joining.open(step -> {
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
                            assertThrows(IOException.class, () -> joining.follow(range)).getMessage());
                }
                System.out.println("M2B-03d " + filesystem + " " + kind + " " + last + " " + device.cut());
                if (filesystem.equals("ext4-nojournal")) {
                    // Without a journal the file system is checked before it is written to again.
                    System.out.println(device.repair());
                }
                try (var range = joining.open(step -> {})) {
                    assertFalse(Files.exists(root.resolve("next-2")));
                    if (last == RangeDirectory.Step.FILLED) {
                        joining.follow(range);
                    }
                    joining.requireJoined(range);
                }
            }
        }
    }
}
