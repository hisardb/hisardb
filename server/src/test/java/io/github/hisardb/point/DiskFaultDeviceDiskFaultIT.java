package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The tool of the disk fault suites itself. */
class DiskFaultDeviceDiskFaultIT {
    @TempDir
    Path directory;

    /** A command that hangs ends the test with the place where it waits. Before, it waited for ever without a word. */
    @Test
    @Timeout(120)
    void aCommandThatHangsIsReported() throws Exception {
        DiskFaultDevice.requireAvailable();
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 64)) {
            Files.writeString(mount.resolve("file"), "not synced");
            device.suspend();
            String said = assertThrows(IOException.class,
                    () -> DiskFaultDevice.run(List.of("sync", "-f", mount.toString()), false, 3)).getMessage();
            assertTrue(said.startsWith("Did not end in 3 s: [sync, -f"), said);
            assertTrue(said.contains(" sync D"), said);
            assertTrue(said.contains("sync_filesystem"), said);
            device.resume();
        }
    }
}
