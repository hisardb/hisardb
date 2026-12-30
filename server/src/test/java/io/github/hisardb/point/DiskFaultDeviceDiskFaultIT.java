package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The tool of the disk fault suites itself. */
class DiskFaultDeviceDiskFaultIT {
    private static final long SECONDS = 600;

    @TempDir
    Path directory;
    private volatile boolean stopped;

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
            while (!DiskFaultDevice.run(List.of("pgrep", "-f", "sync -f " + mount), true, 10).isBlank()) {
                Thread.sleep(50);
            }
        }
    }

    /**
     * Switches four suspended devices while this process writes and deletes files there. A command that started from this
     * process could wait for the device that it was to switch: in 2 to 24 rounds here, and once in many runs of
     * {@link ReplaceAllPowerLossDiskFaultIT}.
     */
    @Test
    @Timeout(1200)
    void theSwitchOfASuspendedDeviceDoesNotWaitForItsFiles() throws Exception {
        DiskFaultDevice.requireAvailable();
        var devices = new ArrayList<DiskFaultDevice>();
        var threads = Executors.newCachedThreadPool(Thread.ofPlatform().daemon().factory());
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
        int rounds = 0;
        try {
            for (int i = 0; i < 4; i++) {
                devices.add(DiskFaultDevice.create(directory.resolve("disk" + i + ".img"),
                        Files.createDirectory(directory.resolve("disk" + i)), 256));
            }
            for (; System.nanoTime() < until; rounds++) {
                stopped = false;
                var writers = new ArrayList<Future<?>>();
                for (int i = 0; i < 16; i++) {
                    Path mount = directory.resolve("disk" + i % 4);
                    String name = "w" + i;
                    writers.add(threads.submit(() -> {
                        for (int n = 0; !stopped; n++) {
                            Path file = mount.resolve(name + "-" + n % 8);
                            try (var out = Files.newByteChannel(file, StandardOpenOption.CREATE,
                                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                                out.write(ByteBuffer.allocate(200_000));
                                if (n % 3 == 0) {
                                    Files.delete(file);
                                }
                            }
                        }
                        return null;
                    }));
                }
                Thread.sleep(200 + rounds % 7 * 50);
                each(threads, devices, DiskFaultDevice::suspend);
                each(threads, devices, DiskFaultDevice::dropWrites);
                stopped = true;
                for (var writer : writers) {
                    writer.get(60, TimeUnit.SECONDS);
                }
                each(threads, devices, DiskFaultDevice::cut);
            }
        } finally {
            stopped = true;
            System.out.println("Switched four suspended devices " + rounds + " times");
            for (var device : devices) {
                device.close();
            }
            threads.shutdownNow();
        }
    }

    private interface Action {
        void on(DiskFaultDevice device) throws Exception;
    }

    private static void each(ExecutorService threads, ArrayList<DiskFaultDevice> devices, Action action)
            throws Exception {
        var running = new ArrayList<Future<?>>();
        for (var device : devices) {
            running.add(threads.submit(() -> {
                action.on(device);
                return null;
            }));
        }
        for (var one : running) {
            one.get(300, TimeUnit.SECONDS);
        }
    }
}
