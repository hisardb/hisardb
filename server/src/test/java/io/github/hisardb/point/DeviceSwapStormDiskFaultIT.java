package io.github.hisardb.point;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Probe: does the switch of four suspended devices hang while this process writes, renames and deletes files there? */
class DeviceSwapStormDiskFaultIT {
    @TempDir
    Path directory;
    private volatile boolean stopped;

    @Test
    void swapWhileFilesGo() throws Exception {
        DiskFaultDevice.requireAvailable();
        var devices = new ArrayList<DiskFaultDevice>();
        var threads = Executors.newCachedThreadPool(Thread.ofPlatform().daemon().factory());
        long until = System.nanoTime() + TimeUnit.MINUTES.toNanos(25);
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
                            try (var out = Files.newByteChannel(file, java.nio.file.StandardOpenOption.CREATE,
                                    java.nio.file.StandardOpenOption.TRUNCATE_EXISTING, java.nio.file.StandardOpenOption.WRITE)) {
                                out.write(java.nio.ByteBuffer.allocate(200_000));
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
            System.out.println("PROBE rounds " + rounds);
            for (var device : devices) {
                try {
                    device.close();
                } catch (Exception failed) {
                    System.out.println("PROBE close: " + failed);
                }
            }
        }
    }

    private interface Action {
        void on(DiskFaultDevice device) throws Exception;
    }

    private static void each(java.util.concurrent.ExecutorService threads, ArrayList<DiskFaultDevice> devices, Action action)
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
