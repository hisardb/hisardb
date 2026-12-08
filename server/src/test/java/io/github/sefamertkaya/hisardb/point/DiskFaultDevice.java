package io.github.sefamertkaya.hisardb.point;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * An ext4 filesystem on a dm-flakey device over a loop device of its own, for the Linux disk fault suites (M1-04;
 * see docs/research/2026-12-08-disk-fault-layer.md). It needs
 * Linux and passwordless {@code sudo}; {@link #requireAvailable()} fails, rather than skips, without them, because the
 * suites run only when a workflow asks for them. Faults touch only this device: the backing image is a file under the
 * test's temporary directory.
 */
final class DiskFaultDevice implements AutoCloseable {
    private static final long COMMAND_TIMEOUT_SECONDS = 60;

    private final String name;
    private final String loop;
    private final long sectors;
    private final Path mountPoint;
    private boolean mounted;

    private DiskFaultDevice(String name, String loop, long sectors, Path mountPoint) {
        this.name = name;
        this.loop = loop;
        this.sectors = sectors;
        this.mountPoint = mountPoint;
    }

    /** Fails unless this host can create the device: Linux, passwordless sudo and the dm-flakey module. */
    static void requireAvailable() throws IOException, InterruptedException {
        if (!System.getProperty("os.name").equals("Linux")) {
            throw new IOException("The disk fault suites need Linux, not " + System.getProperty("os.name"));
        }
        sudo("true");
        sudo("modprobe", "dm_flakey");
        System.out.println("Disk fault host: " + run(List.of("uname", "-srm")).strip());
    }

    /**
     * Creates an image of {@code megabytes}, attaches it, puts a healthy dm-flakey device and a fresh ext4 filesystem
     * on it and mounts it, empty and owned by this user, at {@code mountPoint}, which must be an empty directory.
     */
    static DiskFaultDevice create(Path image, Path mountPoint, int megabytes) throws IOException, InterruptedException {
        run(List.of("truncate", "-s", megabytes + "M", image.toString()));
        String loop = sudo("losetup", "-f", "--show", image.toString()).strip();
        long sectors = Long.parseLong(sudo("blockdev", "--getsz", loop).strip());
        var device = new DiskFaultDevice("hisardb-" + UUID.randomUUID(), loop, sectors, mountPoint);
        try {
            sudo("dmsetup", "create", device.name, "--table", device.table(""));
            sudo("mkfs.ext4", "-q", "-F", device.path());
            device.mount();
        } catch (IOException | InterruptedException | RuntimeException failure) {
            device.closeAfter(failure);
            throw failure;
        }
        return device;
    }

    /** Makes every later write to the device fail with EIO, without syncing the filesystem first. */
    void failWrites() throws IOException, InterruptedException {
        swap(table("1 error_writes"));
    }

    /**
     * Makes the device healthy again after {@link #failWrites()}: unmounts, checks and repairs the filesystem as an
     * operator would after the error, and mounts it again. Returns the repair's report.
     */
    String repair() throws IOException, InterruptedException {
        swap(table(""));
        unmount();
        var check = new ProcessBuilder(List.of("sudo", "-n", "e2fsck", "-fy", path())).redirectErrorStream(true).start();
        String report = new String(check.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!check.waitFor(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            check.destroyForcibly();
            throw new IOException("e2fsck did not finish");
        }
        // 0: clean, 1: errors corrected. Anything else leaves the filesystem unusable.
        if (check.exitValue() > 1) {
            throw new IOException("e2fsck failed with status " + check.exitValue() + ":\n" + report);
        }
        mount();
        return "e2fsck status " + check.exitValue() + "\n" + report;
    }

    /** Syncs this filesystem, so that what was written so far survives a later fault. */
    void sync() throws IOException, InterruptedException {
        run(List.of("sync", "-f", mountPoint.toString()));
    }

    @Override
    public void close() throws IOException {
        closeAfter(null);
    }

    private void closeAfter(Throwable primary) throws IOException {
        var failures = new ArrayList<String>();
        try {
            if (mounted) {
                try {
                    unmount();
                } catch (IOException busy) {
                    sudo("umount", "-l", mountPoint.toString());
                }
            }
            try {
                sudo("dmsetup", "remove", name);
            } catch (IOException missing) {
                failures.add(missing.getMessage());
            }
            sudo("losetup", "-d", loop);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            failures.add("interrupted");
        } catch (IOException failed) {
            failures.add(failed.getMessage());
        }
        if (!failures.isEmpty()) {
            var failure = new IOException("The disk fault device was not fully removed: " + failures);
            if (primary != null) {
                primary.addSuppressed(failure);
            } else {
                throw failure;
            }
        }
    }

    private void mount() throws IOException, InterruptedException {
        sudo("mount", path(), mountPoint.toString());
        mounted = true;
        // The voter directory must look like any other: no lost+found next to the Raft storage.
        Path lostAndFound = mountPoint.resolve("lost+found");
        if (Files.exists(lostAndFound)) {
            sudo("rmdir", lostAndFound.toString());
        }
        sudo("chown", run(List.of("id", "-u")).strip() + ":" + run(List.of("id", "-g")).strip(),
                mountPoint.toString());
    }

    private void unmount() throws IOException, InterruptedException {
        sudo("umount", mountPoint.toString());
        mounted = false;
    }

    /** Swaps the live table without syncing the filesystem first (dmsetup suspend --nolockfs). */
    private void swap(String table) throws IOException, InterruptedException {
        sudo("dmsetup", "suspend", "--nolockfs", name);
        sudo("dmsetup", "load", name, "--table", table);
        sudo("dmsetup", "resume", name);
    }

    private String table(String features) {
        // Up for a long interval and never down: the features apply only while the device is down, so a table with
        // features is written down-only instead.
        return features.isEmpty() ? "0 " + sectors + " flakey " + loop + " 0 180 0"
                : "0 " + sectors + " flakey " + loop + " 0 0 180 " + features;
    }

    private String path() {
        return "/dev/mapper/" + name;
    }

    private static String sudo(String... command) throws IOException, InterruptedException {
        var full = new ArrayList<String>(List.of("sudo", "-n"));
        full.addAll(List.of(command));
        return run(full);
    }

    private static String run(List<String> command) throws IOException, InterruptedException {
        var process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!process.waitFor(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IOException("Timed out: " + command);
        }
        if (process.exitValue() != 0) {
            throw new IOException(command + " failed with status " + process.exitValue() + ": " + output.strip());
        }
        return output;
    }
}
