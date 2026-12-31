package io.github.hisardb.point;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.TreeMap;

/**
 * Where a crash suite keeps its voters' directories and what a kill leaves of them. On the {@link #normal} disk a
 * SIGKILL ends the process but not the operating system, so the page cache, and every write that was not synced,
 * survives. Under {@link #powerLoss} each voter's directory lives on a dm-flakey device of its own, and
 * {@link #afterKill(int)} drops what the killed voter had not synced, as a power loss of that machine would (M1-04c;
 * see docs/research/2026-12-08-disk-fault-layer.md). The other voters keep running.
 */
final class VoterDisks implements AutoCloseable {
    private static final int DEVICE_MEGABYTES = 512;

    private final Path directory;
    private final Map<Integer, DiskFaultDevice> devices = new TreeMap<>();

    private VoterDisks(Path directory) {
        this.directory = directory;
    }

    /** Every voter directory directly under {@code directory}; a kill leaves the page cache. */
    static VoterDisks normal(Path directory) {
        return new VoterDisks(directory);
    }

    /**
     * A device for each of the first {@code slots} voters under {@code directory}; the others stay on the normal disk
     * and must never be killed. Fails without Linux and sudo.
     */
    static VoterDisks powerLoss(Path directory, int slots) throws IOException, InterruptedException {
        return powerLoss(directory, slots, DEVICE_MEGABYTES);
    }

    static VoterDisks powerLoss(Path directory, int slots, int megabytes) throws IOException, InterruptedException {
        DiskFaultDevice.requireAvailable();
        var disks = new VoterDisks(directory);
        try {
            for (int slot = 0; slot < slots; slot++) {
                Path mount = Files.createDirectory(directory.resolve("disk-" + slot));
                disks.devices.put(slot, DiskFaultDevice.create(directory.resolve("disk-" + slot + ".img"), mount,
                        megabytes));
            }
        } catch (IOException | InterruptedException | RuntimeException failure) {
            try {
                disks.close();
            } catch (IOException closeFailed) {
                failure.addSuppressed(closeFailed);
            }
            throw failure;
        }
        return disks;
    }

    boolean cutsPower() {
        return !devices.isEmpty();
    }

    /** The directory in which {@code slot}'s voter directory is created. */
    Path parent(int slot) {
        return devices.containsKey(slot) ? directory.resolve("disk-" + slot) : directory;
    }

    /** Under power loss, syncs {@code slot}'s filesystem, so that what it holds so far survives the next cut. */
    void sync(int slot) throws IOException, InterruptedException {
        var device = devices.get(slot);
        if (device != null) {
            device.sync();
        }
    }

    /**
     * Runs after {@code slot}'s process was killed and has exited. Under power loss, drops every write of that voter
     * that was not synced and mounts its device again, so the next start sees what a power loss would leave.
     */
    void afterKill(int slot) throws IOException, InterruptedException {
        var device = devices.get(slot);
        if (device == null && cutsPower()) {
            throw new IllegalStateException("Voter " + slot + " has no device whose power could be cut");
        }
        if (device != null) {
            var cut = device.cut();
            System.out.printf("Power-loss cut of voter %d: %d sectors dropped, %d ms%n", slot, cut.droppedSectors(),
                    cut.millis());
        }
    }

    /** Removes the devices. Close the voter processes first. */
    @Override
    public void close() throws IOException {
        var failures = new ArrayList<IOException>();
        for (var device : devices.values()) {
            try {
                device.close();
            } catch (IOException failed) {
                failures.add(failed);
            }
        }
        devices.clear();
        if (!failures.isEmpty()) {
            var failure = failures.getFirst();
            failures.subList(1, failures.size()).forEach(failure::addSuppressed);
            throw failure;
        }
    }
}
