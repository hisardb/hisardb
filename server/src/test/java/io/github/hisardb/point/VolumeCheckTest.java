package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The rule of ADR 0006 (M2-10) against files as Linux 7.0 shows them. VolumeCheckDiskFaultIT uses real volumes. */
class VolumeCheckTest {
    @TempDir
    Path directory;

    private final FakeKernel kernel = new FakeKernel();
    private Path data;
    private Path voter;

    private final class FakeKernel implements VolumeCheck.Kernel {
        final TreeMap<Path, String> devices = new TreeMap<>();
        final List<Path> synced = new ArrayList<>();
        int files;
        /** What the counters show after each sync of the same file. */
        List<String> counters = List.of();
        IOException syncFailure;

        @Override
        public Path root() {
            return directory;
        }

        @Override
        public String device(Path path) throws IOException {
            Path real = path.toRealPath();
            return devices.descendingMap().entrySet().stream().filter(each -> real.startsWith(each.getKey())).findFirst()
                    .orElseThrow().getValue();
        }

        @Override
        public VolumeCheck.Synced file(Path directory) {
            files++;
            return new VolumeCheck.Synced() {
                private int syncs;

                @Override
                public void sync() throws IOException {
                    if (syncFailure != null) {
                        throw syncFailure;
                    }
                    synced.add(directory);
                    if (!counters.isEmpty()) {
                        counters("dm-0", counters.get(Math.min(++syncs, counters.size()) - 1));
                    }
                }

                @Override
                public void close() {}
            };
        }
    }

    @BeforeEach
    void aVolume() throws IOException {
        data = Files.createDirectory(directory.resolve("data disk")).toRealPath();
        voter = data.resolve("voter");
        Files.createDirectories(directory.resolve("proc/self"));
        Files.createFile(directory.resolve("proc/self/mountinfo"));
        volume("253:0", "dm-0", data, "ext4", "rw,discard");
        options("dm-0", "nodioread_nolock", "delalloc");
        counters("dm-0", "0 0");
    }

    private void volume(String device, String name, Path point, String type, String options) throws IOException {
        Files.createDirectories(directory.resolve("sys/devices").resolve(name));
        Files.createDirectories(directory.resolve("sys/dev/block"));
        Files.createSymbolicLink(directory.resolve("sys/dev/block").resolve(device), directory.resolve("sys/devices").resolve(name));
        Files.writeString(directory.resolve("proc/self/mountinfo"), "63 28 " + device + " / "
                + point.toString().replace(" ", "\\040") + " rw,relatime shared:66 - " + type + " /dev/mapper/x-" + name + " "
                + options + "\n", java.nio.file.StandardOpenOption.APPEND);
        kernel.devices.put(point, device);
    }

    private void options(String name, String... options) throws IOException {
        Path shown = Files.createDirectories(directory.resolve("proc/fs/ext4").resolve(name)).resolve("options");
        Files.writeString(shown, "rw\n" + String.join("\n", options) + "\nresuid=0\ncommit=5\n");
    }

    /** {@code counts} are the commits and the ineligible ones. */
    private void counters(String name, String counts) throws IOException {
        var each = counts.split(" ");
        Files.writeString(directory.resolve("proc/fs/ext4").resolve(name).resolve("fc_info"), "fc stats:\n" + each[0]
                + " commits\n" + each[1] + " ineligible\n0 numblks\n0us avg_commit_time\nIneligible reasons:\n"
                + "\"Extended attributes changed\":\t0\n");
    }

    private VolumeCheck require() throws IOException {
        return VolumeCheck.require(voter, true, new HashMap<>(), kernel);
    }

    private String refused() {
        return assertThrows(VolumeCheck.UnsafeVolume.class, this::require).getMessage();
    }

    @Test
    void ext4WithItsDefaultOptionsIsRefusedBeforeAnythingIsWritten() throws IOException {
        options("dm-0", "dioread_nolock", "delalloc");
        String message = refused();
        assertTrue(message.contains("/dev/mapper/x-dm-0 at " + data) && message.contains("dioread_lock"), message);
        assertTrue(kernel.synced.isEmpty());
        assertFalse(Files.exists(voter));
        // The same for a restart.
        Files.createDirectory(voter);
        refused();
    }

    @ParameterizedTest
    @ValueSource(strings = {"nodioread_nolock,delalloc", "dioread_lock,delalloc", "dioread_nolock,nodelalloc"})
    void eitherOptionIsEnoughAlsoWhenItIsADefaultOfTheVolume(String options) throws IOException {
        // mountinfo shows neither, as for options in the superblock.
        options("dm-0", options.split(","));
        require().look();
        assertEquals(data, kernel.synced.getFirst(), "the voter's directory does not exist yet");
    }

    @Test
    void bufferedIomapIsRefusedWithEitherOption() throws IOException {
        options("dm-0", "nodioread_nolock", "nodelalloc", "buffered_iomap");
        assertTrue(refused().contains("without buffered_iomap"));
        options("dm-0", "nodioread_nolock", "nodelalloc", "nobuffered_iomap");
        require();
    }

    @Test
    void fastCommitsAreRefusedAlthoughNoListShowsThem() throws IOException {
        // As measured: the first sync after a mount is a full commit.
        kernel.counters = List.of("0 1", "1 1");
        String message = refused();
        assertTrue(message.contains("fast commits") && message.contains("^fast_commit"), message);
        assertEquals(2, kernel.synced.size());
        // Once they were counted, nothing more is written.
        refused();
        assertEquals(2, kernel.synced.size());
    }

    @Test
    void ineligibleCommitsAloneAreNotFastCommits() throws IOException {
        // Kernels before 5.17 count every sync here without fast commits.
        kernel.counters = List.of("0 1", "0 2", "0 3", "0 4", "0 5");
        require().look();
        assertEquals(5, kernel.synced.size());
        assertEquals(1, kernel.files, "a new file for each sync can hide fast commits");
    }

    @Test
    void theVotersOfAProcessShareTheSyncsButNotTheCounters() throws IOException {
        var synced = new HashMap<String, Long>();
        VolumeCheck.require(voter, true, synced, kernel);
        VolumeCheck.require(data.resolve("second"), true, synced, kernel);
        assertEquals(1, kernel.files);
        counters("dm-0", "1 1");
        assertThrows(VolumeCheck.UnsafeVolume.class,
                () -> VolumeCheck.require(data.resolve("third"), true, synced, kernel));
        counters("dm-0", "0 0");
        synced.replaceAll((device, at) -> at - Duration.ofMinutes(2).toNanos());
        VolumeCheck.require(voter, true, synced, kernel);
        assertEquals(2, kernel.files, "after a while they are made again");
    }

    @Test
    void aFilesystemWithOtherNumbersForItsFilesIsFoundByItsPath() throws IOException {
        Files.writeString(directory.resolve("proc/self/mountinfo"), "");
        Files.delete(directory.resolve("sys/dev/block/253:0"));
        volume("0:42", "none", data, "btrfs", "rw");
        kernel.devices.put(data, "0:43");
        require().look();
        assertTrue(kernel.synced.isEmpty());
    }

    @Test
    void whatTheKernelDoesNotShowIsNoFailureOfTheDisk() throws IOException {
        var check = require();
        Path options = directory.resolve("proc/fs/ext4/dm-0/options");
        Files.delete(options);
        // Reading a directory fails.
        Files.createDirectory(options);
        assertFalse(StorageErrors.isIoError(assertThrows(VolumeCheck.NotShown.class, check::look)));
        assertFalse(StorageErrors.isIoError(assertThrows(VolumeCheck.NotShown.class, this::require)));
    }

    @Test
    void aKernelWithoutFastCommitsNeedsNoSync() throws IOException {
        Files.delete(directory.resolve("proc/fs/ext4/dm-0/fc_info"));
        require().look();
        assertTrue(kernel.synced.isEmpty());
    }

    @Test
    void aFullVolumeStartsAndTheNextLookFindsTheFastCommits() throws IOException {
        kernel.syncFailure = new java.nio.file.FileSystemException("x", null, StorageErrors.ENOSPC);
        var check = require();
        counters("dm-0", "1 1");
        assertThrows(VolumeCheck.UnsafeVolume.class, check::look);
        counters("dm-0", "0 0");
        kernel.syncFailure = new IOException("Input/output error");
        assertEquals("Input/output error", assertThrows(IOException.class, this::require).getMessage());
    }

    @Test
    void withoutTheListOfAllOptionsTheMountDecides() throws IOException {
        Files.delete(directory.resolve("proc/fs/ext4/dm-0/options"));
        assertTrue(refused().contains("does not see options that are defaults"));
        Files.writeString(directory.resolve("proc/self/mountinfo"), "");
        Files.delete(directory.resolve("sys/dev/block/253:0"));
        volume("253:0", "dm-0", data, "ext4", "rw,nodioread_nolock");
        require().look();
    }

    @Test
    void everyVolumeBelowTheVoterCounts() throws IOException {
        Files.createDirectories(voter.resolve("raft/group"));
        require();
        // A mount below the voter.
        volume("7:1", "loop1", voter.resolve("raft/group").toRealPath(), "ext4", "rw");
        options("loop1", "dioread_nolock", "delalloc");
        assertTrue(refused().contains("x-loop1"));
        options("loop1", "dioread_nolock", "nodelalloc");
        counters("loop1", "3 0");
        assertTrue(refused().contains("x-loop1"));
        counters("loop1", "0 0");
        require();
        // A link to another volume.
        Path other = Files.createDirectory(directory.resolve("other")).toRealPath();
        volume("7:2", "loop2", other, "ext4", "rw");
        options("loop2", "dioread_nolock", "delalloc");
        Files.createSymbolicLink(voter.resolve("checkpoints"), other);
        assertTrue(refused().contains("x-loop2"));
    }

    @Test
    void otherFilesystemsAndSystemsStart() throws IOException {
        Files.writeString(directory.resolve("proc/self/mountinfo"), "");
        // Not shown at all, for example in a sandbox.
        require().look();
        for (String type : List.of("xfs", "overlay", "nfs4")) {
            Files.writeString(directory.resolve("proc/self/mountinfo"), "");
            Files.delete(directory.resolve("sys/dev/block/253:0"));
            volume("253:0", "dm-0", data, type, "rw");
            require().look();
        }
        Files.delete(directory.resolve("proc/self/mountinfo"));
        require().look();
        assertTrue(kernel.synced.isEmpty());
    }

    @Test
    void theSwitchTurnsItOff() throws IOException {
        options("dm-0", "dioread_nolock", "delalloc");
        VolumeCheck.require(voter, false, new HashMap<>(), kernel).look();
        assertTrue(kernel.synced.isEmpty());
    }

    @Test
    void aSampleReportsAVolumeThatWasMountedAnewButNotAFailedLook() throws IOException {
        var check = require();
        var reported = new ArrayList<VolumeCheck.UnsafeVolume>();
        try (var space = new StorageSpace(() -> 100, 1, 1, true, Duration.ofSeconds(1), System::nanoTime)) {
            space.useVolumeCheck(check);
            space.useActions(new StorageSpace.Actions() {
                @Override
                public void requestCheckpoint() {}

                @Override
                public void releaseViews() {}

                @Override
                public void volumeUnsafe(VolumeCheck.UnsafeVolume failure) {
                    reported.add(failure);
                }
            });
            space.sample();
            // mountinfo does not show the option that makes this volume safe, so it must not decide now.
            Files.delete(directory.resolve("proc/fs/ext4/dm-0/options"));
            assertEquals(StorageSpace.Level.NORMAL, space.sample());
            assertEquals(List.of(), reported);
            options("dm-0", "dioread_nolock", "delalloc");
            space.sample();
            assertEquals(1, reported.size());
        }
    }

    @Test
    void deviceNumbersAreReadAsTheKernelWritesThem() {
        assertEquals("7:0", VolumeCheck.numbers(1792));
        assertEquals("253:1", VolumeCheck.numbers(253L << 8 | 1));
        assertEquals("259:300", VolumeCheck.numbers(259L << 8 | 300 & 0xff | (300L & ~0xff) << 12));
        assertEquals("4097:1", VolumeCheck.numbers(4096L << 32 | 1L << 8 | 1));
    }
}
