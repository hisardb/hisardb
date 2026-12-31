package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M2B-06: a power loss right after a voter was prepared, after each step of giving up a founding and after the
 * directories of older groups were deleted (ADR 0014 decisions 3, 4 and 8). The device drops every write that was not
 * synced by then. Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}.
 */
class VoterDirectoryDiskFaultIT {
    private static final RaftPeerId NODE = RaftPeerId.valueOf("a");

    @TempDir
    Path directory;

    /** What a test does with the directory of a range before the power goes and after it is back. */
    private interface Body {
        void run(Path root, Loss loss) throws Exception;
    }

    private record Loss(DiskFaultDevice device, String filesystem, String what) {
        RangeDirectory.Hook after(RangeDirectory.Step last) {
            return step -> {
                if (step == last) {
                    drop();
                    throw new IOException("power loss");
                }
            };
        }

        void drop() throws IOException {
            try {
                device.dropWrites();
            } catch (InterruptedException interrupted) {
                throw new IOException(interrupted);
            }
        }

        void powerIsBack() throws Exception {
            System.out.println("M2B-06 " + filesystem + " " + what + " " + device.cut());
            if (filesystem.equals("ext4-nojournal")) {
                // Without a journal the file system is checked before it is written to again.
                System.out.println(device.repair());
            }
        }
    }

    private void onDisk(String filesystem, String what, Body body) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("image"), mount, 512, filesystem);
                var hold = device.holdWriteback()) {
            device.sync();
            body.run(mount.resolve("range"), new Loss(device, filesystem, what));
        }
    }

    private static RangeDirectory open(Path root) throws IOException {
        return RangeDirectory.open(root, NODE, SuccessorDirectoryTest.FIRST, SuccessorDirectoryTest.CLUSTER,
                SuccessorDirectoryTest.OWNERSHIP, step -> {});
    }

    private static RangeDirectory found(Path root) throws IOException {
        return RangeDirectory.found(root, NODE, SuccessorDirectoryTest.FIRST, SuccessorDirectoryTest.CLUSTER,
                SuccessorDirectoryTest.OWNERSHIP, step -> {});
    }

    /** The operator may have heard the ID, and a step may name it. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs", "ext4-nojournal"})
    @Timeout(180)
    void aPreparedVoterKeepsItsId(String filesystem) throws Exception {
        onDisk(filesystem, "PREPARED", (root, loss) -> {
            var id = new byte[1][];
            assertEquals("power loss", assertThrows(IOException.class, () -> RangeDirectory.prepareToBeNamed(root, NODE,
                    SuccessorDirectoryTest.FIRST, SuccessorDirectoryTest.CLUSTER, SuccessorDirectoryTest.OWNERSHIP,
                    step -> {
                        id[0] = Files.readAllBytes(root.resolve(RangeDirectory.WAITING));
                        loss.after(RangeDirectory.Step.PREPARED).at(step);
                    })).getMessage());
            loss.powerIsBack();
            assertArrayEquals(id[0], Files.readAllBytes(root.resolve(RangeDirectory.WAITING)));
            try (var range = open(root)) {
                assertEquals(0, range.held().number());
                assertFalse(range.held().begun());
            }
        });
    }

    /** The others hold the old ID, so no later voter of this node may have it. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4 MOVED", "ext4 FORGOTTEN", "xfs MOVED", "xfs FORGOTTEN", "ext4-nojournal MOVED",
            "ext4-nojournal FORGOTTEN"})
    @Timeout(180)
    void aVoterThatWasGivenUpDoesNotComeBack(String filesystemAndStep) throws Exception {
        var last = RangeDirectory.Step.valueOf(filesystemAndStep.split(" ")[1]);
        onDisk(filesystemAndStep.split(" ")[0], last.name(), (root, loss) -> {
            ByteString id;
            try (var range = found(root)) {
                id = range.held().voterId();
                range.fix(new TreeMap<>(Map.of("a", id, "b", SuccessorDirectoryTest.id(2), "c",
                        SuccessorDirectoryTest.id(3))));
            }
            try (var range = RangeDirectory.openToAbandon(root, NODE, SuccessorDirectoryTest.FIRST,
                    SuccessorDirectoryTest.CLUSTER, SuccessorDirectoryTest.OWNERSHIP, loss.after(last))) {
                assertEquals("power loss", assertThrows(IOException.class, range::abandon).getMessage());
            }
            loss.powerIsBack();
            if (last == RangeDirectory.Step.FORGOTTEN) {
                assertThrows(StorageErrors.CheckFailed.class, () -> open(root), "there is no founding to go on with");
            }
            try (var range = last == RangeDirectory.Step.MOVED ? open(root) : found(root)) {
                assertNotEquals(id, range.held().voterId());
                assertNull(range.held().voters());
                assertFalse(range.held().begun());
            }
        });
    }

    /** ADR 0016 decision 6: at every step the mark is whole or not there, and what a step says is on the disk. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4 STOPPING", "ext4 STOPPED", "ext4 CLEARED", "xfs STOPPING", "xfs STOPPED", "xfs CLEARED",
            "ext4-nojournal STOPPING", "ext4-nojournal STOPPED", "ext4-nojournal CLEARED"})
    @Timeout(180)
    void theMarkOfAStoppedVoter(String filesystemAndStep) throws Exception {
        var last = RangeDirectory.Step.valueOf(filesystemAndStep.split(" ")[1]);
        onDisk(filesystemAndStep.split(" ")[0], last.name(), (root, loss) -> {
            new SuccessorDirectoryTest.Voter(root).close();
            loss.device().sync();
            try {
                if (last == RangeDirectory.Step.CLEARED) {
                    try (var range = open(root)) {
                        range.keepDown(1, 4, 9, "Because.");
                    }
                    SoftwareVersion.pretended = "next";
                }
                try (var range = RangeDirectory.open(root, NODE, SuccessorDirectoryTest.FIRST,
                        SuccessorDirectoryTest.CLUSTER, SuccessorDirectoryTest.OWNERSHIP, loss.after(last))) {
                    assertEquals("power loss", assertThrows(IOException.class, () -> {
                        if (last == RangeDirectory.Step.CLEARED) {
                            range.passed(1, 9);
                        } else {
                            range.keepDown(1, 4, 9, "Because.");
                        }
                    }).getMessage());
                }
            } finally {
                SoftwareVersion.pretended = null;
            }
            loss.powerIsBack();
            try (var range = open(root)) {
                assertEquals(last == RangeDirectory.Step.STOPPED, range.staysDown() != null);
                range.keepDown(1, 4, 9, "Because.");
            }
            try (var range = open(root)) {
                assertEquals(new MismatchMark(1, 4, 9, SoftwareVersion.BUILT, "Because."), range.mark());
            }
        });
    }

    /** What the real errors look like: a full disk only leaves the voter down, a failed write stops the process. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4 full", "ext4 broken", "xfs full", "xfs broken"})
    @Timeout(180)
    void theMarkCannotBeWritten(String filesystemAndFault) throws Exception {
        boolean full = filesystemAndFault.endsWith("full");
        onDisk(filesystemAndFault.split(" ")[0], "mark", (root, loss) -> {
            new SuccessorDirectoryTest.Voter(root).close();
            loss.device().sync();
            Path ballast = root.resolveSibling("ballast");
            try (var range = open(root)) {
                if (full) {
                    fillUp(ballast);
                } else {
                    loss.device().failWrites();
                }
                var failed = assertThrows(IOException.class, () -> range.keepDown(1, 4, 9, "Because."));
                System.out.println("M3-13 " + filesystemAndFault + " " + failed);
                assertEquals(full ? StorageErrors.Kind.OUT_OF_SPACE : StorageErrors.Kind.IO_ERROR, StorageErrors.classify(failed));
                assertTrue(range.staysDown() != null, "it stays down as long as the process lives");
                assertFalse(Files.exists(root.resolve(MismatchMark.FILE)));
                if (full) {
                    Files.delete(ballast);
                    range.keepDown(1, 4, 9, "Because.");
                    assertTrue(Files.exists(root.resolve(MismatchMark.FILE)));
                }
            }
        });
    }

    /** Down to the last block, so that a small file has no room either. */
    private static void fillUp(Path ballast) throws IOException {
        for (int size = 1 << 20; size >= 512; size /= 2) {
            try (var out = java.nio.channels.FileChannel.open(ballast, java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND)) {
                while (true) {
                    out.write(java.nio.ByteBuffer.allocate(size));
                    out.force(false);
                }
            } catch (IOException full) {
                if (!String.valueOf(full.getMessage()).contains(StorageErrors.ENOSPC)) {
                    throw full;
                }
            }
        }
    }

    /** Some files of the older group may be back, and the voter goes on in the newer one all the same. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs", "ext4-nojournal"})
    @Timeout(180)
    void theNewerGroupIsWholeWhenTheOlderOneIsHalfDeleted(String filesystem) throws Exception {
        onDisk(filesystem, "SETTLED", (root, loss) -> {
            try (var voter = new SuccessorDirectoryTest.Voter(root)) {
                try (var range = voter.open(step -> {})) {
                    voter.succeed(range);
                    voter.release();
                    // The deletion has begun and is on the disk, and the power goes before it ends.
                    Path older = root.resolve("group-1");
                    Files.delete(older.resolve(VoterGenesis.MANIFEST));
                    CheckpointStage.deleteTree(older.resolve(BaseRebuild.ROOT).resolve("images"));
                    loss.device().sync();
                    loss.drop();
                    range.settled(2);
                    assertFalse(Files.exists(older));
                }
                loss.powerIsBack();
                assertTrue(Files.exists(root.resolve("group-1")), "some of it is back");
                try (var range = voter.open(step -> {})) {
                    assertEquals(voter.step.membership(), range.membership());
                    Path own = range.groupDirectory();
                    var identity = LocalCheckpoints.identity(range.group(), SuccessorDirectoryTest.CLUSTER,
                            SuccessorDirectoryTest.OWNERSHIP);
                    // Opening reads and compares every file of the base.
                    try (var images = CheckpointPublisher.open(own.resolve(BaseRebuild.ROOT), identity,
                            LocalCheckpoints.MAX_BYTES);
                            var store = CheckpointRestore.restore(images, own.resolve("try"), null, identity,
                                    LocalCheckpoints.MAX_BYTES, (term, index, command) -> {}, StoreMemory.DEFAULTS)) {
                        store.advance(5, images.current().orElseThrow().index() + 1);
                        assertEquals(new PointResult.Found(ByteString.copyFromUtf8("another")), store.apply(5,
                                images.current().orElseThrow().index() + 2,
                                new PointCommand.Get(ByteString.copyFromUtf8("key-2"))));
                    }
                    range.settled(2);
                    assertFalse(Files.exists(root.resolve("group-1")));
                }
            }
        });
    }
}
