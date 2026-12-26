package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * M2B-06: a power loss right after a voter has a copy in advance, and after each durable step of a deletion (ADR 0014
 * decisions 6 and 8). The device drops every write that was not synced by then. Runs only on Linux with passwordless
 * sudo, through {@code .github/workflows/disk-faults.yml}.
 */
class VoterDeletionDiskFaultIT {
    @TempDir
    Path directory;

    /** {@code COPIED} is a step of the copy, {@code ASKED} here stands for the time before the marker. */
    static List<Arguments> cases() {
        var cases = new ArrayList<Arguments>();
        for (String filesystem : List.of("ext4", "xfs", "ext4-nojournal")) {
            for (var last : List.of(RangeDirectory.Step.COPIED, RangeDirectory.Step.ASKED, RangeDirectory.Step.MARKED,
                    RangeDirectory.Step.EMPTIED, RangeDirectory.Step.DELETED)) {
                cases.add(Arguments.of(filesystem, last));
            }
        }
        return cases;
    }

    @ParameterizedTest
    @MethodSource("cases")
    @Timeout(180)
    void aPowerLossAfterEachStep(String filesystem, RangeDirectory.Step last) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        Path others = Files.createDirectory(directory.resolve("others"));
        try (var device = DiskFaultDevice.create(directory.resolve("image"), mount, 512, filesystem)) {
            Path root = mount.resolve("range");
            try (var hold = device.holdWriteback();
                    var joining = new LaterGroupDirectoryTest.Joining(others, root,
                            LaterGroupDirectoryTest.Kind.PREPARED)) {
                device.sync();
                RangeDirectory.Hook loss = step -> {
                    if (step == last) {
                        try {
                            device.dropWrites();
                        } catch (InterruptedException interrupted) {
                            throw new IOException(interrupted);
                        }
                        throw new IOException("power loss");
                    }
                };
                try (var range = joining.open(loss)) {
                    assertEquals("power loss", assertThrows(IOException.class, () -> {
                        // Received as from a peer: the receiver has to sync what it writes.
                        range.copy(null, "a", (identity, stage, max, known) -> CheckpointFetcher.receive(
                                CheckpointFetcherTest.messages(joining.other.image().published()).iterator(), identity,
                                0, stage, max, 0));
                        places(mount).writeDown(joining.step);
                        loss.at(RangeDirectory.Step.ASKED);
                        range.delete();
                    }).getMessage());
                }
                System.out.println("M2B-06 " + filesystem + " " + last + " " + device.cut());
                if (filesystem.equals("ext4-nojournal")) {
                    // Without a journal the file system is checked before it is written to again.
                    System.out.println(device.repair());
                }
                if (last == RangeDirectory.Step.COPIED) {
                    try (var range = joining.open(step -> {})) {
                        assertNotNull(range.copied());
                        CheckpointStage.verify(range.copied().directory(), range.copied().manifest().identity(),
                                LocalCheckpoints.MAX_BYTES);
                        joining.follow(range);
                        joining.requireJoined(range);
                    }
                    return;
                }
                // Whatever is left of the voter, the node knows that the range went on.
                assertEquals(joining.step, places(mount).newest(joining.step.rangeId()));
                switch (last) {
                    case ASKED -> joining.open(step -> {}).close();
                    case MARKED, EMPTIED -> {
                        if (last == RangeDirectory.Step.EMPTIED) {
                            try (var left = Files.list(root)) {
                                assertEquals(java.util.Set.of(root.resolve(RangeDirectory.LOCK_FILE),
                                        root.resolve(RangeDirectory.DELETED)), left.collect(
                                                java.util.stream.Collectors.toSet()), "the marker goes last");
                            }
                        }
                        assertTrue(assertThrows(StorageErrors.CheckFailed.class, () -> joining.open(step -> {}))
                                .getMessage().contains("The same request goes on"));
                        assertTrue(finish(joining));
                    }
                    default -> assertEquals(false, finish(joining));
                }
                if (last != RangeDirectory.Step.ASKED) {
                    try (var left = Files.list(root)) {
                        assertEquals(List.of(root.resolve(RangeDirectory.LOCK_FILE)), left.toList());
                    }
                }
            }
        }
    }

    private static boolean finish(LaterGroupDirectoryTest.Joining joining) throws IOException {
        return RangeDirectory.finishDeletion(joining.root, joining.node, SuccessorDirectoryTest.FIRST,
                SuccessorDirectoryTest.CLUSTER, SuccessorDirectoryTest.OWNERSHIP, step -> {});
    }

    private static RangePlaces places(Path directory) throws IOException {
        var map = new KeyspaceMap(SuccessorDirectoryTest.CLUSTER, 1, List.of(new KeyspaceMap.Range(ByteString.EMPTY,
                null, SuccessorDirectoryTest.OWNERSHIP.rangeId(), List.of("a", "b", "c"), "a")));
        return new RangePlaces(map, directory, "d", new RangePlaces.Own() {
            @Override
            public Succession newest(UUID range) {
                return null;
            }

            @Override
            public boolean passes(UUID range, String from, String to) {
                return true;
            }
        }, Duration.ofSeconds(1));
    }
}
