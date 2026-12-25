package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import org.apache.ratis.server.raftlog.segmented.LogSegment;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** M1-42: a voter whose first start was cut short starts again by itself, and one that lost a file does not. */
class PointFirstStartIT {
    @TempDir
    Path directory;

    /** Each kill follows the creation of one file of the first voter; the test prints what it left. */
    @ParameterizedTest
    @ValueSource(strings = {"voter.lock", "voter-starting", "voter-genesis", "checkpoints", "points", "points/CURRENT",
            "raft", "raft/GROUP", "raft/GROUP/log-mark", "raft/GROUP/current/raft-meta.conf",
            "raft/GROUP/current/raft-meta.tmp", "raft/GROUP/current/raft-meta", "raft/GROUP/in_use.lock", "raft/GROUP/current/log_inprogress_0",
            "raft/GROUP/current/raft-meta.conf+"})
    @Timeout(180)
    void aProcessKilledDuringItsFirstStartStartsAgain(String file) throws Exception {
        killAndStartAgain(directory, null, file);
    }

    /** The voter has no base yet, so its next start builds an empty store, and dies while it does. */
    @ParameterizedTest
    @ValueSource(strings = {"point-witnesses", "restore-*", "restore-*/LOG", "restore-*/MANIFEST-000001",
            "restore-*/CURRENT", "restore-*/OPTIONS-000007", "points-replay-*/CURRENT", "points-replay-*/MANIFEST-000005",
            "points-replay-*/000008.log"})
    @Timeout(180)
    void aProcessKilledDuringItsSecondStartStartsAgain(String file) throws Exception {
        killAndStartAgain(directory, null, "raft/GROUP/current/raft-meta", file);
    }

    /** The founding of a range (ADR 0014 decision 4). The other two voters start only once this one has agreed. */
    @ParameterizedTest
    @ValueSource(strings = {"range.lock", "range-record.tmp", "range-record", "group-1", "group-1/voter-genesis",
            "group-1/group-voters.tmp", "group-1/group-voters", "group-1/checkpoints", "group-1/raft/GROUP/current/raft-meta",
            "group-1/raft/GROUP/current/log_inprogress_0"})
    @Timeout(180)
    void aProcessKilledDuringAFoundingGoesOn(String file) throws Exception {
        killAndStartAgain(directory, null, true, file);
    }

    static void killAndStartAgain(Path directory, String filesystem, String... files) throws Exception {
        killAndStartAgain(directory, filesystem, false, files);
    }

    /**
     * With a {@code filesystem} the third host has a device of its own, and the kill drops what was not synced. Its two
     * voters need 4 GiB, the reserve and the headroom of each (ADR 0012), and the file system takes some of it.
     */
    static void killAndStartAgain(Path directory, String filesystem, boolean founded, String... files)
            throws Exception {
        try (var cluster = founded ? new HostCluster(directory.resolve("cluster"), 2, HostCluster::installing, "m")
                        : new HostCluster(directory.resolve("cluster"), 2, HostCluster::installing);
                var disk = filesystem == null ? null : DiskFaultDevice.create(directory.resolve("host-2.img"),
                        Files.createDirectories(cluster.hostRoot(2)), 6144, filesystem)) {
            cluster.start(0);
            cluster.start(1);
            for (int start = 0; start < files.length; start++) {
                try (var child = PointHostProcess.start(cluster, 2, directory.resolve("start-" + start), start > 0,
                        PointHostProcess.CREATED
                                + files[start].replace("GROUP", cluster.groupId(0).getUuid().toString()))) {
                    assertEquals(PointHostProcess.Child.KILLED, child.awaitDeath(), child::consoleOrFailure);
                }
                if (disk != null) {
                    System.out.println("Power lost on " + filesystem + ", sectors dropped: "
                            + disk.cut().droppedSectors());
                }
                System.out.println("Killed after " + files[start] + ": " + remnant(cluster, 0) + ", "
                        + remnant(cluster, 1));
            }
            var written = List.of(new TreeMap<String, String>(), new TreeMap<String, String>());
            for (int group = 0; group < 2 && !founded; group++) {
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 50, written.get(group));
            }
            try (var again = PointHostProcess.start(cluster, 2, directory.resolve("last"), true, "NEVER")) {
                again.awaitFile("ready");
                for (int group = 0; group < 2; group++) {
                    if (founded) {
                        cluster.awaitLeader(group, -1);
                        cluster.fill(group, 1, 5, 50, written.get(group));
                    }
                    // The vote of a voter whose log is empty does not count (point-reference.md).
                    cluster.awaitConfigured(2, group);
                }
                cluster.hosts[0].close();
                cluster.hosts[0] = null;
                for (int group = 0; group < 2; group++) {
                    cluster.fill(group, 100, 3, 50, written.get(group));
                    cluster.requireAll(group, written.get(group));
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static String remnant(HostCluster cluster, int group) throws IOException {
        Path voter = cluster.voterRoot(2, group);
        if (Files.notExists(voter)) {
            return Files.notExists(cluster.rangeRoot(2, group)) ? "nothing"
                    : List.of(cluster.rangeRoot(2, group).toFile().list()).toString();
        }
        String state = Files.notExists(voter.resolve(VoterGenesis.MANIFEST)) ? "no identity"
                : Files.notExists(current(cluster, 2, group).resolve("raft-meta")) ? "not formatted"
                : term(current(cluster, 2, group)) == 0 ? "not configured" : "configured";
        try (var files = Files.list(voter)) {
            return state + files.map(file -> file.getFileName().toString()).sorted().toList();
        }
    }

    /** The term of the configuration file: zero until Ratis replaces the one that the first start wrote. */
    private static long term(Path current) throws IOException {
        return org.apache.ratis.proto.RaftProtos.LogEntryProto
                .parseFrom(Files.readAllBytes(current.resolve("raft-meta.conf"))).getTerm();
    }

    /** Without a quorum no configuration is ever applied, so every restart meets the file of the first start. */
    @Test
    @Timeout(120)
    void aVoterThatNeverSawAQuorumRestarts() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            for (int start = 0; start < 3; start++) {
                if (start == 0) {
                    cluster.start(0);
                } else {
                    cluster.recover(0);
                }
                long term = cluster.node(0, 0).division().getInfo().getCurrentTerm();
                assertFalse(Files.exists(cluster.voterRoot(0, 0).resolve(FirstStart.STARTING)));
                assertEquals(0, term(current(cluster, 0, 0)), "never configured");
                cluster.hosts[0].close();
                cluster.hosts[0] = null;
                assertTrue(RaftMeta.term(current(cluster, 0, 0)) >= term, "the term stays");
            }
            cluster.recover(0);
            cluster.start(1);
            var written = new TreeMap<String, String>();
            cluster.awaitLeader(0, -1);
            cluster.fill(0, 1, 5, 50, written);
            cluster.requireAll(0, written);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"raft-meta.conf", "raft-meta", ".", ".."})
    @Timeout(120)
    void aVoterThatLostAFileIsRefusedAndKeptAsItIs(String lost) throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(0, 1, 5, 50, written);
            cluster.requireAll(0, written);
            cluster.await(() -> cluster.node(2, 0).machine().getLastAppliedTermIndex().getIndex() >= 5, "it applies");
            cluster.hosts[2].close();
            cluster.hosts[2] = null;
            Path target = current(cluster, 2, 0).resolve(lost).normalize();
            CheckpointStage.deleteTree(target);
            assertThrows(IOException.class, () -> cluster.recover(2));
            assertTrue(Files.exists(cluster.voterRoot(2, 0).resolve(StoreGenerations.GENESIS)), "nothing is discarded");
            assertFalse(Files.exists(target), "nothing is made up for it");
            cluster.hosts[2].close();
            cluster.hosts[2] = null;
        }
    }

    /** A process that stops while Ratis rolls to a new segment leaves one without its header, at any age of a voter. */
    @Test
    @Timeout(180)
    void aVoterStoppedBeforeItsNextSegmentHadAHeaderRestarts() throws Exception {
        byte[] header = new byte[SegmentedRaftLogFormat.getHeaderLength()];
        SegmentedRaftLogFormat.getHeaderBytebuffer().get(header);
        byte[] padding = new byte[1 << 20];
        java.util.Arrays.fill(padding, SegmentedRaftLogFormat.getTerminator());
        byte[] half = padding.clone();
        System.arraycopy(header, 0, half, 0, 3);
        byte[] damagedHeader = padding.clone();
        System.arraycopy(header, 0, damagedHeader, 0, header.length);
        damagedHeader[5] ^= 1;
        byte[] laterBytes = padding.clone();
        laterBytes[padding.length - 1] = 42;
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            int round = 0;
            for (byte[] left : List.of(new byte[0], java.util.Arrays.copyOf(header, 3), padding, half)) {
                cluster.fill(0, 1 + 10 * round++, 5, 50, written);
                cluster.requireAll(0, written);
                long applied = cluster.node(1, 0).machine().getLastAppliedTermIndex().getIndex();
                cluster.await(() -> cluster.node(2, 0).machine().getLastAppliedTermIndex().getIndex() >= applied, "it applies");
                cluster.hosts[2].close();
                cluster.hosts[2] = null;
                Path next = closeOpenSegment(current(cluster, 2, 0));
                for (byte[] damaged : List.of(damagedHeader, laterBytes)) {
                    Files.write(next, damaged);
                    assertThrows(IOException.class, () -> cluster.recover(2));
                    cluster.hosts[2].close();
                    cluster.hosts[2] = null;
                    assertEquals(damaged.length, Files.size(next), "a refused segment stays");
                }
                Files.write(next, left);
                cluster.recover(2);
                cluster.fill(0, 5 + 10 * round, 2, 50, written);
                long later = cluster.node(1, 0).machine().getLastAppliedTermIndex().getIndex();
                cluster.await(() -> cluster.node(2, 0).machine().getLastAppliedTermIndex().getIndex() >= later,
                        "it applies again");
            }
            // A closed segment without a header is damage.
            cluster.hosts[2].close();
            cluster.hosts[2] = null;
            Path next = closeOpenSegment(current(cluster, 2, 0));
            Path closed = next.resolveSibling(next.getFileName().toString().replace("inprogress_", "") + "-"
                    + next.getFileName().toString().replace("log_inprogress_", ""));
            Files.write(closed, padding);
            assertThrows(IOException.class, () -> cluster.recover(2));
            cluster.hosts[2].close();
            cluster.hosts[2] = null;
        }
    }

    /** Closes the open segment as Ratis does when it rolls, and returns the name of the next open one. */
    private static Path closeOpenSegment(Path current) throws IOException {
        Path open;
        try (var files = Files.list(current)) {
            open = files.filter(file -> file.getFileName().toString().startsWith("log_inprogress_")).findFirst()
                    .orElseThrow();
        }
        var entries = new java.util.ArrayList<org.apache.ratis.proto.RaftProtos.LogEntryProto>();
        LogSegment.readSegmentFile(open.toFile(), LogSegmentPath.matchLogSegment(open).getStartEnd(),
                org.apache.ratis.util.SizeInBytes.valueOf("4MB"),
                org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy.EXCEPTION, null, entries::add);
        long length = SegmentedRaftLogFormat.getHeaderLength();
        for (var entry : entries) {
            int bytes = entry.getSerializedSize();
            length += com.google.protobuf.CodedOutputStream.computeUInt32SizeNoTag(bytes) + bytes + Integer.BYTES;
        }
        try (var file = java.nio.channels.FileChannel.open(open, java.nio.file.StandardOpenOption.WRITE)) {
            file.truncate(length);
        }
        long last = entries.getLast().getIndex();
        Files.move(open, current.resolve("log_" + entries.getFirst().getIndex() + "-" + last));
        return current.resolve("log_inprogress_" + (last + 1));
    }

    @Test
    @Timeout(120)
    void whatEveryStepOfAFirstStartLeavesIsStartedAgain() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            var group = cluster.groups.getFirst();
            Path root = cluster.voterRoot(0, 0);
            Files.createDirectories(cluster.hostRoot(0));
            // Before the identity is published: the creation is repeated.
            Files.createDirectory(root);
            VoterGenesis.create(root, cluster.id(0), group, cluster.incarnation).close();
            assertThrows(java.nio.file.FileAlreadyExistsException.class,
                    () -> VoterGenesis.create(root, cluster.id(0), group, cluster.incarnation));
            Files.delete(root.resolve(VoterGenesis.MANIFEST));
            Files.write(root.resolve(VoterGenesis.STAGED_MANIFEST), new byte[] {1});
            VoterGenesis.create(root, cluster.id(0), group, cluster.incarnation).close();
            assertTrue(FirstStart.unfinished(root, group), "only the identity");
            // Then the directories, each possibly half made.
            Path current = current(cluster, 0, 0);
            Files.createDirectories(current);
            Files.write(current.resolve("raft-meta.tmp"), new byte[] {1});
            Files.createDirectories(root.resolve("checkpoints").resolve("staging"));
            Files.createDirectory(root.resolve(StoreGenerations.GENESIS));
            Files.write(root.resolve(StoreGenerations.GENESIS).resolve("MANIFEST-000001"), new byte[] {1});
            assertTrue(FirstStart.unfinished(root, group));

            for (var evidence : List.of(current.resolve("log_inprogress_0"),
                    current.resolve("raft-meta"), root.resolve("checkpoints").resolve(CheckpointPublisher.POINTER),
                    root.resolve(WitnessLedger.FILE), root.resolve("points-replay-1"))) {
                Files.write(evidence, new byte[] {1});
                assertFalse(FirstStart.unfinished(root, group), "a remnant of a voter that ran: " + evidence);
                Files.delete(evidence);
            }
            Files.delete(root.resolve(FirstStart.STARTING));
            assertFalse(FirstStart.unfinished(root, group), "a voter that started once, or one from before the mark");
            Files.createFile(root.resolve(FirstStart.STARTING));

            cluster.recover(0);
            cluster.start(1);
            var written = new TreeMap<String, String>();
            cluster.awaitLeader(0, -1);
            cluster.fill(0, 1, 5, 50, written);
            cluster.requireAll(0, written);
        }
    }

    private static Path current(HostCluster cluster, int host, int group) {
        return cluster.voterRoot(host, group).resolve("raft").resolve(cluster.groupId(group).getUuid().toString())
                .resolve("current");
    }

    private static final class RaftMeta {
        static long term(Path current) throws IOException {
            var properties = new java.util.Properties();
            try (var input = Files.newInputStream(current.resolve("raft-meta"))) {
                properties.load(input);
            }
            return Long.parseLong(properties.getProperty("term"));
        }
    }
}
