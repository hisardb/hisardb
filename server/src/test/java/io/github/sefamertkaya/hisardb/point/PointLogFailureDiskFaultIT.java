package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A real write failure of a voter's persistent Raft log (M1-04b). The voter's {@code raft} directory alone lives on a
 * dm-flakey device ({@link DiskFaultDevice}); its RocksDB generations and checkpoints stay on the normal disk. The
 * device then fails every write while the cluster takes writes. Ratis 3.2.1 reports a failed log write through
 * {@code notifyLogFailed}, and the node must fail stop with status 70 (ADR 0005, maintainer decision of December 8,
 * 2026). After an operator repairs the device, the voter restarts through the verified path and equals the others.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointLogFailureDiskFaultIT {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final HexFormat HEX = HexFormat.of();

    @TempDir
    Path directory;

    private final Map<Integer, Integer> lastValue = new TreeMap<>();
    private int next = 1;

    enum Role { FOLLOWER, LEADER }

    @ParameterizedTest
    @EnumSource(Role.class)
    @Timeout(600)
    void aVoterWhoseRaftLogFailsAWriteFailsStopAndRestartsFromItsDisk(Role role) throws Exception {
        DiskFaultDevice.requireAvailable();
        DiskFaultDevice disk = null;
        try (var cluster = new Processes(directory)) {
            cluster.startVoters();
            int leader = awaitLeader(cluster, -1);
            write(cluster, leader, 30);
            awaitCaughtUp(cluster, -1);

            // Move one follower's Raft log onto the faulty device, through an orderly stop and the restart path.
            int victim = (leader + 1) % cluster.size();
            cluster.voter(victim).stopGracefully();
            Path raft = cluster.voterPath(victim).resolve("raft");
            Path before = cluster.voterPath(victim).resolve("raft-before-disk");
            Files.move(raft, before);
            Files.createDirectory(raft);
            disk = DiskFaultDevice.create(directory.resolve("raft-disk.img"), raft, 256);
            copyTree(before, raft);
            disk.sync();
            var onDisk = cluster.recover(victim);
            write(cluster, awaitLeader(cluster, victim), 10);
            awaitCaughtUp(cluster, -1);
            if (role == Role.LEADER) {
                lead(cluster, victim);
            }
            assertEquals(role == Role.LEADER, onDisk.sampleProgress().leader(), "the victim's role");
            long appliedBeforeFault = onDisk.progress().applied();

            disk.failWrites();
            int unknown = 0;
            if (role == Role.FOLLOWER) {
                // The two healthy voters keep a majority, so the writes succeed while the victim's log write fails.
                write(cluster, awaitLeader(cluster, victim), 20);
            } else {
                // The leader's own log write fails. A write is acknowledged only if the followers made it durable;
                // the first one without an answer has an unknown outcome, settled below by a retry with its ID.
                var stub = onDisk.stub();
                for (int i = 0; i < 200 && unknown == 0; i++) {
                    int value = next++;
                    try {
                        assertEquals(PutResponse.getDefaultInstance(),
                                stub.withDeadlineAfter(20, TimeUnit.SECONDS).put(put(cluster, value)));
                        acknowledged(value);
                    } catch (StatusRuntimeException noAnswer) {
                        System.out.println("The failing leader answered " + noAnswer.getStatus() + " after "
                                + i + " acknowledged writes");
                        unknown = value;
                    }
                }
                assertTrue(unknown != 0, "a leader whose log fails stops answering writes");
            }
            var exit = onDisk.awaitExit(Duration.ofSeconds(60));
            System.out.printf("The %s with the failing log exited with status %d after applying %d%n", role,
                    exit.status(), appliedBeforeFault);
            assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
            assertTrue(exit.console().contains("HisarDB fail stop: Persistent Raft log failed"), exit.console());
            System.out.println(stopReport(exit.console()));

            int writer = awaitLeader(cluster, victim);
            if (unknown != 0) {
                // A retry with the same mutation ID settles the unknown outcome without applying it twice.
                assertEquals(PutResponse.getDefaultInstance(), cluster.voter(writer).stub()
                        .withDeadlineAfter(20, TimeUnit.SECONDS).put(put(cluster, unknown)));
                acknowledged(unknown);
            }
            System.out.println("Repair after the write failure: " + disk.repair());
            System.out.println("Raft log on the repaired device:\n" + listing(raft));
            write(cluster, writer, 5);
            awaitCaughtUp(cluster, victim);
            long barrier = cluster.voter(awaitLeader(cluster, victim)).sampleProgress().committed();
            var generationsBefore = replays(cluster.voterPath(victim));
            var restarted = cluster.recover(victim);
            awaitApplied(restarted, barrier);
            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).stopGracefully();
            }
            System.out.println("Restart console of the repaired voter, warnings and errors:\n"
                    + warnings(restarted.console()));

            var generations = new HashSet<>(replays(cluster.voterPath(victim)));
            generations.removeAll(generationsBefore);
            assertEquals(1, generations.size(), "the restart built one generation: " + generations);
            var restartedState = dump(generations.iterator().next());
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != victim) {
                    assertEquals(restartedState, dump(cluster.voterPath(slot).resolve("points")),
                            "voter " + slot + " and the restarted voter hold the same state");
                }
            }
            var expected = new TreeMap<String, String>();
            lastValue.forEach((key, value) -> expected.put(HEX.formatHex(("key-" + key).getBytes()),
                    HEX.formatHex(valueBytes(value).toByteArray())));
            assertEquals(expected, restartedState.get("values"), "the restarted voter holds every acknowledged value");
        } finally {
            if (disk != null) {
                disk.close();
            }
        }
    }

    /**
     * Moves the leadership to {@code slot}: while another voter leads, the others drop its messages until they elect
     * a new leader, until {@code slot} wins. (Isolating the leader's inbound traffic alone would not do: its
     * heartbeats still reach the followers.)
     */
    private static void lead(Processes cluster, int slot) throws Exception {
        for (int round = 0; round < 30; round++) {
            int leader = awaitLeader(cluster, -1);
            if (leader == slot) {
                return;
            }
            for (int other = 0; other < cluster.size(); other++) {
                if (other != leader) {
                    cluster.voter(other).blockSender(cluster.peers.get(leader).getId());
                }
            }
            awaitLeader(cluster, leader);
            for (int other = 0; other < cluster.size(); other++) {
                cluster.voter(other).healInbound();
            }
        }
        fail("Voter " + slot + " never became the leader");
    }

    private static String listing(Path raft) throws IOException {
        try (Stream<Path> files = Files.walk(raft)) {
            var lines = new ArrayList<String>();
            for (Path file : (Iterable<Path>) files::iterator) {
                lines.add(raft.relativize(file) + (Files.isRegularFile(file) ? " " + Files.size(file) : "/"));
            }
            return String.join("\n", lines);
        }
    }

    private static String warnings(String console) {
        return String.join("\n", console.lines().filter(line -> line.contains("WARN") || line.contains("ERROR")
                || line.toLowerCase(java.util.Locale.ROOT).contains("corrupt")).limit(40).toList());
    }

    /** The fail stop's reason and the first lines of its cause, from a child's console. */
    private static String stopReport(String console) {
        var lines = console.lines().toList();
        for (int i = 0; i < lines.size(); i++) {
            if (lines.get(i).startsWith("HisarDB fail stop:")) {
                return String.join("\n", lines.subList(i, Math.min(lines.size(), i + 12)));
            }
        }
        return "(no fail stop line)";
    }

    private void write(Processes cluster, int leader, int count) {
        var stub = cluster.voter(leader).stub();
        for (int i = 0; i < count; i++) {
            int value = next++;
            assertEquals(PutResponse.getDefaultInstance(),
                    stub.withDeadlineAfter(20, TimeUnit.SECONDS).put(put(cluster, value)));
            acknowledged(value);
        }
    }

    private static PutRequest put(Processes cluster, int value) {
        return PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + value % 6)).setValue(valueBytes(value))
                .setClusterIncarnation(cluster.incarnation).setMutationId(uuidV7(NOW, value)).build();
    }

    private void acknowledged(int value) {
        lastValue.put(value % 6, value);
    }

    private static ByteString valueBytes(int value) {
        byte[] bytes = new byte[512];
        java.util.Arrays.fill(bytes, (byte) value);
        return ByteString.copyFrom(bytes);
    }

    private static int awaitLeader(Processes cluster, int excluded) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != excluded && cluster.voter(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("No eligible voter answered a committed read");
    }

    private static void awaitCaughtUp(Processes cluster, int excluded) throws Exception {
        long committed = cluster.voter(awaitLeader(cluster, excluded)).sampleProgress().committed();
        for (int slot = 0; slot < cluster.size(); slot++) {
            if (slot != excluded) {
                awaitApplied(cluster.voter(slot), committed);
            }
        }
    }

    private static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        long applied;
        do {
            applied = voter.progress().applied();
            if (applied >= index) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(25);
        } while (System.nanoTime() < deadline);
        fail("A voter applied " + applied + " and never reached " + index + "\n" + voter.describe());
    }

    private static Set<Path> replays(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            return new HashSet<>(entries.filter(path -> path.getFileName().toString().startsWith("points-replay-"))
                    .toList());
        }
    }

    private static void copyTree(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                Path destination = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(path, destination);
                }
            }
        }
    }

    private static Map<String, Map<String, String>> dump(Path store) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(store, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HEX.formatHex(iterator.key()), HEX.formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                if (!names[i].equals("default")) {
                    // Term and index in the default family differ by voter; the user and retry state must not.
                    result.put(names[i], entries);
                }
            }
        });
        return result;
    }

    private static final class Processes implements AutoCloseable {
        private final Path directory;
        private final ByteString incarnation = PointFaultCluster.newIncarnation();
        private final List<RaftPeer> peers;
        private final RaftGroup group;
        private final List<PointVoterProcess> voters = new ArrayList<>();
        private final List<PointVoterProcess> everStarted = new ArrayList<>();
        private int recoveries;

        Processes(Path directory) throws IOException {
            this.directory = directory;
            this.peers = PointFaultCluster.newPeers();
            this.group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        }

        int size() {
            return peers.size();
        }

        void startVoters() throws Exception {
            for (int slot = 0; slot < peers.size(); slot++) {
                var voter = PointVoterProcess.start(voterPath(slot), directory.resolve("control-" + slot),
                        peers.get(slot).getId(), group, incarnation, false, PointVoterProcess.Cut.NONE,
                        ByteString.EMPTY, PointVoterProcess.Options.NONE);
                voters.add(voter);
                everStarted.add(voter);
            }
            for (var voter : voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
        }

        PointVoterProcess voter(int slot) {
            return voters.get(slot);
        }

        PointVoterProcess recover(int slot) throws Exception {
            var restarted = PointVoterProcess.start(voterPath(slot), directory.resolve("recovery-" + recoveries++),
                    peers.get(slot).getId(), group, incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY,
                    PointVoterProcess.Options.NONE);
            voters.set(slot, restarted);
            everStarted.add(restarted);
            try {
                restarted.awaitReady();
            } catch (IOException notReady) {
                throw new IOException("The voter did not restart. " + restarted.describe(), notReady);
            }
            return restarted;
        }

        Path voterPath(int slot) {
            return directory.resolve(peers.get(slot).getId().toString());
        }

        @Override
        public void close() throws IOException {
            IOException failure = null;
            for (var voter : everStarted.reversed()) {
                try {
                    voter.close();
                } catch (IOException closeFailed) {
                    if (failure == null) {
                        failure = closeFailed;
                    } else {
                        failure.addSuppressed(closeFailed);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
