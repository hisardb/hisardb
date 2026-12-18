package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * ADR 0011 acceptance test 8: a voter killed after each step of a base rebuild restarts, completes the rebuild or
 * starts from the swapped-in root, and then holds the same state as the voters that kept running. A SIGKILL keeps the
 * page cache; {@link PointRebuildDiskFaultIT} cuts the power instead.
 */
class PointRebuildCrashIT {
    private static final int VICTIM = 0;
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final HexFormat HEX = HexFormat.of();

    @TempDir
    Path directory;

    private final Map<Integer, Integer> lastValue = new TreeMap<>();
    private int next = 1;

    /** Where the voters live. Here a kill leaves the page cache; the disk fault subclass cuts the power instead. */
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.normal(directory);
    }

    @ParameterizedTest
    @EnumSource(BaseRebuild.Step.class)
    @Timeout(400)
    void aVoterStoppedAfterARebuildStepRestartsAndConverges(BaseRebuild.Step step) throws Exception {
        try (var cluster = new Processes(directory, disks(directory, VICTIM + 1))) {
            cluster.startVoters();
            write(cluster, awaitLeader(cluster, -1), 40);
            awaitCaughtUp(cluster, -1);
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).requestCheckpoint();
                assertTrue(cluster.voter(slot).awaitCheckpointResult().startsWith("OK "));
            }
            write(cluster, awaitLeader(cluster, -1), 20);
            awaitCaughtUp(cluster, -1);
            if (awaitLeader(cluster, -1) == VICTIM) {
                cluster.voter(VICTIM).stopGracefully();
                awaitLeader(cluster, VICTIM);
            } else {
                cluster.voter(VICTIM).stopGracefully();
            }
            Path root = cluster.voterPath(VICTIM);
            Path pointer = root.resolve("checkpoints").resolve(CheckpointPublisher.POINTER);
            try (var channel = FileChannel.open(pointer, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                var one = java.nio.ByteBuffer.allocate(1);
                channel.read(one, 20);
                channel.write(java.nio.ByteBuffer.wrap(new byte[] {(byte) (one.get(0) ^ 0x5a)}), 20);
                channel.force(true);
            }
            // The damage must survive the cut below: only what the rebuild did after it may be lost.
            cluster.disks.sync(VICTIM);
            write(cluster, awaitLeader(cluster, VICTIM), 10);

            var held = cluster.startHeld(VICTIM, step);
            assertEquals(step.name(), held.awaitRebuildStep());
            held.kill();
            cluster.disks.afterKill(VICTIM);

            write(cluster, awaitLeader(cluster, VICTIM), 10);
            awaitCaughtUp(cluster, VICTIM);
            long barrier = cluster.voter(awaitLeader(cluster, VICTIM)).sampleProgress().committed();
            var restarted = cluster.recover(VICTIM);
            awaitApplied(restarted, barrier);
            try (Stream<Path> entries = Files.list(root)) {
                var names = entries.map(path -> path.getFileName().toString()).toList();
                assertFalse(names.stream().anyMatch(name -> name.startsWith(BaseRebuild.DAMAGED_PREFIX)
                        || name.startsWith(BaseRebuild.NEW_PREFIX)), "no side root remains: " + names);
            }
            write(cluster, awaitLeader(cluster, -1), 5);
            awaitCaughtUp(cluster, -1);
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).stopGracefully();
            }
            var expected = new TreeMap<String, String>();
            lastValue.forEach((key, value) -> expected.put(HEX.formatHex(("key-" + key).getBytes()),
                    HEX.formatHex(valueBytes(value).toByteArray())));
            var restartedState = dump(newestReplay(root));
            for (int slot = 1; slot < cluster.size(); slot++) {
                assertEquals(restartedState.get("values"), dump(cluster.voterPath(slot).resolve("points"))
                        .get("values"), "voter " + slot + " and the restarted voter hold the same values");
                assertEquals(restartedState.get("outcomes"), dump(cluster.voterPath(slot).resolve("points"))
                        .get("outcomes"));
            }
            assertEquals(expected, restartedState.get("values"), "the restarted voter holds the acknowledged values");
            System.out.printf("Verified %s after %s%n", cluster.disks.cutsPower() ? "power loss" : "kill", step);
        }
    }

    private void write(Processes cluster, int leader, int count) {
        for (int i = 0; i < count; i++) {
            int value = next++;
            int key = value % 6;
            var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + key))
                    .setValue(valueBytes(value)).setClusterIncarnation(cluster.incarnation)
                    .setMutationId(uuidV7(NOW, value)).build();
            leader = SetupWrites.put(cluster::voter, leader, () -> awaitLeader(cluster, VICTIM), request);
            lastValue.put(key, value);
        }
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
                if (slot != excluded && cluster.alive(slot)
                        && cluster.voter(slot).answersCommittedRead(get(PROBE_KEY))) {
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
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        long applied;
        do {
            applied = voter.progress().applied();
            if (applied >= index) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(25);
        } while (System.nanoTime() < deadline);
        fail("A voter applied " + applied + " and never reached " + index + "\n" + voter.describeFailure());
    }

    private static Path newestReplay(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            return entries.filter(path -> path.getFileName().toString().startsWith("points-replay-")).findFirst()
                    .orElseThrow();
        }
    }

    private static Map<String, Map<String, String>> dump(Path store) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(store, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 1; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HEX.formatHex(iterator.key()), HEX.formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                result.put(names[i], entries);
            }
        });
        return result;
    }

    private static final class Processes implements AutoCloseable {
        private final Path directory;
        private final VoterDisks disks;
        private final ByteString incarnation = PointFaultCluster.newIncarnation();
        private final List<RaftPeer> peers;
        private final RaftGroup group;
        private final List<PointVoterProcess> voters = new ArrayList<>();
        private final List<PointVoterProcess> everStarted = new ArrayList<>();
        private int launches;

        Processes(Path directory, VoterDisks disks) throws IOException {
            this.directory = directory;
            this.disks = disks;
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
                        ByteString.EMPTY, new PointVoterProcess.Options(null, true));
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

        boolean alive(int slot) {
            return voters.get(slot).isAlive();
        }

        /** Restarts {@code slot} through the verified path, holding its base rebuild after {@code step}. */
        PointVoterProcess startHeld(int slot, BaseRebuild.Step step) throws Exception {
            var held = PointVoterProcess.start(voterPath(slot), directory.resolve("held-" + slot + "-" + launches++),
                    peers.get(slot).getId(), group, incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY,
                    PointVoterProcess.Options.NONE.with(PointVoterProcess.REBUILD_HOLD, step.name()));
            voters.set(slot, held);
            everStarted.add(held);
            return held;
        }

        PointVoterProcess recover(int slot) throws Exception {
            var restarted = PointVoterProcess.start(voterPath(slot), directory.resolve("recovery-" + slot + "-"
                    + launches++), peers.get(slot).getId(), group, incarnation, true, PointVoterProcess.Cut.NONE,
                    ByteString.EMPTY, PointVoterProcess.Options.NONE);
            voters.set(slot, restarted);
            everStarted.add(restarted);
            restarted.awaitReady();
            return restarted;
        }

        Path voterPath(int slot) {
            return disks.parent(slot).resolve(peers.get(slot).getId().toString());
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
            try {
                disks.close();
            } catch (IOException closeFailed) {
                if (failure == null) {
                    failure = closeFailed;
                } else {
                    failure.addSuppressed(closeFailed);
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
