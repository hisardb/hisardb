package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * Three voters, each a process of its own, with one writer that keeps what was acknowledged. A write is sent again with
 * its mutation id until it is acknowledged, so the last value of each key is known whatever happened to the leader.
 */
final class VoterProcesses implements AutoCloseable {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");

    private final Path directory;
    private final VoterDisks disks;
    private final PointVoterProcess.Options options;
    private final ByteString incarnation = PointFaultCluster.newIncarnation();
    private final List<RaftPeer> peers = PointFaultCluster.newPeers();
    private final RaftGroup group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
    private final List<PointVoterProcess> voters = new ArrayList<>();
    private final List<PointVoterProcess> everStarted = new ArrayList<>();
    private final Map<String, ByteString> acknowledged = new TreeMap<>();
    private int recoveries;
    private int mutations;
    private int leader;

    VoterProcesses(Path directory, VoterDisks disks, PointVoterProcess.Options options) throws IOException {
        this.directory = directory;
        this.disks = disks;
        this.options = options;
    }

    void start() throws Exception {
        for (int slot = 0; slot < size(); slot++) {
            var voter = PointVoterProcess.start(voterPath(slot), directory.resolve("control-" + slot), id(slot), group,
                    incarnation, false, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options);
            voters.add(voter);
            everStarted.add(voter);
        }
        for (var voter : voters) {
            voter.awaitReady();
            voter.requestBootstrap();
        }
        leader = awaitLeader(Duration.ofSeconds(60));
    }

    int size() {
        return peers.size();
    }

    RaftPeerId id(int slot) {
        return peers.get(slot).getId();
    }

    PointVoterProcess voter(int slot) {
        return voters.get(slot);
    }

    Path voterPath(int slot) {
        return disks.parent(slot).resolve(id(slot).toString());
    }

    void kill(int slot) throws Exception {
        voters.get(slot).kill();
        disks.afterKill(slot);
    }

    void recover(int slot) throws Exception {
        var restarted = PointVoterProcess.start(voterPath(slot), directory.resolve("recovery-" + recoveries++), id(slot),
                group, incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options);
        everStarted.add(restarted);
        voters.set(slot, restarted);
        try {
            restarted.awaitReady(Duration.ofSeconds(60));
        } catch (IOException failed) {
            throw new IOException("The restarted voter did not start: " + restarted.describeFailure(), failed);
        }
    }

    /** The voter that acknowledged the last write or answered the last leader lookup. */
    int lastLeader() {
        return leader;
    }

    /** The slot of the voter that answers a committed read. A voter that holds reads at its debt bound does not. */
    int awaitLeader(Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < until) {
            for (int slot = 0; slot < size(); slot++) {
                try {
                    if (voter(slot).answersCommittedRead(PointFaultCluster.get(PROBE_KEY))) {
                        leader = slot;
                        return slot;
                    }
                } catch (StatusRuntimeException held) {
                    if (held.getStatus().getCode() != io.grpc.Status.Code.RESOURCE_EXHAUSTED) {
                        throw held;
                    }
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        throw new AssertionError("No voter answered a committed read within " + limit + describe());
    }

    PutRequest nextPut(String key, int valueBytes) {
        byte[] bytes = new byte[valueBytes];
        Arrays.fill(bytes, (byte) ++mutations);
        java.nio.ByteBuffer.wrap(bytes).putInt(mutations);
        return PutRequest.newBuilder().setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFrom(bytes))
                .setClusterIncarnation(incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutations)).build();
    }

    /** One attempt at the last known leader. Returns null once acknowledged, or why it was not. */
    StatusRuntimeException tryPut(PutRequest request) {
        try {
            voter(leader).stub().withDeadlineAfter(5, TimeUnit.SECONDS).put(request);
            acknowledged.put(request.getKey().toStringUtf8(), request.getValue());
            return null;
        } catch (StatusRuntimeException failed) {
            return failed;
        }
    }

    /** Sends {@code request} until a voter acknowledges it, for at most {@code limit}. */
    void put(PutRequest request, Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        StatusRuntimeException last;
        while ((last = tryPut(request)) != null) {
            if (System.nanoTime() - until > 0) {
                throw new AssertionError("A write was not acknowledged within " + limit + describe(), last);
            }
            TimeUnit.MILLISECONDS.sleep(50);
            // Another voter may lead by now. The one asked before goes first only if it still answers.
            leader = nextCandidate();
        }
    }

    private int nextCandidate() {
        for (int slot = 0; slot < size(); slot++) {
            try {
                if (voter(slot).isAlive() && voter(slot).progress().leader()) {
                    return slot;
                }
            } catch (IOException | RuntimeException starting) {
                // It has not reported yet.
            }
        }
        return leader;
    }

    int acknowledgedKeys() {
        return acknowledged.size();
    }

    /** Waits until every voter applied what is committed now. */
    void awaitCaughtUp(Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        long committed = voter(awaitLeader(limit)).sampleProgress().committed();
        for (int slot = 0; slot < size(); slot++) {
            while (voter(slot).progress().applied() < committed) {
                if (System.nanoTime() - until > 0) {
                    throw new AssertionError("Voter " + slot + " did not apply " + committed + describe());
                }
                TimeUnit.MILLISECONDS.sleep(25);
            }
        }
    }

    /** Stops every voter and checks that all hold the same state, which is what was acknowledged. */
    void stopAndCompare() throws Exception {
        for (var voter : voters) {
            voter.stopGracefully();
        }
        var hex = HexFormat.of();
        var expected = new TreeMap<String, String>();
        acknowledged.forEach((key, value) -> expected.put(hex.formatHex(key.getBytes(
                java.nio.charset.StandardCharsets.UTF_8)), hex.formatHex(value.toByteArray())));
        var first = VoterState.dump(VoterState.newestGeneration(voterPath(0)));
        assertEquals(expected, first.get("values"), "voter 0 holds every acknowledged value and no other");
        assertFalse(first.get("outcomes").isEmpty(), "the comparison includes retry state");
        for (int slot = 1; slot < size(); slot++) {
            assertEquals(first, VoterState.dump(VoterState.newestGeneration(voterPath(slot))),
                    "voter " + slot + " and voter 0 hold the same state");
        }
    }

    String describe() {
        return "\n" + PointVoterProcess.describeAll("voters", size(), this::voter);
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        var all = new ArrayList<AutoCloseable>(everStarted.reversed());
        all.add(disks);
        for (var each : all) {
            try {
                each.close();
            } catch (Exception closeFailed) {
                if (failure == null) {
                    failure = new IOException("Could not close every voter");
                }
                failure.addSuppressed(closeFailed);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
