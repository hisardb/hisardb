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
    private final List<PointVoterProcess> voters = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final List<PointVoterProcess> everStarted = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final Map<String, ByteString> acknowledged = java.util.Collections.synchronizedMap(new TreeMap<>());
    /** Writes that nobody waits for: each may have been committed or not. */
    private final Map<String, ByteString> possible = java.util.Collections.synchronizedMap(new TreeMap<>());
    private final List<String> jvmOptions;
    private final java.util.concurrent.atomic.AtomicInteger acknowledgedWrites =
            new java.util.concurrent.atomic.AtomicInteger();
    private int recoveries;
    private volatile int droppedTails;
    /** The retry outcome that each acknowledged write must have left: its key and its mutation id, in hex. */
    private final java.util.Set<String> acknowledgedOutcomes = java.util.concurrent.ConcurrentHashMap.newKeySet();
    /** Held while a voter's process is replaced, so that no other thread takes a kill for a stop of its own. */
    private final Object lifecycle = new Object();
    private int mutations;
    private volatile int leader;

    VoterProcesses(Path directory, VoterDisks disks, PointVoterProcess.Options options) throws IOException {
        this(directory, disks, options, List.of());
    }

    VoterProcesses(Path directory, VoterDisks disks, PointVoterProcess.Options options, List<String> jvmOptions)
            throws IOException {
        this.jvmOptions = jvmOptions;
        this.directory = directory;
        this.disks = disks;
        this.options = options;
    }

    void start() throws Exception {
        for (int slot = 0; slot < size(); slot++) {
            var voter = PointVoterProcess.start(voterPath(slot), directory.resolve("control-" + slot), id(slot), group,
                    incarnation, false, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options, jvmOptions);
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
        synchronized (lifecycle) {
            voters.get(slot).kill();
            disks.afterKill(slot);
        }
    }

    void recover(int slot) throws Exception {
        synchronized (lifecycle) {
            for (int attempt = 1; ; attempt++) {
                var restarted = PointVoterProcess.start(voterPath(slot),
                        directory.resolve("recovery-" + recoveries++), id(slot), group, incarnation, true,
                        PointVoterProcess.Cut.NONE, ByteString.EMPTY, options, jvmOptions);
                everStarted.add(restarted);
                voters.set(slot, restarted);
                try {
                    restarted.awaitReady(Duration.ofSeconds(60));
                    return;
                } catch (IOException failed) {
                    // It can install a base and stop to drop its tail before it says that it is ready.
                    if (attempt == 5 || !droppedItsTail(restarted)) {
                        throw new IOException("The restarted voter did not start: " + restarted.describeFailure(),
                                failed);
                    }
                    disks.afterKill(slot);
                    droppedTails++;
                }
            }
        }
    }

    /** Kills {@code slot} and fails if it had stopped by itself. */
    private void killRunning(int slot) throws Exception {
        var killed = voter(slot);
        kill(slot);
        // Not just the words: a startup warning on macOS holds them too.
        if (killed.console().lines().anyMatch(line -> line.startsWith("HisarDB fail stop:"))
                && !droppedItsTail(killed)) {
            throw new AssertionError("Voter " + slot + " stopped by itself before the kill" + describe());
        }
    }

    /** Kills {@code slot} and starts it again after {@code pauseMillis}. */
    void restart(int slot, long pauseMillis) throws Exception {
        synchronized (lifecycle) {
            supervise();
            killRunning(slot);
            TimeUnit.MILLISECONDS.sleep(pauseMillis);
            recover(slot);
        }
    }

    /** Kills every voter, as when a whole rack loses power, and starts them again after {@code pauseMillis}. */
    void restartAll(long pauseMillis) throws Exception {
        synchronized (lifecycle) {
            supervise();
            for (int slot = 0; slot < size(); slot++) {
                killRunning(slot);
            }
            TimeUnit.MILLISECONDS.sleep(pauseMillis);
            for (int slot = 0; slot < size(); slot++) {
                recover(slot);
            }
        }
    }

    private static boolean droppedItsTail(PointVoterProcess voter) throws IOException {
        return !voter.isAlive() && voter.console().contains(RatisPointStateMachine.INSTALL_DROPS_LOG_TAIL);
    }

    /**
     * Restarts a voter that stopped to drop uncommitted entries which contradict its installed base, as a deployment
     * would: that stop is part of the design (ADR 0003 decision 4). Any other voter that ended by itself fails the
     * test.
     */
    void supervise() throws Exception {
        synchronized (lifecycle) {
            for (int slot = 0; slot < size(); slot++) {
                if (!voter(slot).isAlive()) {
                    if (!droppedItsTail(voter(slot))) {
                        throw new AssertionError("Voter " + slot + " stopped by itself" + describe());
                    }
                    disks.afterKill(slot);
                    droppedTails++;
                    recover(slot);
                }
            }
        }
    }

    /** Fails if two voters ever led in one term, as Ratis's log of every process of this cluster tells it. */
    void assertOneLeaderPerTerm() throws IOException {
        var leads = java.util.regex.Pattern.compile("(\\S+): changes role from\\s+CANDIDATE to LEADER at term (\\d+)");
        var leaders = new TreeMap<Long, String>();
        for (var process : everStarted) {
            var matcher = leads.matcher(process.console());
            while (matcher.find()) {
                String other = leaders.put(Long.parseLong(matcher.group(2)), matcher.group(1));
                assertEquals(null, other, "a second leader in term " + matcher.group(2) + ": " + matcher.group(1));
            }
        }
        assertFalse(leaders.isEmpty(), "the consoles name the leaders");
    }

    /** How many bases the voters installed, over every process of this cluster. */
    long installs() throws IOException {
        long installs = 0;
        for (var process : everStarted) {
            installs += process.installSteps().stream().filter(FollowerInstall.Step.REOPENED.name()::equals).count();
        }
        return installs;
    }

    /** How often {@link #supervise} restarted a voter that dropped its uncommitted entries. */
    int droppedTails() {
        return droppedTails;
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

    synchronized PutRequest nextPut(String key, int valueBytes) {
        byte[] bytes = new byte[valueBytes];
        Arrays.fill(bytes, (byte) ++mutations);
        java.nio.ByteBuffer.wrap(bytes).putInt(mutations);
        return PutRequest.newBuilder().setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFrom(bytes))
                .setClusterIncarnation(incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutations)).build();
    }

    private static String outcome(PutRequest request) {
        return HexFormat.of().formatHex(request.getKey().concat(request.getMutationId()).toByteArray());
    }

    /** One attempt at the last known leader. Returns null once acknowledged, or why it was not. */
    StatusRuntimeException tryPut(PutRequest request) {
        try {
            voter(leader).stub().withDeadlineAfter(3, TimeUnit.SECONDS).put(request);
            acknowledged.put(request.getKey().toStringUtf8(), request.getValue());
            acknowledgedWrites.incrementAndGet();
            acknowledgedOutcomes.add(outcome(request));
            return null;
        } catch (StatusRuntimeException failed) {
            return failed;
        } catch (IllegalStateException starting) {
            // The voter restarts and has not reported its port yet.
            return io.grpc.Status.UNAVAILABLE.withCause(starting).asRuntimeException();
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
        int claimed = claimedLeader();
        return claimed < 0 ? leader : claimed;
    }

    /**
     * Sends a write to {@code slot} and does not wait for it, as for a leader that is cut off: its entry may stay in
     * that voter's log without being committed. The key must not be used again.
     */
    void sendWithoutWaiting(int slot, PutRequest request) {
        possible.put(request.getKey().toStringUtf8(), request.getValue());
        var answer = voter(slot).futureStub().withDeadlineAfter(2, TimeUnit.SECONDS).put(request);
        answer.addListener(() -> {
            if (answer.state() == java.util.concurrent.Future.State.SUCCESS) {
                acknowledgedOutcomes.add(outcome(request));
            }
        }, Runnable::run);
    }

    /** The voter that says it leads in the highest term, or -1. */
    int claimedLeader() {
        int found = -1;
        long term = -1;
        for (int slot = 0; slot < size(); slot++) {
            try {
                var progress = voter(slot).progress();
                if (voter(slot).isAlive() && progress.leader() && progress.term() > term) {
                    found = slot;
                    term = progress.term();
                }
            } catch (IOException | RuntimeException starting) {
                // It has not reported yet.
            }
        }
        return found;
    }

    /** Refuses all traffic between {@code slot} and the others, in both directions. */
    void isolate(int slot) throws IOException {
        voter(slot).isolateInbound();
        for (int other = 0; other < size(); other++) {
            if (other != slot) {
                voter(other).blockSender(id(slot));
            }
        }
    }

    void healAll() throws IOException {
        for (var voter : voters) {
            voter.healInbound();
        }
    }

    int acknowledgedWrites() {
        return acknowledgedWrites.get();
    }

    /** Keeps the console of every process this cluster ever started, for a failed test. */
    void keepConsoles(String label) {
        for (int i = 0; i < everStarted.size(); i++) {
            everStarted.get(i).keepConsole(label + "-" + i);
        }
    }

    /** Waits until every voter applied what is committed now. */
    void awaitCaughtUp(Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        long committed = voter(awaitLeader(limit)).sampleProgress().committed();
        for (int slot = 0; slot < size(); slot++) {
            while (voter(slot).progress().applied() < committed) {
                supervise();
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
        possible.forEach((key, value) -> {
            String encoded = hex.formatHex(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            if (first.get("values").containsKey(encoded)) {
                expected.put(encoded, hex.formatHex(value.toByteArray()));
            }
        });
        assertEquals(expected, first.get("values"), "voter 0 holds every acknowledged value and no other");
        // Later writes replace the value of a key, but not the outcome of an earlier write. No outcome expires here:
        // the voters' clock stands still.
        var lost = new java.util.TreeSet<>(acknowledgedOutcomes);
        lost.removeAll(first.get("outcomes").keySet());
        assertFalse(acknowledgedOutcomes.isEmpty(), "some writes were acknowledged");
        assertEquals(java.util.Set.of(), lost, "every acknowledged write was applied");
        for (int slot = 1; slot < size(); slot++) {
            assertEquals(first, VoterState.dump(VoterState.newestGeneration(voterPath(slot))),
                    "voter " + slot + " and voter 0 hold the same state");
        }
    }

    /** Stops every voter, checks that all hold the same state, and returns the values as text by key. */
    Map<String, String> stopAndReadValues() throws Exception {
        for (var voter : voters) {
            voter.stopGracefully();
        }
        var first = VoterState.dump(VoterState.newestGeneration(voterPath(0)));
        for (int slot = 1; slot < size(); slot++) {
            assertEquals(first, VoterState.dump(VoterState.newestGeneration(voterPath(slot))),
                    "voter " + slot + " and voter 0 hold the same state");
        }
        var values = new TreeMap<String, String>();
        first.get("values").forEach((key, value) -> values.put(text(key), text(value)));
        return values;
    }

    private static String text(String hex) {
        return new String(HexFormat.of().parseHex(hex), java.nio.charset.StandardCharsets.UTF_8);
    }

    ByteString incarnation() {
        return incarnation;
    }

    String describe() {
        return "\n" + PointVoterProcess.describeAll("voters", size(), this::voter);
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        var all = new ArrayList<AutoCloseable>(List.copyOf(everStarted).reversed());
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
