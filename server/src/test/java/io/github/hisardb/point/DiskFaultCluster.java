package io.github.hisardb.point;

import static io.github.hisardb.point.PointFaultCluster.NOW;
import static io.github.hisardb.point.PointFaultCluster.get;
import static io.github.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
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
import java.util.function.IntFunction;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;

/**
 * Three child voters for the Linux disk fault suites (M1-04), with the faulty devices they use. A voter in
 * {@code wholeOnDevice} keeps its whole directory on a {@link DiskFaultDevice} from its first start, like a machine
 * with one disk; the other voters use the normal disk until a test moves part of them. The cluster also keeps the
 * reference history of acknowledged writes: six keys, each holding the value of its latest acknowledged write.
 */
final class DiskFaultCluster implements AutoCloseable {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final HexFormat HEX = HexFormat.of();
    private static final int DEVICE_MEGABYTES = 512;

    final ByteString incarnation = PointFaultCluster.newIncarnation();
    final List<RaftPeer> peers;
    final RaftGroup group;
    private final Path directory;
    private final Set<Integer> wholeOnDevice;
    private final List<PointVoterProcess> voters = new ArrayList<>();
    private final List<PointVoterProcess> everStarted = new ArrayList<>();
    private PointVoterProcess lastRefused;
    private final Map<Integer, DiskFaultDevice> devices = new TreeMap<>();
    private final Map<Integer, Integer> lastValue = new TreeMap<>();
    private int next = 1;
    private List<String> jvmOptions = List.of();
    private int processes;

    private DiskFaultCluster(Path directory, Set<Integer> wholeOnDevice) throws IOException {
        this.directory = directory;
        this.wholeOnDevice = Set.copyOf(wholeOnDevice);
        this.peers = PointFaultCluster.newPeers();
        this.group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
    }

    /** Starts and bootstraps three voters; slot {@code s} runs with {@code options.apply(s)}. */
    static DiskFaultCluster start(Path directory, Set<Integer> wholeOnDevice,
            IntFunction<PointVoterProcess.Options> options) throws Exception {
        return start(directory, wholeOnDevice, options, DEVICE_MEGABYTES, List.of());
    }

    /**
     * Like {@link #start(Path, Set, IntFunction)}, with devices of {@code megabytes} for {@code wholeOnDevice}, and
     * {@code jvmOptions} for every voter process, restarts included.
     */
    static DiskFaultCluster start(Path directory, Set<Integer> wholeOnDevice,
            IntFunction<PointVoterProcess.Options> options, int megabytes, List<String> jvmOptions) throws Exception {
        DiskFaultDevice.requireAvailable();
        var cluster = new DiskFaultCluster(directory, wholeOnDevice);
        cluster.jvmOptions = List.copyOf(jvmOptions);
        try {
            for (int slot : cluster.wholeOnDevice) {
                Path mount = Files.createDirectory(directory.resolve("disk-" + slot));
                cluster.devices.put(slot, DiskFaultDevice.create(directory.resolve("disk-" + slot + ".img"), mount,
                        megabytes));
            }
            for (int slot = 0; slot < cluster.peers.size(); slot++) {
                var voter = PointVoterProcess.start(cluster.voterPath(slot), cluster.control(), cluster.peers.get(slot)
                        .getId(), cluster.group, cluster.incarnation, false, PointVoterProcess.Cut.NONE,
                        ByteString.EMPTY, options.apply(slot), cluster.jvmOptions);
                cluster.voters.add(voter);
                cluster.everStarted.add(voter);
            }
            for (var voter : cluster.voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
            return cluster;
        } catch (Exception | Error failure) {
            try {
                cluster.close();
            } catch (IOException closeFailed) {
                failure.addSuppressed(closeFailed);
            }
            throw failure;
        }
    }

    int size() {
        return peers.size();
    }

    PointVoterProcess voter(int slot) {
        return voters.get(slot);
    }

    DiskFaultDevice device(int slot) {
        return devices.get(slot);
    }

    Path voterPath(int slot) {
        Path parent = wholeOnDevice.contains(slot) ? directory.resolve("disk-" + slot) : directory;
        return parent.resolve(peers.get(slot).getId().toString());
    }

    /** Restarts a stopped voter through the verified restart path. */
    PointVoterProcess recover(int slot) throws Exception {
        return recover(slot, PointVoterProcess.Options.NONE);
    }

    PointVoterProcess recover(int slot, PointVoterProcess.Options options) throws Exception {
        var restarted = PointVoterProcess.start(voterPath(slot), control(), peers.get(slot).getId(), group,
                incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options, jvmOptions);
        voters.set(slot, restarted);
        everStarted.add(restarted);
        try {
            restarted.awaitReady();
        } catch (IOException notReady) {
            throw new IOException("The voter did not restart. " + restarted.describeFailure(), notReady);
        }
        return restarted;
    }

    /** Starts a stopped voter through the verified restart path, expects it to refuse, and returns its console. */
    String refusedRecover(int slot, PointVoterProcess.Options options) throws Exception {
        var refused = PointVoterProcess.start(voterPath(slot), control(), peers.get(slot).getId(), group,
                incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options, jvmOptions);
        everStarted.add(refused);
        lastRefused = refused;
        return refused.awaitExitBeforeReady();
    }

    /** Waits until the last process of {@link #refusedRecover} has ended, so that it cannot hold the voter's lock. */
    void awaitRefusedEnded() throws Exception {
        if (lastRefused != null) {
            lastRefused.awaitExit(java.time.Duration.ofSeconds(30));
        }
    }

    /**
     * Moves a voter's Raft log alone onto a new faulty device: an orderly stop, a copy of its {@code raft} directory
     * onto the device mounted in its place, a sync, and a restart through the verified path.
     */
    PointVoterProcess moveRaftOntoDevice(int slot) throws Exception {
        return moveRaftOntoDevice(slot, "ext4");
    }

    /** Like {@link #moveRaftOntoDevice(int)}, on a device with {@code filesystem} ({@link DiskFaultDevice#create}). */
    PointVoterProcess moveRaftOntoDevice(int slot, String filesystem) throws Exception {
        voter(slot).stopGracefully();
        Path raft = voterPath(slot).resolve("raft");
        Path before = voterPath(slot).resolve("raft-before-disk");
        Files.move(raft, before);
        Files.createDirectory(raft);
        var device = DiskFaultDevice.create(directory.resolve("raft-" + slot + ".img"), raft,
                filesystem.equals("xfs") ? 512 : 256, filesystem);
        devices.put(slot, device);
        copyTree(before, raft);
        device.sync();
        return recover(slot);
    }

    /**
     * Moves everything of a voter except its Raft log onto a new faulty device: an orderly stop, the voter directory
     * mounted on the device with its contents copied, the {@code raft} directory bind-mounted from the normal disk,
     * a sync, and a restart through the verified path, which builds its new RocksDB generation on the device.
     */
    PointVoterProcess moveStoreOntoDevice(int slot) throws Exception {
        return moveStoreOntoDevice(slot, PointVoterProcess.Options.NONE);
    }

    /** Like {@link #moveStoreOntoDevice(int)}, restarting the voter with {@code options}. */
    PointVoterProcess moveStoreOntoDevice(int slot, PointVoterProcess.Options options) throws Exception {
        return moveStoreOntoDevice(slot, options, 256);
    }

    /** Like {@link #moveStoreOntoDevice(int, PointVoterProcess.Options)}, on a device of {@code megabytes}. */
    PointVoterProcess moveStoreOntoDevice(int slot, PointVoterProcess.Options options, int megabytes)
            throws Exception {
        voter(slot).stopGracefully();
        Path root = voterPath(slot);
        Path before = root.resolveSibling(root.getFileName() + "-before-disk");
        Files.move(root, before);
        Files.createDirectory(root);
        var device = DiskFaultDevice.create(directory.resolve("store-" + slot + ".img"), root, megabytes);
        devices.put(slot, device);
        try (Stream<Path> entries = Files.list(before)) {
            for (Path entry : (Iterable<Path>) entries::iterator) {
                if (!entry.getFileName().toString().equals("raft")) {
                    copyTree(entry, root.resolve(entry.getFileName().toString()));
                }
            }
        }
        Files.createDirectory(root.resolve("raft"));
        device.bind(before.resolve("raft"), root.resolve("raft"));
        device.sync();
        return recover(slot, options);
    }

    /**
     * Moves the leadership to {@code slot}: while another voter leads, the others drop its messages until they elect
     * a new leader, until {@code slot} wins. (Isolating the leader's inbound traffic alone would not do: its
     * heartbeats still reach the followers.)
     */
    void lead(int slot) throws Exception {
        for (int round = 0; round < 30; round++) {
            int leader = awaitLeader(-1);
            if (leader == slot) {
                return;
            }
            for (int other = 0; other < size(); other++) {
                if (other != leader) {
                    voter(other).blockSender(peers.get(leader).getId());
                }
            }
            awaitLeader(leader);
            for (int other = 0; other < size(); other++) {
                voter(other).healInbound();
            }
        }
        fail("Voter " + slot + " never became the leader");
    }

    /**
     * Like {@link #lead}, but finds the leader by the role and term each voter reports instead of by a committed read,
     * which a leader at the Critical space level rejects.
     */
    void leadByRole(int slot) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < deadline) {
            int leader = -1;
            long term = -1;
            for (int candidate = 0; candidate < size(); candidate++) {
                var progress = voter(candidate).sampleProgress();
                if (progress.leader() && progress.term() > term) {
                    leader = candidate;
                    term = progress.term();
                }
            }
            if (leader == slot) {
                return;
            }
            if (leader >= 0) {
                for (int other = 0; other < size(); other++) {
                    if (other != leader) {
                        voter(other).blockSender(peers.get(leader).getId());
                    }
                }
                // Give an election time to end. A round that caused none is repeated.
                TimeUnit.MILLISECONDS.sleep(700);
                for (int other = 0; other < size(); other++) {
                    voter(other).healInbound();
                }
            } else {
                TimeUnit.MILLISECONDS.sleep(50);
            }
        }
        fail("Voter " + slot + " never became the leader");
    }

    /**
     * Writes {@code count} acknowledged puts through {@code leader} and records them. A put with an unknown outcome is
     * retried on the current leader with the same mutation ID ({@link SetupWrites}).
     */
    void write(int leader, int count) {
        for (int i = 0; i < count; i++) {
            int value = nextValue();
            leader = SetupWrites.put(this::voter, leader, () -> awaitLeader(-1), put(value));
            acknowledged(value);
        }
    }

    /**
     * Writes {@code count} acknowledged puts through the voter that serves committed reads, other than
     * {@code excluded} ({@code -1} for none), and records them. Retries also skip {@code excluded}.
     */
    void writeAvoiding(int excluded, int count) throws Exception {
        int leader = awaitLeader(excluded);
        for (int i = 0; i < count; i++) {
            int value = nextValue();
            leader = SetupWrites.put(this::voter, leader, () -> awaitLeader(excluded), put(value));
            acknowledged(value);
        }
    }

    int nextValue() {
        return next++;
    }

    PutRequest put(int value) {
        return PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + value % 6)).setValue(valueBytes(value))
                .setClusterIncarnation(incarnation).setMutationId(uuidV7(NOW, value)).build();
    }

    void acknowledged(int value) {
        lastValue.put(value % 6, value);
    }

    int awaitLeader(int excluded) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < size(); slot++) {
                if (slot != excluded && voter(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("No voter other than " + excluded + " answered a committed read"
                + PointVoterProcess.describeAll("no-leader", size(), this::voter));
    }

    void awaitCaughtUp(int excluded) throws Exception {
        long committed = voter(awaitLeader(excluded)).sampleProgress().committed();
        try {
            for (int slot = 0; slot < size(); slot++) {
                if (slot != excluded) {
                    awaitApplied(voter(slot), committed);
                }
            }
        } catch (AssertionError stalled) {
            System.out.println(PointVoterProcess.describeAll("caught-up", size(), this::voter));
            throw stalled;
        }
    }

    /** Where a voter's applied index stood {@code millis} after a wait began. */
    record AppliedSample(long millis, long applied) {}

    /**
     * Waits until {@code voter} has applied {@code index} for as long as it keeps applying: fails when its applied index
     * does not move for {@code stall}, or after {@code cap} in all. Returns its applied index every five seconds and at
     * the end, so that a slow replay can be told from a stopped one (M1-16).
     */
    static java.util.List<AppliedSample> awaitAppliedWhileProgressing(PointVoterProcess voter, long index,
            Duration stall, Duration cap) throws Exception {
        long start = System.nanoTime();
        var samples = new ArrayList<AppliedSample>();
        long applied = voter.progress().applied();
        long movedAt = start;
        long sampledAt = start - Duration.ofSeconds(5).toNanos();
        while (true) {
            long now = System.nanoTime();
            long current = voter.progress().applied();
            if (current != applied) {
                applied = current;
                movedAt = now;
            }
            if (applied >= index || now - sampledAt >= Duration.ofSeconds(5).toNanos()) {
                samples.add(new AppliedSample(Duration.ofNanos(now - start).toMillis(), applied));
                sampledAt = now;
            }
            if (applied >= index) {
                return samples;
            }
            if (now - movedAt > stall.toNanos() || now - start > cap.toNanos()) {
                fail("A voter applied " + applied + " and never reached " + index + (now - movedAt > stall.toNanos()
                        ? "; its applied index did not move for " + stall : "; still applying after " + cap)
                        + "\nApplied over time: " + samples + "\n" + voter.describeFailure());
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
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

    /** The store generations a restart built so far in a voter's directory. */
    Set<Path> replays(int slot) throws IOException {
        try (Stream<Path> entries = Files.list(voterPath(slot))) {
            return new HashSet<>(entries.filter(path -> path.getFileName().toString().startsWith("points-replay-"))
                    .toList());
        }
    }

    /**
     * Restarts {@code victim}, lets it catch up past a barrier and a few more writes, stops every voter, and checks
     * that the generation its restart built equals every other voter's store and holds every acknowledged value.
     * Voters other than the victim must not have been restarted.
     */
    void recoverAndConverge(int victim) throws Exception {
        writeAvoiding(victim, 5);
        awaitCaughtUp(victim);
        long barrier = voter(awaitLeader(victim)).sampleProgress().committed();
        var generationsBefore = replays(victim);
        var restarted = recover(victim);
        awaitApplied(restarted, barrier);
        writeAvoiding(-1, 5);
        awaitCaughtUp(-1);
        for (int slot = 0; slot < size(); slot++) {
            voter(slot).stopGracefully();
        }
        var generations = new HashSet<>(replays(victim));
        generations.removeAll(generationsBefore);
        assertEquals(1, generations.size(), "the restart built one generation: " + generations);
        var restartedState = dump(generations.iterator().next());
        for (int slot = 0; slot < size(); slot++) {
            if (slot != victim) {
                assertEquals(restartedState, dump(voterPath(slot).resolve("points")),
                        "voter " + slot + " and the restarted voter hold the same state");
            }
        }
        var expected = new TreeMap<String, String>();
        lastValue.forEach((key, value) -> expected.put(HEX.formatHex(("key-" + key).getBytes()),
                HEX.formatHex(valueBytes(value).toByteArray())));
        assertEquals(expected, restartedState.get("values"), "the restarted voter holds every acknowledged value");
    }

    enum Role { FOLLOWER, LEADER }

    /**
     * Fails every write of {@code victim}'s device while it has {@code role}, and checks that it fails stop once, with
     * status 70 and {@code reason}, while the healthy voters keep committing. As the leader its first unanswered
     * write has an unknown outcome, settled by a retry with the same mutation ID on the new leader. Then repairs the
     * device and checks the restart with {@link #recoverAndConverge(int)}. Returns the victim's console.
     */
    String failWritesAndRecover(int victim, Role role, String reason) throws Exception {
        return failWritesAndRecover(victim, role, reason, false);
    }

    /**
     * Like {@link #failWritesAndRecover(int, Role, String)}. With {@code atNextSync}, the device holds only a store that
     * writes without a sync (ADR 0010): its writes keep succeeding in the page cache, so the victim acknowledges 20 more
     * as either role, and a requested checkpoint then meets the error at the store sync that precedes its capture. If an
     * ext4 journal commit meets the error first, the aborted journal fails the next WAL write instead, and the reason is
     * {@code Point storage failed}.
     */
    String failWritesAndRecover(int victim, Role role, String reason, boolean atNextSync) throws Exception {
        if (role == Role.LEADER) {
            lead(victim);
        }
        var failing = voter(victim);
        assertEquals(role == Role.LEADER, failing.sampleProgress().leader(), "the victim's role");
        long appliedBeforeFault = failing.progress().applied();
        var device = device(victim);
        device.failWrites();
        int unknown = 0;
        if (role == Role.FOLLOWER) {
            writeAvoiding(victim, 20);
        } else if (atNextSync) {
            write(victim, 20);
        } else {
            var stub = failing.stub();
            for (int i = 0; i < 200 && unknown == 0; i++) {
                int value = nextValue();
                try {
                    assertEquals(PutResponse.getDefaultInstance(),
                            stub.withDeadlineAfter(20, TimeUnit.SECONDS).put(put(value)));
                    acknowledged(value);
                } catch (io.grpc.StatusRuntimeException noAnswer) {
                    System.out.println("The failing leader answered " + noAnswer.getStatus() + " after " + i
                            + " acknowledged writes");
                    unknown = value;
                }
            }
            org.junit.jupiter.api.Assertions.assertTrue(unknown != 0, "a failing leader stops answering writes");
        }
        if (atNextSync) {
            failing.requestCheckpoint();
        }
        var exit = failing.awaitExit(Duration.ofSeconds(60));
        System.out.printf("The %s with the failing device exited with status %d after applying %d%n", role,
                exit.status(), appliedBeforeFault);
        System.out.println(stopReport(exit.console()));
        assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
        assertEquals(1, exit.console().lines().filter(line -> line.startsWith("HisarDB fail stop:")).count(),
                "one fail stop");
        // At the next sync, an ext4 journal commit may meet the failing device first: the aborted journal then fails the
        // store's next WAL write, which is the same store failure reached through committed application.
        boolean expected = exit.console().contains("HisarDB fail stop: " + reason) || atNextSync
                && exit.console().contains("HisarDB fail stop: Point storage failed");
        org.junit.jupiter.api.Assertions.assertTrue(expected, exit.console());
        if (unknown != 0) {
            // A retry with the same mutation ID settles the unknown outcome without applying it twice.
            SetupWrites.put(this::voter, awaitLeader(victim), () -> awaitLeader(victim), put(unknown));
            acknowledged(unknown);
        }
        System.out.println("Repair after the write failure: " + device.repair());
        recoverAndConverge(victim);
        return exit.console();
    }

    /** The fail stop's reason and the first lines of its cause, from a child's console. */
    static String stopReport(String console) {
        var lines = console.lines().toList();
        for (int i = 0; i < lines.size(); i++) {
            if (lines.get(i).startsWith("HisarDB fail stop:")) {
                return String.join("\n", lines.subList(i, Math.min(lines.size(), i + 16)));
            }
        }
        return "(no fail stop line)";
    }

    static String listing(Path root) throws IOException {
        try (Stream<Path> files = Files.walk(root)) {
            var lines = new ArrayList<String>();
            for (Path file : (Iterable<Path>) files::iterator) {
                lines.add(root.relativize(file) + (Files.isRegularFile(file) ? " " + Files.size(file) : "/"));
            }
            return String.join("\n", lines);
        }
    }

    static ByteString valueBytes(int value) {
        byte[] bytes = new byte[512];
        java.util.Arrays.fill(bytes, (byte) value);
        return ByteString.copyFrom(bytes);
    }

    static void copyTree(Path source, Path target) throws IOException {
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

    /** The values, retry outcomes and expiry entries of a stopped store; term and index differ by voter. */
    static Map<String, Map<String, String>> dump(Path store) throws Exception {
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

    private Path control() {
        return directory.resolve("control-" + processes++);
    }

    /** Ends every process first, then removes the devices, which a running process would keep busy. */
    @Override
    public void close() throws IOException {
        IOException failure = null;
        for (var voter : everStarted.reversed()) {
            try {
                voter.close();
            } catch (IOException closeFailed) {
                failure = add(failure, closeFailed);
            }
        }
        for (var device : devices.values()) {
            try {
                device.close();
            } catch (IOException closeFailed) {
                failure = add(failure, closeFailed);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static IOException add(IOException first, IOException next) {
        if (first == null) {
            return next;
        }
        first.addSuppressed(next);
        return first;
    }
}
