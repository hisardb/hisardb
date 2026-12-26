package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.Route;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.apache.ratis.protocol.RaftPeer;

/**
 * Three processes that hold a voter of each of four groups, and what the long history tests do to them: kill, start,
 * cut off. A test derives its run from this class.
 */
abstract class PlacementProcesses implements AutoCloseable {
    static final int NODES = 3;
    /** The first byte of a key says its group. The bounds are "b", "c" and "d". */
    static final String LETTERS = "abcd";
    static final long LIMIT_SECONDS = 90;
    /** From this age on a voter may refuse a mutation as expired: retention, less the time that sending takes. */
    private static final long EXPIRING_MILLIS = 60_000 - 10_000;

    /** What a node says about one of its voters. */
    record Voter(boolean leads, long term, long flushed, long applied, long reloads) {}

    interface Condition {
        boolean holds() throws Exception;
    }

    final Path directory;
    final Path mapFile;
    final KeyspaceMap map;
    /** The three nodes of the map, and then the spare ones. */
    final List<RaftPeer> peers = new ArrayList<>(PointFaultCluster.newPeers());
    final int count;
    final AtomicReferenceArray<PlacementNodeProcess> nodes;
    final List<PlacementNodeProcess> everStarted = new ArrayList<>();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final LongAdder hints = new LongAdder();
    final Map<Status.Code, LongAdder> refused = new java.util.concurrent.ConcurrentHashMap<>();
    final long began = System.nanoTime();
    long installs;
    private final int lifeSeconds;

    /** Options for the JVM of a node that starts now. */
    List<String> options(int node) {
        return List.of();
    }

    /** Every process ends by itself after {@code lifeSeconds}. */
    PlacementProcesses(Path directory, int lifeSeconds) throws Exception {
        this(directory, lifeSeconds, 0);
    }

    /** With up to three {@code spares}, nodes that the map does not name and that get voters later. */
    PlacementProcesses(Path directory, int lifeSeconds, int spares) throws Exception {
        this.directory = directory;
        count = NODES + spares;
        nodes = new AtomicReferenceArray<>(count);
        this.lifeSeconds = lifeSeconds;
        var ranges = new ArrayList<KeyspaceMap.Range>();
        var ids = peers.stream().map(peer -> peer.getId().toString()).toList();
        for (int g = 0; g < LETTERS.length(); g++) {
            ranges.add(new KeyspaceMap.Range(g == 0 ? ByteString.EMPTY : bytes(LETTERS.substring(g, g + 1)),
                    g == LETTERS.length() - 1 ? null : bytes(LETTERS.substring(g + 1, g + 2)), UUID.randomUUID(),
                    ids, ids.get(g % NODES)));
        }
        map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, ranges);
        var others = spares == 0 ? List.<RaftPeer>of() : PointFaultCluster.newPeers();
        for (int i = 0; i < spares; i++) {
            peers.add(RaftPeer.newBuilder().setId("spare-" + i).setAddress(others.get(i).getAddress()).build());
        }
        mapFile = Files.writeString(directory.resolve("map.yaml"), yaml(map));
    }

    static String yaml(KeyspaceMap map) {
        var text = new StringBuilder("version: 1\nincarnation: \""
                + HexFormat.of().formatHex(map.incarnation().toByteArray()) + "\"\nepoch: " + map.epoch()
                + "\nranges:\n");
        for (var range : map.ranges()) {
            text.append("  - group: \"").append(range.groupId()).append("\"\n");
            if (!range.lower().isEmpty()) {
                text.append("    from: \"utf8:").append(range.lower().toStringUtf8()).append("\"\n");
            }
            if (range.upper() != null) {
                text.append("    to: \"utf8:").append(range.upper().toStringUtf8()).append("\"\n");
            }
            text.append("    voters: [\"").append(String.join("\", \"", range.voters()))
                    .append("\"]\n    preferredLeader: \"").append(range.preferredLeader()).append("\"\n");
        }
        return text.toString();
    }

    void startAll() throws Exception {
        restart(0, IntStream.range(0, count).toArray());
    }

    /** Kills the nodes and starts them at the same time: a node alone cannot elect anybody. */
    void restart(int pause, int... which) throws Exception {
        for (int node : which) {
            if (nodes.get(node) != null) {
                count(node);
                nodes.get(node).kill();
            }
        }
        TimeUnit.MILLISECONDS.sleep(pause);
        var starting = new ArrayList<java.util.concurrent.FutureTask<Void>>();
        for (int node : which) {
            var task = new java.util.concurrent.FutureTask<Void>(() -> {
                start(node);
                return null;
            });
            starting.add(task);
            Thread.ofPlatform().daemon().start(task);
        }
        for (var task : starting) {
            task.get(3, TimeUnit.MINUTES);
        }
    }

    void start(int node) throws Exception {
        Path console;
        synchronized (everStarted) {
            console = directory.resolve("console-" + node + "-" + everStarted.size() + ".log");
            Files.createFile(console);
        }
        var process = new PlacementNodeProcess(root(node), mapFile, map, peers, node, console, lifeSeconds,
                options(node));
        synchronized (everStarted) {
            everStarted.add(process);
        }
        process.awaitReady();
        nodes.set(node, process);
    }

    synchronized void count(int node) {
        for (var voter : state(node)) {
            installs += voter.reloads();
        }
    }

    Path root(int node) {
        return directory.resolve("node-" + node);
    }

    List<Voter> state(int node) {
        try {
            return Arrays.stream(nodes.get(node).ask("state").split(" ")).map(text -> {
                var parts = Arrays.stream(text.split(",")).mapToLong(Long::parseLong).toArray();
                return new Voter(parts[0] == 1, parts[1], parts[2], parts[3], parts[4]);
            }).toList();
        } catch (Exception dead) {
            return Collections.nCopies(LETTERS.length(), new Voter(false, -1, -1, -1, 0));
        }
    }

    /** The voter that leads in the newest term. */
    int leaderOf(int group) throws Exception {
        var found = new AtomicInteger(-1);
        until(() -> {
            long term = -1;
            for (int node = 0; node < count; node++) {
                var voter = state(node).get(group);
                if (voter.leads() && voter.term() > term) {
                    term = voter.term();
                    found.set(node);
                }
            }
            return term >= 0;
        }, "group " + group + " has a leader");
        return found.get();
    }

    int busiest() {
        return IntStream.range(0, count).boxed().max(java.util.Comparator.comparingLong(node ->
                state(node).stream().filter(Voter::leads).count())).orElseThrow();
    }

    /** Tells every node which nodes are cut off from the group. */
    void cut(int group, int... away) throws Exception {
        var command = new StringBuilder("cut " + id(group));
        for (int node : away) {
            command.append(' ').append(peers.get(node).getId());
        }
        for (int node = 0; node < count; node++) {
            assertEquals("ok", nodes.get(node).ask(command.toString()));
        }
    }

    /** The nodes with the voters of a group. */
    int[] voters(int group) {
        return IntStream.range(0, NODES).toArray();
    }

    void awaitCaughtUp() throws Exception {
        until(() -> {
            var states = IntStream.range(0, count).mapToObj(this::state).toList();
            for (int group = 0; group < LETTERS.length(); group++) {
                int g = group;
                var here = Arrays.stream(voters(g)).mapToObj(node -> states.get(node).get(g)).toList();
                if (here.getFirst().applied() < 0 || here.stream()
                        .flatMapToLong(voter -> LongStream.of(voter.flushed(), voter.applied())).distinct()
                        .count() != 1) {
                    return false;
                }
            }
            return true;
        }, "every voter has applied everything");
        IntStream.range(0, count).forEach(this::count);
    }

    void until(Condition condition, String what) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIMIT_SECONDS);
        while (!condition.holds()) {
            throwFailure();
            assertTrue(System.nanoTime() < until, () -> "Timed out until " + what + "; nodes "
                    + IntStream.range(0, count).mapToObj(this::state).toList());
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    void throwFailure() {
        if (failure.get() != null) {
            throw new AssertionError("A client failed: " + failure.get(), failure.get());
        }
    }

    /** The first write of a group is its bootstrap, which the deployment does and not a client. */
    void bootstrap() throws Exception {
        for (int g = 0; g < LETTERS.length(); g++) {
            int group = g;
            until(() -> nodes.get(leaderOf(group)).ask("bootstrap " + id(group)).equals("ok"),
                    "group " + group + " is bootstrapped");
        }
    }

    Route route(String key) {
        return Route.newBuilder().setMapEpoch(map.epoch()).setMapDigest(map.digest())
                .setGroupId(HostRpcService.bytes(map.owner(bytes(key)).groupId())).build();
    }

    /**
     * Fails unless {@code node} may answer so, and returns the node that it names as the leader, or -1. No request
     * here has a wrong route, so an answer that says so is a fault.
     */
    int requireUsual(PlacementNodeProcess node, StatusRuntimeException answer, long ageMillis)
            throws InterruptedException {
        var code = answer.getStatus().getCode();
        refused.computeIfAbsent(code, any -> new LongAdder()).increment();
        var trailers = answer.getTrailers();
        String reason = trailers == null ? null : trailers.get(PointRpcService.REJECTION_REASON);
        if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.RESOURCE_EXHAUSTED && PointRpcService.CHECKPOINT_BACKLOG.equals(reason)) {
            String leader = trailers == null ? null : trailers.get(PointRpcService.LEADER_HINT);
            if (leader != null) {
                hints.increment();
                return IntStream.range(0, count).filter(i -> peers.get(i).getId().toString().equals(leader))
                        .findFirst().orElseThrow();
            }
            return -1;
        }
        if (code == Status.Code.FAILED_PRECONDITION && ageMillis > EXPIRING_MILLIS
                && PointResult.Rejected.MUTATION_EXPIRED.name().equals(reason)) {
            return -1;
        }
        for (int i = 0; i < 100 && node.isAlive(); i++) {
            TimeUnit.MILLISECONDS.sleep(30);
        }
        if (node.isAlive()) {
            throw new AssertionError("A running node answered " + answer.getStatus() + " " + trailers + " at "
                    + millis(now()) + "ms", answer);
        }
        return -1;
    }

    String id(int group) {
        return map.ranges().get(group).groupId().toString();
    }

    static int group(String key) {
        return LETTERS.indexOf(key.charAt(0));
    }

    long now() {
        return System.nanoTime() - began;
    }

    static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    static ByteString bytes(String text) {
        return ByteString.copyFromUtf8(text);
    }

    /** No group had two leaders in one term. Returns how often a leader gave way to the preferred one. */
    int oneLeaderPerTerm() throws Exception {
        var leads = java.util.regex.Pattern.compile("(\\S+)@(\\S+): changes role from\\s+CANDIDATE to LEADER at term"
                + " (\\d+)");
        var leaders = new TreeMap<String, String>();
        for (var process : everStarted) {
            var matcher = leads.matcher(Files.readString(process.console()));
            while (matcher.find()) {
                String other = leaders.put(matcher.group(2) + " term " + matcher.group(3), matcher.group(1));
                assertEquals(null, other, "a second leader of " + matcher.group(2) + " in term " + matcher.group(3));
            }
        }
        long groups = leaders.keySet().stream().map(key -> key.split(" ")[0]).distinct().count();
        assertTrue(groups >= LETTERS.length(), "the consoles name the leaders of every group: " + groups);
        int returns = 0;
        for (var process : everStarted) {
            returns += Files.readString(process.console()).split("which the keyspace map prefers", -1).length - 1;
        }
        return returns;
    }

    /** Keeps the consoles of a failed run and {@code history}, one line for each operation. */
    Path keep(String name, List<String> history) throws Exception {
        Path kept = Files.createDirectories(Path.of(System.getProperty("basedir", ".")).resolve("target")
                .resolve("child-consoles").resolve(name + "-" + System.currentTimeMillis()));
        for (var process : everStarted) {
            Files.copy(process.console(), kept.resolve(process.console().getFileName()),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
        Files.write(kept.resolve("history.txt"), history);
        return kept.toAbsolutePath();
    }

    @Override
    public void close() throws Exception {
        for (var process : everStarted) {
            process.close();
        }
    }
}
