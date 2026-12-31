package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.OrderedRanges;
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

    /** Where a group is now. */
    record Place(long number, String raftGroup, int[] voters) {
        boolean has(int node) {
            return Arrays.stream(voters).anyMatch(voter -> voter == node);
        }
    }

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
    final Place[] places = new Place[LETTERS.length()];
    /** How often the operator had to repeat a command. */
    final LongAdder commands = new LongAdder();
    /** Kills that came before the command that they were to meet had ended. */
    final LongAdder killsMetACommand = new LongAdder();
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
        this(directory, lifeSeconds, spares, false);
    }

    /** With a map for {@code collections}, a letter is only the number of a group. */
    PlacementProcesses(Path directory, int lifeSeconds, int spares, boolean collections) throws Exception {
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
        map = !collections ? new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, ranges)
                : KeyspaceMap.ofGroups(PointFaultCluster.newIncarnation(), 1, ranges.stream().map(range ->
                        new KeyspaceMap.Group(range.groupId(), range.voters(), range.preferredLeader())).toList());
        var others = spares == 0 ? List.<RaftPeer>of() : PointFaultCluster.newPeers();
        for (int i = 0; i < spares; i++) {
            peers.add(RaftPeer.newBuilder().setId("spare-" + i).setAddress(others.get(i).getAddress()).build());
        }
        for (int group = 0; group < places.length; group++) {
            places[group] = new Place(1, id(group), new int[] {0, 1, 2});
        }
        mapFile = Files.writeString(directory.resolve("map.yaml"), yaml(map));
    }

    static String yaml(KeyspaceMap map) {
        var text = new StringBuilder("version: " + (map.numbered() ? 2 : 1) + "\nincarnation: \""
                + HexFormat.of().formatHex(map.incarnation().toByteArray()) + "\"\nepoch: " + map.epoch()
                + (map.numbered() ? "\ngroups:\n" : "\nranges:\n"));
        for (var range : map.ranges()) {
            text.append("  - group: \"").append(range.groupId()).append("\"\n");
            if (!map.numbered() && !range.lower().isEmpty()) {
                text.append("    from: \"utf8:").append(range.lower().toStringUtf8()).append("\"\n");
            }
            if (!map.numbered() && range.upper() != null) {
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
                kill(node);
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

    void kill(int node) throws Exception {
        nodes.get(node).kill();
    }

    /**
     * Creates a collection with ranges in all groups, in an order that is drawn, or a hashed one. It asks under the same
     * name until a node says that it exists, or until {@code ended}, and then there is none. The first group gives the
     * numbers without a gap, and nobody else creates one, so the caller knows the {@code number}.
     */
    java.util.Optional<CollectionDefinition> create(int number, String name, boolean hashed, int first, java.util.Random random,
            java.util.function.BooleanSupplier ended) throws Exception {
        var request = CreateCollectionRequest.newBuilder().setClusterIncarnation(map.incarnation()).setName(name);
        if (hashed) {
            request.setHashed(HashedPartitions.getDefaultInstance());
        } else {
            var order = new ArrayList<>(IntStream.range(0, LETTERS.length()).boxed().toList());
            Collections.shuffle(order, random);
            request.setOrdered(OrderedRanges.newBuilder().addAllGroups(order).addAllBounds(IntStream.range(1,
                    LETTERS.length()).mapToObj(i -> bytes(LETTERS.substring(i, i + 1))).toList()));
        }
        for (int node = first; !ended.getAsBoolean(); node = random.nextInt(count)) {
            var process = nodes.get(node);
            try {
                var created = process.collections().withDeadlineAfter(2, TimeUnit.SECONDS)
                        .createCollection(request.build()).getCollection();
                return java.util.Optional.of(created.hasHashed()
                        ? CollectionDefinition.hashed(number, created.getId(), name, created.getHashed().getGroups())
                        : new CollectionDefinition(number, created.getId(), name, CollectionDefinition.Strategy.ORDERED,
                                created.getOrdered().getBoundsList(), created.getOrdered().getGroupsList()));
            } catch (StatusRuntimeException unanswered) {
                requireUsual(process, unanswered, 0);
                TimeUnit.MILLISECONDS.sleep(20);
            }
        }
        return java.util.Optional.empty();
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
        return places[group].voters();
    }

    /** The node without a voter that counts for the group. It may have one that has ended, or one that waits. */
    int away(int group) {
        return IntStream.range(0, count).filter(node -> !places[group].has(node)).findFirst().orElseThrow();
    }

    int otherVoter(int group, int than) {
        return Arrays.stream(voters(group)).filter(node -> node != than).findFirst().orElseThrow();
    }

    /** The operator's command, repeated until it says that it is done. {@code dies} is a node or -1. */
    void replace(int group, int gone, int host, int dies, int after) throws Exception {
        var before = places[group];
        String command = "replace " + id(group) + " " + before.raftGroup() + " " + peers.get(gone).getId() + " 30";
        var said = new java.util.concurrent.atomic.AtomicReference<String>();
        assertEquals("ok", nodes.get(host).ask(command));
        if (dies >= 0) {
            TimeUnit.MILLISECONDS.sleep(after);
            boolean meets = nodes.get(host).ask("result " + id(group)).equals("running");
            if (meets) {
                killsMetACommand.increment();
            }
            System.out.println("Node " + dies + " dies " + (meets ? "during" : "after") + " the replacement of " + gone
                    + " by " + host);
            restart(200 + after / 4, dies);
        }
        until(() -> {
            String result = nodes.get(host).ask("result " + id(group));
            if (result.startsWith("ok")) {
                said.set(result);
                return true;
            }
            if (!result.equals("running")) {
                assertFalse(result.contains("Refused"), result);
                commands.increment();
                assertEquals("ok", nodes.get(host).ask(command));
            }
            return false;
        }, "group " + group + " has a voter on node " + host + " and not the one on " + gone);
        String[] words = said.get().split(" ");
        var now = Arrays.stream(words[3].split(",")).mapToInt(node -> IntStream.range(0, count)
                .filter(i -> peers.get(i).getId().toString().equals(node)).findFirst().orElseThrow()).sorted().toArray();
        places[group] = new Place(Long.parseLong(words[1]), words[2], now);
        assertEquals(before.number() + 1, places[group].number(), "one step for one command");
        assertTrue(places[group].has(host) && (gone == host || !places[group].has(gone)), said.get());
    }

    void delete(int group, int node) throws Exception {
        until(() -> {
            if (!nodes.get(node).ask("voter " + id(group)).equals("ENDED")) {
                return false;
            }
            assertEquals("ok", nodes.get(node).ask("delete " + id(group)));
            until(() -> !nodes.get(node).ask("result " + id(group)).equals("running"), "the deletion ends");
            return nodes.get(node).ask("voter " + id(group)).equals("NONE");
        }, "the voter of group " + group + " on node " + node + " is deleted");
    }

    /** To the node that has none. The one that is left behind may be deleted. */
    void moveVoter(int group, java.util.Random random) throws Exception {
        int gone = voters(group)[random.nextInt(NODES)];
        replace(group, gone, away(group), -1, 0);
        if (random.nextBoolean()) {
            delete(group, gone);
        }
    }

    /** The node loses for good what it has of the group, and gets a new voter of it. */
    void loseVoter(int group, int node, int pause) throws Exception {
        kill(node);
        CheckpointStage.deleteTree(root(node).resolve(id(group)));
        TimeUnit.MILLISECONDS.sleep(pause);
        start(node);
        replace(group, node, node, -1, 0);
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
        if (CollectionCatalog.COLLECTION_REFUSED.equals(reason)) {
            // Also from a node that is about to die: its definitions do not fit what the first group says.
            throw new AssertionError("A definition was refused: " + answer.getStatus(), answer);
        }
        if (map.numbered() && CollectionCatalog.COLLECTION_UNKNOWN.equals(reason)) {
            // A node that is behind. Only the leader of the first group knows better.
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

    /**
     * The collections of a test are used once their creation was acknowledged, and the first group confirms that it leads
     * before it says that one does not exist. So this answer from it means that a creation is lost. Other groups can say
     * so while they reach only copies that are behind.
     */
    static void requireKnown(int group, StatusRuntimeException answer) {
        var trailers = answer.getTrailers();
        if (group == 0 && trailers != null && CollectionCatalog.COLLECTION_UNKNOWN.equals(
                trailers.get(PointRpcService.REJECTION_REASON))) {
            throw new AssertionError("The first group does not know a collection that it acknowledged", answer);
        }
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
        // A range has had as many groups as the number of the newest one says, and each of them had a leader.
        var groups = leaders.keySet().stream().map(key -> key.split(" ")[0]).collect(java.util.stream.Collectors.toSet());
        for (var place : places) {
            String name = org.apache.ratis.protocol.RaftGroupId.valueOf(java.util.UUID.fromString(place.raftGroup()))
                    .toString();
            assertTrue(groups.contains(name), "the consoles name a leader of " + name + ": " + groups);
        }
        assertEquals(Arrays.stream(places).mapToLong(Place::number).sum(), groups.size(),
                "the consoles name the leaders of every group: " + groups);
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
