package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.point.LinearizableHistory.Kind;
import io.github.hisardb.point.LinearizableHistory.Operation;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * M2-01g: the long history test of M2-03 for a cluster with several groups. Three processes hold a voter of each group.
 * Clients send requests for the keys of all groups through every node, with and without a route, while nodes die and
 * groups are cut off. {@link LinearizableHistory} decides whether one order explains what the clients saw of each key.
 *
 * <p>While one group has no quorum, none of its writes is acknowledged and every other group goes on. In the end the
 * voters of a group hold the same state, only keys of its range, and what the clients read last.
 *
 * <p>The seed fixes the schedule, not the timing. {@code -Dhisardb.histories.seeds} and
 * {@code -Dhisardb.histories.seconds} work as for {@link PointHistoryStormIT}.
 */
class PlacementHistoryStormIT {
    private static final int SECONDS = Integer.getInteger("hisardb.histories.seconds", 60);
    /** From here on a run is long enough for the events that no fault forces. */
    private static final int LONG_RUN_SECONDS = 300;
    /** These use the keys of every group. One that waits for a group without a quorum is lost for the others meanwhile. */
    private static final int ROAMING_CLIENTS = 4;
    /** For each group: these use its keys alone. */
    private static final int OWN_CLIENTS = 2;
    private static final int KEYS = 3;
    private static final long KEY_LIFE_NANOS = TimeUnit.SECONDS.toNanos(6);

    enum Fault {
        /** The node that leads the most groups dies and starts again. */
        LEADING_NODE_KILLED,
        OTHER_NODE_KILLED,
        ALL_KILLED,
        /** One group's leader reaches nobody; the node's other voters do. */
        GROUP_LEADER_CUT_OFF,
        /** All groups of the node that leads the most. */
        NODE_CUT_OFF,
        /** Two voters of one group reach nobody. */
        GROUP_WITHOUT_QUORUM,
        /** A group's leader publishes a checkpoint and purges while another node is away, which then installs. */
        PURGE_WHILE_A_NODE_IS_AWAY,
        /** The operator moves a voter of a group to the node that has none (ADR 0014, M2B-06). */
        VOTER_MOVED,
        /** The same, and a node dies meanwhile: any of the four. The operator repeats the command. */
        VOTER_MOVED_AND_NODE_KILLED,
        /** A node loses what it has of a group for good, and gets a new voter of it. */
        DISK_LOST
    }

    /** Where a group is now. */
    private record Place(long number, String raftGroup, int[] voters) {
        boolean has(int node) {
            return Arrays.stream(voters).anyMatch(voter -> voter == node);
        }
    }

    @TempDir
    Path directory;

    static LongStream seeds() {
        String given = System.getProperty("hisardb.histories.seeds");
        return given != null && !given.isBlank()
                ? Arrays.stream(given.split(",")).mapToLong(seed -> Long.parseLong(seed.strip()))
                : new Random().longs(1, 0, 1_000_000_000L);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    @Timeout(value = 4, unit = TimeUnit.HOURS)
    void everyGroupKeepsItsPromisesOnItsOwn(long seed) throws Exception {
        System.out.println("PLACEMENT seed=" + seed + " seconds=" + SECONDS);
        try (var run = new Run(directory, seed)) {
            try {
                run.go();
            } catch (Exception | AssertionError failure) {
                throw new AssertionError("Seed " + seed + " failed; kept in " + run.keep() + ": " + failure.getMessage(),
                        failure);
            }
        }
    }

    private static final class Run extends PlacementProcesses {
        private final long seed;
        private final Random random;
        private final ConcurrentLinkedQueue<Operation> history = new ConcurrentLinkedQueue<>();
        private final AtomicReferenceArray<String> lastWritten = new AtomicReferenceArray<>(LETTERS.length());
        private final AtomicInteger mutations = new AtomicInteger();
        private final LongAdder resent = new LongAdder();
        /** How often the operator had to repeat a command. */
        private final LongAdder commands = new LongAdder();
        private final Map<Fault, Integer> met = new EnumMap<>(Fault.class);
        private final Place[] places = new Place[LETTERS.length()];
        private volatile boolean ended;

        Run(Path directory, long seed) throws Exception {
            super(directory, SECONDS + 1_200, 1);
            for (int group = 0; group < places.length; group++) {
                places[group] = new Place(1, id(group), new int[] {0, 1, 2});
            }
            this.seed = seed;
            random = new Random(seed);
        }

        void go() throws Exception {
            startAll();
            bootstrap();
            var threads = new ArrayList<Thread>();
            for (int i = 0; i < ROAMING_CLIENTS + OWN_CLIENTS * LETTERS.length(); i++) {
                int only = i < ROAMING_CLIENTS ? -1 : i % LETTERS.length();
                threads.add(Thread.ofPlatform().daemon().name("placement-client-" + i)
                        .start(new Client("c" + i, new Random(random.nextLong()), only)));
            }
            for (int node = 0; node < count; node++) {
                for (int group = 0; group < LETTERS.length(); group++) {
                    int asked = node;
                    int of = group;
                    threads.add(Thread.ofPlatform().daemon().name("placement-probe-" + node + "-" + group)
                            .start(() -> probe(asked, of)));
                }
            }
            try {
                faults();
            } finally {
                ended = true;
                for (var thread : threads) {
                    thread.join();
                }
            }
            throwFailure();
            check();
        }

        private void check() throws Exception {
            var keys = new TreeSet<>(history.stream().map(Operation::key).toList());
            var last = new TreeMap<String, String>();
            for (String key : keys) {
                until(() -> read("last", key, leaderOf(group(key))), "key " + key + " is readable");
            }
            var operations = List.copyOf(history);
            operations.stream().filter(operation -> operation.client().equals("last") && operation.value() != null)
                    .forEach(operation -> last.put(operation.key(), operation.value()));
            for (int g = 0; g < LETTERS.length(); g++) {
                int group = g;
                var scanned = new TreeMap<String, String>();
                until(() -> scan(group, scanned), "group " + group + " answers a scan");
                assertEquals(of(last, group), scanned, "a scan of the range gives what was read last");
            }
            long started = System.nanoTime();
            var violation = LinearizableHistory.check(operations);
            long unknown = operations.stream().filter(operation -> !operation.known()).count();
            System.out.println("PLACEMENT seed=" + seed + " operations=" + operations.size() + " unknown outcomes="
                    + unknown + " sent again=" + resent + " leader hints=" + hints + " refused=" + refused + " faults="
                    + met + " installs=" + installs + " groups=" + Arrays.stream(places).map(Place::number).toList()
                    + " commands repeated=" + commands + " longest pauses=" + pauses(operations)
                    + " checked in " + millis(System.nanoTime() - started) + "ms");
            assertTrue(violation.isEmpty(), () -> violation.orElseThrow().toString());

            awaitCaughtUp();
            for (int node = 0; node < count; node++) {
                nodes.get(node).stop();
            }
            for (int g = 0; g < LETTERS.length(); g++) {
                var range = map.ranges().get(g);
                Map<String, Map<String, String>> first = null;
                for (int node : voters(g)) {
                    var state = VoterState.dump(VoterState.newestGeneration(root(node)
                            .resolve(range.groupId().toString()).resolve(RangeDirectory.GROUP_PREFIX + places[g].number())));
                    if (first == null) {
                        first = state;
                    }
                    assertEquals(first, state, "the voters of group " + g + " hold the same state");
                }
                var values = new TreeMap<String, String>();
                first.get("values").forEach((key, value) -> values.put(text(key), text(value)));
                assertEquals(of(last, g), values, "group " + g + " holds the keys of its range and no other");
            }
            long returns = oneLeaderPerTerm();
            System.out.println("PLACEMENT seed=" + seed + " moves to a preferred leader=" + returns);
            if (SECONDS >= LONG_RUN_SECONDS) {
                assertTrue(returns > 0 && installs > 0, "leaders came back and voters installed: " + returns + ", "
                        + installs);
            }
            assertTrue(met.keySet().containsAll(List.of(Fault.values())), "every kind of fault happened: " + met);
            assertTrue(unknown > 0 && resent.sum() > 0 && hints.sum() > 0, "outcomes were unknown, mutations were sent"
                    + " again and nodes named the leader");
        }

        /** For each group the longest time without an acknowledged mutation, faults included. */
        private static List<String> pauses(List<Operation> operations) {
            return IntStream.range(0, LETTERS.length()).mapToObj(group -> {
                var ends = operations.stream().filter(operation -> operation.kind() != Kind.GET && operation.known()
                        && group(operation.key()) == group).mapToLong(Operation::end).sorted().toArray();
                int at = IntStream.range(1, ends.length).boxed()
                        .max(java.util.Comparator.comparingLong(i -> ends[i] - ends[i - 1])).orElseThrow();
                return millis(ends[at] - ends[at - 1]) + "ms at " + millis(ends[at - 1]) + "ms";
            }).toList();
        }

        private static TreeMap<String, String> of(TreeMap<String, String> values, int group) {
            var some = new TreeMap<>(values);
            some.keySet().removeIf(key -> group(key) != group);
            return some;
        }

        private void faults() throws Exception {
            var due = new ArrayList<Fault>();
            long until = began + TimeUnit.SECONDS.toNanos(SECONDS);
            while (System.nanoTime() < until || !met.keySet().containsAll(List.of(Fault.values()))) {
                assertTrue(System.nanoTime() < until + TimeUnit.SECONDS.toNanos(SECONDS + 5 * LIMIT_SECONDS),
                        "every kind of fault happens: " + met);
                if (due.isEmpty()) {
                    due.addAll(List.of(Fault.values()));
                    Collections.shuffle(due, random);
                }
                var fault = due.removeLast();
                int group = random.nextInt(LETTERS.length());
                int pause = 200 + random.nextInt(1_500);
                awaitLeaders();
                TimeUnit.MILLISECONDS.sleep(random.nextInt(1_000));
                throwFailure();
                long from = now();
                apply(fault, group, pause);
                met.merge(fault, 1, Integer::sum);
                System.out.println("PLACEMENT seed=" + seed + " " + fault + " group " + group + " from " + millis(from)
                        + "ms to " + millis(now()) + "ms");
            }
            awaitLeaders();
        }

        private void apply(Fault fault, int group, int pause) throws Exception {
            switch (fault) {
                case LEADING_NODE_KILLED -> restart(pause, busiest());
                case OTHER_NODE_KILLED -> restart(pause, (busiest() + 1 + random.nextInt(count - 1)) % count);
                case ALL_KILLED -> restart(pause / 2, IntStream.range(0, count).toArray());
                case GROUP_LEADER_CUT_OFF -> {
                    cut(group, leaderOf(group));
                    TimeUnit.MILLISECONDS.sleep(1_000 + pause);
                    cut(group);
                }
                case NODE_CUT_OFF -> {
                    int node = busiest();
                    for (int g = 0; g < LETTERS.length(); g++) {
                        cut(g, node);
                    }
                    TimeUnit.MILLISECONDS.sleep(1_000 + pause);
                    for (int g = 0; g < LETTERS.length(); g++) {
                        cut(g);
                    }
                }
                case GROUP_WITHOUT_QUORUM -> withoutQuorum(group, pause);
                case PURGE_WHILE_A_NODE_IS_AWAY -> {
                    int away = otherVoter(group, leaderOf(group));
                    nodes.get(away).kill();
                    long before = written(group, 0);
                    until(() -> written(group, 0) > before + 60, "the group writes what the node will miss");
                    until(() -> nodes.get(leaderOf(group)).ask("checkpoint " + id(group)).equals("ok"),
                            "the leader publishes a checkpoint");
                    start(away);
                }
                case VOTER_MOVED -> {
                    int gone = voters(group)[random.nextInt(NODES)];
                    replace(group, gone, away(group), -1, 0);
                    if (random.nextBoolean()) {
                        delete(group, gone);
                    }
                }
                case VOTER_MOVED_AND_NODE_KILLED -> replace(group, voters(group)[random.nextInt(NODES)], away(group),
                        random.nextInt(count), random.nextInt(3_000));
                case DISK_LOST -> {
                    int node = voters(group)[random.nextInt(NODES)];
                    nodes.get(node).kill();
                    CheckpointStage.deleteTree(root(node).resolve(id(group)));
                    TimeUnit.MILLISECONDS.sleep(pause);
                    start(node);
                    replace(group, node, node, -1, 0);
                }
            }
        }

        @Override
        int[] voters(int group) {
            return places[group].voters();
        }

        /** The node without a voter that counts for the group. It may have one that has ended, or one that waits. */
        private int away(int group) {
            return IntStream.range(0, count).filter(node -> !places[group].has(node)).findFirst().orElseThrow();
        }

        private int otherVoter(int group, int than) {
            return Arrays.stream(voters(group)).filter(node -> node != than).findFirst().orElseThrow();
        }

        /** The operator's command, repeated until it says that it is done. {@code dies} is a node or -1. */
        private void replace(int group, int gone, int host, int dies, int after) throws Exception {
            var before = places[group];
            String command = "replace " + id(group) + " " + before.raftGroup() + " " + peers.get(gone).getId() + " 30";
            var said = new java.util.concurrent.atomic.AtomicReference<String>();
            assertEquals("ok", nodes.get(host).ask(command));
            if (dies >= 0) {
                TimeUnit.MILLISECONDS.sleep(after);
                System.out.println("PLACEMENT seed=" + seed + " node " + dies + " dies during the replacement of " + gone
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

        private void delete(int group, int node) throws Exception {
            until(() -> {
                if (!nodes.get(node).ask("voter " + id(group)).equals("ENDED")) {
                    return false;
                }
                assertEquals("ok", nodes.get(node).ask("delete " + id(group)));
                until(() -> !nodes.get(node).ask("result " + id(group)).equals("running"), "the deletion ends");
                return nodes.get(node).ask("voter " + id(group)).equals("NONE");
            }, "the voter of group " + group + " on node " + node + " is deleted");
        }

        /** Nobody but the two that are cut off can say so: a write of the group has no majority while this lasts. */
        private void withoutQuorum(int group, int pause) throws Exception {
            int leader = leaderOf(group);
            cut(group, leader, otherVoter(group, leader));
            long from = now();
            TimeUnit.MILLISECONDS.sleep(4_000 + pause);
            // A request that passed a node's filter before the cut may still be answered after it.
            long settled = from + TimeUnit.MILLISECONDS.toNanos(500);
            for (int g = 0; g < LETTERS.length(); g++) {
                int other = g;
                if (other != group) {
                    until(() -> written(other, settled) > 15, "group " + other + " goes on without group " + group);
                }
            }
            long to = now();
            cut(group);
            assertEquals(0, acknowledged(group, settled, to), "group " + group + " has no quorum");
        }

        /** Mutations that started and were acknowledged in the interval. */
        private long acknowledged(int group, long from, long to) {
            return history.stream().filter(operation -> operation.kind() != Kind.GET && operation.known()
                    && group(operation.key()) == group && operation.start() >= from && operation.end() <= to).count();
        }

        private long written(int group, long from) {
            return acknowledged(group, from, Long.MAX_VALUE - 1);
        }

        private void awaitLeaders() throws Exception {
            long from = now();
            for (int g = 0; g < LETTERS.length(); g++) {
                int group = g;
                until(() -> written(group, from) > 0, "group " + group + " acknowledges writes");
            }
        }

        private boolean read(String client, String key, int node) throws Exception {
            return read(client, key, node, new int[LETTERS.length()]);
        }

        private boolean read(String client, String key, int node, int[] asked) throws Exception {
            long start = now();
            var process = nodes.get(node);
            try {
                var request = GetRequest.newBuilder().setKey(bytes(key));
                if ((start & 1) == 0) {
                    request.setRoute(route(key));
                }
                var answer = process.stub().withDeadlineAfter(2, TimeUnit.SECONDS).get(request.build());
                history.add(new Operation(key, Kind.GET, answer.hasValue() ? answer.getValue().toStringUtf8() : null,
                        start, now(), client));
                return true;
            } catch (StatusRuntimeException unanswered) {
                asked[group(key)] = requireUsual(process, unanswered, 0);
                return false;
            }
        }

        private boolean scan(int group, Map<String, String> into) throws Exception {
            into.clear();
            var range = map.ranges().get(group);
            var start = ScanStart.newBuilder().setLimit(100);
            if (!range.lower().isEmpty()) {
                start.setLower(range.lower());
            }
            if (range.upper() != null) {
                start.setUpper(range.upper());
            }
            var process = nodes.get(leaderOf(group));
            var request = ScanRequest.newBuilder().setStart(start).build();
            try {
                while (true) {
                    var page = process.stub().withDeadlineAfter(10, TimeUnit.SECONDS).scan(request);
                    page.getRowsList().forEach(row -> into.put(row.getKey().toStringUtf8(), row.getValue().toStringUtf8()));
                    if (!page.hasContinuation()) {
                        return true;
                    }
                    request = ScanRequest.newBuilder().setContinuation(page.getContinuation()).build();
                }
            } catch (StatusRuntimeException moved) {
                // The leadership may move to the preferred node meanwhile, and the scan then starts again.
                return false;
            }
        }

        /** Asks every node all the time for what was written last: one that led before must not give an old value. */
        private void probe(int node, int group) {
            try {
                while (!ended) {
                    TimeUnit.MILLISECONDS.sleep(60);
                    String key = lastWritten.get(group);
                    if (key != null) {
                        read("p" + node, key, node);
                    }
                }
            } catch (Throwable failed) {
                failure.compareAndSet(null, failed);
            }
        }

        private record Mutation(PutRequest put, DeleteRequest delete, String key, long madeAt) {}

        private final class Client implements Runnable {
            private final String name;
            private final Random random;
            private final int only;
            /** The node to ask for each group, or -1 when nobody named one. */
            private final int[] asked = new int[LETTERS.length()];
            private final ArrayDeque<Mutation> acknowledged = new ArrayDeque<>();

            Client(String name, Random random, int only) {
                this.only = only;
                this.name = name;
                this.random = random;
                Arrays.fill(asked, -1);
            }

            @Override
            public void run() {
                try {
                    while (!ended) {
                        int group = only >= 0 ? only : random.nextInt(LETTERS.length());
                        String bucket = LETTERS.charAt(group) + "-" + now() / KEY_LIFE_NANOS;
                        int choice = random.nextInt(100);
                        if (choice < 25) {
                            // Nobody else writes this key, and no value of it is replaced before it was read.
                            String own = bucket + "-own-" + name;
                            boolean seen = false;
                            while (!seen && !ended) {
                                seen = read(name, own, node(group), asked);
                            }
                            if (seen) {
                                mutate(own, choice < 3);
                            }
                        } else if (choice < 55) {
                            read(name, bucket + "-" + random.nextInt(KEYS), node(group), asked);
                        } else {
                            mutate(bucket + "-" + random.nextInt(KEYS), choice >= 90);
                        }
                        if (acknowledged.size() > 5 && random.nextInt(4) == 0 && send(acknowledged.removeFirst())) {
                            // Acknowledged long ago: it must not take effect again.
                            resent.increment();
                        }
                    }
                } catch (Throwable failed) {
                    failure.compareAndSet(null, failed);
                }
            }

            /** One request in ten goes to any node, whoever leads. */
            private int node(int group) throws InterruptedException {
                if (asked[group] < 0) {
                    TimeUnit.MILLISECONDS.sleep(5 + random.nextInt(30));
                    asked[group] = random.nextInt(count);
                }
                return random.nextInt(10) == 0 ? random.nextInt(count) : asked[group];
            }

            private boolean send(Mutation mutation) throws InterruptedException {
                int group = group(mutation.key());
                var process = nodes.get(node(group));
                try {
                    var stub = process.stub().withDeadlineAfter(2, TimeUnit.SECONDS);
                    if (mutation.put() != null) {
                        stub.put(mutation.put());
                    } else {
                        stub.delete(mutation.delete());
                    }
                    return true;
                } catch (StatusRuntimeException unanswered) {
                    asked[group] = requireUsual(process, unanswered, millis(now() - mutation.madeAt()));
                    return false;
                }
            }

            private void mutate(String key, boolean delete) throws InterruptedException {
                int id = mutations.incrementAndGet();
                long start = now();
                var mutationId = PointFaultCluster.uuidV7(System.currentTimeMillis(), id);
                String value = delete ? null : name + "-" + id + "-" + "v".repeat(random.nextInt(400));
                var put = PutRequest.newBuilder().setKey(bytes(key)).setClusterIncarnation(map.incarnation())
                        .setMutationId(mutationId);
                var removal = DeleteRequest.newBuilder().setKey(bytes(key)).setClusterIncarnation(map.incarnation())
                        .setMutationId(mutationId);
                if (random.nextBoolean()) {
                    put.setRoute(route(key));
                    removal.setRoute(route(key));
                }
                var mutation = delete ? new Mutation(null, removal.build(), key, start)
                        : new Mutation(put.setValue(bytes(value)).build(), null, key, start);
                long end = LinearizableHistory.UNKNOWN;
                int attempts = random.nextInt(4) == 0 ? 1 : 20;
                for (int i = 0; i < attempts && end == LinearizableHistory.UNKNOWN; i++) {
                    if (send(mutation)) {
                        end = now();
                        lastWritten.set(group(key), key);
                        acknowledged.add(mutation);
                    }
                }
                history.add(new Operation(key, delete ? Kind.DELETE : Kind.PUT, value, start, end, name));
            }
        }

        private static String text(String hex) {
            return new String(HexFormat.of().parseHex(hex), StandardCharsets.UTF_8);
        }

        Path keep() throws Exception {
            return keep("placement-" + seed, history.stream().sorted(java.util.Comparator.comparingLong(Operation::start))
                    .map(Operation::toString).toList());
        }
    }
}
