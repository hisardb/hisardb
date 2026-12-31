package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.SnapshotHistory.Read;
import io.github.hisardb.point.SnapshotHistory.Write;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.OrderedRanges;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.ScanPart;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanStart;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * M2-02d: histories of snapshots over several groups under faults (ADR 0013, "How we check it"). Writers send chains of
 * writes over the groups, each write after the answer to the one before. Clients of every node read one or several
 * groups with OpenScan, one group with Scan and single keys with Get, while processes die or stand still and the network
 * is cut. {@link SnapshotHistory} decides whether one order explains everything that the clients saw. In the end no
 * node holds, pins or coordinates anything.
 *
 * <p>The seed fixes the schedule, not the timing. {@code -Dhisardb.histories.seeds} and
 * {@code -Dhisardb.histories.seconds} work as for {@link PointHistoryStormIT}.
 */
class SnapshotHistoryStormIT {
    private static final int SECONDS = Integer.getInteger("hisardb.histories.seconds", 60);
    private static final int WRITERS = 6;
    /** For each node: these start their scans there. */
    private static final int SCANNERS = 2;

    enum Fault {
        /** The node that leads the first group and so coordinates the scans of all nodes. */
        COORDINATOR_KILLED,
        OTHER_NODE_KILLED,
        /** For less than a hold, or for longer. Its clock goes on, so the holds of the others end meanwhile. */
        COORDINATOR_STANDS_STILL,
        OTHER_NODE_STANDS_STILL,
        NODE_CUT_OFF,
        GROUP_LEADER_CUT_OFF,
        /** The coordinator and another node do not hear each other. The third one reaches both. */
        COORDINATOR_PARTED_FROM_A_LEADER,
        GROUP_WITHOUT_QUORUM,
        /** The operator moves a voter of a group to the node that has none (ADR 0014, M2B-06). */
        VOTER_MOVED,
        /** The same with the leader of the first group, whose node coordinates. */
        COORDINATOR_MOVED,
        /** The same, and any of the four nodes dies meanwhile. */
        VOTER_MOVED_AND_NODE_KILLED,
        /** A node loses what it has of a group for good, and gets a new voter of it. */
        DISK_LOST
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
    void everySnapshotIsOfOneMoment(long seed) throws Exception {
        run(seed, false);
    }

    /**
     * M3-15: the same with collections. A new one comes every few seconds, in turn an ordered one, whose ranges lie in the
     * groups in any order, and a hashed one. So scans meet groups that do not know the collection yet, and that learn it
     * between two scans.
     */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    @Timeout(value = 4, unit = TimeUnit.HOURS)
    void everySnapshotOfACollectionIsOfOneMoment(long seed) throws Exception {
        run(seed, true);
    }

    private void run(long seed, boolean collections) throws Exception {
        requireFastDisk();
        System.out.println("SNAPSHOTS seed=" + seed + " seconds=" + SECONDS + " collections=" + collections);
        try (var run = new Run(directory, seed, collections)) {
            try {
                run.go();
            } catch (Exception | AssertionError failure) {
                throw new AssertionError("Seed " + seed + " failed; kept in " + run.keep() + ": " + failure.getMessage(),
                        failure);
            }
        }
    }

    /**
     * A round needs a commit in every group within 150 ms. The full sync of macOS takes about ten milliseconds when twelve
     * voters write at once, and a commit then more than a round allows, so there is hardly a snapshot to check. Only
     * macOS skips the test: elsewhere a slow disk must fail it, or nobody would notice.
     */
    private void requireFastDisk() throws Exception {
        if (!System.getProperty("os.name").startsWith("Mac")) {
            return;
        }
        var times = new ConcurrentLinkedQueue<Long>();
        var writers = new ArrayList<Thread>();
        for (int i = 0; i < PlacementProcesses.NODES * PlacementProcesses.LETTERS.length(); i++) {
            var file = directory.resolve("sync-" + i);
            writers.add(Thread.ofPlatform().start(() -> {
                try (var out = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                    for (int k = 0; k < 20; k++) {
                        out.write(ByteBuffer.allocate(4096));
                        long start = System.nanoTime();
                        out.force(false);
                        times.add(System.nanoTime() - start);
                    }
                } catch (IOException failed) {
                    times.add(Long.MAX_VALUE);
                }
            }));
        }
        for (var writer : writers) {
            writer.join();
        }
        long median = times.stream().sorted().skip(times.size() / 2).findFirst().orElseThrow();
        Assumptions.assumeTrue(median < TimeUnit.MILLISECONDS.toNanos(3), () -> "A sync takes " + median / 1_000
                + " us on this disk. Set java.io.tmpdir to a disk in memory to run this test on macOS");
    }

    /**
     * What a scan returned of the groups that it read to the end. A key of them that is not there had no value. A scan
     * that lost a part counts too: what it had read before is of one moment, or the server is wrong.
     */
    private record Scanned(String client, long start, long end, Space space, Set<Integer> groups, boolean complete,
            Map<String, Integer> versions) {
        boolean wide() {
            return complete && groups.size() > 1;
        }
    }

    /**
     * What a scan can cover: a collection, or all keys of a cluster without collections. In the history the keys of a
     * collection end with its name.
     */
    private record Space(String name, CollectionDefinition definition) {
        /** The groups in the order of their rows. */
        List<Integer> groups() {
            return definition == null ? IntStream.range(0, PlacementProcesses.LETTERS.length()).boxed().toList()
                    : definition.groups();
        }

        boolean hashed() {
            return definition != null && definition.strategy() == Strategy.HASHED;
        }

        String key(int group, String rest) {
            if (!hashed()) {
                return PlacementProcesses.LETTERS.charAt(groups().indexOf(group)) + "-" + rest + name;
            }
            for (int salt = 0; ; salt++) {
                String key = salt + "-" + rest + name;
                if (group(key) == group) {
                    return key;
                }
            }
        }

        int group(String key) {
            return definition == null ? PlacementProcesses.group(key) : CollectionDefinition.group(hashed()
                    ? definition.stored(PlacementProcesses.bytes(key), ByteString.EMPTY)
                    : definition.stored(PlacementProcesses.bytes(key)));
        }
    }

    private static final class Run extends PlacementProcesses {
        private final List<Space> spaces = new CopyOnWriteArrayList<>();
        /** The group of each key that was ever written. */
        private final Map<String, Integer> groups = new ConcurrentHashMap<>();
        private final long seed;
        private final Random random;
        private final ConcurrentLinkedQueue<Write> writes = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<Scanned> scans = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<Read> gets = new ConcurrentLinkedQueue<>();
        private final AtomicReferenceArray<String> lastWritten = new AtomicReferenceArray<>(WRITERS);
        private final AtomicInteger mutations = new AtomicInteger();
        private final AtomicInteger deadPaths = new AtomicInteger();
        private int deadPathFrom = -1;
        private int starts;
        private final LongAdder noSnapshot = new LongAdder();
        private final LongAdder lostParts = new LongAdder();
        private final long[] coordinated = new long[count];
        private final Map<Fault, Integer> met = new EnumMap<>(Fault.class);
        private volatile boolean ended;

        Run(Path directory, long seed, boolean collections) throws Exception {
            super(directory, SECONDS + 1_200, 1, collections);
            if (!collections) {
                spaces.add(new Space("", null));
            }
            this.seed = seed;
            random = new Random(seed);
        }

        /**
         * Often one node does not reach another one for snapshots, until it starts again. If that one coordinates, the
         * scans of the first go to a second coordinator, which works beside it for all that time and reaches the same
         * groups. One dead path at a time, because a scan needs a node that reaches all of its groups. Most nodes reach
         * the other ones on slow paths, so that the groups of a round are not pinned at the same time.
         */
        @Override
        List<String> options(int node) {
            var options = new ArrayList<>(List.of("-D" + PlacementNodeProcess.SNAPSHOTS + "=true"));
            synchronized (deadPaths) {
                if (starts++ % 4 != 3) {
                    options.add("-D" + PlacementNodeProcess.SLOW_PATHS + "=" + (seed + starts));
                }
                if (deadPathFrom < 0 || deadPathFrom == node) {
                    boolean dead = deadPaths.incrementAndGet() % 3 != 0;
                    deadPathFrom = dead ? node : -1;
                    if (dead) {
                        // At first the map's leader of group 0 coordinates, and that is node 0.
                        int to = node == 0 ? 1 + deadPaths.get() % 2 : 0;
                        options.add("-D" + PlacementNodeProcess.DEAD_PATH + "=" + peers.get(to).getId());
                    }
                }
            }
            return options;
        }

        private interface Work {
            void run(Random random) throws Exception;
        }

        private void start(List<Thread> threads, String name, Work work) {
            var own = new Random(random.nextLong());
            threads.add(Thread.ofPlatform().daemon().name("snapshot-" + name).start(() -> {
                try {
                    while (!ended) {
                        work.run(own);
                    }
                } catch (Throwable failed) {
                    failure.compareAndSet(null, failed);
                }
            }));
        }

        void go() throws Exception {
            startAll();
            bootstrap();
            var threads = new ArrayList<Thread>();
            if (map.numbered()) {
                create(random);
                start(threads, "creator", own -> {
                    TimeUnit.MILLISECONDS.sleep(2_000 + own.nextInt(3_000));
                    create(own);
                });
            }
            for (int i = 0; i < WRITERS; i++) {
                start(threads, "writer-" + i, new Writer(i));
            }
            for (int i = 0; i < count * SCANNERS; i++) {
                int node = i % count;
                String name = "s" + i;
                start(threads, "scanner-" + i, own -> scan(name, node, own));
            }
            for (int i = 0; i < count; i++) {
                int node = i;
                start(threads, "single-" + i, own -> scanOneGroup("o" + node, own));
                start(threads, "reader-" + i, own -> get("g" + node, node, own));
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

        /** Under the same name until a node says that it exists. */
        private void create(Random random) throws Exception {
            String name = "c" + spaces.size();
            var request = CreateCollectionRequest.newBuilder().setClusterIncarnation(map.incarnation()).setName(name);
            if (spaces.size() % 2 == 1) {
                request.setHashed(HashedPartitions.getDefaultInstance());
            } else {
                var order = new ArrayList<>(IntStream.range(0, LETTERS.length()).boxed().toList());
                Collections.shuffle(order, random);
                request.setOrdered(OrderedRanges.newBuilder().addAllGroups(order).addAllBounds(IntStream.range(1,
                        LETTERS.length()).mapToObj(i -> bytes(LETTERS.substring(i, i + 1))).toList()));
            }
            for (int node = leading(0); !ended; node = random.nextInt(count)) {
                var process = nodes.get(node);
                try {
                    var created = process.collections().withDeadlineAfter(2, TimeUnit.SECONDS)
                            .createCollection(request.build()).getCollection();
                    spaces.add(new Space("@" + name, created.hasHashed()
                            ? CollectionDefinition.hashed(1, created.getId(), name, created.getHashed().getGroups())
                            : new CollectionDefinition(1, created.getId(), name, Strategy.ORDERED,
                                    created.getOrdered().getBoundsList(), created.getOrdered().getGroupsList())));
                    return;
                } catch (StatusRuntimeException unanswered) {
                    requireUsual(process, unanswered, 0);
                    TimeUnit.MILLISECONDS.sleep(20);
                }
            }
        }

        /** Mostly the newest one, which some groups do not know yet. */
        private Space space(Random random) {
            var all = List.copyOf(spaces);
            return random.nextInt(3) > 0 ? all.getLast() : all.get(random.nextInt(all.size()));
        }

        private Space spaceOf(String key) {
            return spaces.stream().filter(space -> key.endsWith(space.name())).findFirst().orElseThrow();
        }

        private void check() throws Exception {
            for (int node = 0; node < count; node++) {
                int asked = node;
                until(() -> scan("last", spaces.getLast(), asked, 0, LETTERS.length(), new Random(seed)), "node " + node + " opens a scan");
            }
            for (int node = 0; node < count; node++) {
                count(node, true);
                int asked = node;
                until(() -> nodes.get(asked).ask("snapshots").startsWith("1 "), "nothing of a snapshot is left on node "
                        + node);
            }
            var reads = reads();
            long started = System.nanoTime();
            var violation = SnapshotHistory.check(writes, reads);
            long wide = scans.stream().filter(Scanned::wide).count();
            System.out.println("SNAPSHOTS seed=" + seed + " writes=" + writes.size() + " unknown outcomes="
                    + writes.stream().filter(write -> write.end() == SnapshotHistory.UNKNOWN).count() + " scans="
                    + scans.size() + " of several groups=" + wide + " gets=" + gets.size() + " no snapshot=" + noSnapshot
                    + " lost parts=" + lostParts + " coordinated=" + Arrays.toString(coordinated) + " refused=" + refused
                    + " faults=" + met + " collections=" + (map.numbered() ? spaces.size() : 0) + " groups="
                    + Arrays.stream(places).map(Place::number).toList() + " commands repeated=" + commands + " met by a kill=" + killsMetACommand + " dead path from=" + deadPathFrom + " draws=" + deadPaths
                    + " longest time without a snapshot=" + pause() + "ms checked in " + millis(System.nanoTime() - started) + "ms");
            assertTrue(violation.isEmpty(), () -> violation.orElseThrow());
            oneLeaderPerTerm();
            assertTrue(met.keySet().containsAll(List.of(Fault.values())), "every kind of fault happened: " + met);
            assertTrue(killsMetACommand.sum() > 0 || met.get(Fault.VOTER_MOVED_AND_NODE_KILLED) < 8,
                    "no node died while a voter was replaced");
            // On slow paths many rounds fail. This only says that the run was worth something.
            assertTrue(wide > SECONDS, "snapshots of several groups went on: " + wide);
            assertTrue(Arrays.stream(coordinated).filter(taken -> taken > 0).count() > 1, "another node took over: "
                    + Arrays.toString(coordinated));
        }

        /** With 0 for each key of the range that a scan did not find. Left out where the times say so already. */
        private List<Read> reads() {
            var firsts = writes.stream().filter(write -> write.version() == 1)
                    .sorted(Comparator.comparingLong(Write::start)).toList();
            var reads = new ArrayList<>(gets);
            for (var scan : scans) {
                var versions = new HashMap<>(scan.versions());
                for (var write : firsts) {
                    if (write.start() > scan.end()) {
                        break;
                    }
                    if (write.key().endsWith(scan.space().name()) && scan.groups().contains(groups.get(write.key()))) {
                        versions.putIfAbsent(write.key(), 0);
                    }
                }
                reads.add(new Read(scan.client(), scan.start(), scan.end(), versions));
            }
            return reads;
        }

        private long pause() {
            var ends = scans.stream().filter(Scanned::wide).mapToLong(Scanned::end).sorted().toArray();
            return millis(IntStream.range(1, ends.length).mapToLong(i -> ends[i] - ends[i - 1]).max().orElse(-1));
        }

        /** Adds what a node coordinated since it started, before it is killed or at the end. */
        private void count(int node, boolean required) throws Exception {
            try {
                coordinated[node] += Long.parseLong(nodes.get(node).ask("snapshots").split(" ")[1]);
            } catch (Exception restarting) {
                if (required) {
                    throw restarting;
                }
            }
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
                awaitSnapshots();
                TimeUnit.MILLISECONDS.sleep(random.nextInt(1_000));
                throwFailure();
                long from = now();
                apply(fault, group, 200 + random.nextInt(1_500));
                met.merge(fault, 1, Integer::sum);
                System.out.println("SNAPSHOTS seed=" + seed + " " + fault + " group " + group + " from " + millis(from)
                        + "ms to " + millis(now()) + "ms");
            }
            awaitSnapshots();
        }

        /** Every group takes writes and gives snapshots again. */
        private void awaitSnapshots() throws Exception {
            long from = now();
            until(() -> scans.stream().anyMatch(scan -> scan.start() >= from && scan.complete()
                            && scan.groups().size() == LETTERS.length()),
                    "a scan of all groups is complete");
            for (int g = 0; g < LETTERS.length(); g++) {
                int group = g;
                until(() -> writes.stream().anyMatch(write -> write.start() >= from && write.end() != SnapshotHistory.UNKNOWN
                        && groups.get(write.key()) == group), "group " + group + " acknowledges writes");
            }
        }

        private void apply(Fault fault, int group, int pause) throws Exception {
            int coordinator = leaderOf(0);
            int other = (coordinator + 1 + random.nextInt(count - 1)) % count;
            switch (fault) {
                case COORDINATOR_KILLED -> {
                    count(coordinator, false);
                    restart(pause, coordinator);
                }
                case OTHER_NODE_KILLED -> {
                    count(other, false);
                    restart(pause, other);
                }
                case COORDINATOR_STANDS_STILL -> standStill(coordinator);
                case OTHER_NODE_STANDS_STILL -> standStill(other);
                case NODE_CUT_OFF -> {
                    int node = random.nextInt(count);
                    for (int g = 0; g < LETTERS.length(); g++) {
                        cut(g, node);
                    }
                    TimeUnit.MILLISECONDS.sleep(1_500 + pause);
                    for (int g = 0; g < LETTERS.length(); g++) {
                        cut(g);
                    }
                }
                case GROUP_LEADER_CUT_OFF -> {
                    cut(group, leaderOf(group));
                    TimeUnit.MILLISECONDS.sleep(1_500 + pause);
                    cut(group);
                }
                case COORDINATOR_PARTED_FROM_A_LEADER -> {
                    part(coordinator, other);
                    TimeUnit.MILLISECONDS.sleep(2_000 + pause);
                    part();
                }
                case GROUP_WITHOUT_QUORUM -> {
                    int leader = leaderOf(group);
                    cut(group, leader, otherVoter(group, leader));
                    TimeUnit.MILLISECONDS.sleep(1_500 + pause);
                    cut(group);
                }
                case VOTER_MOVED -> moveVoter(group, random);
                case COORDINATOR_MOVED -> replace(0, coordinator, away(0), -1, 0);
                case VOTER_MOVED_AND_NODE_KILLED -> {
                    int dies = random.nextInt(count);
                    count(dies, false);
                    replace(group, voters(group)[random.nextInt(NODES)], away(group), dies, random.nextInt(3_000));
                }
                case DISK_LOST -> {
                    int node = voters(group)[random.nextInt(NODES)];
                    count(node, false);
                    loseVoter(group, node, pause);
                }
            }
        }

        /** Several times, because only some of the pauses fall into a round. The shortest election takes a second. */
        private void standStill(int node) throws Exception {
            for (int i = 0; i < 12; i++) {
                nodes.get(node).pause(40 + random.nextInt(500));
                TimeUnit.MILLISECONDS.sleep(50 + random.nextInt(200));
            }
        }

        private void part(int... pair) throws Exception {
            var command = new StringBuilder("part");
            for (int node : pair) {
                command.append(' ').append(peers.get(node).getId());
            }
            for (int node = 0; node < count; node++) {
                assertEquals("ok", nodes.get(node).ask(command.toString()));
            }
        }

        // Clients

        private void scan(String client, int node, Random random) throws Exception {
            int from = random.nextInt(LETTERS.length());
            var space = space(random);
            boolean all = random.nextInt(3) == 0 || space.hashed();
            scan(client, space, random.nextInt(10) == 0 ? random.nextInt(count) : node, all ? 0 : from,
                    all ? LETTERS.length() : from + 1 + random.nextInt(LETTERS.length() - from), random);
            TimeUnit.MILLISECONDS.sleep(random.nextInt(30));
        }

        /** The moment of a snapshot lies between the request and its answer, however late the rows are read. */
        private boolean scan(String client, Space space, int node, int from, int to, Random random) throws Exception {
            var process = nodes.get(node);
            long start = now();
            List<ScanPart> parts;
            try {
                parts = process.stub().withDeadlineAfter(7, TimeUnit.SECONDS).openScan(OpenScanRequest.newBuilder()
                        .setStart(interval(space, from, to, 1 + random.nextInt(60))).build()).getPartsList();
            } catch (StatusRuntimeException refused) {
                requireUsual(process, refused, 0);
                noSnapshot.increment();
                TimeUnit.MILLISECONDS.sleep(20);
                return false;
            }
            long end = now();
            var ofParts = space.groups().subList(from, to);
            assertEquals(ofParts.stream().map(group -> HostRpcService.bytes(map.ranges().get(group).groupId())).toList(), parts.stream().map(ScanPart::getGroupId).toList(), "a part for each group");
            var versions = new HashMap<String, Integer>();
            var read = new HashSet<Integer>();
            var left = new ArrayList<>(parts);
            Collections.shuffle(left, random);
            while (!left.isEmpty()) {
                if (random.nextInt(4) == 0) {
                    TimeUnit.MILLISECONDS.sleep(random.nextInt(150));
                }
                var part = left.getLast();
                var holder = nodes.get(IntStream.range(0, count).filter(i -> peers.get(i).getId().toString()
                        .equals(part.getNode())).findFirst().orElseThrow());
                try {
                    var ofPart = new HashMap<String, Integer>();
                    rows(holder, space, part.getToken(), ofPart);
                    ofPart.forEach((key, version) -> assertEquals(null, versions.put(key, version), "parts overlap"));
                    read.add(ofParts.get(parts.indexOf(part)));
                    left.removeLast();
                } catch (StatusRuntimeException lost) {
                    requireRestart(holder, lost);
                    lostParts.increment();
                    left.forEach(this::close);
                    if (!read.isEmpty()) {
                        scans.add(new Scanned(client, start, end, space, read, false, versions));
                    }
                    return false;
                }
            }
            scans.add(new Scanned(client, start, end, space, read, true, versions));
            return true;
        }

        private void rows(PlacementNodeProcess holder, Space space, ByteString token, Map<String, Integer> into) {
            while (token != null) {
                var page = holder.stub().withDeadlineAfter(4, TimeUnit.SECONDS).scan(ScanRequest.newBuilder()
                        .setContinuation(token).build());
                add(space, page, into);
                token = page.hasContinuation() ? page.getContinuation() : null;
            }
        }

        private static void add(Space space, ScanResponse page, Map<String, Integer> into) {
            page.getRowsList().forEach(row -> {
                String key = (space.hashed() ? row.getPartition() : row.getKey()).toStringUtf8();
                assertTrue(key.endsWith(space.name()), () -> "a row of another collection: " + row);
                assertEquals(null, into.put(key, version(row.getValue())), "a scan gives each key once");
            });
        }

        /** What this does not reach ends with its lease. */
        private void close(ScanPart part) {
            for (int i = 0; i < count; i++) {
                if (peers.get(i).getId().toString().equals(part.getNode())) {
                    try {
                        nodes.get(i).stub().withDeadlineAfter(1, TimeUnit.SECONDS).closeScan(CloseScanRequest.newBuilder()
                                .setContinuation(part.getToken()).build());
                    } catch (StatusRuntimeException gone) {
                        // The node is the reason why the scan ended.
                    }
                }
            }
        }

        private void scanOneGroup(String client, Random random) throws Exception {
            TimeUnit.MILLISECONDS.sleep(20 + random.nextInt(60));
            var space = space(random);
            if (space.hashed()) {
                // The API has no scan of what one group holds of it.
                return;
            }
            int range = random.nextInt(LETTERS.length());
            int group = space.groups().get(range);
            var process = nodes.get(leaderOf(group));
            var versions = new HashMap<String, Integer>();
            long start = now();
            try {
                var from = interval(space, range, range + 1, 1 + random.nextInt(60)).toBuilder();
                if (space.definition() != null) {
                    from.setGroup(group);
                }
                var page = process.stub().withDeadlineAfter(3, TimeUnit.SECONDS).scan(ScanRequest.newBuilder()
                        .setStart(from).build());
                long end = now();
                add(space, page, versions);
                if (page.hasContinuation()) {
                    rows(process, space, page.getContinuation(), versions);
                }
                scans.add(new Scanned(client, start, end, space, Set.of(group), true, versions));
            } catch (StatusRuntimeException lost) {
                requireRestart(process, lost);
            }
        }

        /** A key that was just written. Its answer must not leave while the group holds. */
        private void get(String client, int node, Random random) throws Exception {
            TimeUnit.MILLISECONDS.sleep(random.nextInt(20));
            String key = lastWritten.get(random.nextInt(WRITERS));
            if (key == null) {
                return;
            }
            int leader = random.nextInt(5) == 0 ? node : leading(groups.get(key));
            var process = nodes.get(leader);
            long start = now();
            try {
                var request = GetRequest.newBuilder().setKey(bytes(key));
                var space = spaceOf(key);
                if (space.definition() != null) {
                    request.setClusterIncarnation(map.incarnation()).setCollection(space.definition().identity())
                            .setGroup(groups.get(key));
                    if (space.hashed()) {
                        request.setPartition(bytes(key)).setKey(ByteString.EMPTY);
                    }
                }
                var answer = process.stub().withDeadlineAfter(2, TimeUnit.SECONDS).get(request.build());
                gets.add(new Read(client, start, now(), Map.of(key, answer.hasValue() ? version(answer.getValue()) : 0)));
            } catch (StatusRuntimeException unanswered) {
                requireUsual(process, unanswered, 0);
            }
        }

        /** The node that acknowledged the last write of a group, so that most requests need no search. */
        private final AtomicInteger[] leading = IntStream.range(0, LETTERS.length()).mapToObj(g -> new AtomicInteger(g % NODES))
                .toArray(AtomicInteger[]::new);

        private int leading(int group) {
            return leading[group].get();
        }

        /** One chain of writes over the groups. It has a key of its own in each of them. */
        private final class Writer implements Work {
            private final int name;
            /** The present key of each group, by its collection and the group. */
            private final Map<String, String> present = new HashMap<>();
            private final Map<String, Integer> versions = new HashMap<>();
            private int keys;

            Writer(int name) {
                this.name = name;
            }

            @Override
            public void run(Random random) throws Exception {
                int group = random.nextInt(LETTERS.length());
                var space = space(random);
                String place = group + space.name();
                String key = present.computeIfAbsent(place, any -> space.key(group, name + "-" + keys++));
                groups.put(key, group);
                int version = versions.merge(key, 1, Integer::sum);
                long start = now();
                var put = PutRequest.newBuilder().setKey(bytes(key)).setClusterIncarnation(map.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), mutations.incrementAndGet()))
                        .setValue(bytes(version + "-" + "v".repeat(random.nextInt(300))));
                if (space.definition() != null) {
                    put.setCollection(space.definition().identity()).setGroup(group);
                    if (space.hashed()) {
                        put.setPartition(bytes(key)).setKey(ByteString.EMPTY);
                    }
                }
                var request = put.build();
                // Some give up soon. Nobody knows then how the write ended, so its key has no later one.
                long patience = TimeUnit.MILLISECONDS.toNanos(random.nextInt(4) == 0 ? 300 : 20_000);
                int node = leading(group);
                while (now() - start < patience && !ended) {
                    var process = nodes.get(node);
                    try {
                        process.stub().withDeadlineAfter(2, TimeUnit.SECONDS).put(request);
                        writes.add(new Write(key, version, start, now()));
                        leading[group].set(node);
                        lastWritten.set(name, key);
                        return;
                    } catch (StatusRuntimeException unanswered) {
                        int hint = requireUsual(process, unanswered, millis(now() - start));
                        node = hint >= 0 ? hint : random.nextInt(count);
                        TimeUnit.MILLISECONDS.sleep(5 + random.nextInt(20));
                    }
                }
                writes.add(new Write(key, version, start, SnapshotHistory.UNKNOWN));
                present.remove(place);
            }
        }

        private void requireRestart(PlacementNodeProcess process, StatusRuntimeException answer) throws Exception {
            var trailers = answer.getTrailers();
            if (trailers == null || !PointRpcService.SCAN_RESTART_REQUIRED.equals(trailers.get(
                    PointRpcService.REJECTION_REASON))) {
                requireUsual(process, answer, 0);
            }
        }

        private ScanStart interval(Space space, int from, int to, int limit) {
            var start = ScanStart.newBuilder().setLimit(limit);
            if (space.definition() != null) {
                start.setClusterIncarnation(map.incarnation()).setCollection(space.definition().identity());
            }
            if (from > 0) {
                start.setLower(bytes(LETTERS.substring(from, from + 1)));
            }
            if (to < LETTERS.length()) {
                start.setUpper(bytes(LETTERS.substring(to, to + 1)));
            }
            return start.build();
        }

        private static int version(ByteString value) {
            String text = value.toStringUtf8();
            return Integer.parseInt(text.substring(0, text.indexOf('-')));
        }

        Path keep() throws Exception {
            var lines = new ArrayList<String>();
            writes.forEach(write -> lines.add(write.start() + " " + write));
            scans.forEach(scan -> lines.add(scan.start() + " " + scan));
            gets.forEach(get -> lines.add(get.start() + " " + get));
            lines.sort(Comparator.comparingLong(line -> Long.parseLong(line.substring(0, line.indexOf(' ')))));
            return keep("snapshots-" + seed, lines);
        }
    }
}
