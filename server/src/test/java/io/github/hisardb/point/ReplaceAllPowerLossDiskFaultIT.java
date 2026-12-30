package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * All nodes of a range, and the one of its new voter, lose their power at the same moment while a voter is replaced
 * (M2B-08). Each node has a device of its own. All of them stop to answer first, so that nobody hears of a sync that is
 * lost, and then drop what was not synced. Clients write all the time and repeat what nobody acknowledged. Runs only on
 * Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}. With
 * {@code -Dhisardb.test.all-nodes.stop-only=true} the nodes are only closed, which checks this test and not the product.
 */
class ReplaceAllPowerLossDiskFaultIT {
    private static final boolean STOP_ONLY = Boolean.getBoolean("hisardb.test.all-nodes.stop-only");
    private static final int A = 0;
    private static final int B = 1;
    private static final int NODES = HostCluster.SPARE + 1;
    private static final int WRITERS = 3;
    /** Room for two voters with the default reserve. The images are sparse. */
    private static final int DEVICE_MEGABYTES = 8_192;
    private static final Duration LIMIT = Duration.ofSeconds(90);

    @TempDir
    Path directory;

    /** The voter on a node that had none of the range before, as in most replacements. It is prepared first. */
    @ParameterizedTest
    @ValueSource(strings = {"PREPARED", "COPIED", "APPEARED", "RAISED"})
    @Timeout(300)
    void aNodeThatHadNoVoterBefore(String step) throws Exception {
        try (var nodes = new Nodes(2, WRITERS)) {
            assertTrue(nodes.replaceOne("new range " + step + " 1", -1), "the step comes");
            nodes.finish();
        }
    }

    /** One replacement after the other, each with a power loss at another one of the durable steps that were seen. */
    @Test
    @Timeout(900)
    void atEachDurableStep() throws Exception {
        try (var nodes = new Nodes(1, WRITERS)) {
            nodes.replaceOne(null, -1);
            nodes.seen.clear();
            // From now on each new voter is on a node that had one before.
            nodes.replaceOne(null, -1);
            var cut = new LinkedHashSet<String>();
            var missed = new HashMap<String, Integer>();
            for (String next; (next = nodes.next(step -> !cut.contains(step) && missed.getOrDefault(step, 0) < 3)) != null; ) {
                if (nodes.replaceOne(next, -1)) {
                    cut.add(next);
                } else {
                    missed.merge(next, 1, Integer::sum);
                }
            }
            nodes.finish();
            System.out.println("M2B-08 power lost at " + cut.size() + " steps: " + cut);
            assertTrue(missed.values().stream().noneMatch(times -> times >= 3), "steps that did not come again: " + missed);
            for (String step : List.of("new range COPIED 1", "new range RAISED 1", "any end FLUSHING 1", "any end FLUSHING 2",
                    "any end FLUSHING 3", "any end APPLYING 1", "any end APPLYING 2", "staying host ENDED 1",
                    "staying host ENDED 2", "staying range RAISED 1", "staying range RAISED 2", "staying host LEFT 2",
                    "staying host MOVED 1", "staying host FORGOTTEN 1")) {
                assertTrue(cut.contains(step), step + " is not one of " + cut);
            }
        }
    }

    /** At random moments, also a second time while the nodes come back or while the command is repeated. */
    @Test
    @Timeout(600)
    void atRandomMoments() throws Exception {
        long seed = Long.getLong("hisardb.test.all-nodes.seed", new Random().nextLong());
        long seconds = Long.getLong("hisardb.test.all-nodes.seconds", 90);
        System.out.println("M2B-08 seed " + seed);
        try (var nodes = new Nodes(seed, WRITERS)) {
            nodes.replaceOne(null, -1);
            // The first one takes longer, because the node is new.
            nodes.replaceOne(null, -1);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            int rounds = 0;
            for (; System.nanoTime() < until; rounds++) {
                nodes.replaceOne(null, nodes.random.nextLong(nodes.tookMillis + 1));
            }
            nodes.finish();
            System.out.println("M2B-08 " + rounds + " replacements with a power loss at a random moment, "
                    + nodes.unanswered + " commands had not answered yet");
            assertTrue(nodes.unanswered > rounds / 3, "most moments are inside of the command");
        }
    }

    /**
     * A voter that stays has a damaged image, so the replacement has it take another one first (M2B-07). The power goes
     * while it has none of its own.
     */
    @ParameterizedTest
    @EnumSource(value = BaseRebuild.Step.class, names = {"SET_ASIDE", "FETCHED", "RECORDED", "PUBLISHED",
            "SWAPPED"})
    @Timeout(300)
    void whileADamagedImageIsReplaced(BaseRebuild.Step step) throws Exception {
        // Without clients: a compaction would meet the damaged block.
        try (var nodes = new Nodes(3, 0)) {
            nodes.damageOne();
            assertTrue(nodes.replaceOne("staying rebuild " + step + " 1", -1), "the image is replaced");
            nodes.finish();
        }
    }

    @FunctionalInterface
    private interface Action<T> {
        void on(T target) throws Exception;
    }

    private final class Nodes implements AutoCloseable {
        final HostCluster cluster;
        final Random random;
        /** The durable steps of the replacements so far, up to a power loss: who did it, which one, and the how manieth. */
        final java.util.Set<String> seen = java.util.Collections.synchronizedSet(new LinkedHashSet<>());
        /** How long the last command took without a power loss. */
        long tookMillis;
        private final List<DiskFaultDevice> devices = new ArrayList<>();
        private AutoCloseable hold = () -> {};
        private final List<Thread> writers = new ArrayList<>();
        private final AtomicInteger mutations = new AtomicInteger(100_000);
        private final Map<String, String> acknowledged = new TreeMap<>();
        private final Map<String, String> elsewhere = new TreeMap<>();
        private final List<Throwable> wrong = new java.util.concurrent.CopyOnWriteArrayList<>();
        private volatile boolean stopped;
        /** Odd while there is no power. What a client hears then does not count. Guarded by this for the count. */
        private volatile int power;
        /** The number of the newest group that acknowledged a write. Guarded by this. */
        private long newest;
        /** The commands whose power was lost before they had answered. */
        int unanswered;
        /** Each start of a rebuild, by node. Synced state that is damaged after a power loss would be hidden by it. */
        private final java.util.Queue<String> rebuilds = new java.util.concurrent.ConcurrentLinkedQueue<>();
        /** The node on which the test has damaged an image. */
        private int damaged = -1;
        private UUID group;
        private long number = 1;
        private int free = HostCluster.SPARE;
        private int gone = -1;
        /** The log index up to which each node was seen to sync. */
        private final long[] synced = new long[NODES];
        private final Map<String, Integer> counts = new HashMap<>();
        private boolean recording;
        private String target;
        private CountDownLatch reached = new CountDownLatch(1);
        private CountDownLatch released = new CountDownLatch(1);
        private final List<Path> seams = new ArrayList<>();

        Nodes(long seed, int clients) throws Exception {
            random = new Random(seed);
            for (int node = 0; node < NODES; node++) {
                Files.createDirectory(directory.resolve("host-" + node));
            }
            cluster = new HostCluster(directory, 2, properties -> {
                HostCluster.installing(properties);
                properties.setLong(RatisPointNode.IMAGE_READ_AGE_KEY, 3_000);
            }, "m");
            group = cluster.groupId(A).getUuid();
            try {
                if (!STOP_ONLY) {
                    DiskFaultDevice.requireAvailable();
                    for (int node = 0; node < NODES; node++) {
                        devices.add(DiskFaultDevice.create(directory.resolve("disk-" + node + ".img"),
                                cluster.hostRoot(node), DEVICE_MEGABYTES));
                    }
                }
                cluster.steps = (host, step) -> at(host, "host " + step);
                cluster.rangeSteps = (host, step) -> {
                    try {
                        at(host, "range " + step);
                    } catch (InterruptedException interrupted) {
                        throw new IOException(interrupted);
                    }
                };
                cluster.onLogFlush(A, this::syncs);
                cluster.onApply(A, (term, index, command) -> {
                    if (command instanceof PointCommand.Succeed) {
                        try {
                            at(node(), "end APPLYING");
                        } catch (InterruptedException interrupted) {
                            throw new IOException(interrupted);
                        }
                    }
                });
                watchRebuilds();
                cluster.startAll();
                cluster.fill(A, 1, 20, 500, acknowledged);
                cluster.fill(B, 1_000, 20, 500, elsewhere);
                cluster.awaitQuiet();
                cluster.openSpare();
                if (!devices.isEmpty()) {
                    each(devices, DiskFaultDevice::sync);
                    hold = devices.getFirst().holdWriteback();
                    each(devices, DiskFaultDevice::holdJournal);
                }
                for (int w = 0; w < clients; w++) {
                    int writer = w;
                    writers.add(Thread.ofPlatform().daemon().start(() -> write(writer)));
                }
            } catch (Throwable failed) {
                close();
                throw failed;
            }
        }

        /** The node whose Ratis thread this is. */
        private static int node() {
            var name = java.util.regex.Pattern.compile("point-(\\d)@").matcher(Thread.currentThread().getName());
            return name.find() ? Integer.parseInt(name.group(1)) : -1;
        }

        /** Runs before a node syncs its log up to {@code index}: does that make the end of the group durable there? */
        private void syncs(long index) {
            int host = node();
            var open = host < 0 ? null : cluster.hosts[host];
            var voter = open == null ? null : open.node(cluster.groupId(A)).orElse(null);
            if (voter == null) {
                return;
            }
            boolean ends = false;
            try {
                for (long i = Math.max(synced[host] + 1, index - 200); i <= index && !ends; i++) {
                    ends = voter.commandAt(i).orElse(null) instanceof PointCommand.Succeed;
                }
            } catch (IOException | RuntimeException goneMeanwhile) {
                // It moves on, or it closes.
            }
            synced[host] = index;
            try {
                if (ends) {
                    at(host, "end FLUSHING");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        private void watchRebuilds() {
            for (int host = 0; host < NODES; host++) {
                int node = host;
                for (int range : List.of(A, B)) {
                    for (int number = 1; number < 100; number++) {
                        var root = cluster.rangeRoot(host, range).resolve(RangeDirectory.GROUP_PREFIX + number)
                                .toAbsolutePath().normalize();
                        seams.add(root);
                        RatisPointNode.REBUILD_SEAMS.put(root, new RatisPointNode.RebuildSeam(step -> {
                            try {
                                at(node, "rebuild " + step);
                            } catch (InterruptedException interrupted) {
                                throw new IOException(interrupted);
                            }
                        }, event -> {
                            if (node != damaged && event.contains("started")) {
                                rebuilds.add(node + " " + root.getFileName() + " " + event);
                            }
                        }));
                    }
                }
            }
        }

        String next(java.util.function.Predicate<String> wanted) {
            synchronized (seen) {
                return seen.stream().filter(wanted).findFirst().orElse(null);
            }
        }

        private void at(int host, String step) throws InterruptedException {
            CountDownLatch waits = null;
            synchronized (this) {
                if (!recording) {
                    // Those who sync the end later than the one that is held do not make it durable either.
                    if (step.equals("end FLUSHING") && reached.getCount() == 0) {
                        waits = released;
                    }
                } else {
                    String who = (step.startsWith("end ") ? "any " : host == free ? "new " : host == gone ? "gone "
                            : "staying ") + step + " ";
                    String name = who + counts.merge(who, 1, Integer::sum);
                    seen.add(name);
                    if (name.equals(target)) {
                        // Nobody has learned of the step yet, and nobody will.
                        recording = false;
                        reached.countDown();
                        waits = released;
                    }
                }
            }
            if (waits != null) {
                waits.await();
            }
        }

        /** Changes a byte in the image of a follower that is to stay, and lets the last read of each image get old. */
        void damageOne() throws Exception {
            var noise = new Random(1);
            for (int i = 1; i <= 200; i++) {
                byte[] bytes = new byte[1_500];
                noise.nextBytes(bytes);
                String value = java.util.Base64.getEncoder().encodeToString(bytes);
                cluster.put(A, "a-noise-" + i, value, 5_000 + i);
                acknowledged.put("a-noise-" + i, value);
            }
            cluster.awaitQuiet();
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            int leader = cluster.awaitLeader(A, -1);
            damaged = (leader + 1) % HostCluster.HOSTS;
            gone = (leader + 2) % HostCluster.HOSTS;
            try (var files = Files.walk(cluster.voterRoot(damaged, A).resolve("checkpoints"))) {
                var table = files.filter(file -> file.toString().endsWith(".sst"))
                        .max(java.util.Comparator.comparingLong(file -> file.toFile().length())).orElseThrow();
                var modified = Files.getLastModifiedTime(table);
                byte[] bytes = Files.readAllBytes(table);
                bytes[bytes.length / 4] ^= 1;
                Files.write(table, bytes);
                Files.setLastModifiedTime(table, modified);
            }
            each(devices, DiskFaultDevice::sync);
            Thread.sleep(3_500);
        }

        /** What one command said while the nodes had power. */
        private final class Command {
            private final CompletableFuture<Void> ran;
            private volatile Succession answer;

            Command(UUID ended) {
                int before = power;
                ran = CompletableFuture.runAsync(() -> {
                    try {
                        var said = replace(ended);
                        synchronized (Nodes.this) {
                            answer = power == before ? said : null;
                        }
                    } catch (Exception failed) {
                        synchronized (Nodes.this) {
                            if (power == before) {
                                wrong.add(failed);
                            }
                        }
                    }
                }, task -> Thread.ofPlatform().daemon().start(task));
            }

            void await() throws Exception {
                ran.get(LIMIT.toSeconds() + 10, TimeUnit.SECONDS);
            }
        }

        /**
         * Replaces one voter of the range by one on the free node, with a power loss at {@code step} if that is not null, or
         * {@code delay} milliseconds after the begin if that is not negative. Returns whether the power was lost.
         */
        boolean replaceOne(String step, long delay) throws Exception {
            long began = System.nanoTime();
            var voters = java.util.stream.IntStream.range(0, NODES).filter(node -> node != free).boxed().toList();
            var ended = group;
            synchronized (this) {
                if (damaged < 0) {
                    gone = voters.get(random.nextInt(voters.size()));
                }
                counts.clear();
                target = step;
                reached = new CountDownLatch(1);
                released = new CountDownLatch(1);
                recording = true;
            }
            int leader = cluster.awaitLeader(A, -1);
            String what = "group " + number + ", " + gone + " by " + free + ", leader " + leader + ", "
                    + (step != null ? "at " + step : delay >= 0 ? "after " + delay + " ms" : "without a loss");
            System.out.println("M2B-08 " + what);
            var answers = new ArrayList<Succession>();
            long asked = System.nanoTime();
            var command = new Command(ended);
            boolean lost = false;
            if (step != null) {
                while (!lost && !command.ran.isDone()) {
                    lost = reached.await(50, TimeUnit.MILLISECONDS);
                }
                // The last steps come after the answer.
                lost = lost || reached.await(8, TimeUnit.SECONDS);
                if (step.contains("FLUSHING")) {
                    // The nodes before this one end their sync.
                    Thread.sleep(100);
                }
            } else if (delay >= 0) {
                Thread.sleep(delay);
                lost = true;
            } else {
                command.await();
                tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - asked);
                Thread.sleep(3_000);
            }
            if (lost) {
                losePower();
                command.await();
                unanswered += command.answer == null ? 1 : 0;
                powerOn();
                for (int more = 0; delay >= 0 && more < 2 && random.nextInt(3) == 0; more++) {
                    boolean asks = random.nextBoolean();
                    long again = random.nextLong(asks ? tookMillis : 3_000);
                    System.out.println("M2B-08   and again after " + again + " ms" + (asks ? " of the command" : ""));
                    var repeated = asks ? new Command(ended) : null;
                    Thread.sleep(again);
                    losePower();
                    if (asks) {
                        repeated.await();
                        java.util.Optional.ofNullable(repeated.answer).ifPresent(answers::add);
                    }
                    powerOn();
                }
            } else {
                command.await();
            }
            synchronized (this) {
                recording = false;
            }
            java.util.Optional.ofNullable(command.answer).ifPresent(answers::add);
            var result = replace(ended);
            for (var answer : answers) {
                assertEquals(answer, result, what + ": an answer before a power loss holds");
            }
            assertEquals(number + 1, result.number(), what);
            assertEquals(ended, result.ended(), what);
            int left = gone;
            var now = voters.stream().map(node -> node == left ? free : node).toList();
            assertEquals(now.stream().map(node -> cluster.id(node).toString()).sorted().toList(),
                    result.voters().stream().map(Succession.Voter::node).sorted().toList(), what);
            for (int node : now) {
                cluster.await(() -> cluster.status(node, A).state() == RatisPointHost.State.SERVING
                        && result.membership().equals(cluster.node(node, A).machine().membership()),
                        what + ": node " + node + " serves in the next group");
            }
            cluster.await(() -> cluster.status(left, A).state() == RatisPointHost.State.ENDED,
                    what + ": the replaced voter has ended");
            group = result.successor();
            number++;
            free = left;
            requireAll(what);
            cluster.fill(B, 2_000 + (int) number, 1, 500, elsewhere);
            cluster.requireAll(B, elsewhere);
            requireNoStops(what);
            System.out.println("M2B-08   done after " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began)
                    + " ms, " + acknowledgedNow().size() + " writes" + (answers.isEmpty() ? "" : ", answered before"));
            return lost;
        }

        /** Each voter holds every acknowledged write, not only the one that leads. */
        void finish() throws Exception {
            endWriters();
            for (int node = 0; node < NODES; node++) {
                if (node != free) {
                    for (int leader = -1; leader != node; ) {
                        cluster.lead(A, node);
                        // Who leads before and after the reads has answered them.
                        requireAll("node " + node + " leads");
                        leader = cluster.awaitLeader(A, -1);
                    }
                }
            }
        }

        private Succession replace(UUID ended) throws Exception {
            return cluster.hosts[free].replace(cluster.voter(free, A), ended, cluster.id(gone).toString(), LIMIT);
        }

        private synchronized Map<String, String> acknowledgedNow() {
            return new TreeMap<>(acknowledged);
        }

        /** Reads every key through the leader. Each was written once, so a lost write is a missing key. */
        private void requireAll(String what) throws Exception {
            var expected = acknowledgedNow();
            var node = cluster.node(cluster.awaitLeader(A, -1), A);
            var read = new TreeMap<String, String>();
            var keys = List.copyOf(expected.keySet());
            for (int from = 0; from < keys.size(); from += 100) {
                var answers = new TreeMap<String, Future<PointResult>>();
                for (String key : keys.subList(from, Math.min(from + 100, keys.size()))) {
                    answers.put(key, node.submit(new PointCommand.Get(ByteString.copyFromUtf8(key))));
                }
                for (var answer : answers.entrySet()) {
                    var result = answer.getValue().get(20, TimeUnit.SECONDS);
                    read.put(answer.getKey(), result instanceof PointResult.Found found
                            ? found.value().toStringUtf8() : "missing");
                }
            }
            assertEquals(expected, read, what);
            assertEquals(List.of(), wrong, what);
            assertEquals(List.of(), List.copyOf(rebuilds), what + ": no power loss damages an image");
        }

        /** Repeats each write, also over a power loss, until a voter acknowledges it while there is power. */
        private void write(int writer) {
            var noise = new Random(writer);
            for (int i = 0; !stopped; i++) {
                String key = "a-w" + writer + "-" + i;
                String value = i + "-" + Long.toHexString(noise.nextLong()).repeat(20);
                int mutation = mutations.getAndIncrement();
                try {
                    while (!stopped && !written(key, value, mutation)) {
                        Thread.sleep(10);
                    }
                    Thread.sleep(5);
                } catch (InterruptedException ending) {
                    return;
                }
            }
        }

        private boolean written(String key, String value, int mutation) throws InterruptedException {
            int first = java.util.concurrent.ThreadLocalRandom.current().nextInt(NODES);
            for (int next = 0; next < NODES; next++) {
                final int before;
                final long known;
                synchronized (this) {
                    before = power;
                    known = newest;
                }
                if (before % 2 != 0) {
                    return false;
                }
                try {
                    var node = cluster.node((first + next) % NODES, A);
                    if (node == null) {
                        continue;
                    }
                    long number = node.machine().membership().number();
                    var answer = node.submit(new PointCommand.Put(ByteString.copyFromUtf8(key),
                            ByteString.copyFromUtf8(value), cluster.incarnation,
                            PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutation), PointFaultCluster.NOW))
                            .get(3, TimeUnit.SECONDS);
                    synchronized (this) {
                        if (power != before) {
                            return false;
                        }
                        if (answer != PointResult.Ack.OK) {
                            wrong.add(new AssertionError(key + ": " + answer));
                        }
                        if (number < known) {
                            wrong.add(new AssertionError(key + ": the group " + number + " acknowledged a write that began"
                                    + " after the group " + known + " had acknowledged one"));
                        }
                        newest = Math.max(newest, number);
                        acknowledged.put(key, value);
                        return true;
                    }
                } catch (InterruptedException ending) {
                    throw ending;
                } catch (Exception notNow) {
                    // Another voter may lead, or the node has no power.
                }
            }
            return false;
        }

        /** Nobody hears of a sync from the moment on at which the first device stops to answer. */
        /** No node has stopped and no voter has started again by itself since the nodes have power. */
        private void requireNoStops(String what) throws IOException {
            assertEquals(List.of(), cluster.processStops, what);
            for (int node = 0; node < NODES; node++) {
                for (int range : List.of(A, B)) {
                    if (node != damaged && Files.exists(cluster.rangeRoot(node, range))
                            && cluster.hosts[node].node(cluster.groupId(range)).isPresent()) {
                        assertEquals(0, cluster.status(node, range).retirements(), what + ": node " + node);
                    }
                }
            }
        }

        private void losePower() throws Exception {
            // A voter that has failed before is no effect of the power loss.
            requireNoStops("before the power loss");
            each(devices, DiskFaultDevice::suspend);
            synchronized (this) {
                power++;
            }
            each(devices, DiskFaultDevice::dropWrites);
            released.countDown();
            each(cluster.running(), host -> {
                try {
                    host.close();
                } catch (IOException | RuntimeException failed) {
                    System.out.println("M2B-08   a node without power: " + failed);
                    if (String.valueOf(failed.getMessage()).contains("did not close")) {
                        reportWaits();
                        // It may still have files open, so what follows would say little (M1-71).
                        throw failed;
                    }
                }
            });
            var dropped = new java.util.concurrent.ConcurrentLinkedQueue<Long>();
            each(devices, device -> {
                dropped.add(device.cut().droppedSectors());
                device.holdJournal();
            });
            System.out.println("M2B-08   sectors dropped: " + dropped);
            cluster.processStops.clear();
        }

        /** What each thread of this process does, except for those that wait for work. */
        private synchronized void reportWaits() {
            System.out.println("M2B-08   the reasons: " + cluster.processStops);
            Thread.getAllStackTraces().forEach((thread, stack) -> {
                var frames = List.of(stack).stream().map(StackTraceElement::toString).toList();
                if (frames.stream().anyMatch(frame -> frame.contains("hisardb") || frame.contains("ratis"))
                        || thread.getName().startsWith("hisardb")) {
                    System.out.println("M2B-08   " + thread.getName() + " " + thread.getState() + "\n    "
                            + String.join("\n    ", frames));
                }
            });
        }

        private void powerOn() throws Exception {
            java.util.Arrays.fill(synced, 0);
            try {
                each(java.util.stream.IntStream.range(0, NODES).boxed().toList(), cluster::recover);
            } catch (Exception | AssertionError failed) {
                System.out.println("M2B-08 not all nodes came back: " + rebuilds);
                try {
                    System.out.println(cluster.states());
                } catch (RuntimeException noVoter) {
                    failed.addSuppressed(noVoter);
                }
                throw failed;
            }
            synchronized (this) {
                power++;
            }
        }

        private void endWriters() throws InterruptedException {
            stopped = true;
            for (var writer : writers) {
                writer.join();
            }
        }

        @Override
        public void close() throws Exception {
            released.countDown();
            endWriters();
            seams.forEach(RatisPointNode.REBUILD_SEAMS::remove);
            try {
                cluster.close();
            } finally {
                try {
                    hold.close();
                } finally {
                    each(devices, DiskFaultDevice::close);
                }
            }
        }
    }

    /** At the same time for all, because they lose their power together and may need each other to come back. */
    private static <T> void each(List<T> targets, Action<T> action) throws Exception {
        var threads = Executors.newCachedThreadPool(Thread.ofPlatform().daemon().factory());
        try {
            var running = new ArrayList<Future<?>>();
            for (T target : targets) {
                running.add(threads.submit(() -> {
                    action.on(target);
                    return null;
                }));
            }
            for (var one : running) {
                one.get(150, TimeUnit.SECONDS);
            }
        } finally {
            // Without a wait: one that hangs is to be reported.
            threads.shutdownNow();
        }
    }
}
