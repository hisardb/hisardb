package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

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
    private static final String PREPARED = "new range PREPARED 1";
    /** Room for two voters with the default reserve. The images are sparse. */
    private static final int DEVICE_MEGABYTES = 8_192;
    private static final Duration LIMIT = Duration.ofSeconds(90);

    @TempDir
    Path directory;

    /** Only a node that had no voter of the range before takes this step. */
    @Test
    @Timeout(300)
    void whenTheNewVoterIsPrepared() throws Exception {
        try (var nodes = new Nodes(2)) {
            assertTrue(nodes.replaceOne(PREPARED, -1), "it is prepared");
            nodes.replaceOne(null, -1);
        }
    }

    /** One replacement after the other, each with a power loss at another one of the durable steps that were seen. */
    @Test
    @Timeout(900)
    void atEachDurableStep() throws Exception {
        try (var nodes = new Nodes(1)) {
            nodes.replaceOne(null, -1);
            var cut = new LinkedHashSet<String>();
            var missed = new HashMap<String, Integer>();
            missed.put(PREPARED, 3);
            for (String next; (next = nodes.seen.stream().filter(step -> !cut.contains(step)
                    && missed.getOrDefault(step, 0) < 3).findFirst().orElse(null)) != null; ) {
                if (nodes.replaceOne(next, -1)) {
                    cut.add(next);
                } else {
                    missed.merge(next, 1, Integer::sum);
                }
            }
            System.out.println("M2B-08 power lost at " + cut.size() + " steps: " + cut);
            missed.remove(PREPARED);
            assertEquals(Map.of(), missed, "steps that did not come again");
            for (String step : List.of("new range COPIED 1", "new range RAISED 1",
                    "staying host ENDED 1", "staying host ENDED 2", "staying range RAISED 1", "staying range RAISED 2",
                    "staying host LEFT 2", "staying host MOVED 1", "staying host FORGOTTEN 1")) {
                assertTrue(cut.contains(step), step + " is not one of " + cut);
            }
        }
    }

    /** At random moments, also a second time while the nodes come back. */
    @Test
    @Timeout(600)
    void atRandomMoments() throws Exception {
        long seed = Long.getLong("hisardb.test.all-nodes.seed", new Random().nextLong());
        long seconds = Long.getLong("hisardb.test.all-nodes.seconds", 90);
        System.out.println("M2B-08 seed " + seed);
        try (var nodes = new Nodes(seed)) {
            nodes.replaceOne(null, -1);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            int losses = 0;
            for (int round = 0; System.nanoTime() < until; round++) {
                losses += nodes.replaceOne(null, nodes.random.nextLong(nodes.tookMillis * 5 / 4 + 1)) ? 1 : 0;
            }
            System.out.println("M2B-08 " + losses + " replacements with a power loss at a random moment");
            assertTrue(losses > 0);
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

        private UUID group;
        private long number = 1;
        private int free = HostCluster.SPARE;
        private int gone = -1;
        private final Map<String, Integer> counts = new HashMap<>();
        private boolean recording;
        private String target;
        private CountDownLatch reached = new CountDownLatch(1);
        private CountDownLatch released = new CountDownLatch(1);

        Nodes(long seed) throws Exception {
            random = new Random(seed);
            for (int node = 0; node < NODES; node++) {
                Files.createDirectory(directory.resolve("host-" + node));
            }
            cluster = new HostCluster(directory, 2, HostCluster::installing, "m");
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
                for (int w = 0; w < WRITERS; w++) {
                    int writer = w;
                    writers.add(Thread.ofPlatform().daemon().start(() -> write(writer)));
                }
            } catch (Throwable failed) {
                close();
                throw failed;
            }
        }

        private void at(int host, String step) throws InterruptedException {
            CountDownLatch waits = null;
            synchronized (this) {
                if (!recording) {
                    return;
                }
                String who = (host == free ? "new " : host == gone ? "gone " : "staying ") + step + " ";
                String name = who + counts.merge(who, 1, Integer::sum);
                seen.add(name);
                if (name.equals(target)) {
                    // Nobody has learned of the step yet, and nobody will.
                    recording = false;
                    reached.countDown();
                    waits = released;
                }
            }
            if (waits != null) {
                waits.await();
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
                gone = voters.get(random.nextInt(voters.size()));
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
            int before = power;
            var known = new java.util.concurrent.atomic.AtomicReference<Succession>();
            var command = CompletableFuture.runAsync(() -> {
                try {
                    var answer = replace(ended);
                    synchronized (this) {
                        if (power == before) {
                            known.set(answer);
                        }
                    }
                } catch (Exception failed) {
                    throw new java.util.concurrent.CompletionException(failed);
                }
            }, runnable -> Thread.ofPlatform().daemon().start(runnable));
            boolean lost = false;
            if (step != null) {
                while (!lost && !command.isDone()) {
                    lost = reached.await(50, TimeUnit.MILLISECONDS);
                }
                // The last steps come after the answer.
                lost = lost || reached.await(8, TimeUnit.SECONDS);
            } else if (delay >= 0) {
                Thread.sleep(delay);
                lost = true;
            } else {
                command.get(LIMIT.toSeconds() + 10, TimeUnit.SECONDS);
                tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
                Thread.sleep(3_000);
            }
            synchronized (this) {
                recording = false;
            }
            if (lost) {
                losePower();
                try {
                    command.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException endedWithTheNode) {
                    // What it says means nothing any more.
                }
                powerOn();
                if (delay >= 0 && random.nextInt(3) == 0) {
                    long again = random.nextLong(3_000);
                    System.out.println("M2B-08   and again after " + again + " ms");
                    Thread.sleep(again);
                    losePower();
                    powerOn();
                }
            } else {
                command.get(LIMIT.toSeconds() + 10, TimeUnit.SECONDS);
            }
            var result = replace(ended);
            if (known.get() != null) {
                assertEquals(known.get(), result, what + ": the answer before the power loss holds");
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
            assertEquals(List.of(), cluster.processStops, what);
            System.out.println("M2B-08   done after " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began)
                    + " ms, " + acknowledgedNow().size() + " writes" + (known.get() != null ? ", answered before" : ""));
            return lost;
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
            for (int host = 0; host < NODES && power % 2 == 0; host++) {
                int before = power;
                try {
                    var node = cluster.node(host, A);
                    if (node == null) {
                        continue;
                    }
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
        private void losePower() throws Exception {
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

        private void powerOn() throws Exception {
            each(java.util.stream.IntStream.range(0, NODES).boxed().toList(), cluster::recover);
            synchronized (this) {
                power++;
            }
        }

        @Override
        public void close() throws Exception {
            stopped = true;
            released.countDown();
            for (var writer : writers) {
                writer.join();
            }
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
        try (var threads = Executors.newCachedThreadPool()) {
            var running = new ArrayList<Future<?>>();
            for (T target : targets) {
                assertNotNull(target);
                running.add(threads.submit(() -> {
                    action.on(target);
                    return null;
                }));
            }
            for (var one : running) {
                one.get(150, TimeUnit.SECONDS);
            }
        }
    }
}
