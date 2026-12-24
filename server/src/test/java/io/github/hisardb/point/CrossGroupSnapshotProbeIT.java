package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * M2-02: how often a common snapshot over several groups can be taken while they are written, by three protocols that
 * all pin every group and then send every group a second committed marker:
 *
 * <ul>
 *   <li>GROUP, the validated double collect: the attempt fails if any mutation of a group was applied between its two
 *       markers;
 *   <li>RANGE, the same, but only a mutation of a key inside the scan counts;
 *   <li>HOLD: from the first marker's apply on, the group answers no request until the second marker, or for at most
 *       {@link #HOLD}; the attempt fails only if a hold ended before its second marker.
 * </ul>
 *
 * NONE takes the pins and checks nothing: it shows that the check of the histories finds a broken snapshot. The probe
 * reads both markers' places and the mutations between them from the ordered apply, so it needs no change of the server.
 * Everything runs in one process, without a network between the coordinator and the leaders.
 */
class CrossGroupSnapshotProbeIT {
    private static final int GROUPS = 4;
    private static final long HOLD = TimeUnit.MILLISECONDS.toNanos(500);
    private static final long DEADLINE = TimeUnit.SECONDS.toNanos(5);
    private static final int ATTEMPTS = 2;
    private static final int SECONDS = Integer.getInteger("hisardb.probe.seconds", 5);
    private static final ByteString VALUE = ByteString.copyFrom(new byte[128]);

    enum Protocol { OFF, NONE, GROUP, RANGE, HOLD }

    /** What the ordered apply of one group shows, by log index, so that every voter tells the same. */
    private static final class Seen {
        final ConcurrentSkipListMap<Long, ByteString> mutations = new ConcurrentSkipListMap<>();
        final Map<ByteString, ConcurrentSkipListMap<Long, Long>> markers = new ConcurrentHashMap<>();
        final Map<ByteString, Hold> holds = new ConcurrentHashMap<>();
        /** How long replies waited for holds. */
        final ConcurrentLinkedQueue<Long> held = new ConcurrentLinkedQueue<>();
        volatile Protocol protocol = Protocol.OFF;

        void applied(long index, PointCommand command) {
            if (command instanceof PointCommand.Mutation mutation) {
                mutations.putIfAbsent(index, mutation.key());
            } else if (command instanceof PointCommand.ScanMarker marker) {
                var places = markers.computeIfAbsent(marker.scanId(), id -> new ConcurrentSkipListMap<>());
                synchronized (places) {
                    // Whichever voter applies the first marker first.
                    if (places.isEmpty() && protocol == Protocol.HOLD) {
                        holds.put(marker.scanId(), new Hold());
                    }
                    places.putIfAbsent(index, System.nanoTime());
                }
            }
        }

        /** A reply leaves only when every hold that began before it has ended. */
        <T> CompletableFuture<T> gate(CompletableFuture<T> reply) {
            return reply.thenCompose(result -> {
                CompletableFuture<?>[] active = holds.values().stream().map(hold -> hold.released)
                        .toArray(CompletableFuture[]::new);
                if (active.length == 0) {
                    return CompletableFuture.completedFuture(result);
                }
                long since = System.nanoTime();
                return CompletableFuture.allOf(active).thenApply(done -> {
                    held.add(System.nanoTime() - since);
                    return result;
                });
            });
        }
    }

    private static final class Hold {
        final CompletableFuture<Void> released = new CompletableFuture<Void>()
                .completeOnTimeout(null, HOLD, TimeUnit.NANOSECONDS);
    }

    private final Seen[] seen = new Seen[GROUPS];
    private final AtomicInteger ids = new AtomicInteger();
    private final long started = System.nanoTime();
    private final int[] leaders = new int[GROUPS];
    private HostCluster cluster;
    /** Runs between the two rounds of every attempt. */
    private volatile Step between = () -> {};
    /** The first request reaches each group after a random time of up to this. */
    private volatile long skewNanos;
    /** The time from the coordinator to a leader and back, half of it before each request and half after its answer. */
    private volatile long roundTripNanos;

    private <T> CompletableFuture<T> remote(long extraNanos, java.util.function.Supplier<CompletableFuture<T>> call) {
        long there = roundTripNanos / 2 + extraNanos;
        if (there + roundTripNanos == 0) {
            return call.get();
        }
        return CompletableFuture.supplyAsync(call, later(there)).thenCompose(answer -> answer)
                .thenApplyAsync(answer -> answer, later(roundTripNanos / 2));
    }

    /** Virtual threads: they sleep precisely enough for fractions of a millisecond. */
    private static java.util.concurrent.Executor later(long nanos) {
        return task -> Thread.ofVirtual().start(() -> {
            long until = System.nanoTime() + nanos;
            for (long left = nanos; left > 0; left = until - System.nanoTime()) {
                LockSupport.parkNanos(left);
            }
            task.run();
        });
    }

    interface Step {
        void run() throws Exception;
    }

    @TempDir
    Path directory;

    private static ByteString key(int group, String part, int i) {
        return ByteString.copyFromUtf8("g" + group + "-" + part + "-" + String.format("%04d", i));
    }

    /** The scan reads the keys {@code gN-a...} of each group it needs; {@code gN-z...} lie outside it. */
    private static ScanQuery query(int group) {
        return new ScanQuery(ByteString.copyFromUtf8("g" + group + "-a"), ByteString.copyFromUtf8("g" + group + "-b"), 1_024);
    }

    private CompletableFuture<PointResult> put(int group, ByteString key, ByteString value) {
        long now = PointFaultCluster.NOW + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        var command = new PointCommand.Put(key, value, cluster.incarnation,
                PointFaultCluster.uuidV7(now, ids.incrementAndGet()), now);
        return seen[group].gate(node(group).submit(command));
    }

    private CompletableFuture<PointResult> read(int group, ByteString key) {
        return seen[group].gate(node(group).submit(new PointCommand.Get(key)));
    }

    private RatisPointNode node(int group) {
        return cluster.node(leaders[group], group);
    }

    private void findLeaders() throws Exception {
        for (int g = 0; g < GROUPS; g++) {
            leaders[g] = cluster.awaitLeader(g, -1);
        }
    }

    /** One attempt's result: the views if it succeeded, or the reason. */
    private record Attempt(List<ScanRegistry.Captured> views, String reason, double window) {}

    private Attempt attempt(Protocol protocol, int[] groups, long until) throws Exception {
        for (int g : groups) {
            seen[g].protocol = protocol;
        }
        var nodes = Arrays.stream(groups).mapToObj(this::node).toList();
        var opening = new ArrayList<CompletableFuture<ScanRegistry.Captured>>();
        for (int i = 0; i < groups.length; i++) {
            var node = nodes.get(i);
            int group = groups[i];
            long skew = skewNanos == 0 ? 0 : java.util.concurrent.ThreadLocalRandom.current().nextLong(skewNanos);
            opening.add(node == null ? CompletableFuture.failedFuture(new IllegalStateException("no instance"))
                    : remote(skew, () -> node.openScan(query(group))));
        }
        var views = new ArrayList<ScanRegistry.Captured>();
        String reason = null;
        double window = 0;
        try {
            for (var one : opening) {
                views.add(one.get(Math.max(1, until - System.nanoTime()), TimeUnit.NANOSECONDS));
            }
            between.run();
            if (protocol != Protocol.NONE) {
                var verifying = new ArrayList<CompletableFuture<ScanRegistry.Captured>>();
                for (int i = 0; i < groups.length; i++) {
                    var node = nodes.get(i);
                    var view = views.get(i);
                    verifying.add(remote(0, () -> node.confirmScan(view)));
                }
                for (int i = 0; i < groups.length; i++) {
                    verifying.get(i).get(Math.max(1, until - System.nanoTime()), TimeUnit.NANOSECONDS);
                    var id = views.get(i).scanId();
                    var here = seen[groups[i]];
                    var places = here.markers.get(id);
                    window = Math.max(window, (places.lastEntry().getValue() - places.firstEntry().getValue()) / 1e6);
                    var changed = here.mutations.subMap(places.firstKey(), places.lastKey()).values();
                    if (protocol == Protocol.GROUP && !changed.isEmpty()) {
                        reason = "changed";
                    } else if (protocol == Protocol.RANGE && changed.stream().anyMatch(query(groups[i])::contains)) {
                        reason = "changed";
                    } else if (protocol == Protocol.HOLD && here.holds.get(id).released.isDone()) {
                        reason = "hold ended";
                    }
                }
            }
        } catch (java.util.concurrent.TimeoutException late) {
            reason = "deadline";
        } catch (java.util.concurrent.ExecutionException failed) {
            reason = "lost: " + failed.getCause().getClass().getSimpleName();
        }
        for (int i = 0; i < groups.length; i++) {
            // Also a view that arrives late.
            var here = seen[groups[i]];
            var one = opening.get(i);
            one.whenComplete((view, failure) -> {
                if (view != null) {
                    var hold = here.holds.remove(view.scanId());
                    if (hold != null) {
                        hold.released.complete(null);
                    }
                }
            });
        }
        if (reason != null) {
            release(groups, nodes, opening);
        }
        return new Attempt(reason == null ? views : null, reason, window);
    }

    private static void release(int[] groups, List<RatisPointNode> nodes,
            List<CompletableFuture<ScanRegistry.Captured>> opening) {
        for (int i = 0; i < groups.length; i++) {
            var node = nodes.get(i);
            opening.get(i).whenComplete((view, failure) -> {
                if (view != null) {
                    node.scans().release(view.scanId());
                }
            });
        }
    }

    private static final class Tally {
        final ConcurrentLinkedQueue<Long> writes = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<Long> reads = new ConcurrentLinkedQueue<>();
        final AtomicLong failedCalls = new AtomicLong();
        final List<Double> acquired = new ArrayList<>();
        final List<Double> windows = new ArrayList<>();
        final Map<String, Integer> reasons = new java.util.TreeMap<>();
        int scans;
        int attempts;
        int changed;
        int completed;
    }

    /** Writers per group: closed loops of {@code clients} each, or an open loop of {@code rate} writes a second. */
    private record Load(String name, int[] groups, String part, int clients, double rate, int[] scanned) {}

    private Tally run(Load load, Protocol protocol, int seed) throws Exception {
        return run(load, protocol, seed, 1);
    }

    private Tally run(Load load, Protocol protocol, int seed, int scanners) throws Exception {
        var tally = new Tally();
        var threads = new ArrayList<Thread>();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
        for (int g : load.groups()) {
            for (int c = 0; c < load.clients(); c++) {
                var random = new Random(seed * 1_000L + g * 100 + c);
                threads.add(Thread.ofVirtual().start(() -> {
                    while (System.nanoTime() < end) {
                        timed(put(g, key(g, load.part(), random.nextInt(1_000)), VALUE), tally.writes, tally).join();
                    }
                }));
            }
            if (load.rate() > 0) {
                var random = new Random(seed * 1_000L + g);
                threads.add(Thread.ofVirtual().start(() -> {
                    long next = System.nanoTime();
                    var open = new ArrayList<CompletableFuture<?>>();
                    while (next < end) {
                        next += (long) (-Math.log(1 - random.nextDouble()) / load.rate() * 1e9);
                        LockSupport.parkNanos(next - System.nanoTime());
                        open.add(timed(put(g, key(g, load.part(), random.nextInt(1_000)), VALUE), tally.writes, tally));
                    }
                    open.forEach(CompletableFuture::join);
                }));
            }
        }
        // One reader for each group.
        for (int group = 0; group < GROUPS; group++) {
            int g = group;
            var random = new Random(seed * 77L + g);
            threads.add(Thread.ofVirtual().start(() -> {
                while (System.nanoTime() < end) {
                    timed(read(g, key(g, "a", random.nextInt(1_000))), tally.reads, tally).join();
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
                }
            }));
        }
        Thread.sleep(300);
        for (int i = 0; protocol != Protocol.OFF && i < scanners; i++) {
            threads.add(Thread.ofPlatform().start(() -> {
                try {
                    while (System.nanoTime() < end) {
                        scan(protocol, load.scanned(), tally);
                    }
                } catch (Exception failed) {
                    failed.printStackTrace(System.out);
                }
            }));
        }
        for (var thread : threads) {
            thread.join();
        }
        return tally;
    }

    /** One scan of up to {@link #ATTEMPTS} attempts within one deadline. */
    private List<Map<ByteString, ByteString>> scan(Protocol protocol, int[] groups, Tally tally) throws Exception {
        long began = System.nanoTime();
        synchronized (tally) {
            tally.scans++;
        }
        for (int i = 0; i < ATTEMPTS; i++) {
            var attempt = attempt(protocol, groups, began + DEADLINE);
            synchronized (tally) {
                tally.attempts++;
                if (attempt.reason() == null) {
                    tally.completed++;
                    tally.acquired.add((System.nanoTime() - began) / 1e6);
                } else {
                    tally.reasons.merge(attempt.reason(), 1, Integer::sum);
                }
                if (attempt.window() > 0) {
                    tally.windows.add(attempt.window());
                }
            }
            if (attempt.reason() == null) {
                var rows = new ArrayList<Map<ByteString, ByteString>>();
                for (int g = 0; g < groups.length; g++) {
                    var registry = node(groups[g]).scans();
                    var id = attempt.views().get(g).scanId();
                    var group = new java.util.HashMap<ByteString, ByteString>();
                    try (var borrow = registry.borrow(id)) {
                        var iterator = borrow.values();
                        for (iterator.seek(key(groups[g], "a-chain", 0).toByteArray()); iterator.isValid()
                                && query(groups[g]).contains(ByteString.copyFrom(iterator.key())); iterator.next()) {
                            group.put(ByteString.copyFrom(iterator.key()), ByteString.copyFrom(iterator.value()));
                        }
                    }
                    rows.add(group);
                    registry.release(id);
                }
                return rows;
            }
            if (attempt.reason().startsWith("lost")) {
                findLeaders();
            }
        }
        return null;
    }

    private static <T> CompletableFuture<Object> timed(CompletableFuture<T> call, ConcurrentLinkedQueue<Long> into,
            Tally tally) {
        long began = System.nanoTime();
        return call.handle((result, failure) -> {
            if (failure == null) {
                into.add(System.nanoTime() - began);
            } else {
                tally.failedCalls.incrementAndGet();
            }
            return null;
        });
    }

    private static double at(List<Double> values, double quantile) {
        var sorted = values.stream().sorted().toList();
        return sorted.isEmpty() ? Double.NaN : sorted.get((int) Math.min(sorted.size() - 1, quantile * sorted.size()));
    }

    private static List<Double> millis(ConcurrentLinkedQueue<Long> nanos) {
        return nanos.stream().map(value -> value / 1e6).toList();
    }

    private void report(String load, Protocol protocol, Tally t) {
        var held = new ConcurrentLinkedQueue<Long>();
        for (var here : seen) {
            held.addAll(here.held);
            here.held.clear();
        }
        var writes = millis(t.writes);
        var reads = millis(t.reads);
        System.out.printf("CELL %-28s %-5s scans %4d failed %5.1f%% attempts-failed %5.1f%% window ms p50 %6.1f p99 %6.1f"
                        + " | acquire ms p50 %6.1f p99 %6.1f | writes/s %6.0f ms p50 %6.1f p99 %6.1f | get ms p50 %6.1f p99 %6.1f"
                        + " | held %d ms p50 %.1f p99 %.1f max %.1f | errors %d %s%n", load, protocol, t.scans,
                t.scans == 0 ? 0 : 100.0 * (t.scans - t.completed) / t.scans,
                t.attempts == 0 ? 0 : 100.0 * (t.attempts - t.completed) / t.attempts, at(t.windows, .5), at(t.windows, .99),
                at(t.acquired, .5), at(t.acquired, .99), writes.size() / (double) SECONDS, at(writes, .5), at(writes, .99),
                at(reads, .5), at(reads, .99), held.size(), at(millis(held), .5), at(millis(held), .99), at(millis(held), 1), t.failedCalls.get(), t.reasons);
    }

    private interface Body {
        void run() throws Exception;
    }

    private void withCluster(Body body) throws Exception {
        for (int g = 0; g < GROUPS; g++) {
            seen[g] = new Seen();
        }
        try (var made = new HostCluster(directory, GROUPS, properties -> {}, "g1", "g2", "g3")) {
            cluster = made;
            for (int g = 0; g < GROUPS; g++) {
                var here = seen[g];
                made.onApply(g, (term, index, command) -> here.applied(index, command));
            }
            made.startAll();
            for (int g = 0; g < GROUPS; g++) {
                made.lead(g, g % HostCluster.HOSTS);
            }
            findLeaders();
            body.run();
            // Late replies and sweeps first.
            Thread.sleep(1_000);
            int left = 0;
            long snapshots = 0;
            for (int h = 0; h < HostCluster.HOSTS; h++) {
                for (int g = 0; g < GROUPS; g++) {
                    left += made.node(h, g).scans().size();
                    snapshots += made.node(h, g).liveSnapshots();
                }
            }
            System.out.printf("LEFT views %d snapshots %d process stops %s%n", left, snapshots, made.processStops);
        }
    }

    @Test
    void loads() throws Exception {
        int[] all = {0, 1, 2, 3};
        int[] three = {0, 1, 2};
        int[] one = {0};
        var loads = new ArrayList<Load>();
        loads.add(new Load("idle", new int[0], "a", 0, 0, all));
        loads.add(new Load("other group, closed", new int[] {3}, "a", 16, 0, three));
        for (double rate : new double[] {10, 100}) {
            loads.add(new Load("outside range, " + (int) rate + "/s", all, "z", 0, rate, all));
        }
        loads.add(new Load("outside range, closed", all, "z", 16, 0, all));
        for (double rate : new double[] {1, 10, 100}) {
            loads.add(new Load("one hot, " + (int) rate + "/s", one, "a", 0, rate, all));
        }
        loads.add(new Load("one hot, closed", one, "a", 16, 0, all));
        for (double rate : new double[] {1, 10, 100}) {
            loads.add(new Load("all groups, " + (int) rate + "/s", all, "a", 0, rate, all));
        }
        loads.add(new Load("all groups, closed", all, "a", 16, 0, all));
        withCluster(() -> {
            run(loads.getLast(), Protocol.OFF, 99);
            int seed = 0;
            for (var load : loads) {
                seed++;
                for (var protocol : List.of(Protocol.OFF, Protocol.GROUP, Protocol.RANGE, Protocol.HOLD)) {
                    report(load.name(), protocol, run(load, protocol, seed));
                }
            }
        });
    }

    /** A coordinator 2 ms away, and eight scans at a time. */
    @Test
    void distance() throws Exception {
        int[] all = {0, 1, 2, 3};
        withCluster(() -> {
            var closed = new Load("all groups, closed", all, "a", 16, 0, all);
            run(closed, Protocol.OFF, 99);
            int seed = 50;
            for (var load : List.of(new Load("all groups, 10/s", all, "a", 0, 10, all),
                    new Load("all groups, 100/s", all, "a", 0, 100, all), closed)) {
                for (long trip : new long[] {0, 2}) {
                    for (int scanners : new int[] {1, 8}) {
                        roundTripNanos = TimeUnit.MILLISECONDS.toNanos(trip);
                        seed++;
                        for (var protocol : List.of(Protocol.RANGE, Protocol.HOLD)) {
                            report(load.name() + " " + trip + "ms x" + scanners, protocol,
                                    run(load, protocol, seed, scanners));
                        }
                    }
                }
            }
            roundTripNanos = 0;
        });
    }

    /**
     * Chains of writes that visit the groups in turn, each write only after the one before was acknowledged, or was seen
     * by a read. A snapshot must hold a prefix of every chain.
     */
    @Test
    void histories() throws Exception {
        int[] all = {0, 1, 2, 3};
        withCluster(() -> {
            // Without it the pins of all groups lie closer together than two writes of one chain.
            skewNanos = TimeUnit.MILLISECONDS.toNanos(20);
            for (var protocol : List.of(Protocol.NONE, Protocol.GROUP, Protocol.RANGE, Protocol.HOLD)) {
                var stop = new java.util.concurrent.atomic.AtomicBoolean();
                int chains = 6;
                var threads = new ArrayList<Thread>();
                var longest = new AtomicLong();
                for (int c = 0; c < chains; c++) {
                    int chain = c + protocol.ordinal() * 100;
                    boolean byRead = c % 2 == 1;
                    var random = new Random(chain);
                    threads.add(Thread.ofVirtual().start(() -> {
                        for (int n = 1; !stop.get(); n++) {
                            int g = (n + chain) % GROUPS;
                            var key = key(g, "a-chain", chain);
                            var value = ByteString.copyFromUtf8(Integer.toString(n));
                            var write = put(g, key, value);
                            if (byRead) {
                                while (!(read(g, key).join() instanceof PointResult.Found found
                                        && found.value().equals(value))) {
                                    Thread.onSpinWait();
                                }
                            } else {
                                write.join();
                            }
                            longest.accumulateAndGet(n, Math::max);
                            if (random.nextInt(4) == 0) {
                                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(random.nextInt(150)));
                            }
                        }
                    }));
                }
                var tally = new Tally();
                int broken = 0;
                int checked = 0;
                long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3L * SECONDS);
                while (System.nanoTime() < end) {
                    var rows = scan(protocol, all, tally);
                    if (rows == null) {
                        continue;
                    }
                    checked++;
                    boolean bad = false;
                    for (int c = 0; c < chains; c++) {
                        int chain = c + protocol.ordinal() * 100;
                        int[] last = new int[GROUPS];
                        for (int g = 0; g < GROUPS; g++) {
                            var value = rows.get(g).get(key(g, "a-chain", chain));
                            last[g] = value == null ? 0 : Integer.parseInt(value.toStringUtf8());
                        }
                        int top = Arrays.stream(last).max().orElse(0);
                        for (int n = Math.max(1, top - GROUPS + 1); n <= top; n++) {
                            // Every write up to the newest one must be in it.
                            bad |= last[(n + chain) % GROUPS] < n;
                        }
                    }
                    broken += bad ? 1 : 0;
                }
                stop.set(true);
                for (var thread : threads) {
                    thread.join();
                }
                System.out.printf("HISTORY %-5s snapshots %d broken %d; scans %d failed %.1f%%, longest chain %d %s%n", protocol,
                        checked, broken, tally.scans, 100.0 * (tally.scans - tally.completed) / tally.scans, longest.get(),
                        tally.reasons);
            }
        });
    }

    /** One committed change between the rounds of every attempt, and a leader cut off between them. */
    @Test
    void faults() throws Exception {
        int[] all = {0, 1, 2, 3};
        withCluster(() -> {
            for (var protocol : List.of(Protocol.GROUP, Protocol.RANGE, Protocol.HOLD)) {
                var tally = new Tally();
                between = () -> {
                    int before = seen[1].mutations.size();
                    put(1, key(1, "a", 1), VALUE);
                    while (seen[1].mutations.size() == before) {
                        Thread.sleep(1);
                    }
                };
                for (int i = 0; i < 20; i++) {
                    scan(protocol, all, tally);
                }
                between = () -> {};
                System.out.printf("FORCED %-5s scans %d completed %d attempts %d %s%n", protocol, tally.scans,
                        tally.completed, tally.attempts, tally.reasons);
                var lost = new Tally();
                var took = new ArrayList<Double>();
                var others = new ConcurrentLinkedQueue<Long>();
                for (int i = 0; i < 4; i++) {
                    // Each of the other groups of the scan has one writer, which goes on after every answer. It writes
                    // outside the scan, so that no protocol sees a change.
                    var stop = new java.util.concurrent.atomic.AtomicBoolean();
                    var writers = new ArrayList<Thread>();
                    for (int group : new int[] {0, 1, 3}) {
                        writers.add(Thread.ofPlatform().start(() -> {
                            for (int n = 0; !stop.get(); n++) {
                                long asked = System.nanoTime();
                                try {
                                    put(group, key(group, "z", n % 100), VALUE).get(10, TimeUnit.SECONDS);
                                    others.add(System.nanoTime() - asked);
                                } catch (Exception failed) {
                                    System.out.println("  a write of group " + group + " failed: " + failed);
                                }
                            }
                        }));
                    }
                    int cut = leaders[2];
                    var once = new java.util.concurrent.atomic.AtomicBoolean();
                    between = () -> {
                        if (once.compareAndSet(false, true)) {
                            cluster.isolate(cut, 2);
                        }
                    };
                    long began = System.nanoTime();
                    boolean done = scan(protocol, all, lost) != null;
                    took.add((System.nanoTime() - began) / 1e6);
                    stop.set(true);
                    for (var writer : writers) {
                        writer.join();
                    }
                    between = () -> {};
                    cluster.heal(cut, 2);
                    findLeaders();
                    System.out.printf("  leader cut off: %s after %.0f ms%n", done ? "completed" : "failed", took.getLast());
                }
                System.out.printf("FAILOVER %-5s scans %d completed %d attempts %d %s%n", protocol, lost.scans,
                        lost.completed, lost.attempts, lost.reasons);
                var waits = millis(others);
                System.out.printf("OTHERS %-5s writes %d ms p50 %.1f p99 %.1f max %.1f, longer than 100 ms: %d%n", protocol,
                        waits.size(), at(waits, .5), at(waits, .99), at(waits, 1),
                        waits.stream().filter(ms -> ms > 100).count());
            }
        });
    }
}
