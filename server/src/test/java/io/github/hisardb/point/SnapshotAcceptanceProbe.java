package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.ScanPart;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * The acceptance measurement of ADR 0013 (M2-02e): the clients in this process, and one
 * {@link SnapshotAcceptanceNode} process for each node. {@code scripts/research/snapshot_acceptance.sh} gives every
 * node a network and a disk of its own and runs it; {@code scripts/research/snapshot_acceptance.py} compares the output
 * with the limits of the ADR.
 *
 * <p>{@code SnapshotAcceptanceProbe WORK MODE SECONDS} with MODE {@code load}, {@code faults} or {@code two}. WORK has a
 * directory {@code node-N} for each node. Every result is a line {@code CELL} or {@code FAULT} with JSON.
 *
 * <p>Requests are sent at fixed times and measured from the time at which they were due, so a request that waits for an
 * earlier one counts with its whole wait.
 */
public final class SnapshotAcceptanceProbe {
    private static final int NODES = Integer.getInteger("hisardb.acceptance.nodes", 3);
    private static final int GROUPS = 12;
    /** Puts the command that follows into the network of node %d. Empty: all nodes share the network of this process. */
    private static final String PREFIX = System.getProperty("hisardb.acceptance.prefix", "");
    /** The same as root, for the packet filter of a node. */
    private static final String ROOT_PREFIX = System.getProperty("hisardb.acceptance.root-prefix", "");
    /** Copied into every result: the delay of the network, the machine. */
    private static final String LABELS = System.getProperty("hisardb.acceptance.labels", "");
    private static final int KEYS = 200;
    private static final int PAGE = 100;
    private static final int PUT_RATE = 100;
    private static final int GET_RATE = 20;
    /** Scans a second over all nodes: a third over all groups, a third over 4 neighbors, a third inside one group. */
    private static final int SCAN_RATE = 30;
    /** For each group, when the writers do not pause. */
    private static final int WRITERS = 8;
    private static final long SAMPLE_MILLIS = 200;
    private static final long WINDOW_NANOS = TimeUnit.SECONDS.toNanos(10);

    private final Path work;
    private final int seconds;
    private final List<String> addresses = IntStream.range(0, NODES).mapToObj(node -> "127.0.0.1:" + (20_000 + 1_000 * node))
            .toList();
    private final KeyspaceMap map;
    private final Path mapFile;
    private final Node[] nodes = new Node[NODES];
    private final AtomicInteger[] leaders = IntStream.range(0, GROUPS).mapToObj(g -> new AtomicInteger(g % NODES))
            .toArray(AtomicInteger[]::new);
    private final ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicInteger mutations = new AtomicInteger();
    private final ConcurrentLinkedQueue<Stall> stalls = new ConcurrentLinkedQueue<>();
    private volatile byte[] value = new byte[128];

    private record Stall(long at, String process, long late, long collected) {
        /** The process collected garbage for most of that time. Otherwise the machine is the likely cause. */
        boolean own() {
            return 2 * collected >= late;
        }
    }

    private SnapshotAcceptanceProbe(Path work, int seconds) throws Exception {
        this.work = work;
        this.seconds = seconds;
        new Random(1).nextBytes(value);
        var ranges = new ArrayList<KeyspaceMap.Range>();
        for (int g = 0; g < GROUPS; g++) {
            int first = g;
            ranges.add(new KeyspaceMap.Range(g == 0 ? ByteString.EMPTY : letter(g), g == GROUPS - 1 ? null : letter(g + 1),
                    UUID.randomUUID(), IntStream.range(0, 3).mapToObj(i -> name((first + i) % NODES)).toList(),
                    name(g % NODES)));
        }
        map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, ranges);
        mapFile = Files.writeString(work.resolve("map.yaml"), PlacementProcesses.yaml(map));
    }

    private static String name(int node) {
        return "node-" + node;
    }

    private static ByteString letter(int group) {
        return ByteString.copyFromUtf8(String.valueOf((char) ('a' + group)));
    }

    private static ByteString key(int group, int number) {
        return ByteString.copyFromUtf8("%c%04d".formatted('a' + group, number));
    }

    private String id(int group) {
        return map.ranges().get(group).groupId().toString();
    }

    public static void main(String[] arguments) throws Exception {
        int exit = 0;
        var probe = new SnapshotAcceptanceProbe(Path.of(arguments[0]), Integer.parseInt(arguments[2]));
        try {
            SnapshotAcceptanceNode.watchStalls((late, collected) ->
                    probe.stalls.add(new Stall(System.nanoTime(), "clients", late, collected)));
            probe.prepare();
            switch (arguments[1]) {
                case "load" -> probe.load();
                case "faults" -> probe.faults();
                case "two" -> probe.two();
                case "heap" -> probe.heap();
                case "memory" -> probe.memory();
                case "large" -> probe.large();
                default -> throw new IllegalArgumentException(arguments[1]);
            }
        } catch (Throwable failed) {
            failed.printStackTrace();
            exit = 1;
        }
        for (var node : probe.nodes) {
            if (node != null) {
                node.kill();
            }
        }
        System.out.flush();
        Runtime.getRuntime().halt(exit);
    }

    /** Latencies in steps of 2%. */
    private static final class Times {
        private static final double STEP = Math.log(1.02);
        private final AtomicLongArray counts = new AtomicLongArray(1_100);
        private final AtomicLong longest = new AtomicLong();

        void add(long nanos) {
            double micros = Math.max(1, nanos / 1_000.0);
            counts.incrementAndGet((int) Math.min(counts.length() - 1, Math.log(micros) / STEP));
            longest.accumulateAndGet(nanos, Math::max);
        }

        long count() {
            return IntStream.range(0, counts.length()).mapToLong(counts::get).sum();
        }

        /** In milliseconds. */
        double at(double share) {
            long left = (long) Math.ceil(count() * share);
            for (int i = 0; i < counts.length(); i++) {
                left -= counts.get(i);
                if (left <= 0 && counts.get(i) > 0) {
                    return Math.min(Math.exp((i + 1) * STEP) / 1_000, longest.get() / 1e6);
                }
            }
            return -1;
        }

        Map<String, Object> summary() {
            var all = new LinkedHashMap<String, Object>();
            all.put("n", count());
            all.put("p50", at(0.5));
            all.put("p99", at(0.99));
            all.put("p999", at(0.999));
            all.put("max", longest.get() / 1e6);
            return all;
        }
    }

    private static String json(Object value) {
        return switch (value) {
            case Map<?, ?> all -> all.entrySet().stream().map(entry -> "\"" + entry.getKey() + "\":" + json(entry.getValue()))
                    .collect(Collectors.joining(",", "{", "}"));
            case List<?> all -> all.stream().map(SnapshotAcceptanceProbe::json).collect(Collectors.joining(",", "[", "]"));
            case Double number -> String.format(java.util.Locale.ROOT, "%.2f", number);
            case Number number -> number.toString();
            case Boolean yes -> yes.toString();
            default -> "\"" + value.toString().replace('"', '\'').replace('\\', '/') + "\"";
        };
    }

    private static Map<String, Object> labels() {
        var all = new LinkedHashMap<String, Object>();
        for (String label : LABELS.split(",")) {
            if (!label.isBlank()) {
                all.put(label.substring(0, label.indexOf('=')), label.substring(label.indexOf('=') + 1));
            }
        }
        all.put("nodes", NODES);
        return all;
    }

    // Nodes

    private final class Node {
        final int number;
        final Process process;
        final ManagedChannel channel;
        final PointServiceGrpc.PointServiceBlockingStub stub;
        private final BlockingQueue<String> answers = new LinkedBlockingQueue<>();
        private final long pid;

        Node(int number) throws Exception {
            this.number = number;
            var command = new ArrayList<String>();
            if (!PREFIX.isEmpty()) {
                command.addAll(List.of(PREFIX.formatted(number).split(" ")));
            }
            command.addAll(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "--enable-native-access=ALL-UNNAMED"));
            command.addAll(List.of(System.getProperty("hisardb.acceptance.node-options", "-Xmx1g").split(" ")));
            command.add("-Xlog:gc*:file=" + work.resolve("gc-" + number + ".log") + "::filecount=0");
            command.addAll(List.of("-cp", System.getProperty("java.class.path"), SnapshotAcceptanceNode.class.getName(),
                    work.resolve("node-" + number).resolve("data").toString(), mapFile.toString(),
                    HexFormat.of().formatHex(map.digest().toByteArray()), name(number), "18000"));
            for (int other = 0; other < NODES; other++) {
                command.add(name(other) + "=" + addresses.get(other));
            }
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
            Thread.ofPlatform().daemon().start(this::read);
            String[] ready = answer(120).split(" ");
            pid = Long.parseLong(ready[1]);
            channel = NettyChannelBuilder.forAddress("127.0.0.1", Integer.parseInt(ready[0])).usePlaintext()
                    .disableRetry().build();
            stub = PointServiceGrpc.newBlockingStub(channel);
        }

        private void read() {
            Path console = work.resolve("console-" + number + ".log");
            try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
                    var out = Files.newBufferedWriter(console, java.nio.file.StandardOpenOption.CREATE,
                            java.nio.file.StandardOpenOption.APPEND)) {
                for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                    if (line.startsWith(SnapshotAcceptanceNode.ANSWER)) {
                        answers.add(line.substring(2));
                    } else if (line.startsWith(SnapshotAcceptanceNode.STALL)) {
                        String[] words = line.substring(2).split(" ");
                        stalls.add(new Stall(System.nanoTime(), name(number), Long.parseLong(words[0]),
                                Long.parseLong(words[1])));
                    } else {
                        out.write(line);
                        out.newLine();
                        out.flush();
                    }
                }
            } catch (IOException ended) {
                // The process was killed.
            }
        }

        private String answer(int limit) throws Exception {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(limit);
            while (System.nanoTime() < until) {
                String line = answers.poll(20, TimeUnit.MILLISECONDS);
                if (line != null) {
                    return line;
                }
                if (!process.isAlive()) {
                    break;
                }
            }
            throw new IOException(name(number) + " did not answer");
        }

        synchronized String ask(String command) throws Exception {
            process.getOutputStream().write((command + "\n").getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
            return answer(20);
        }

        /** The process can be the child of the programs that gave it a network. */
        void kill() throws Exception {
            if (process.isAlive()) {
                new ProcessBuilder("kill", "-9", Long.toString(pid)).inheritIO().start().waitFor();
                process.waitFor(20, TimeUnit.SECONDS);
            }
            channel.shutdownNow();
        }
    }

    private void start(int... which) throws Exception {
        var starting = new ArrayList<java.util.concurrent.Future<Node>>();
        for (int node : which) {
            starting.add(requests.submit(() -> new Node(node)));
        }
        for (var node : starting) {
            var started = node.get();
            nodes[started.number] = started;
        }
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void until(int limit, String what, Condition condition) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(limit);
        while (!holds(condition)) {
            if (System.nanoTime() > until) {
                throw new AssertionError("Not in " + limit + " s: " + what);
            }
            Thread.sleep(50);
        }
    }

    private static boolean holds(Condition condition) {
        try {
            return condition.holds();
        } catch (Exception restarting) {
            return false;
        }
    }

    /** The node that leads each group in its highest term, or -1, as the nodes that can be asked say. */
    private int[] leading(int without) {
        var found = new int[GROUPS];
        var terms = new long[GROUPS];
        Arrays.fill(found, -1);
        for (var node : nodes) {
            if (node == null || node.number == without) {
                continue;
            }
            try {
                var states = words(node.ask("state"));
                for (int g = 0; g < GROUPS; g++) {
                    long[] state = states.get(id(g));
                    if (state != null && state[1] >= terms[g]) {
                        if (state[1] > terms[g] || state[0] == 1) {
                            found[g] = state[0] == 1 ? node.number : -1;
                        }
                        terms[g] = state[1];
                    }
                }
            } catch (Exception gone) {
                // Leads nothing.
            }
        }
        return found;
    }

    private static Map<String, long[]> words(String answer) {
        var all = new HashMap<String, long[]>();
        for (String word : answer.split(" ")) {
            int at = word.indexOf('=');
            if (at > 0) {
                all.put(word.substring(0, at), Arrays.stream(word.substring(at + 1).split(",")).mapToLong(Long::parseLong)
                        .toArray());
            }
        }
        return all;
    }

    private void awaitPreferred() throws Exception {
        long began = System.nanoTime();
        try {
            until(300, "every group is led by its preferred node", () -> {
                var leading = leading(-1);
                return IntStream.range(0, GROUPS).allMatch(g -> leading[g] == g % NODES);
            });
        } finally {
            System.out.println("PREFERRED after " + (System.nanoTime() - began) / 1_000_000 + " ms: "
                    + Arrays.toString(leading(-1)));
        }
        IntStream.range(0, GROUPS).forEach(g -> leaders[g].set(g % NODES));
    }

    /** Starts the cluster, writes every key once and lets it run warm. */
    private void prepare() throws Exception {
        start(IntStream.range(0, NODES).toArray());
        for (int g = 0; g < GROUPS; g++) {
            int group = g;
            until(120, "group " + g + " is bootstrapped", () -> {
                int leader = leading(-1)[group];
                return leader >= 0 && nodes[leader].ask("bootstrap " + id(group)).equals("ok");
            });
        }
        awaitPreferred();
        var clients = new Clients();
        for (int g = 0; g < GROUPS; g++) {
            for (int k = 0; k < KEYS; k++) {
                int group = g;
                int number = k;
                requests.execute(() -> clients.put(group, number, System.nanoTime()));
            }
        }
        until(60, "every key is written", () -> clients.puts.count() == GROUPS * KEYS);
        // The JVMs compile and the caches fill.
        double rate = 0;
        for (int i = 0; i < 12; i++) {
            double next = measure(new Setting("warm", -1, all(), 20), false).puts.count() / 20.0;
            System.out.printf("WARM %.0f puts/s%n", next);
            if (i >= 3 && next < 1.05 * rate) {
                break;
            }
            rate = Math.max(rate, next);
        }
    }

    private static int[] all() {
        return IntStream.range(0, NODES).toArray();
    }

    // Clients

    /** Puts, gets and scans of one cell and what they measure. */
    private final class Clients {
        final Times puts = new Times();
        final Times gets = new Times();
        /** The time to a snapshot of several groups and of one. */
        final Times wide = new Times();
        final Times single = new Times();
        final Map<Integer, Times> wideOf = new ConcurrentHashMap<>();
        final LongAdder wideFailed = new LongAdder();
        final LongAdder singleFailed = new LongAdder();
        final LongAdder pages = new LongAdder();
        final LongAdder pagesAgain = new LongAdder();
        final LongAdder closesFailed = new LongAdder();
        final Map<String, LongAdder> pagesFailed = new ConcurrentHashMap<>();
        final Map<String, LongAdder> failures = new ConcurrentHashMap<>();
        final LongAdder lostRequests = new LongAdder();
        final AtomicInteger inFlight = new AtomicInteger();
        /** Of a snapshot of several groups: when it was asked for, when it was there or failed, and at which node. */
        final ConcurrentLinkedQueue<long[]> opened = new ConcurrentLinkedQueue<>();
        /** The longest puts: when they were due in the cell, their time, both in milliseconds, and their group. */
        final ConcurrentLinkedQueue<long[]> slowest = new ConcurrentLinkedQueue<>();
        final long began = System.nanoTime();
        /** Only writes of this group are measured in {@link #slowPuts}. */
        volatile int slowGroup = -1;
        final Times slowPuts = new Times();
        volatile boolean ended;

        private void failed(Map<String, LongAdder> into, StatusRuntimeException answer) {
            String reason = answer.getTrailers() == null ? null
                    : answer.getTrailers().get(PointRpcService.REJECTION_REASON);
            into.computeIfAbsent(answer.getStatus().getCode() + (reason == null ? "" : ":" + reason),
                    any -> new LongAdder()).increment();
        }

        private void lead(int group, int node, StatusRuntimeException answer) {
            String hint = answer.getTrailers() == null ? null
                    : answer.getTrailers().get(PointRpcService.LEADER_HINT);
            var voters = map.ranges().get(group).voters();
            String next = hint != null ? hint : voters.get((voters.indexOf(name(node)) + 1) % voters.size());
            leaders[group].compareAndSet(node, Integer.parseInt(next.substring(5)));
        }

        private interface Request {
            void to(PointServiceGrpc.PointServiceBlockingStub stub);
        }

        private boolean atLeader(int group, Request request) {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            // Longer pauses with each failure. Thousands of waiting writes that all ask again at once would keep the
            // nodes busy with nothing else.
            for (int pause = 20; System.nanoTime() < until && !ended; pause = Math.min(320, 2 * pause)) {
                int node = leaders[group].get();
                try {
                    request.to(nodes[node].stub.withDeadlineAfter(1, TimeUnit.SECONDS));
                    return true;
                } catch (StatusRuntimeException answer) {
                    failed(failures, answer);
                    lead(group, node, answer);
                    pause(pause / 2 + ThreadLocalRandom.current().nextInt(pause));
                }
            }
            if (!ended) {
                lostRequests.increment();
            }
            return false;
        }

        void put(int group, int number, long due) {
            var request = PutRequest.newBuilder().setKey(key(group, number)).setClusterIncarnation(map.incarnation())
                    .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), mutations.incrementAndGet()))
                    .setValue(ByteString.copyFrom(value)).build();
            if (atLeader(group, stub -> stub.put(request))) {
                long took = System.nanoTime() - due;
                (group == slowGroup ? slowPuts : puts).add(took);
                if (took > 250_000_000) {
                    slowest.add(new long[] {(due - began) / 1_000_000, took / 1_000_000, group});
                }
            }
        }

        void get(int group, int number, long due) {
            var request = GetRequest.newBuilder().setKey(key(group, number)).build();
            if (atLeader(group, stub -> stub.get(request)) && group != slowGroup) {
                gets.add(System.nanoTime() - due);
            }
        }

        /** Opens a snapshot of the groups from {@code from} to before {@code to} and reads it to its end. */
        void scan(int node, int from, int to, long due) {
            var start = ScanStart.newBuilder().setLimit(PAGE);
            if (from > 0) {
                start.setLower(letter(from));
            }
            if (to < GROUPS) {
                start.setUpper(letter(to));
            }
            boolean several = to - from > 1;
            List<ScanPart> parts;
            try {
                parts = nodes[node].stub.withDeadlineAfter(6, TimeUnit.SECONDS)
                        .openScan(OpenScanRequest.newBuilder().setStart(start).build()).getPartsList();
            } catch (StatusRuntimeException answer) {
                failed(failures, answer);
                (several ? wideFailed : singleFailed).increment();
                if (several) {
                    opened.add(new long[] {due, System.nanoTime(), 0, node, to - from});
                }
                return;
            }
            long there = System.nanoTime();
            (several ? wide : single).add(there - due);
            if (several) {
                wideOf.computeIfAbsent(node, any -> new Times()).add(there - due);
                opened.add(new long[] {due, there, 1, node, to - from});
            }
            for (var part : parts) {
                var holder = nodes[Integer.parseInt(part.getNode().substring(5))].stub;
                try {
                    for (var token = part.getToken(); token != null;) {
                        var page = page(holder, token);
                        pages.increment();
                        token = page.hasContinuation() ? page.getContinuation() : null;
                    }
                } catch (StatusRuntimeException answer) {
                    failed(pagesFailed, answer);
                    break;
                }
            }
            var closing = new ArrayList<com.google.common.util.concurrent.ListenableFuture<?>>();
            for (var part : parts) {
                closing.add(PointServiceGrpc.newFutureStub(nodes[Integer.parseInt(part.getNode().substring(5))].channel)
                        .withDeadlineAfter(5, TimeUnit.SECONDS)
                        .closeScan(CloseScanRequest.newBuilder().setContinuation(part.getToken()).build()));
            }
            for (var close : closing) {
                try {
                    close.get();
                } catch (Exception lost) {
                    closesFailed.increment();
                }
            }
        }

        /** A group serves only a few pages at once. The client tries again then, as the documentation says. */
        private ScanResponse page(PointServiceGrpc.PointServiceBlockingStub holder, ByteString token) {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (true) {
                try {
                    return holder.withDeadlineAfter(5, TimeUnit.SECONDS)
                            .scan(ScanRequest.newBuilder().setContinuation(token).build());
                } catch (StatusRuntimeException answer) {
                    if (answer.getStatus().getCode() != Status.Code.RESOURCE_EXHAUSTED || System.nanoTime() > until) {
                        throw answer;
                    }
                    pagesAgain.increment();
                    pause(10 + ThreadLocalRandom.current().nextInt(20));
                }
            }
        }

        /** Sends a request at each of its times, whatever happened to the ones before. */
        private void paced(double rate, java.util.function.LongConsumer request) {
            Thread.ofPlatform().daemon().start(() -> {
                long step = (long) (1e9 / rate);
                long due = System.nanoTime() + ThreadLocalRandom.current().nextLong(step);
                while (!ended) {
                    long wait = due - System.nanoTime();
                    if (wait > 0) {
                        java.util.concurrent.locks.LockSupport.parkNanos(wait);
                        continue;
                    }
                    long at = due;
                    inFlight.incrementAndGet();
                    requests.execute(() -> {
                        try {
                            request.accept(at);
                        } finally {
                            inFlight.decrementAndGet();
                        }
                    });
                    // Random gaps with this mean, so that requests do not come in step with the rounds.
                    due += (long) (-Math.log(1 - ThreadLocalRandom.current().nextDouble()) * step);
                }
            });
        }

        void start(Setting setting) {
            if (setting.puts() < 0) {
                for (int g = 0; g < GROUPS; g++) {
                    for (int w = 0; w < WRITERS; w++) {
                        int group = g;
                        inFlight.incrementAndGet();
                        requests.execute(() -> {
                            while (!ended) {
                                put(group, ThreadLocalRandom.current().nextInt(KEYS), System.nanoTime());
                            }
                            inFlight.decrementAndGet();
                        });
                    }
                }
            } else if (setting.puts() > 0) {
                paced(setting.puts() * GROUPS, due -> put(ThreadLocalRandom.current().nextInt(GROUPS),
                        ThreadLocalRandom.current().nextInt(KEYS), due));
            }
            if (setting.puts() != 0) {
                paced(GET_RATE * GROUPS, due -> get(ThreadLocalRandom.current().nextInt(GROUPS),
                        ThreadLocalRandom.current().nextInt(KEYS), due));
            }
            if (setting.scanNodes().length > 0) {
                paced(setting.scans(), due -> {
                    var random = ThreadLocalRandom.current();
                    int node = setting.scanNodes()[random.nextInt(setting.scanNodes().length)];
                    int from = random.nextInt(GROUPS - 3);
                    switch (random.nextInt(3)) {
                        case 0 -> scan(node, 0, GROUPS, due);
                        case 1 -> scan(node, from, from + 4, due);
                        default -> {
                            int group = random.nextInt(GROUPS);
                            scan(node, group, group + 1, due);
                        }
                    }
                });
            }
        }

        void stop() throws Exception {
            ended = true;
            until(30, "the last requests end", () -> inFlight.get() == 0);
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** {@code puts}: for each group and second, or less than 0 for writers without a pause. */
    private record Setting(String name, double puts, int[] scanNodes, int seconds, int scans) {
        Setting(String name, double puts, int[] scanNodes, int seconds) {
            this(name, puts, scanNodes, seconds, SCAN_RATE);
        }
    }

    // What the nodes count

    /** The counters of the holds of every node, over time. */
    private final class Holds {
        /** For each node and group: time, holds, limit reached, answers, nanoseconds. */
        final Map<String, List<long[]>> samples = new TreeMap<>();

        synchronized void sample() {
            for (var node : nodes) {
                try {
                    long now = System.nanoTime();
                    words(node.ask("holds")).forEach((group, counts) -> {
                        var series = samples.computeIfAbsent(node.number + " " + group, any -> new ArrayList<>());
                        if (!series.isEmpty() && series.getLast()[1] > counts[0]) {
                            series.clear(); // The node has started again.
                        }
                        series.add(new long[] {now, counts[0], counts[1], counts[2], counts[3]});
                    });
                } catch (Exception gone) {
                    // Killed or cut off.
                }
            }
        }

        private long grown(int field) {
            return samples.values().stream().mapToLong(series -> series.getLast()[field] - series.getFirst()[field]).sum();
        }

        /** The largest share of any 10 seconds, without 300 ms for a hold that began before them. */
        double share() {
            double most = 0;
            for (var series : samples.values()) {
                int from = 0;
                for (int to = 0; to < series.size(); to++) {
                    while (from + 1 < to && series.get(to)[0] - series.get(from + 1)[0] >= WINDOW_NANOS) {
                        from++;
                    }
                    long window = series.get(to)[0] - series.get(from)[0];
                    if (window >= WINDOW_NANOS) {
                        most = Math.max(most, (series.get(to)[4] - series.get(from)[4] - 300e6) / window);
                    }
                }
            }
            return most;
        }

        /** How many holds of a single group took at least 100 ms, for the group with the most. */
        int longHolds() {
            int most = 0;
            for (var series : samples.values()) {
                int count = 0;
                for (int i = 1; i < series.size(); i++) {
                    long holds = series.get(i)[1] - series.get(i - 1)[1];
                    if (holds > 0 && (series.get(i)[4] - series.get(i - 1)[4]) / holds >= 100_000_000) {
                        count++;
                    }
                }
                most = Math.max(most, count);
            }
            return most;
        }
    }

    private long[] waits() {
        var sum = new long[AnswerHold.WAIT_STEPS];
        for (var node : nodes) {
            try {
                long[] own = Arrays.stream(node.ask("waits").split(",")).mapToLong(Long::parseLong).toArray();
                Arrays.setAll(sum, i -> sum[i] + own[i]);
            } catch (Exception gone) {
                // Killed or cut off.
            }
        }
        return sum;
    }

    private List<Object> coordinators() {
        var all = new ArrayList<>();
        for (var node : nodes) {
            try {
                all.add(Arrays.stream(node.ask("coordinator").split(",")).<Object>map(Long::parseLong).toList());
            } catch (Exception gone) {
                all.add(List.of(0L, 0L, 0L, 0L, 0L, 0L, 0L));
            }
        }
        return all;
    }

    private static Map<String, Object> counts(Map<String, LongAdder> all) {
        var sorted = new TreeMap<String, Object>();
        all.forEach((name, count) -> sorted.put(name, count.sum()));
        return sorted;
    }

    private long terms() throws Exception {
        long sum = 0;
        for (var node : nodes) {
            sum += words(node.ask("state")).values().stream().mapToLong(state -> state[1]).sum();
        }
        return sum;
    }

    /** The time of all processors since the start: user, nice, system, idle, waiting for a disk, interrupts, stolen. */
    private static long[] cpu() throws IOException {
        Path stat = Path.of("/proc/stat");
        if (!Files.exists(stat)) {
            return new long[8];
        }
        String[] words = Files.readAllLines(stat).getFirst().split(" +");
        return IntStream.range(0, 8).mapToLong(i -> Long.parseLong(words[i + 1])).toArray();
    }

    /** In percent of all processors: busy, waiting for a disk, taken by other machines. */
    private static List<Object> cpu(long[] before, long[] after) {
        double all = Math.max(1, IntStream.range(0, 8).mapToLong(i -> after[i] - before[i]).sum());
        double idle = after[3] - before[3];
        double disk = after[4] - before[4];
        double stolen = after[7] - before[7];
        return List.of(100 * (all - idle - disk - stolen) / all, 100 * disk / all, 100 * stolen / all);
    }

    /** Runs the clients for a while. Repeats the cell when the machine stood still, up to three times in all. */
    private Clients measure(Setting setting, boolean report) throws Exception {
        for (int run = 1;; run++) {
            var clients = new Clients();
            clients.slowGroup = setting.name().equals("two/slow") ? 5 : -1;
            var holds = new Holds();
            stalls.clear();
            long terms = terms();
            long[] before = waits();
            var coordinatorsBefore = coordinators();
            long[] cpuBefore = cpu();
            clients.start(setting);
            long began = System.nanoTime();
            while (System.nanoTime() - began < TimeUnit.SECONDS.toNanos(setting.seconds())) {
                holds.sample();
                Thread.sleep(SAMPLE_MILLIS);
            }
            long puts = clients.puts.count();
            long[] cpuAfter = cpu();
            double elapsed = (System.nanoTime() - began) / 1e9;
            clients.stop();
            if (!report) {
                return clients;
            }
            var seen = List.copyOf(stalls);
            boolean valid = seen.stream().allMatch(Stall::own);
            var result = labels();
            result.put("cell", setting.name());
            result.put("run", run);
            result.put("valid", valid);
            result.put("scan_nodes", setting.scanNodes().length);
            result.put("puts_per_s", puts / elapsed);
            result.put("put", clients.puts.summary());
            result.put("get", clients.gets.summary());
            result.put("open", clients.wide.summary());
            result.put("open_failed", clients.wideFailed.sum());
            result.put("open_late", clients.opened.stream().filter(open -> open[2] == 1 && open[1] - open[0] > 5e9).count());
            var byNode = new TreeMap<String, Object>();
            clients.wideOf.forEach((node, times) -> byNode.put(name(node), times.summary()));
            result.put("open_by_node", byNode);
            result.put("open_one", clients.single.summary());
            result.put("open_one_failed", clients.singleFailed.sum());
            result.put("pages", clients.pages.sum());
            result.put("pages_again", clients.pagesAgain.sum());
            result.put("pages_failed", counts(clients.pagesFailed));
            result.put("closes_failed", clients.closesFailed.sum());
            result.put("failures", counts(clients.failures));
            result.put("lost", clients.lostRequests.sum());
            result.put("cpu", cpu(cpuBefore, cpuAfter));
            result.put("holds", holds.grown(1));
            result.put("holds_ran_out", holds.grown(2));
            result.put("hold_ms", holds.grown(4) / 1e6 / Math.max(1, holds.grown(1)));
            result.put("hold_share", holds.share());
            // How many writes took more than 250 ms, by the second of the cell and the group.
            var slowest = new TreeMap<String, LongAdder>();
            clients.slowest.forEach(put -> slowest.computeIfAbsent("%03d/%c".formatted(put[0] / 1_000,
                    (char) ('a' + put[2])), any -> new LongAdder()).increment());
            result.put("slow_puts", slowest.entrySet().stream().limit(40).<Object>map(entry -> entry.getKey() + ":"
                    + entry.getValue()).toList());
            long[] after = waits();
            result.put("waits_10ms", IntStream.range(0, after.length).<Object>mapToObj(i -> after[i] - before[i]).toList());
            result.put("coordinators_before", coordinatorsBefore);
            result.put("coordinators", coordinators());
            result.put("term_growth", terms() - terms);
            result.put("left", left());
            result.put("stalls", seen.stream().<Object>map(stall -> stall.process() + ":" + stall.late() + "ms gc "
                    + stall.collected()).toList());
            if (clients.slowGroup >= 0) {
                result.put("put_slow", clients.slowPuts.summary());
            }
            System.out.println("CELL " + json(result));
            System.out.flush();
            if (valid || run == 3) {
                return clients;
            }
        }
    }

    /** What is left of the snapshots a moment after the last scan has ended: nothing, if all is right. */
    private String left() throws Exception {
        String left = "";
        for (int i = 0; i < 60; i++) {
            var all = new ArrayList<String>();
            for (var node : nodes) {
                String answer = node.ask("idle");
                if (!answer.equals("idle")) {
                    all.add(name(node.number) + " " + answer);
                }
            }
            left = String.join("; ", all);
            if (left.isEmpty()) {
                break;
            }
            Thread.sleep(50);
        }
        return left;
    }

    // Series

    /** Half of what the cluster writes for each group and second, with writers that do not pause. */
    private double half() throws Exception {
        var free = measure(new Setting("free/none", -1, new int[0], seconds), true);
        return (double) free.puts.count() / seconds / GROUPS / 2;
    }

    private void load() throws Exception {
        double half = half();
        int[] one = {1};
        for (var load : List.of(Map.entry("idle", 0.0), Map.entry("25", PUT_RATE / 4.0),
                Map.entry("100", (double) PUT_RATE), Map.entry("half", half), Map.entry("free", -1.0))) {
            if (load.getValue() > 0) {
                measure(new Setting(load.getKey() + "/none", load.getValue(), new int[0], seconds), true);
            }
            // The scans alone keep about half of the four processors busy at the higher rate.
            for (int scans : new int[] {SCAN_RATE / 3, SCAN_RATE}) {
                measure(new Setting(load.getKey() + "/one" + scans, load.getValue(), one, seconds, scans), true);
                measure(new Setting(load.getKey() + "/all" + scans, load.getValue(), all(), seconds, scans), true);
            }
        }
    }

    /** What fills the heap of a node under writes alone, and then again and again under writes with scans. */
    private void heap() throws Exception {
        for (var setting : List.of(new Setting("100/none", PUT_RATE, new int[0], 3 * seconds),
                new Setting("100/all30-1", PUT_RATE, all(), 3 * seconds),
                new Setting("100/all30-2", PUT_RATE, all(), 3 * seconds),
                new Setting("100/all30-3", PUT_RATE, all(), 3 * seconds),
                new Setting("100/all30-4", PUT_RATE, all(), 3 * seconds))) {
            var clients = new Clients();
            clients.start(setting);
            Thread.sleep(TimeUnit.SECONDS.toMillis(setting.seconds()));
            // With the garbage first. Only then does the second one collect it.
            for (String live : List.of("-all", "")) {
                var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                        Long.toString(nodes[0].pid), "GC.class_histogram"));
                if (!live.isEmpty()) {
                    command.add(live);
                }
                var process = new ProcessBuilder(command).redirectErrorStream(true).start();
                try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(),
                        StandardCharsets.UTF_8))) {
                    int number = 0;
                    for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                        if (number++ < 45 || line.startsWith("Total")) {
                            System.out.println("HEAP " + setting.name() + (live.isEmpty() ? " live " : " all  ") + line);
                        }
                    }
                }
            }
            clients.stop();
        }
    }

    /** Two coordinators that do not hear each other as such, but reach all groups. */
    /** M1-52: what Puts cost with small log segments, by the size of the values. The disks are in memory, so few. */
    private void large() throws Exception {
        for (int[] cell : new int[][] {{128, 60_000, 8}, {100_000, 1_000, 2}, {1_000_000, 150, 2}}) {
            value = new byte[cell[0]];
            ThreadLocalRandom.current().nextBytes(value);
            var left = new AtomicInteger(cell[1]);
            var clients = new Clients();
            long began = System.nanoTime();
            for (int w = 0; w < GROUPS * cell[2]; w++) {
                int group = w % GROUPS;
                clients.inFlight.incrementAndGet();
                requests.execute(() -> {
                    while (left.getAndDecrement() > 0) {
                        clients.put(group, ThreadLocalRandom.current().nextInt(10), System.nanoTime());
                    }
                    clients.inFlight.decrementAndGet();
                });
            }
            until(300, "all are written", () -> clients.inFlight.get() == 0);
            var result = labels();
            result.put("large", cell[0]);
            result.put("puts_per_s", clients.puts.count() * 1e9 / (System.nanoTime() - began));
            result.put("put", clients.puts.summary());
            result.put("failures", counts(clients.failures));
            System.out.println("LARGE " + json(result));
        }
    }

    /** M1-52: what the logs take in memory, what checkpoints cost, and what a node that was away needs. */
    private void memory() throws Exception {
        int keys = 100_000; // for each group
        memoryPhase("full speed", 6 * seconds, clients -> {
            for (int w = 0; w < GROUPS * WRITERS; w++) {
                int group = w % GROUPS;
                clients.inFlight.incrementAndGet();
                requests.execute(() -> {
                    while (!clients.ended) {
                        clients.put(group, ThreadLocalRandom.current().nextInt(keys), System.nanoTime());
                    }
                    clients.inFlight.decrementAndGet();
                });
            }
        });
        java.util.function.Consumer<Clients> steady = clients -> clients.paced(PUT_RATE * GROUPS,
                due -> clients.put(ThreadLocalRandom.current().nextInt(GROUPS),
                        ThreadLocalRandom.current().nextInt(keys), due));
        memoryPhase("steady", 5 * seconds, steady);
        for (int away : new int[] {20, 60}) {
            for (int round = 0; round < 2; round++) {
                var clients = new Clients();
                steady.accept(clients);
                Thread.sleep(5_000);
                nodes[2].kill();
                Thread.sleep(away * 1_000L);
                long began = System.nanoTime();
                start(2);
                long started = System.nanoTime();
                var first = words(nodes[2].ask("logs"));
                long recovered = -1;
                var installed = new java.util.HashSet<String>();
                while (recovered < 0 && System.nanoTime() - began < 240_000_000_000L) {
                    var mine = words(nodes[2].ask("logs"));
                    var theirs = words(nodes[0].ask("logs"));
                    boolean all = mine.size() == GROUPS;
                    for (var log : mine.entrySet()) {
                        all &= log.getValue()[0] >= theirs.get(log.getKey())[0] - 200;
                        long[] before = first.get(log.getKey());
                        if (before != null && log.getValue()[2] == 0 && log.getValue()[1] > before[1]) {
                            installed.add(log.getKey());
                        }
                    }
                    if (all) {
                        recovered = System.nanoTime();
                    }
                    Thread.sleep(100);
                }
                Thread.sleep(5_000);
                clients.stop();
                var result = labels();
                result.put("memory", "away " + away);
                result.put("start_ms", (started - began) / 1_000_000);
                result.put("caught_up_ms", recovered < 0 ? -1 : (recovered - began) / 1_000_000);
                result.put("installs", installed.size());
                result.put("put", clients.puts.summary());
                System.out.println("MEMORY " + json(result));
                awaitPreferred();
            }
        }
        memoryPhase("end", seconds, steady);
    }

    private void memoryPhase(String name, int length, java.util.function.Consumer<Clients> load) throws Exception {
        long terms = terms();
        long images = images();
        stalls.clear();
        var clients = new Clients();
        load.accept(clients);
        long most = 0;
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(length);
        while (System.nanoTime() < until) {
            Thread.sleep(1_000);
            long entries = 0;
            for (long[] log : words(nodes[0].ask("logs")).values()) {
                entries += log[0] - Math.max(0, log[1]);
            }
            most = Math.max(most, entries);
        }
        clients.stop();
        var result = labels();
        result.put("memory", name);
        result.put("puts_per_s", clients.puts.count() / (double) length);
        result.put("put", clients.puts.summary());
        result.put("failures", counts(clients.failures));
        result.put("terms", terms() - terms);
        result.put("checkpoints", images() - images);
        result.put("most_entries", most);
        result.put("stalls", stalls.stream().filter(stall -> stall.late() > 200).count());
        result.put("longest_stall", stalls.stream().mapToLong(Stall::late).max().orElse(0));
        result.put("live_mb", live());
        System.out.println("MEMORY " + json(result));
    }

    /** The images that all voters published. */
    private long images() throws Exception {
        long sum = 0;
        for (var node : nodes) {
            for (long[] log : words(node.ask("logs")).values()) {
                sum += log[2];
            }
        }
        return sum;
    }

    /** The live heap of node 0 in megabytes. It collects all garbage first. */
    private long live() throws Exception {
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                Long.toString(nodes[0].pid), "GC.class_histogram").redirectErrorStream(true).start();
        try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            return lines.lines().filter(line -> line.startsWith("Total")).findFirst()
                    .map(line -> Long.parseLong(line.trim().split("\\s+")[2]) >> 20).orElse(-1L);
        }
    }

    private void two() throws Exception {
        double puts = Math.min(PUT_RATE, half());
        measure(new Setting("two/none", puts, new int[0], seconds), true);
        nodes[1].ask("deaf " + name(0));
        int[] both = {0, 1};
        measure(new Setting("two/both", puts, both, seconds, 40), true);
        // Scans that wait at the first coordinator go on at the second one, while the first goes on with them too.
        var toggling = new java.util.concurrent.atomic.AtomicBoolean(true);
        var toggle = Thread.ofPlatform().daemon().start(() -> {
            for (boolean deaf = true; toggling.get(); deaf = !deaf) {
                try {
                    nodes[2].ask(deaf ? "deaf " + name(0) : "deaf");
                } catch (Exception gone) {
                    throw new IllegalStateException(gone);
                }
                pause(300);
            }
        });
        measure(new Setting("two/moved", puts, new int[] {0, 1, 2}, seconds, 40), true);
        toggling.set(false);
        toggle.join();
        nodes[2].ask("deaf");
        // Group 5 commits in about 100 ms: a write waits for the sync that runs and for its own.
        for (var node : nodes) {
            node.ask("slow 65 " + id(5));
        }
        measure(new Setting("two/slow", puts, both, seconds, 40), true);
        for (var node : nodes) {
            node.ask("slow 0 " + id(5));
        }
        // The second coordinator dies again and again, with places in the groups.
        var clients = new Clients();
        clients.start(new Setting("two/killed", puts, new int[] {0, 2}, seconds, 40));
        var second = new Clients();
        for (int i = 0; i < 4; i++) {
            nodes[1].ask("deaf " + name(0));
            second = new Clients();
            second.start(new Setting("two/killed", 0, new int[] {1}, seconds, 20));
            Thread.sleep(4_000);
            nodes[1].kill();
            second.ended = true;
            Thread.sleep(3_000);
            start(1);
            awaitPreferred();
        }
        clients.stop();
        var result = labels();
        result.put("cell", "two/killed");
        result.put("put", clients.puts.summary());
        result.put("get", clients.gets.summary());
        result.put("valid", true);
        result.put("run", 1);
        result.put("open", clients.wide.summary());
        result.put("open_failed", clients.wideFailed.sum());
        result.put("failures", counts(clients.failures));
        result.put("coordinators", coordinators());
        result.put("left", left());
        System.out.println("CELL " + json(result));
    }

    // Faults

    private interface Action {
        void run() throws Exception;
    }

    private static void root(int node, String command) throws Exception {
        var all = new ArrayList<>(List.of(ROOT_PREFIX.formatted(node).split(" ")));
        all.addAll(List.of(command.split(" ")));
        int exit = new ProcessBuilder(all).inheritIO().start().waitFor();
        if (exit != 0) {
            throw new IOException(all + " ended with " + exit);
        }
    }

    /** Drops what {@code node} gets from and sends to {@code other}, or to everybody with -1. */
    private static void filter(boolean on, int node, int other) throws Exception {
        String change = on ? "-I" : "-D";
        String address = other < 0 ? "" : " 10.77.0." + (other + 1);
        root(node, "iptables " + change + " INPUT -i eth0" + (other < 0 ? "" : " -s" + address) + " -j DROP");
        root(node, "iptables " + change + " OUTPUT -o eth0" + (other < 0 ? "" : " -d" + address) + " -j DROP");
    }

    private double faultPuts;

    private void faults() throws Exception {
        faultPuts = Math.min(PUT_RATE, half());
        measure(new Setting("faults/all", faultPuts, all(), seconds), true);
        for (int round = 1; round <= 3; round++) {
            fault(round, "leader killed", 2, 2, () -> nodes[2].kill(), () -> start(2), 4_000, -1);
            fault(round, "coordinator killed", 0, 0, () -> nodes[0].kill(), () -> start(0), 4_000, -1);
            if (!ROOT_PREFIX.isEmpty()) {
                fault(round, "node cut off", 1, 1, () -> filter(true, 1, -1), () -> filter(false, 1, -1), 6_000, -1);
                fault(round, "coordinator cut from one leader", -1, -1, () -> filter(true, 0, 2),
                        () -> filter(false, 0, 2), 6_000, -1);
            }
            fault(round, "slow disk", -1, -1, () -> nodes[2].ask("slow 100"), () -> nodes[2].ask("slow 0"), 6_000, -1);
            fault(round, "slow group", -1, -1, () -> slow(7, 300), () -> slow(7, 0), 6_000, 7);
        }
    }

    private void slow(int group, int millis) throws Exception {
        for (var node : nodes) {
            node.ask("slow " + millis + " " + id(group));
        }
    }

    /**
     * One fault under load. {@code lost}: the node whose voters and clients do not count while the fault lasts, or -1.
     * {@code away}: the node that cannot lead meanwhile, or -1.
     */
    private void fault(int round, String name, int lost, int away, Action begin, Action end, int millis, int slowGroup)
            throws Exception {
        awaitPreferred();
        var clients = new Clients();
        clients.slowGroup = slowGroup;
        clients.start(new Setting(name, faultPuts, IntStream.range(0, NODES).filter(node -> node != lost).toArray(), 0));
        Thread.sleep(4_000);
        stalls.clear();
        var holds = new Holds();
        holds.sample();
        long[] before = waits();
        long from = System.nanoTime();
        begin.run();
        // Every group has a leader, and a write of it was answered.
        long led = -1;
        while (led < 0 && System.nanoTime() - from < TimeUnit.SECONDS.toNanos(30)) {
            if (Arrays.stream(leading(away)).allMatch(leader -> leader >= 0)) {
                led = System.nanoTime();
            }
        }
        while (System.nanoTime() - from < millis * 1_000_000L) {
            holds.sample();
            Thread.sleep(SAMPLE_MILLIS);
        }
        long[] after = waits();
        long healed = System.nanoTime();
        end.run();
        awaitPreferred();
        Thread.sleep(3_000);
        clients.stop();
        long leaderAt = led;
        var result = labels();
        result.put("fault", name);
        result.put("round", round);
        result.put("leaders_ms", led < 0 ? -1L : (led - from) / 1_000_000);
        // The first snapshot of all groups that was asked for after they had leaders, from the time of the leaders.
        long all = clients.opened.stream().filter(open -> open[2] == 1 && open[4] == GROUPS && open[1] >= leaderAt
                && open[0] >= from).mapToLong(open -> open[1]).min().orElse(-1);
        result.put("scans_again_ms", all < 0 || led < 0 ? -1L : (all - led) / 1_000_000);
        result.put("healed_ms", (healed - from) / 1_000_000);
        long afterHealing = clients.opened.stream().filter(open -> open[2] == 1 && open[4] == GROUPS && open[1] >= healed)
                .mapToLong(open -> open[1]).min().orElse(-1);
        result.put("scans_healed_ms", afterHealing < 0 ? -1L : (afterHealing - healed) / 1_000_000);
        for (var part : List.of(Map.entry("during", new long[] {from, healed}),
                Map.entry("after", new long[] {healed, Long.MAX_VALUE}))) {
            var of = clients.opened.stream().filter(open -> open[0] >= part.getValue()[0] && open[0] < part.getValue()[1])
                    .toList();
            result.put("opened_" + part.getKey(), of.stream().filter(open -> open[2] == 1).count());
            result.put("open_failed_" + part.getKey(), of.stream().filter(open -> open[2] == 0).count());
            result.put("open_max_" + part.getKey(), of.stream().filter(open -> open[2] == 1)
                    .mapToLong(open -> (open[1] - open[0]) / 1_000_000).max().orElse(-1));
        }
        result.put("long_holds", holds.longHolds());
        result.put("holds_ran_out", holds.grown(2));
        // Nodes that were killed have lost their counts, so only growth counts.
        result.put("waits_10ms", IntStream.range(0, after.length).<Object>mapToObj(i -> Math.max(0, after[i] - before[i]))
                .toList());
        result.put("put", clients.puts.summary());
        result.put("put_slow", clients.slowPuts.summary());
        result.put("pages_failed", counts(clients.pagesFailed));
        result.put("failures", counts(clients.failures));
        result.put("lost", clients.lostRequests.sum());
        result.put("left", left());
        result.put("stalls", stalls.stream().<Object>map(stall -> stall.process() + ":" + stall.late() + "ms gc "
                + stall.collected()).toList());
        System.out.println("FAULT " + json(result));
        System.out.flush();
    }
}
