package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.client.Bytes;
import io.github.hisardb.client.HisarDbClient;
import io.github.hisardb.client.HisarDbCollection;
import io.github.hisardb.client.Key;
import io.github.hisardb.client.NodeTls;
import io.github.hisardb.client.ScanRange;
import io.github.hisardb.node.HisarDb;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.placement.KeyspaceMapFile;
import io.github.hisardb.tls.TestCertificates;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.ListCollectionsRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.OrderedRanges;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The program that runs a node (M3-08b): three processes that start from their configuration files. */
@Timeout(value = 6, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NodeProgramIT {
    private static final int NODES = 3;
    private static final int RANGES = 4;
    /** A node that the map does not name, which only some tests start. */
    private static final int SPARE = 3;
    private static final java.time.Duration AWHILE = java.time.Duration.ofSeconds(50);

    /** In /tmp, because the path of a socket has to fit into the data directory. */
    @TempDir(factory = ShortDirectory.class)
    Path directory;

    static final class ShortDirectory implements org.junit.jupiter.api.io.TempDirFactory {
        @Override
        public Path createTempDirectory(org.junit.jupiter.api.extension.AnnotatedElementContext element,
                org.junit.jupiter.api.extension.ExtensionContext context) throws IOException {
            return Files.createTempDirectory(Path.of("/tmp"), "hisardb-").toRealPath();
        }
    }

    private final List<Process> started = new ArrayList<>();
    private final Process[] nodes = new Process[NODES + 1];
    private final io.grpc.Channel[] channels = new io.grpc.Channel[NODES + 1];
    private final List<AutoCloseable> connected = new ArrayList<>();
    private final int[] peerPorts = new int[NODES + 1];
    private final int[] clientPorts = new int[NODES + 1];
    private final int[] healthPorts = new int[NODES + 1];
    private final java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
    private KeyspaceMap map;
    private ByteString letters;
    /** Null while the requests go through the generated stubs, which know no certificates. */
    private HisarDbClient client;
    private HisarDbCollection lettersOfClient;
    /** Whether the nodes use TLS, each with a certificate of its own. Then they listen on all addresses. */
    private boolean tls;
    /** The same for the endpoint for clients. */
    private boolean clientTls;
    /** The most open files of a process, or 0 for what the test itself may have. */
    private int openFiles;
    /** The nodes that the configurations name: the ones of the map, and maybe the spare one. */
    private int named = NODES;
    /** What runs as a node. */
    private Class<?> program = HisarDb.class;
    /** The names of the hosts by the port of the node there. The others are on 127.0.0.1. */
    private final Map<Integer, String> hosts = new HashMap<>();

    @AfterEach
    void end() throws Exception {
        for (var process : started) {
            process.destroyForcibly().waitFor();
        }
        for (var each : connected) {
            each.close();
        }
    }

    private void configure() throws Exception {
        var sockets = new ArrayList<ServerSocket>();
        for (int i = 0; i < 3 * named; i++) {
            sockets.add(new ServerSocket(0, 1, InetAddress.getLoopbackAddress()));
        }
        map = createMap();
        for (int n = 0; n < named; n++) {
            peerPorts[n] = sockets.get(3 * n).getLocalPort();
            clientPorts[n] = sockets.get(3 * n + 1).getLocalPort();
            healthPorts[n] = sockets.get(3 * n + 2).getLocalPort();
        }
        for (int n = 0; n < named; n++) {
            write(n, java.util.Arrays.stream(peerPorts, 0, named).mapToObj(List::of).<List<Integer>>toArray(List[]::new));
            var channel = NettyChannelBuilder.forAddress("127.0.0.1", clientPorts[n]).usePlaintext().disableRetry().build();
            connected.add(channel::shutdownNow);
            channels[n] = channel;
        }
        for (var socket : sockets) {
            socket.close();
        }
    }

    /** As an operator makes it. The digest that the command prints goes into the configurations. */
    private KeyspaceMap createMap() throws Exception {
        var file = directory.resolve("map.yaml");
        Files.deleteIfExists(file);
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")), HisarDb.class.getName(),
                "map", "create", "--nodes", "node-0,node-1,node-2", "--groups", "" + RANGES, "--output", file.toString())
                .redirectError(directory.resolve("map.log").toFile()).start();
        started.add(process);
        String digest = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.US_ASCII).strip();
        assertEquals(0, process.waitFor(), Files.readString(directory.resolve("map.log")));
        var created = KeyspaceMapFile.read(file, ByteString.copyFrom(HexFormat.of().parseHex(digest)));
        for (int g = 0; g < RANGES; g++) {
            assertEquals("node-" + g % NODES, created.ranges().get(g).preferredLeader());
        }
        return created;
    }

    /** The configuration of a node. {@code places} has the ports at which it looks for each node. */
    @SafeVarargs
    private void write(int n, List<Integer>... places) throws IOException {
        var addresses = new ArrayList<String>();
        for (int other = 0; other < places.length; other++) {
            addresses.add("node-" + other + ": [" + String.join(", ",
                    places[other].stream().map(port -> "\"" + hosts.getOrDefault(port, "127.0.0.1") + ":" + port + "\"").toList()) + "]");
        }
        Files.writeString(directory.resolve("node-" + n + ".yaml"), """
                version: 1
                node: "node-%d"
                data: "%s/data-%d"
                map: {file: "%s", digest: "%s"}
                peers:
                  listen: "%s:%d"
                  addresses: {%s}
                  %s
                clients: {listen: "%s:%d"%s}
                health: {listen: "127.0.0.1:%d"}
                storage: {voters: 4}
                """.formatted(n, directory, n, directory.resolve("map.yaml"),
                HexFormat.of().formatHex(map.digest().toByteArray()), tls ? "0.0.0.0" : "127.0.0.1", peerPorts[n],
                String.join(", ", addresses), !tls ? "" : "tls: {certificate: \"%1$s.crt\", key: \"%1$s.key\", ca: \"%2$s\"}"
                        .formatted(directory.resolve("node-" + n), directory.resolve("ca-" + n + ".crt")),
                clientTls ? "0.0.0.0" : "127.0.0.1", clientPorts[n], !clientTls ? ""
                        : ", tls: {certificate: \"%1$s.crt\", key: \"%1$s.key\", ca: \"%2$s\"}".formatted(
                                directory.resolve("serving-" + n), directory.resolve("clients-" + n + ".crt")),
                healthPorts[n]));
    }

    private static ByteString letter(int range) {
        return ByteString.copyFromUtf8("" + (char) ('a' + range));
    }

    /** Starts all nodes, gives the command on one of them, and waits until all serve clients. */
    private void found(int by) throws Exception {
        for (int n = 0; n < named; n++) {
            nodes[n] = launch("run", n);
        }
        for (int n = 0; n < named; n++) {
            await(n, "serves no clients until the cluster is founded", 0);
            assertFalse(serves(n), "nobody serves before the founding");
            assertEquals(200, health(n, "/live").statusCode());
            assertEquals(503, health(n, "/ready").statusCode());
        }
        assertEquals(0, command("found", by), () -> said(by));
        assertTrue(said(by).contains("The cluster is founded and its nodes are open"), said(by));
        for (int n = 0; n < named; n++) {
            await(n, " serves clients on ", 0);
        }
    }

    private java.net.http.HttpResponse<String> health(int node, String path) throws Exception {
        return http.send(java.net.http.HttpRequest.newBuilder(
                java.net.URI.create("http://127.0.0.1:" + healthPorts[node] + path)).timeout(java.time.Duration.ofSeconds(10))
                .build(), java.net.http.HttpResponse.BodyHandlers.ofString());
    }

    /** What an operator does before the next node is stopped. */
    private void awaitReady() throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        for (int n = 0; n < NODES; n++) {
            var answer = health(n, "/ready");
            while (answer.statusCode() != 200) {
                assertTrue(System.nanoTime() < until, "node " + n + " does not get ready: " + answer.body());
                Thread.sleep(100);
                answer = health(n, "/ready");
            }
        }
    }

    private boolean serves(int node) {
        try (var socket = new java.net.Socket(InetAddress.getLoopbackAddress(), clientPorts[node])) {
            return true;
        } catch (IOException refused) {
            return false;
        }
    }

    /** Runs a command of an operator and returns its exit code. Its text is in {@link #said}. */
    private int command(String command, int node, String... more) throws Exception {
        var process = launch(command, node, directory.resolve("command-" + node + ".log"), more);
        assertTrue(process.waitFor(120, TimeUnit.SECONDS), "the command ends");
        return process.exitValue();
    }

    /** Repeats the command, because a leader may just move. */
    private void awaitStatus(int expected, int node) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (command("status", node) != expected) {
            assertTrue(System.nanoTime() < until, () -> said(node));
        }
    }

    private String said(int node) {
        try {
            return Files.readString(directory.resolve("command-" + node + ".log"));
        } catch (IOException unreadable) {
            return unreadable.toString();
        }
    }

    private Path console(int node) {
        return directory.resolve("console-" + node + ".log");
    }

    private Process launch(String command, int node) throws IOException {
        return launch(command, node, console(node));
    }

    private Process launch(String command, int node, Path output, String... more) throws IOException {
        var names = Files.write(directory.resolve("hosts"), hosts.values().stream().map(host -> "127.0.0.1 " + host).toList());
        // The JVM raises its limit as far as it may, so this sets both.
        String shell = openFiles == 0 ? "exec \"$@\"" : "ulimit -n " + openFiles + " && exec \"$@\"";
        var line = new ArrayList<>(List.of("/bin/sh", "-c", shell, "sh",
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-Xmx512m", "-Djdk.net.hosts.file=" + names,
                "-D" + io.github.hisardb.testlog.ChildLogProvider.LEVEL_PROPERTY + "=INFO", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                program.getName(), command, directory.resolve("node-" + node + ".yaml").toString()));
        line.addAll(List.of(more));
        var process = new ProcessBuilder(line).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(output.toFile())).start();
        started.add(process);
        return process;
    }

    private void start(int node) throws Exception {
        long before = Files.exists(console(node)) ? lines(node, " serves clients on ") : 0;
        nodes[node] = launch("run", node);
        await(node, " serves clients on ", before);
    }

    private void await(int node, String text, long before) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (lines(node, text) == before) {
            assertTrue(nodes[node].isAlive(), () -> "The node ended: " + text(node));
            assertTrue(System.nanoTime() < until, () -> "The node does not say '" + text + "': " + text(node));
            Thread.sleep(50);
        }
    }

    private long lines(int node, String text) throws IOException {
        try (var lines = Files.lines(console(node))) {
            return lines.filter(line -> line.contains(text)).count();
        }
    }

    private String text(int node) {
        try {
            String all = Files.readString(console(node));
            return all.substring(Math.max(0, all.length() - 6_000));
        } catch (IOException unreadable) {
            return unreadable.toString();
        }
    }

    /** An ordered collection in which group g holds the keys that begin with letter g. The first request creates it. */
    private synchronized ByteString letters() throws InterruptedException {
        if (letters == null && client != null) {
            // In a new cluster the ranges go to the groups in their order.
            lettersOfClient = client.createOrdered("letters", java.util.stream.IntStream.range(1, RANGES)
                    .mapToObj(g -> Bytes.of(letter(g).toByteArray())).toList(), AWHILE);
            letters = ByteString.copyFrom(lettersOfClient.id().toByteArray());
        }
        if (letters == null) {
            var ranges = OrderedRanges.newBuilder();
            for (int g = 0; g < RANGES; g++) {
                ranges.addGroups(g);
                if (g > 0) {
                    ranges.addBounds(letter(g));
                }
            }
            var request = CreateCollectionRequest.newBuilder().setClusterIncarnation(map.incarnation()).setName("letters")
                    .setOrdered(ranges).build();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
            for (int turn = 0; letters == null; turn++) {
                try {
                    letters = CollectionServiceGrpc.newBlockingStub(channels[turn % named])
                            .withDeadlineAfter(3, TimeUnit.SECONDS).createCollection(request).getCollection().getId();
                } catch (StatusRuntimeException failed) {
                    if (System.nanoTime() > until) {
                        throw failed;
                    }
                    Thread.sleep(5);
                }
            }
        }
        return letters;
    }

    private GetRequest read(String key) throws InterruptedException {
        return GetRequest.newBuilder().setClusterIncarnation(map.incarnation()).setCollection(letters())
                .setGroup(key.charAt(0) - 'a').setKey(ByteString.copyFromUtf8(key)).build();
    }

    /** One write until it is acknowledged. The same mutation each time, so it happens once. */
    private void put(String key, String value, int suffix) throws InterruptedException {
        letters();
        if (client != null) {
            lettersOfClient.put(Key.of(Bytes.utf8(key)), Bytes.utf8(value), AWHILE);
            return;
        }
        var request = PutRequest.newBuilder().setCollection(letters()).setGroup(key.charAt(0) - 'a')
                .setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFromUtf8(value))
                .setClusterIncarnation(map.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), suffix)).build();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
        var answers = new java.util.TreeMap<String, Integer>();
        StatusRuntimeException last = null;
        for (int turn = suffix; System.nanoTime() < until; turn++) {
            try {
                PointServiceGrpc.newBlockingStub(channels[Math.floorMod(turn, named)])
                        .withDeadlineAfter(3, TimeUnit.SECONDS).put(request);
                return;
            } catch (StatusRuntimeException failed) {
                last = failed;
                answers.merge("node " + Math.floorMod(turn, named) + ": " + failed.getStatus().getCode() + " "
                        + failed.getStatus().getDescription(), 1, Integer::sum);
                Thread.sleep(5);
            }
        }
        throw new AssertionError("Nobody acknowledged " + key + ". Answers: " + answers, last);
    }

    private String get(String key) throws InterruptedException {
        letters();
        if (client != null) {
            return lettersOfClient.get(Key.of(Bytes.utf8(key)), AWHILE).map(Bytes::toUtf8).orElse("missing");
        }
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
        StatusRuntimeException last = null;
        for (int turn = 0; System.nanoTime() < until; turn++) {
            try {
                var found = PointServiceGrpc.newBlockingStub(channels[turn % named]).withDeadlineAfter(3, TimeUnit.SECONDS)
                        .get(read(key));
                return found.hasValue() ? found.getValue().toStringUtf8() : "missing";
            } catch (StatusRuntimeException failed) {
                last = failed;
                Thread.sleep(5);
            }
        }
        throw new AssertionError("Nobody answered for " + key, last);
    }

    /** How many ranges the node leads: only a leader answers a read. */
    private int led(int node) throws InterruptedException {
        int led = 0;
        for (int g = 0; g < RANGES; g++) {
            try {
                PointServiceGrpc.newBlockingStub(channels[node]).withDeadlineAfter(3, TimeUnit.SECONDS)
                        .get(read((char) ('a' + g) + "-0"));
                led++;
            } catch (StatusRuntimeException elsewhere) {
                // Another node leads it.
            }
        }
        return led;
    }

    private int ledNow(int node) {
        try {
            return led(node);
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }

    /** Clients that write to each range, and the longest time in which a range acknowledged nothing. */
    private final class Load implements AutoCloseable {
        private final Map<String, String> acknowledged = new ConcurrentHashMap<>();
        private final AtomicBoolean over = new AtomicBoolean();
        /**
         * Few writes while a node catches up. On macOS an append to the log of the store waits for the flushes of all
         * nodes on the disk, and at full load it would take minutes to apply what was written in seconds.
         */
        private volatile boolean slow;
        private final AtomicInteger suffix = new AtomicInteger();
        private final AtomicLongArray last = new AtomicLongArray(RANGES);
        private final AtomicLongArray longest = new AtomicLongArray(RANGES);
        private final java.util.concurrent.atomic.AtomicReference<Throwable> failure =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final List<Thread> threads = new ArrayList<>();

        Load() {
            for (int g = 0; g < RANGES; g++) {
                int range = g;
                last.set(range, System.nanoTime());
                threads.add(Thread.ofVirtual().start(() -> {
                    try {
                        for (int i = 0; !over.get(); i++) {
                            String key = (char) ('a' + range) + "-" + i % 50;
                            put(key, "v" + i, suffix.incrementAndGet());
                            acknowledged.put(key, "v" + i);
                            long now = System.nanoTime();
                            longest.accumulateAndGet(range, now - last.getAndSet(range, now), Math::max);
                            if (slow) {
                                Thread.sleep(100);
                            }
                        }
                    } catch (Throwable failed) {
                        failure.compareAndSet(null, failed);
                    }
                }));
            }
        }

        /** Waits until each range acknowledged a write, so that no pause is measured before its end. */
        void awaitWrites() throws InterruptedException {
            long from = System.nanoTime();
            for (int g = 0; g < RANGES; g++) {
                while (last.get(g) - from < 0 && failure.get() == null) {
                    Thread.sleep(5);
                }
            }
        }

        /** The longest pause of a range since the last call. */
        long longestMillis() {
            long found = 0;
            for (int g = 0; g < RANGES; g++) {
                found = Math.max(found, Math.max(longest.getAndSet(g, 0), System.nanoTime() - last.get(g)));
            }
            return TimeUnit.NANOSECONDS.toMillis(found);
        }

        @Override
        public void close() throws Exception {
            over.set(true);
            for (var thread : threads) {
                thread.join();
            }
            if (failure.get() != null) {
                throw new AssertionError("A client failed", failure.get());
            }
        }
    }

    @Test
    void survivesTheStopAndTheKillOfEachNodeUnderLoad() throws Exception {
        configure();
        found(1);
        var stops = new ArrayList<Long>();
        var kills = new ArrayList<Long>();
        try (var load = new Load()) {
            for (int g = 0; g < RANGES; g++) {
                get((char) ('a' + g) + "-0");
            }
            for (boolean kill : new boolean[] {false, true}) {
                var left = new ArrayList<>(List.of(0, 1, 2));
                while (!left.isEmpty()) {
                    // The node that came back last catches up.
                    long waits = System.nanoTime();
                    load.slow = true;
                    awaitReady();
                    load.slow = false;
                    System.out.println("M3-08d all nodes ready after "
                            + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - waits) + " ms");
                    // The preferred leaders lead again, so that there is one to stop.
                    Thread.sleep(6_000);
                    int node = left.stream().max(java.util.Comparator.comparingInt(this::ledNow)).orElseThrow();
                    left.remove((Integer) node);
                    int led = led(node);
                    load.longestMillis();
                    long began = System.nanoTime();
                    if (kill) {
                        nodes[node].destroyForcibly();
                    } else {
                        nodes[node].destroy();
                    }
                    assertTrue(nodes[node].waitFor(40, TimeUnit.SECONDS), () -> "The node does not end: " + text(node));
                    long took = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
                    assertEquals(kill ? 137 : 0, nodes[node].exitValue(), () -> text(node));
                    // Some writes to the voters that went are only noticed late.
                    Thread.sleep(3_000);
                    load.awaitWrites();
                    long pause = load.longestMillis();
                    if (led > 0) {
                        (kill ? kills : stops).add(pause);
                    }
                    System.out.println("M3-08b node " + node + ", which led " + led + " ranges,"
                            + (kill ? " killed" : " stopped in " + took + " ms") + ", longest pause of a range " + pause
                            + " ms");
                    start(node);
                }
            }
            load.over.set(true);
            for (var thread : load.threads) {
                thread.join();
            }
            if (load.failure.get() != null) {
                throw new AssertionError("A client failed", load.failure.get());
            }
            assertTrue(load.acknowledged.size() == 50 * RANGES, "keys: " + load.acknowledged.size());
            for (var written : load.acknowledged.entrySet()) {
                assertEquals(written.getValue(), get(written.getKey()), written.getKey());
            }
        }
        for (int n = 0; n < NODES; n++) {
            assertEquals(0, lines(n, "still leads"), "each leadership was handed over");
        }
        assertFalse(stops.isEmpty() || kills.isEmpty(), "leaders were stopped and killed");
        // The best of each, because the machine of the test may stall at any time.
        assertTrue(java.util.Collections.min(stops) < java.util.Collections.min(kills),
                "a stop takes less time from clients than a kill: " + stops + " and " + kills);
        System.out.println("M3-08b pauses after a stop " + stops + " ms, after a kill " + kills + " ms");
    }

    @Test
    void anEmptyNodeCreatesNoVoterAndStops() throws Exception {
        configure();
        nodes[0] = launch("run", 0);
        await(0, "serves no clients until the cluster is founded", 0);
        assertFalse(serves(0));
        Path voters = directory.resolve("data-0").resolve(NodeRuntime.VOTERS);
        try (var files = Files.list(voters)) {
            assertEquals(List.of(), files.filter(Files::isDirectory).toList());
        }
        assertTrue(text(0).contains("has no data"), text(0));
        assertEquals("rw-------", java.nio.file.attribute.PosixFilePermissions.toString(
                Files.getPosixFilePermissions(directory.resolve("data-0").resolve(ControlSocket.FILE))));

        // The directory has one owner. The second process does not disturb the first one.
        var second = launch("run", 0);
        assertTrue(second.waitFor(60, TimeUnit.SECONDS), "it ends");
        assertEquals(1, second.exitValue(), text(0));
        assertTrue(text(0).contains("already owned by another process"), text(0));
        assertTrue(nodes[0].isAlive());
        nodes[0].destroy();
        assertTrue(nodes[0].waitFor(40, TimeUnit.SECONDS));
        assertEquals(0, nodes[0].exitValue(), text(0));
    }

    @Test
    void theCommandSaysWhatIsMissingAndCanBeRepeated() throws Exception {
        configure();
        assertEquals(1, command("found", 0), said(0));
        assertTrue(said(0).contains("Is it running?"), said(0));
        assertEquals(1, command("status", 0), () -> said(0));
        assertTrue(said(0).contains("Is it running?"), said(0));
        found(0);
        awaitReady();
        assertEquals("ready\n", health(0, "/ready").body());
        awaitStatus(0, 0);
        assertTrue(said(0).contains("node node-2: ready"), said(0));
        String metrics = health(1, "/metrics").body();
        assertTrue(metrics.contains("\nhisardb_node_ready 1\n"), metrics);
        for (var range : map.ranges()) {
            assertTrue(metrics.contains("\nhisardb_voter_serving{range=\"" + range.groupId() + "\"} 1\n"), metrics);
            for (String none : List.of("rebuilding", "storage_level", "scan_views", "rebuilds_total", "kept_log_bytes")) {
                assertTrue(metrics.contains("\nhisardb_voter_" + none + "{range=\"" + range.groupId() + "\"} 0\n"), metrics);
            }
        }
        assertTrue(metrics.lines().anyMatch(line -> line.matches("hisardb_volume_usable_bytes [1-9][0-9]*")), metrics);
        assertFalse(metrics.contains("\nhisardb_voter_last_rebuild_timestamp_seconds{"), metrics);
        assertEquals(404, health(1, "/keys").statusCode());
        assertEquals(0, command("found", 2), () -> said(2));
        assertTrue(said(2).contains("is founded and all nodes are open"), said(2));
        // A disk is lost. The node learns that the cluster is founded, and gets no voter by itself.
        nodes[1].destroyForcibly().waitFor();
        Files.move(directory.resolve("data-1"), directory.resolve("lost-1"));
        put("a-0", "v", 1);
        start(1);
        assertTrue(lines(1, "with 0 voters") == 1, text(1));
        assertEquals("v", get("a-0"));
        // It serves clients and lives, and it must not count as a node that is there.
        assertEquals(200, health(1, "/live").statusCode());
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (health(1, "/ready").body().lines().filter(line -> line.contains("this node has no voter of it")).count()
                != RANGES) {
            assertTrue(System.nanoTime() < until, health(1, "/ready").body());
            Thread.sleep(100);
        }
        assertEquals(503, health(1, "/ready").statusCode());
        assertEquals(200, health(0, "/ready").statusCode(), "the others are ready, so only the command tells");
        assertEquals(1, command("status", 0), () -> said(0));
        assertTrue(said(0).contains("node node-1: not ready"), said(0));
        nodes[2].destroy();
        assertTrue(nodes[2].waitFor(40, TimeUnit.SECONDS));
        assertEquals(1, command("found", 0), () -> said(0));
        assertTrue(said(0).contains("node-2="), said(0));
    }

    @Test
    void aWrongConfigurationWritesNothing() throws Exception {
        configure();
        var file = directory.resolve("node-0.yaml");
        Files.writeString(file, Files.readString(file).replace("version: 1", "version: 2"));
        for (String command : List.of("check", "run")) {
            var process = launch(command, 0);
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "it ends");
            assertEquals(78, process.exitValue(), text(0));
            assertFalse(Files.exists(directory.resolve("data-0")));
        }
    }

    /** A port that is taken is no error of the disk, and it shows before the cluster is founded. */
    @Test
    void aPortThatIsTakenEndsTheStart() throws Exception {
        configure();
        for (int[] ports : new int[][] {healthPorts, clientPorts, peerPorts}) {
            try (var taken = new ServerSocket(ports[0], 1, InetAddress.getLoopbackAddress())) {
                var process = launch("run", 0);
                assertTrue(process.waitFor(60, TimeUnit.SECONDS), () -> "it ends: " + text(0));
                assertEquals(1, process.exitValue(), () -> taken + ": " + text(0));
            }
        }
        assertEquals(2, lines(0, "The node cannot listen for "), () -> text(0));
        nodes[0] = launch("run", 0);
        await(0, "serves no clients until the cluster is founded", 0);
        assertEquals("rwx------", java.nio.file.attribute.PosixFilePermissions.toString(
                Files.getPosixFilePermissions(directory.resolve("data-0"))));
    }

    @Test
    void aPlaceWhereNobodyListensIsRefused() throws Exception {
        configure();
        var file = directory.resolve("node-0.yaml");
        String good = Files.readString(file);
        for (String wrong : List.of(good.replaceFirst("node-0: \\[\"127[^\"]*", "node-0: [\"127.0.0.1:1"),
                good.replace("health: {listen: \"127.0.0.1", "health: {listen: \"no-such-host.invalid"))) {
            assertFalse(wrong.equals(good));
            Files.writeString(file, wrong);
            var process = launch("run", 0);
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "it ends");
            assertEquals(78, process.exitValue(), () -> text(0));
            assertFalse(Files.exists(directory.resolve("data-0")));
        }
    }

    /** The node keeps its voters and serves as soon as the port is free. */
    @Test
    void aClientPortThatIsTakenWhenTheClusterOpensEndsNoNode() throws Exception {
        configure();
        for (int n = 0; n < NODES; n++) {
            nodes[n] = launch("run", n);
        }
        for (int n = 0; n < NODES; n++) {
            await(n, "serves no clients until the cluster is founded", 0);
        }
        try (var taken = new ServerSocket()) {
            taken.setReuseAddress(true);
            try {
                taken.bind(new java.net.InetSocketAddress(InetAddress.getLoopbackAddress(), clientPorts[2]));
            } catch (java.net.BindException kept) {
                org.junit.jupiter.api.Assumptions.abort("Here nobody can take a port that the node holds: " + kept);
            }
            assertEquals(1, command("found", 0), () -> said(0));
            assertTrue(said(0).contains("node-2=") && said(0).contains("cannot serve clients"), said(0));
            assertTrue(nodes[2].isAlive(), () -> text(2));
        }
        await(2, " serves clients on ", 0);
        awaitReady();
        awaitStatus(0, 0);
    }

    private void restart(int node) throws Exception {
        nodes[node].destroy();
        assertTrue(nodes[node].waitFor(40, TimeUnit.SECONDS), () -> "The node does not end: " + text(node));
        assertEquals(0, nodes[node].exitValue(), () -> text(node));
        start(node);
    }

    private void assertFirstGroups() throws Exception {
        String metrics = health(0, "/metrics").body();
        for (var range : map.ranges()) {
            assertTrue(metrics.contains("\nhisardb_voter_group{range=\"" + range.groupId() + "\"} 1\n"),
                    "no voter was replaced: " + metrics);
        }
    }

    /** M3-04a: what is on disk names a node only by its ID. */
    @Test
    void allPortsOfTheNodesChangeInTwoRoundsOfRestarts() throws Exception {
        moveAll();
    }

    /** Each node has another certificate, and its name in DNS is not in it. */
    @Test
    void allNodesMoveToOtherHostsWithTls() throws Exception {
        tls = true;
        var ca = TestCertificates.ca();
        for (int n = 0; n < NODES; n++) {
            trust(n, ca);
            certify(n, ca.issue("node-" + n));
        }
        moveAll();
    }

    /** Puts another file in the place of the old one, as Kubernetes and careful operators do. */
    private void replace(String name, String text) throws IOException {
        var fresh = Files.writeString(directory.resolve(name + ".new"), text);
        Files.move(fresh, directory.resolve(name), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private void trust(int node, TestCertificates.Issued... authorities) throws Exception {
        trust("ca-" + node, authorities);
    }

    private void trust(String file, TestCertificates.Issued... authorities) throws Exception {
        replace(file + ".crt", TestCertificates.pem(java.util.Arrays.stream(authorities)
                .map(TestCertificates.Issued::certificate).toArray(java.security.cert.X509Certificate[]::new)));
    }

    private void certify(int node, TestCertificates.Request request) throws Exception {
        certify("node-" + node, request);
    }

    private void certify(String file, TestCertificates.Request request) throws Exception {
        request.make().write(directory, "fresh");
        for (String kind : List.of(".crt", ".key")) {
            replace(file + kind, Files.readString(directory.resolve("fresh" + kind)));
        }
    }

    /** All nodes use TLS for each other and for clients, and there is one client. */
    private void certifyAll(TestCertificates.Issued peers, TestCertificates.Issued ofClients, TestCertificates.Issued ofNodes)
            throws Exception {
        tls = true;
        clientTls = true;
        for (int n = 0; n < named; n++) {
            trust(n, peers);
            certify(n, peers.issue("node-" + n));
            trust("clients-" + n, ofClients);
            certify("serving-" + n, ofNodes.issue("node-" + n).usages(TestCertificates.SERVERS));
        }
        trust("nodes", ofNodes);
        certify("client", ofClients.issue("me").usages(TestCertificates.CLIENTS));
    }

    /** From here on the generated stubs use the certificate of the client as it is now. */
    private AutoCloseable connectWithCertificates() throws Exception {
        var files = GrpcSslContexts.forClient().keyManager(directory.resolve("client.crt").toFile(),
                directory.resolve("client.key").toFile()).trustManager(directory.resolve("nodes.crt").toFile()).build();
        var opened = new ArrayList<io.grpc.ManagedChannel>();
        for (int n = 0; n < named; n++) {
            var channel = NettyChannelBuilder.forAddress("localhost", clientPorts[n]).sslContext(files)
                    .overrideAuthority("node-" + n).disableRetry().build();
            opened.add(channel);
            channels[n] = channel;
        }
        AutoCloseable all = () -> opened.forEach(io.grpc.ManagedChannel::shutdownNow);
        connected.add(all);
        return all;
    }

    /** From here on the test writes and reads with the client library, which follows the files of the client. */
    private void useTheClientLibrary() throws Exception {
        client = openClient();
        connected.add(client);
    }

    private HisarDbClient openClient() throws Exception {
        var places = new HashMap<String, String>();
        for (int n = 0; n < named; n++) {
            places.put("node-" + n, (tls ? "localhost:" : "127.0.0.1:") + clientPorts[n]);
        }
        return HisarDbClient.open(places, !tls ? null : NodeTls.read(directory.resolve("client.crt"),
                directory.resolve("client.key"), directory.resolve("nodes.crt")), incarnation());
    }

    private Bytes incarnation() {
        return Bytes.of(map.incarnation().toByteArray());
    }

    /** Each range goes to its preferred node, after a minute if another one was elected. */
    private void awaitPreferredLeaders() throws Exception {
        // After an attempt that did not work, which a slow disk can cause, the next one comes two minutes later.
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(330);
        for (int g = 0; g < RANGES; g++) {
            String leads = "\nhisardb_voter_leads{range=\"" + map.ranges().get(g).groupId() + "\"} 1\n";
            while (!health(g % NODES, "/metrics").body().contains(leads)) {
                assertTrue(System.nanoTime() < until, "the leaders do not move: " + leaders() + handovers());
                Thread.sleep(100);
            }
        }
    }

    private String handovers() throws IOException {
        var told = new StringBuilder();
        for (int n = 0; n < NODES; n++) {
            try (var lines = Files.lines(console(n))) {
                told.append("\nnode-").append(n).append(": ").append(lines.filter(line -> line.contains("leadership")
                        || line.contains("preferred leader")).toList());
            }
        }
        return told.toString();
    }

    private String leaders() throws Exception {
        var leaders = new StringBuilder();
        for (int n = 0; n < NODES; n++) {
            leaders.append(n).append(health(n, "/metrics").body().lines()
                    .filter(line -> line.startsWith("hisardb_voter_leads{") && line.endsWith(" 1")).sorted().toList());
        }
        return leaders.toString();
    }

    /** Repeats the command until it says all of this. */
    private void awaitSaid(int node, String... texts) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (true) {
            Files.deleteIfExists(directory.resolve("command-" + node + ".log"));
            command("status", node);
            if (java.util.Arrays.stream(texts).allMatch(said(node)::contains)) {
                return;
            }
            assertTrue(System.nanoTime() < until, () -> List.of(texts) + " is not in " + said(node));
        }
    }

    /** A node that takes part in snapshots of several groups, which no operator can turn on yet. */
    static final class WithSnapshots {
        public static void main(String[] arguments) throws InterruptedException {
            NodeRuntime.alsoTune = properties -> properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
            HisarDb.main(arguments);
        }
    }

    /** The ID of the group that the range has now, as {@code hisardb status} shows it. */
    private String group(int range, int node) throws Exception {
        Files.deleteIfExists(directory.resolve("command-" + node + ".log"));
        command("status", node);
        String line = "range " + id(range) + ": ";
        String after = ", ID of the group ";
        String found = said(node).lines().filter(any -> any.startsWith(line)).findFirst().orElseThrow();
        return found.substring(found.indexOf(after) + after.length());
    }

    private String id(int range) {
        return map.ranges().get(range).groupId().toString();
    }

    /**
     * M3-09: an operator has only the commands. Each node and the client have a certificate of their own, so a node that
     * names another one as the sender is refused.
     */
    @Test
    void anOperatorReplacesTheVotersOfALostDiskAndMovesOneToANewNode() throws Exception {
        named = NODES + 1;
        program = WithSnapshots.class;
        certifyAll(TestCertificates.ca(), TestCertificates.ca(), TestCertificates.ca());
        configure();
        connectWithCertificates();
        found(0);
        awaitReady();
        try (var load = new Load()) {
            load.slow = true;
            load.awaitWrites();
            // So much that the command says how much of it has arrived.
            var random = new java.util.Random(1);
            for (int i = 0; i < 40; i++) {
                byte[] value = new byte[60_000];
                random.nextBytes(value);
                String key = "a-large-" + i;
                String text = java.util.Base64.getEncoder().encodeToString(value);
                put(key, text, 1_000_000 + i);
                load.acknowledged.put(key, text);
            }
            nodes[1].destroyForcibly().waitFor();
            Files.move(directory.resolve("data-1"), directory.resolve("lost-1"));
            start(1);
            assertTrue(lines(1, "with 0 voters") == 1, text(1));

            // What cannot be meant is refused, and says why.
            assertEquals(64, command("replace", 1, id(0), "node-1"));
            assertEquals(64, command("replace", 1, id(0), "0", "node-1"));
            assertTrue(said(1).contains("Usage: "), said(1));
            assertEquals(1, command("replace", 1, UUID.randomUUID().toString(), id(0), "node-1"));
            assertTrue(said(1).contains("The keyspace map has no range"), said(1));
            assertEquals(1, command("replace", 1, id(0), UUID.randomUUID().toString(), "node-1"));
            assertTrue(said(1).contains("is in the group " + id(0) + " now"), said(1));
            assertEquals(1, command("replace", 1, id(0), id(0), "node-3"));
            assertTrue(said(1).contains("so the one on node-3 cannot be replaced"), said(1));
            assertEquals(1, command("replace", 2, id(0), id(0), "node-1"));
            assertTrue(said(2).contains("cannot be replaced by one on node-2"), said(2));
            assertEquals(1, command("delete", 0, id(0)));
            assertTrue(said(0).contains("Only one that was never named"), said(0));

            // Two voters are needed for a step, so this command cannot end. Its caller goes away, and it ends with it.
            nodes[2].destroyForcibly().waitFor();
            var output = directory.resolve("command-1.log");
            Files.delete(output);
            var cut = launch("replace", 1, output, id(0), id(0), "node-1");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (said(1).lines().count() < 2) {
                assertTrue(System.nanoTime() < until && cut.isAlive(), () -> said(1));
                Thread.sleep(50);
            }
            System.out.println("M3-09 said without a second voter: " + said(1).lines().toList());
            cut.destroyForcibly().waitFor();
            await(1, "The command 'replace " + id(0) + " " + id(0) + " node-1' did not come to its end", 0);
            start(2);

            for (int g = 0; g < RANGES; g++) {
                String group = group(g, 0);
                assertEquals(id(g), group, "the first group has the ID of its range");
                Files.delete(output);
                assertEquals(0, command("replace", 1, id(g), group, "node-1"), () -> said(1) + text(1));
                System.out.println("M3-09 range " + g + ": " + said(1).lines().toList());
                assertTrue(said(1).contains("The voter on node-1 serves. The range " + id(g) + " has the group 2 on ["),
                        said(1));
                assertTrue(g != 0 || said(1).matches("(?s).*The state was copied: [1-9]\\d* MiB arrived.*"), said(1));
            }
            // The answer may have been lost.
            assertEquals(0, command("replace", 1, id(0), id(0), "node-1"), () -> said(1));
            awaitReady();
            awaitStatus(0, 1);

            // A new node gets a voter in the place of a healthy one, which is deleted then.
            String second = group(0, SPARE);
            assertEquals(0, command("replace", SPARE, id(0), second, "node-0"), () -> said(SPARE) + text(SPARE));
            assertTrue(said(SPARE).contains("has the group 3 on ["), said(SPARE));
            assertEquals(group(0, 1), group(0, SPARE));
            assertEquals(1, command("delete", SPARE, id(0)));
            deleteOnceSettled(0, 0);
            try (var left = Files.list(directory.resolve("data-0").resolve(NodeRuntime.VOTERS).resolve(id(0)))) {
                assertEquals(List.of("range.lock"), left.map(file -> file.getFileName().toString()).toList());
            }
            assertEquals(1, command("delete", 0, id(0)));
            assertTrue(said(0).contains("The node has no voter of the range"), said(0));
            awaitStatus(0, 0);
            load.awaitWrites();
            load.close();

            var expected = new java.util.TreeMap<>(load.acknowledged);
            assertEquals(expected, scanAll(), "the groups on four nodes");
            // All that the commands did is on disk.
            restart(1);
            restart(0);
            awaitReady();
            assertEquals(expected, scanAll());
        }
    }

    /** M3-09: files of a voter are damaged. It is replaced on another node, and on its own one as the documentation says. */
    @Test
    void anOperatorReplacesVotersThatDoNotStart() throws Exception {
        named = NODES + 1;
        configure();
        found(0);
        awaitReady();
        for (int g = 0; g < RANGES; g++) {
            put((char) ('a' + g) + "-0", "v" + g, g + 1);
        }
        nodes[0].destroy();
        assertTrue(nodes[0].waitFor(40, TimeUnit.SECONDS));
        Path voters = directory.resolve("data-0").resolve(NodeRuntime.VOTERS);
        for (int g : new int[] {1, 2}) {
            try (var files = Files.walk(voters.resolve(id(g)))) {
                var found = files.filter(file -> file.getFileName().toString().equals("raft-meta")).toList();
                assertEquals(1, found.size());
                Files.writeString(found.getFirst(), "damaged");
            }
        }
        start(0);
        assertEquals(1, lines(0, "with 2 voters. These did not start: "), text(0));

        // The range needs them, although they do not run.
        assertEquals(1, command("delete", 0, id(1)));
        assertTrue(said(0).contains("is kept: "), said(0));
        System.out.println("M3-09 a voter that did not start and is needed: " + said(0).lines().toList());
        assertEquals(1, command("replace", 0, id(1), id(1), "node-0"));
        assertTrue(said(0).contains("has or had a voter on node node-0"), said(0));

        // On another node. What is left is deleted.
        assertEquals(0, command("replace", SPARE, id(1), id(1), "node-0"), () -> said(SPARE) + text(SPARE));
        deleteOnceSettled(0, 1);
        assertEquals(1, command("delete", 0, id(1)));
        assertTrue(said(0).contains("The node has no voter of the range " + id(1)), said(0));

        // On the same node.
        nodes[0].destroy();
        assertTrue(nodes[0].waitFor(40, TimeUnit.SECONDS));
        Files.move(voters.resolve(id(2)), directory.resolve("damaged"));
        start(0);
        assertEquals(0, command("replace", 0, id(2), id(2), "node-0"), () -> said(0) + text(0));
        awaitReady();
        awaitStatus(0, 0);

        // The node of a command stops. The voter that was only prepared is deleted, and the range is as before.
        nodes[1].destroyForcibly().waitFor();
        var output = directory.resolve("command-" + SPARE + ".log");
        Files.delete(output);
        var cut = launch("replace", SPARE, output, id(3), id(3), "node-0");
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!said(SPARE).contains("The voter was prepared")) {
            assertTrue(System.nanoTime() < until && cut.isAlive(), () -> said(SPARE));
            Thread.sleep(50);
        }
        nodes[SPARE].destroy();
        assertTrue(nodes[SPARE].waitFor(60, TimeUnit.SECONDS));
        assertEquals(0, nodes[SPARE].exitValue(), text(SPARE));
        assertTrue(cut.waitFor(10, TimeUnit.SECONDS));
        assertEquals(1, cut.exitValue(), said(SPARE));
        start(1);
        start(SPARE);
        assertEquals(0, command("delete", SPARE, id(3)), () -> said(SPARE));
        assertEquals(id(3), group(3, 0), "the first group goes on");
        awaitReady();
        awaitStatus(0, 0);
        for (int g = 0; g < RANGES; g++) {
            assertEquals("v" + g, get((char) ('a' + g) + "-0"));
        }
    }

    /** The next group may have to commit an entry first. */
    private void deleteOnceSettled(int node, int range) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (command("delete", node, id(range)) != 0) {
            assertTrue(System.nanoTime() < until, () -> said(node));
            Thread.sleep(200);
        }
    }

    /** All rows of the collection of one moment, through the client library as a program would. */
    private Map<String, String> scanAll() throws Exception {
        try (var all = openClient();
                var scan = all.collection("letters", AWHILE).scan(ScanRange.all().pageRows(20), AWHILE)) {
            var rows = new java.util.TreeMap<String, String>();
            scan.forEachRemaining(row -> assertEquals(null, rows.put(row.key().key().toUtf8(), row.value().toUtf8())));
            return rows;
        }
    }

    private long metric(int node, String name) throws Exception {
        return health(node, "/metrics").body().lines().filter(line -> line.startsWith(name + " "))
                .mapToLong(line -> Long.parseLong(line.substring(name.length() + 1))).findFirst().orElseThrow();
    }

    /** M3-10: sockets and the disk share the descriptors of a process, and it ends when a file cannot be opened. */
    @Test
    void connectionsWithoutACertificateLeaveTheDiskItsFiles() throws Exception {
        openFiles = 1_024;
        certifyAll(TestCertificates.ca(), TestCertificates.ca(), TestCertificates.ca());
        configure();
        found(0);
        awaitReady();
        connectWithCertificates();
        assertEquals(openFiles, metric(0, "hisardb_open_files_limit"));
        try (var load = new Load()) {
            load.slow = true;
            load.awaitWrites();
            awaitPreferredLeaders();
            String leaders = leaders();
            load.longestMillis();
            var endpoints = new java.util.LinkedHashMap<String, Integer>();
            endpoints.put("clients", clientPorts[0]);
            endpoints.put("nodes", peerPorts[0]);
            endpoints.put("health", healthPorts[0]);
            for (var endpoint : endpoints.entrySet()) {
                var silent = new ArrayList<java.net.Socket>();
                try {
                    for (int i = 0; i < 2 * openFiles; i++) {
                        try {
                            silent.add(new java.net.Socket(InetAddress.getLoopbackAddress(), endpoint.getValue()));
                        } catch (IOException refused) {
                            // On macOS connecting itself may fail if the node closes the connection at once.
                            assertTrue(nodes[0].isAlive(), () -> "The node ended: " + text(0));
                        }
                    }
                    if (!endpoint.getKey().equals("health")) {
                        String of = "{endpoint=\"" + endpoint.getKey() + "\"}";
                        // On Linux the system takes connections faster than the node, which is still counting them.
                        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        long refused = metric(0, "hisardb_connections_refused_total" + of);
                        System.out.println("M3-10 refused of " + endpoint.getKey() + " at first: " + refused);
                        // Those that say nothing are closed after some seconds, maybe before the last one is counted.
                        long open = metric(0, "hisardb_connections" + of);
                        while (refused <= openFiles && System.nanoTime() - until < 0) {
                            Thread.sleep(20);
                            refused = metric(0, "hisardb_connections_refused_total" + of);
                            open = Math.max(open, metric(0, "hisardb_connections" + of));
                        }
                        assertTrue(refused > openFiles, of + " " + refused + " refused of " + 2 * openFiles);
                        long most = metric(0, "hisardb_connections_limit" + of);
                        assertTrue(open <= most && open > most / 2, open + " of " + most);
                        long files = metric(0, "hisardb_open_files");
                        System.out.println("M3-10 open files with silent connections of " + endpoint.getKey() + ": " + files);
                        assertTrue(files < openFiles * 3 / 4, files + " open files");
                    }
                    if (endpoint.getKey().equals("clients")) {
                        // Whoever has a certificate gets in, and an old connection without one leaves.
                        try (var comes = connectWithCertificates()) {
                            assertTrue(led(0) > 0);
                        }
                        connectWithCertificates();
                    } else if (endpoint.getKey().equals("health")) {
                        var first = silent.getFirst();
                        first.setSoTimeout(15_000);
                        assertEquals(-1, first.getInputStream().read(), "one that says nothing ends");
                    }
                    // Clients that are connected go on, and so do the other nodes.
                    load.awaitWrites();
                    Thread.sleep(2_000);
                    load.awaitWrites();
                    assertTrue(nodes[0].isAlive(), () -> text(0));
                    System.out.println("M3-10 longest pause of a range with silent connections of " + endpoint.getKey()
                            + ": " + load.longestMillis() + " ms");
                } finally {
                    for (var each : silent) {
                        each.close();
                    }
                }
                // Then everybody gets in again.
                awaitReady();
                assertEquals(leaders, leaders(), endpoint.getKey());
                try (var again = connectWithCertificates()) {
                    assertTrue(led(0) > 0, endpoint.getKey());
                }
                connectWithCertificates();
                load.awaitWrites();
                load.longestMillis();
            }
            // A node comes back while others keep filling the ports of the nodes that it needs.
            var over = new AtomicBoolean();
            var silent = new java.util.concurrent.ConcurrentLinkedQueue<java.net.Socket>();
            var floods = List.of(peerPorts[0], peerPorts[2]).stream().map(port -> Thread.ofPlatform().start(() -> {
                while (!over.get()) {
                    try {
                        silent.add(new java.net.Socket(InetAddress.getLoopbackAddress(), port));
                        if (silent.size() > openFiles) {
                            silent.remove().close();
                        }
                        Thread.sleep(5);
                    } catch (IOException | InterruptedException refused) {
                        // The next one.
                    }
                }
            })).toList();
            try {
                String refused = "hisardb_connections_refused_total{endpoint=\"nodes\"}";
                long before = metric(0, refused);
                while (metric(0, refused) < before + 200) {
                    assertTrue(nodes[0].isAlive(), () -> text(0));
                    Thread.sleep(50);
                }
                long from = System.nanoTime();
                restart(1);
                awaitReady();
                System.out.println("M3-10 a node is ready again while the ports are filled, after "
                        + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - from) + " ms, connections refused "
                        + (metric(0, refused) - before));
                awaitStatus(0, 0);
            } finally {
                over.set(true);
                for (var flood : floods) {
                    flood.join();
                }
                for (var each : silent) {
                    each.close();
                }
            }
            load.awaitWrites();
            load.close();
            for (var written : load.acknowledged.entrySet()) {
                assertEquals(written.getValue(), get(written.getKey()), written.getKey());
            }
        }
    }

    /** The Java that a client may have. Without the variable it is the one of the test, as on a computer with only that. */
    private static String javaOfClients() {
        String home = System.getenv("HISARDB_JAVA_17_HOME");
        return Path.of(home == null || home.isEmpty() ? System.getProperty("java.home") : home, "bin", "java").toString();
    }

    /** M3-14: collections are created, and used for the first time in each group, while each node is killed once. */
    @Test
    void collectionsAreCreatedAndFirstUsedWhileNodesAreKilled() throws Exception {
        configure();
        found(0);
        awaitReady();
        var places = new java.util.TreeMap<String, String>();
        for (int n = 0; n < NODES; n++) {
            places.put("node-" + n, "127.0.0.1:" + clientPorts[n]);
        }
        var over = new AtomicBoolean();
        var created = new ConcurrentHashMap<String, HisarDbCollection>();
        try (var client = HisarDbClient.open(places, null, incarnation());
                var threads = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var creators = new ArrayList<java.util.concurrent.Future<?>>();
            for (int c = 0; c < 3; c++) {
                int creator = c;
                creators.add(threads.submit(() -> {
                    for (int i = 0; !over.get(); i++) {
                        // Two creators want each name.
                        String name = "c-" + (creator == 2 ? i % 2 : creator) + "-" + (creator == 2 ? i / 2 : i);
                        var collection = client.createHashed(name, AWHILE);
                        var before = created.putIfAbsent(name, collection);
                        assertEquals((before == null ? collection : before).id(), collection.id());
                        for (int p = 0; p < 8; p++) {
                            var key = Key.of(Bytes.utf8("p" + p),
                                    Bytes.utf8("by-" + creator));
                            collection.put(key, Bytes.utf8(name + p), AWHILE);
                            assertEquals(java.util.Optional.of(Bytes.utf8(name + p)), collection.get(key, AWHILE));
                        }
                        // A node that comes back has to catch up on the same disk.
                        Thread.sleep(400);
                    }
                    return null;
                }));
            }
            for (int node = 0; node < NODES; node++) {
                Thread.sleep(4_000);
                nodes[node].destroyForcibly().waitFor();
                Thread.sleep(3_000);
                start(node);
                awaitReady();
            }
            over.set(true);
            for (var creator : creators) {
                creator.get(120, TimeUnit.SECONDS);
            }
            assertEquals(List.copyOf(new java.util.TreeSet<>(created.keySet())), client.collections(AWHILE));
            System.out.println("M3-14 created while nodes were killed: " + created.size());
            for (var each : created.entrySet()) {
                assertEquals(each.getValue().id(), client.collection(each.getKey(), AWHILE).id());
                int creator = each.getKey().charAt(2) - '0';
                for (int p = 0; p < 8; p++) {
                    var by = Bytes.utf8("p" + p);
                    var own = each.getValue().get(Key.of(by,
                            Bytes.utf8("by-" + creator)), AWHILE);
                    var other = each.getValue().get(Key.of(by, Bytes.utf8("by-2")), AWHILE);
                    // One of its creators may have ended before the other one.
                    assertTrue(own.or(() -> other).equals(java.util.Optional.of(Bytes.utf8(each.getKey() + p))));
                }
            }
        }
    }

    /**
     * M3-11: a program that has only the jar for clients, also while its files change. Before the jar come classes with the names
     * of libraries that it uses inside, and none of them can be loaded (ADR 0017).
     */
    @Test
    void aProgramOfAClientRunsWithJava17() throws Exception {
        var jar = Path.of(HisarDbClient.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        assertTrue(jar.getFileName().toString().endsWith(".jar"), jar + " is not the jar that programs get");
        var program17 = jar.resolveSibling("test-classes");
        assertRunsWithJava17(jar);
        assertRunsWithJava17(program17);
        var vectors = directory.resolve("group-vectors.tsv");
        try (var shared = getClass().getResourceAsStream("/io/github/hisardb/v1/group-vectors.tsv")) {
            Files.copy(shared, vectors);
        }
        var compared = directory.resolve("group-vectors.log");
        var check = new ProcessBuilder(javaOfClients(), "-cp", jar + java.io.File.pathSeparator + program17,
                "io.github.hisardb.client.GroupVectors", vectors.toString()).redirectErrorStream(true)
                .redirectOutput(compared.toFile()).start();
        started.add(check);
        assertEquals(0, check.waitFor(), Files.readString(compared));
        assertTrue(Files.readString(compared).contains(" agrees with 17 partition keys"), Files.readString(compared));
        if (System.getenv("HISARDB_JAVA_17_HOME") != null) {
            assertTrue(Files.readString(compared).startsWith("Java 17 "), Files.readString(compared));
        }
        var others = directory.resolve("others");
        for (String each : List.of("com/google/protobuf/ByteString", "com/google/protobuf/GeneratedMessage",
                "com/google/common/base/Preconditions", "io/grpc/Channel", "io/grpc/Status", "io/github/hisardb/v1/PutRequest")) {
            Files.createDirectories(others.resolve(each).getParent());
            Files.writeString(others.resolve(each + ".class"), "of another version");
        }
        var needed = List.of(others.toString(), jar.toString(), program17.toString());
        var ofClients = TestCertificates.ca();
        var ofNodes = TestCertificates.ca();
        certifyAll(TestCertificates.ca(), ofClients, ofNodes);
        configure();
        found(0);
        awaitReady();
        var output = directory.resolve("client-program.log");
        var command = new ArrayList<>(List.of(javaOfClients(), "-cp", String.join(java.io.File.pathSeparator, needed),
                "io.github.hisardb.program.ClientProgram", directory.resolve("client.crt").toString(),
                directory.resolve("client.key").toString(), directory.resolve("nodes.crt").toString(),
                HexFormat.of().formatHex(map.incarnation().toByteArray())));
        for (int n = 0; n < NODES; n++) {
            command.add("node-" + n + "=localhost:" + clientPorts[n]);
        }
        var program = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        started.add(program);
        awaitProgram(program, output, "wrote and read");
        if (System.getenv("HISARDB_JAVA_17_HOME") != null) {
            assertTrue(Files.readString(output).contains("runs with Java 17\n"), Files.readString(output));
        }
        // Another certificate of the client, and another CA of the nodes.
        var nextOfNodes = TestCertificates.ca();
        trust("nodes", ofNodes, nextOfNodes);
        certify("client", ofClients.issue("me").usages(TestCertificates.CLIENTS));
        Thread.sleep(12_000);
        for (int n = 0; n < NODES; n++) {
            certify("serving-" + n, nextOfNodes.issue("node-" + n).usages(TestCertificates.SERVERS));
        }
        for (int n = 0; n < NODES; n++) {
            await(n, "node-" + n + " uses new files for its connections to clients", 0);
        }
        trust("nodes", nextOfNodes);
        Thread.sleep(12_000);
        assertTrue(program.isAlive(), Files.readString(output));
        program.getOutputStream().close();
        assertTrue(program.waitFor(60, TimeUnit.SECONDS), "the program ends");
        assertEquals(0, program.exitValue(), Files.readString(output));
        assertTrue(Files.readString(output).contains("ends with problem none"), Files.readString(output));
        System.out.println("M3-11 " + Files.readAllLines(output).stream().filter(line -> line.startsWith("runs with")).toList());
    }

    private static void awaitProgram(Process program, Path output, String text) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.readString(output).contains(text)) {
            assertTrue(program.isAlive() && System.nanoTime() < until, Files.readString(output));
            Thread.sleep(50);
        }
    }

    /** A class in the format of a later Java would only fail when it is used first. */
    private static void assertRunsWithJava17(Path classes) throws IOException {
        if (Files.isDirectory(classes)) {
            try (var files = Files.walk(classes)) {
                for (var file : files.filter(each -> each.toString().endsWith(".class")).toList()) {
                    try (var in = Files.newInputStream(file)) {
                        assertRunsWithJava17(in, file.toString());
                    }
                }
            }
            return;
        }
        try (var jar = new java.util.jar.JarFile(classes.toFile())) {
            // Classes below META-INF/versions are only for the Java that is named there.
            for (var entry : jar.stream().filter(each -> each.getName().endsWith(".class")
                    && !each.getName().startsWith("META-INF/versions/")).toList()) {
                try (var in = jar.getInputStream(entry)) {
                    assertRunsWithJava17(in, classes.getFileName() + " " + entry.getName());
                }
            }
        }
    }

    private static void assertRunsWithJava17(java.io.InputStream in, String name) throws IOException {
        byte[] start = in.readNBytes(8);
        int format = (start[6] & 0xff) << 8 | start[7] & 0xff;
        assertTrue(format <= 61, () -> name + " has the class format " + format);
    }

    /** M3-04c, and the order in which an operator does it. */
    @Test
    void certificatesAndTheCaAreExchangedUnderLoad() throws Exception {
        tls = true;
        var old = TestCertificates.ca();
        var next = TestCertificates.ca();
        for (int n = 0; n < NODES; n++) {
            trust(n, old);
            certify(n, old.issue("node-" + n));
        }
        String oldCa = old.certificate().getSubjectX500Principal().getName();
        String nextCa = next.certificate().getSubjectX500Principal().getName();
        configure();
        found(0);
        awaitReady();
        try (var load = new Load()) {
            load.slow = true;
            load.awaitWrites();
            awaitStatus(0, 0);
            awaitPreferredLeaders();
            String leaders = leaders();
            load.longestMillis();

            // Too early: nobody trusts its CA, not even the node itself.
            certify(0, next.issue("node-0"));
            await(0, "The new files cannot be used", 0);
            awaitSaid(1, "the new files cannot be used", "CA of the nodes " + oldCa);
            // Still too early: the others do not trust it.
            trust(0, old, next);
            await(0, "node-0 uses new files", 0);
            await(0, "node-0 keeps its old connections to node-1", 0);
            await(0, "node-0 keeps its old connections to node-2", 0);
            awaitSaid(2, "its connections to node-1 are not renewed");
            load.awaitWrites();
            assertEquals(leaders, leaders());
            // The first step comes to its end, and then the second one.
            trust(1, old, next);
            trust(2, old, next);
            for (int other = 1; other < NODES; other++) {
                // That node may have heard of the new certificate before it trusted its CA. Then it kept its connections too.
                await(0, "node-0 has replaced its connections to node-" + other, 0);
            }
            for (int n = 1; n < NODES; n++) {
                certify(n, next.issue("node-" + n));
                await(n, "node-" + n + " has replaced its connections to node-0", 0);
                await(n, "node-" + n + " has replaced its connections to node-" + (3 - n), 0);
            }
            awaitSaid(0, "CA of the nodes " + oldCa, "not needed by any node", "CA of the nodes " + nextCa,
                    "needed by node-0 (its certificate), node-0 (a connection from node-1)");
            load.awaitWrites();
            assertEquals(leaders, leaders(), "no range has another leader");
            System.out.println("M3-04c longest pause of a range while all certificates were renewed "
                    + load.longestMillis() + " ms");
            // The third step.
            for (int n = 0; n < NODES; n++) {
                trust(n, next);
                await(n, "it trusts 1 CAs", 0);
            }
            load.awaitWrites();
            assertEquals(leaders, leaders());
            for (int n = 0; n < NODES; n++) {
                assertEquals(0, lines(n, "does not trust the certificate of this connection"), text(n));
            }
            awaitStatus(0, 0);
            Files.delete(directory.resolve("command-0.log"));
            command("status", 0);
            assertTrue(said(0).contains(nextCa) && !said(0).contains(oldCa), said(0));
            assertTrue(health(0, "/metrics").body().contains("\nhisardb_peer_certificate_files_usable 1\n"));
            System.out.println("M3-04c longest pause of a range in the third step " + load.longestMillis() + " ms");
            load.close();
            for (var written : load.acknowledged.entrySet()) {
                assertEquals(written.getValue(), get(written.getKey()), written.getKey());
            }
        }
    }

    /** M3-04d: clients and nodes prove themselves to each other, and both CAs are exchanged while clients write. */
    @Test
    void clientsAndNodesExchangeTheirCertificatesUnderLoad() throws Exception {
        var peers = TestCertificates.ca();
        var ofClients = TestCertificates.ca();
        var ofNodes = TestCertificates.ca();
        certifyAll(peers, ofClients, ofNodes);
        configure();
        found(0);
        awaitReady();
        // Without a certificate nobody is heard.
        for (int n = 0; n < NODES; n++) {
            var stub = CollectionServiceGrpc.newBlockingStub(channels[n]).withDeadlineAfter(10, TimeUnit.SECONDS);
            var unheard = assertThrows(StatusRuntimeException.class, () -> stub.listCollections(
                    ListCollectionsRequest.newBuilder().setClusterIncarnation(map.incarnation()).build()), "in the clear");
            assertEquals(io.grpc.Status.Code.UNAVAILABLE, unheard.getStatus().getCode(), unheard::toString);
            assertTrue(unheard.getTrailers() == null || !unheard.getTrailers().containsKey(PointRpcService.REJECTION_REASON),
                    "no node has answered");
        }
        useTheClientLibrary();
        String oldCa = ofClients.certificate().getSubjectX500Principal().getName();
        try (var load = new Load()) {
            load.slow = true;
            load.awaitWrites();
            awaitPreferredLeaders();
            String leaders = leaders();
            awaitSaid(0, "certificate of node-2 for clients: ends at", "CA of the clients " + oldCa,
                    "node-1 (1 connection of a client)");
            load.longestMillis();

            // The CA of the clients: first the nodes trust both, then the client changes, then the old one goes.
            var nextOfClients = TestCertificates.ca();
            for (int n = 0; n < NODES; n++) {
                trust("clients-" + n, ofClients, nextOfClients);
                await(n, "node-" + n + " uses new files for its connections to clients", 0);
            }
            certify("client", nextOfClients.issue("me").usages(TestCertificates.CLIENTS));
            // The client looks every 10 s. Its connections stay as they are until a node ends them.
            Thread.sleep(12_000);
            awaitSaid(0, "node-0 (1 connection of a client)");
            for (int n = 0; n < NODES; n++) {
                trust("clients-" + n, nextOfClients);
                await(n, "it trusts 1 CAs", 0);
            }
            load.awaitWrites();
            awaitSaid(0, "CA of the clients " + nextOfClients.certificate().getSubjectX500Principal().getName(),
                    "node-1 (1 connection of a client)");
            assertFalse(said(0).contains(oldCa), said(0));
            for (int n = 0; n < NODES; n++) {
                assertEquals(1, lines(n, "A client is refused, and its connection ends"), text(n));
            }
            assertEquals(leaders, leaders());
            System.out.println("M3-04d longest pause of a range while the CA of the clients was exchanged "
                    + load.longestMillis() + " ms");

            // The CA of the nodes: first the client trusts both, then the nodes change, then the old one goes.
            var nextOfNodes = TestCertificates.ca();
            trust("nodes", ofNodes, nextOfNodes);
            Thread.sleep(12_000);
            for (int n = 0; n < NODES; n++) {
                certify("serving-" + n, nextOfNodes.issue("node-" + n).usages(TestCertificates.SERVERS));
            }
            for (int n = 0; n < NODES; n++) {
                await(n, "node-" + n + " uses new files for its connections to clients", 2);
            }
            trust("nodes", nextOfNodes);
            Thread.sleep(12_000);
            load.awaitWrites();
            assertEquals(java.util.Optional.empty(), client.problem());
            assertEquals(leaders, leaders());
            System.out.println("M3-04d longest pause of a range while the CA of the nodes was exchanged "
                    + load.longestMillis() + " ms");
            assertTrue(health(0, "/metrics").body().contains("\nhisardb_client_certificate_files_usable 1\n"));

            // The CA of the other nodes would let clients in as nodes.
            trust("clients-0", nextOfClients, peers);
            await(0, "is not separate from the CA of the nodes", 0);
            awaitSaid(1, "certificate of node-0 for clients", "the new files cannot be used: The CA of the clients");
            load.close();
            for (var written : load.acknowledged.entrySet()) {
                assertEquals(written.getValue(), get(written.getKey()), written.getKey());
            }
        }
    }

    /** M3-04c: the others refuse node-0 on the connections that it has, until it uses its new certificate. */
    @Test
    void aCaThatIsRemovedTooEarlyCutsOffOneNodeForAMoment() throws Exception {
        tls = true;
        var old = TestCertificates.ca();
        var next = TestCertificates.ca();
        for (int n = 0; n < NODES; n++) {
            trust(n, old, next);
            certify(n, (n == 0 ? old : next).issue("node-" + n));
        }
        configure();
        found(1);
        awaitReady();
        try (var load = new Load()) {
            load.slow = true;
            load.awaitWrites();
            trust(1, next);
            trust(2, next);
            await(1, "it trusts 1 CAs", 0);
            await(2, "it trusts 1 CAs", 0);
            // It is cut off now, and the two others go on.
            load.longestMillis();
            await(0, "does not trust the certificate of this connection any more", 0);
            load.awaitWrites();
            certify(0, next.issue("node-0"));
            await(0, "node-0 uses new files", 0);
            awaitReady();
            awaitStatus(0, 0);
            awaitStatus(0, 1);
            load.awaitWrites();
            System.out.println("M3-04c longest pause of a range with a CA that was removed too early "
                    + load.longestMillis() + " ms");
            load.close();
            for (var written : load.acknowledged.entrySet()) {
                assertEquals(written.getValue(), get(written.getKey()), written.getKey());
            }
        }
    }

    /** Lets connections through until they are cut. */
    private static final class Way implements AutoCloseable {
        private final ServerSocket socket;
        private final java.util.Set<java.net.Socket> open = ConcurrentHashMap.newKeySet();

        Way(int port) throws IOException {
            socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            Thread.ofVirtual().start(() -> {
                try {
                    while (true) {
                        var from = socket.accept();
                        open.add(from);
                        try {
                            var to = new java.net.Socket(InetAddress.getLoopbackAddress(), port);
                            open.add(to);
                            Thread.ofVirtual().start(() -> copy(from, to));
                            Thread.ofVirtual().start(() -> copy(to, from));
                        } catch (IOException nobody) {
                            from.close();
                        }
                    }
                } catch (IOException over) {
                    // The test ends.
                }
            });
        }

        void cut() throws IOException {
            for (var each : java.util.Set.copyOf(open)) {
                each.close();
                open.remove(each);
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
            cut();
        }
    }

    /** M3-04c: a cluster whose certificates have ended goes on as long as its connections, and comes back without a restart. */
    @Test
    void newFilesHealAClusterWhoseCertificatesHaveEnded() throws Exception {
        tls = true;
        var ca = TestCertificates.ca();
        configure();
        var ways = new ArrayList<Way>();
        try {
            var places = new ArrayList<List<Integer>>();
            for (int n = 0; n < NODES; n++) {
                ways.add(new Way(peerPorts[n]));
                places.add(List.of(ways.get(n).socket.getLocalPort()));
            }
            var ends = java.time.Instant.now().plusSeconds(60);
            for (int n = 0; n < NODES; n++) {
                write(n, places.get(0), places.get(1), places.get(2));
                trust(n, ca);
                certify(n, ca.issue("node-" + n).valid(java.time.Instant.now().minusSeconds(60), ends));
            }
            found(0);
            awaitReady();
            assertTrue(java.time.Instant.now().isBefore(ends), "this machine is too slow for the test");
            awaitSaid(0, "certificate of node-0 for other nodes: ENDS SOON");
            for (int g = 0; g < RANGES; g++) {
                put((char) ('a' + g) + "-0", "before", g + 1);
            }
            Thread.sleep(Math.max(0, java.time.Duration.between(java.time.Instant.now(), ends.plusSeconds(12)).toMillis()));
            awaitSaid(0, "certificate of node-0 for other nodes: ENDED", "certificate of node-1 for other nodes: ENDED");
            await(0, "has a certificate for other nodes that has ended", 0);
            for (int g = 0; g < RANGES; g++) {
                put((char) ('a' + g) + "-0", "after", g + 11);
            }
            for (var way : ways) {
                way.cut();
            }
            for (int n = 0; n < NODES; n++) {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (led(n) > 0) {
                    assertTrue(System.nanoTime() < until, text(n));
                    Thread.sleep(100);
                }
            }
            awaitSaid(0, "no leader", "certificate of node-0 for other nodes: ENDED");
            for (int n = 0; n < NODES; n++) {
                certify(n, ca.issue("node-" + n));
            }
            awaitStatus(0, 0);
            for (int g = 0; g < RANGES; g++) {
                assertEquals("after", get((char) ('a' + g) + "-0"));
                put((char) ('a' + g) + "-0", "healed", g + 21);
            }
        } finally {
            for (var way : ways) {
                way.close();
            }
        }
    }

    private void moveAll() throws Exception {
        configure();
        if (tls) {
            for (int n = 0; n < NODES; n++) {
                hosts.put(peerPorts[n], "old-" + n + ".example");
            }
            for (int n = 0; n < NODES; n++) {
                write(n, List.of(peerPorts[0]), List.of(peerPorts[1]), List.of(peerPorts[2]));
            }
        }
        found(0);
        var sockets = new ArrayList<ServerSocket>();
        var both = new ArrayList<List<Integer>>();
        for (int n = 0; n < NODES; n++) {
            sockets.add(new ServerSocket(0, 1, InetAddress.getLoopbackAddress()));
            both.add(List.of(peerPorts[n], sockets.get(n).getLocalPort()));
            if (tls) {
                hosts.put(sockets.get(n).getLocalPort(), "new-" + n + ".example");
            }
        }
        for (var socket : sockets) {
            socket.close();
        }
        try (var load = new Load()) {
            load.slow = true;
            for (int round = 0; round < 2; round++) {
                for (int n = 0; n < NODES; n++) {
                    awaitReady();
                    awaitStatus(0, n);
                    peerPorts[n] = both.get(n).get(round);
                    write(n, both.get(0), both.get(1), both.get(2));
                    load.awaitWrites();
                    load.longestMillis();
                    restart(n);
                    load.awaitWrites();
                    System.out.println("M3-04a round " + round + ", node " + n + ", longest pause of a range "
                            + load.longestMillis() + " ms");
                }
            }
            awaitReady();
            awaitStatus(0, 0);
            // The old places are not needed any more.
            for (int n = 0; n < NODES; n++) {
                write(n, List.of(peerPorts[0]), List.of(peerPorts[1]), List.of(peerPorts[2]));
            }
            restart(0);
            awaitReady();
            awaitStatus(0, 0);
            assertFirstGroups();
            load.close();
            for (var written : load.acknowledged.entrySet()) {
                assertEquals(written.getValue(), get(written.getKey()), written.getKey());
            }
        }
    }

    /** Without the check node-0 would count one node as two. */
    @Test
    void aPlaceThatLeadsToAnotherNodeIsRefusedAndBothLogsNameTheIds() throws Exception {
        configure();
        found(0);
        awaitReady();
        write(0, List.of(peerPorts[0]), List.of(peerPorts[2]), List.of(peerPorts[1]));
        restart(0);
        await(0, "The configuration says that the node node-1 is at", 0);
        await(0, "but the node node-2 is there", 0);
        await(2, "This is the node node-2, and ", 0);
        assertTrue(lines(2, "for the node node-1 came here") > 0, text(2));
        for (int g = 0; g < RANGES; g++) {
            put((char) ('a' + g) + "-0", "v", g + 1);
        }
        assertEquals(1, command("status", 0), () -> said(0));

        write(0, List.of(peerPorts[0]), List.of(peerPorts[1]), List.of(peerPorts[2]));
        restart(0);
        awaitReady();
        awaitStatus(0, 0);
    }

    /** Ratis and HisarDB have connections of their own, and both have to get past places that are closed, silent, another node
     * or no peer endpoint at all. */
    @Test
    void theLastPlaceOfANodeIsUsedIfTheOthersDoNotLeadToIt() throws Exception {
        configure();
        found(0);
        final int closed;
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closed = socket.getLocalPort();
        }
        try (var silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
                var other = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> forward(other, peerPorts[2]));
            awaitReady();
            write(0, List.of(peerPorts[0]),
                    List.of(closed, silent.getLocalPort(), other.getLocalPort(), clientPorts[2], healthPorts[2], peerPorts[1]), List.of(peerPorts[2]));
            restart(0);
            awaitReady();
            awaitStatus(0, 0);
            // The leadership goes back to the preferred node after a minute.
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
            while (!leadsItsRange()) {
                assertTrue(System.nanoTime() < until, () -> text(0));
                Thread.sleep(100);
            }
            // Now node-0 leads only if node-1 follows it.
            nodes[2].destroyForcibly().waitFor();
            long later = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            for (int i = 1; System.nanoTime() < later; i++) {
                put("a-0", "v" + i, i);
            }
            assertTrue(leadsItsRange(), () -> text(0));
            assertTrue(lines(0, "but the node node-2 is there") > 0, () -> text(0));
        }
    }

    private boolean leadsItsRange() throws Exception {
        return health(0, "/metrics").body().contains("\nhisardb_voter_leads{range=\"" + map.ranges().getFirst().groupId()
                + "\"} 1\n");
    }

    private static void forward(ServerSocket from, int port) {
        try {
            while (true) {
                var in = from.accept();
                var out = new java.net.Socket(InetAddress.getLoopbackAddress(), port);
                Thread.ofVirtual().start(() -> copy(in, out));
                Thread.ofVirtual().start(() -> copy(out, in));
            }
        } catch (IOException closed) {
            // The test is over.
        }
    }

    private static void copy(java.net.Socket from, java.net.Socket to) {
        try (from; to) {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (IOException closed) {
            // One side has ended.
        }
    }
}
