package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.node.HisarDb;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.placement.KeyspaceMapFile;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The program that runs a node (M3-08b): three processes that start from their configuration files. */
@Timeout(value = 6, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NodeProgramIT {
    private static final int NODES = 3;
    private static final int RANGES = 4;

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
    private final Process[] nodes = new Process[NODES];
    private final ManagedChannel[] channels = new ManagedChannel[NODES];
    private final int[] peerPorts = new int[NODES];
    private final int[] clientPorts = new int[NODES];
    private KeyspaceMap map;

    @AfterEach
    void end() throws InterruptedException {
        for (var process : started) {
            process.destroyForcibly().waitFor();
        }
        for (var channel : channels) {
            if (channel != null) {
                channel.shutdownNow();
            }
        }
    }

    private void configure() throws IOException {
        var sockets = new ArrayList<ServerSocket>();
        for (int i = 0; i < 3 * NODES; i++) {
            sockets.add(new ServerSocket(0, 1, InetAddress.getLoopbackAddress()));
        }
        var ids = List.of("node-0", "node-1", "node-2");
        var ranges = new ArrayList<KeyspaceMap.Range>();
        for (int g = 0; g < RANGES; g++) {
            ranges.add(new KeyspaceMap.Range(g == 0 ? ByteString.EMPTY : letter(g), g == RANGES - 1 ? null : letter(g + 1),
                    UUID.randomUUID(), ids, ids.get(g % NODES)));
        }
        map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, ranges);
        var file = Files.writeString(directory.resolve("map.yaml"), PlacementProcesses.yaml(map));
        assertEquals(map.digest(), KeyspaceMapFile.readUnchecked(file).digest());
        for (int n = 0; n < NODES; n++) {
            peerPorts[n] = sockets.get(3 * n).getLocalPort();
            clientPorts[n] = sockets.get(3 * n + 1).getLocalPort();
        }
        for (int n = 0; n < NODES; n++) {
            Files.writeString(directory.resolve("node-" + n + ".yaml"), """
                    version: 1
                    node: "node-%d"
                    data: "%s/data-%d"
                    map: {file: "%s", digest: "%s"}
                    peers:
                      listen: "127.0.0.1:%d"
                      addresses: {node-0: ["127.0.0.1:%d"], node-1: ["127.0.0.1:%d"], node-2: ["127.0.0.1:%d"]}
                    clients: {listen: "127.0.0.1:%d"}
                    health: {listen: "127.0.0.1:%d"}
                    """.formatted(n, directory, n, file, HexFormat.of().formatHex(map.digest().toByteArray()),
                    peerPorts[n], peerPorts[0], peerPorts[1], peerPorts[2], clientPorts[n],
                    sockets.get(3 * n + 2).getLocalPort()));
            channels[n] = NettyChannelBuilder.forAddress("127.0.0.1", clientPorts[n]).usePlaintext().disableRetry().build();
        }
        for (var socket : sockets) {
            socket.close();
        }
    }

    private static ByteString letter(int range) {
        return ByteString.copyFromUtf8("" + (char) ('a' + range));
    }

    /** In this process, until the program can do it (M3-08c). */
    private void found() throws Exception {
        var hosts = new ArrayList<RatisPointHost>();
        try {
            var addresses = new java.util.HashMap<String, String>();
            for (int n = 0; n < NODES; n++) {
                addresses.put("node-" + n, "127.0.0.1:" + peerPorts[n]);
            }
            for (int n = 0; n < NODES; n++) {
                Path voters = Files.createDirectories(directory.resolve("data-" + n).resolve(NodeRuntime.VOTERS));
                hosts.add(RatisPointHost.open(voters, RaftPeerId.valueOf("node-" + n), peerPorts[n], map, properties -> {}, null));
                hosts.get(n).introduce(addresses);
            }
            for (var range : map.ranges()) {
                var group = RaftGroup.valueOf(RaftGroupId.valueOf(range.groupId()), range.voters().stream().map(id ->
                        RaftPeer.newBuilder().setId(id).setAddress(addresses.get(id)).build()).toList());
                for (int n = 0; n < NODES; n++) {
                    hosts.get(n).found(new RatisPointHost.Voter(directory.resolve("data-" + n).resolve(NodeRuntime.VOTERS)
                            .resolve(range.groupId().toString()), group, map.incarnation(),
                            Ownership.of(map, range.groupId())));
                }
            }
            for (var range : map.ranges()) {
                bootstrap(hosts, range.groupId());
            }
        } finally {
            for (var host : hosts) {
                host.close();
            }
        }
    }

    private void bootstrap(List<RatisPointHost> hosts, UUID range) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < until) {
            for (var host : hosts) {
                var node = host.node(range).orElse(null);
                try {
                    if (node != null) {
                        node.submit(new PointCommand.Bootstrap(map.incarnation(), System.currentTimeMillis(),
                                node.clusterProfile())).get(2, TimeUnit.SECONDS);
                        return;
                    }
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException notLeading) {
                    // Another one may lead.
                }
            }
            Thread.sleep(50);
        }
        fail("The range " + range + " got no first entry");
    }

    private Path console(int node) {
        return directory.resolve("console-" + node + ".log");
    }

    private Process launch(String command, int node) throws IOException {
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-Xmx512m",
                "-D" + io.github.hisardb.testlog.ChildLogProvider.LEVEL_PROPERTY + "=INFO", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                HisarDb.class.getName(), command, directory.resolve("node-" + node + ".yaml").toString())
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(console(node).toFile())).start();
        started.add(process);
        return process;
    }

    private void start(int node) throws Exception {
        long before = Files.exists(console(node)) ? lines(node, " serves clients on ") : 0;
        nodes[node] = launch("run", node);
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (lines(node, " serves clients on ") == before) {
            assertTrue(nodes[node].isAlive(), () -> "The node ended: " + text(node));
            assertTrue(System.nanoTime() < until, () -> "The node does not serve: " + text(node));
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

    /** One write until it is acknowledged. The same mutation each time, so it happens once. */
    private void put(String key, String value, int suffix) throws InterruptedException {
        var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFromUtf8(value))
                .setClusterIncarnation(map.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), suffix)).build();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
        StatusRuntimeException last = null;
        for (int turn = suffix; System.nanoTime() < until; turn++) {
            try {
                PointServiceGrpc.newBlockingStub(channels[Math.floorMod(turn, NODES)])
                        .withDeadlineAfter(3, TimeUnit.SECONDS).put(request);
                return;
            } catch (StatusRuntimeException failed) {
                last = failed;
                Thread.sleep(5);
            }
        }
        throw new AssertionError("Nobody acknowledged " + key, last);
    }

    private String get(String key) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
        StatusRuntimeException last = null;
        for (int turn = 0; System.nanoTime() < until; turn++) {
            try {
                var found = PointServiceGrpc.newBlockingStub(channels[turn % NODES]).withDeadlineAfter(3, TimeUnit.SECONDS)
                        .get(GetRequest.newBuilder().setKey(ByteString.copyFromUtf8(key)).build());
                return found.hasValue() ? found.getValue().toStringUtf8() : "missing";
            } catch (StatusRuntimeException failed) {
                last = failed;
                Thread.sleep(5);
            }
        }
        throw new AssertionError("Nobody answered for " + key, last);
    }

    /** How many ranges the node leads: only a leader answers a read. */
    private int led(int node) {
        int led = 0;
        for (int g = 0; g < RANGES; g++) {
            try {
                PointServiceGrpc.newBlockingStub(channels[node]).withDeadlineAfter(3, TimeUnit.SECONDS)
                        .get(GetRequest.newBuilder().setKey(ByteString.copyFromUtf8((char) ('a' + g) + "-0")).build());
                led++;
            } catch (StatusRuntimeException elsewhere) {
                // Another node leads it.
            }
        }
        return led;
    }

    /** Clients that write to each range, and the longest time in which a range acknowledged nothing. */
    private final class Load implements AutoCloseable {
        private final Map<String, String> acknowledged = new ConcurrentHashMap<>();
        private final AtomicBoolean over = new AtomicBoolean();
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
        found();
        var starts = new ArrayList<java.util.concurrent.FutureTask<Void>>();
        for (int n = 0; n < NODES; n++) {
            int node = n;
            var start = new java.util.concurrent.FutureTask<Void>(() -> {
                start(node);
                return null;
            });
            Thread.ofPlatform().daemon().start(start);
            starts.add(start);
        }
        for (var start : starts) {
            start.get();
        }
        var stops = new ArrayList<Long>();
        var kills = new ArrayList<Long>();
        try (var load = new Load()) {
            for (int g = 0; g < RANGES; g++) {
                get((char) ('a' + g) + "-0");
            }
            for (boolean kill : new boolean[] {false, true}) {
                var left = new ArrayList<>(List.of(0, 1, 2));
                while (!left.isEmpty()) {
                    // The node that came back last catches up. Until M3-08d nothing tells when it has.
                    Thread.sleep(6_000);
                    int node = left.stream().max(java.util.Comparator.comparingInt(this::led)).orElseThrow();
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
        start(0);
        Path voters = directory.resolve("data-0").resolve(NodeRuntime.VOTERS);
        try (var files = Files.list(voters)) {
            assertEquals(List.of(), files.filter(Files::isDirectory).toList());
        }
        assertTrue(text(0).contains("has no data") && text(0).contains("with 0 voters"), text(0));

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
}
