package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.placement.KeyspaceMapFile;
import io.github.hisardb.v1.PointServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.TimeDuration;

/**
 * A node of a cluster with a keyspace map, in a process of its own: a voter of each group that the map gives it and one
 * client endpoint. It takes commands on its standard input, one line each, and answers each with a line on its output.
 */
final class PlacementNodeProcess implements AutoCloseable {
    /** An option for the JVM of a node: it takes part in snapshots over several groups. */
    static final String SNAPSHOTS = "hisardb.test.snapshots";
    /** The ID of a node that this one does not reach for snapshots: it connects, and nobody answers. */
    static final String DEAD_PATH = "hisardb.test.dead-path";
    /** A seed: what this node sends to the other ones for snapshots, and their answers, take the {@link SlowPath}. */
    static final String SLOW_PATHS = "hisardb.test.slow-paths";
    /** The node keeps the settings that a server has by default. The tests need a short log and other times. */
    static final String AS_SERVED = "hisardb.test.as-served";
    private static final String ANSWER = "@@";

    private final Process process;
    private final Path console;
    private final BlockingQueue<String> answers = new LinkedBlockingQueue<>();
    private final Thread reader;
    private volatile ManagedChannel channel;

    PlacementNodeProcess(Path root, Path mapFile, KeyspaceMap map, List<RaftPeer> peers, int node, Path console,
            int seconds, List<String> options) throws Exception {
        this.console = console;
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-Xmx512m"));
        command.addAll(options);
        command.addAll(List.of(
                "-D" + io.github.hisardb.testlog.ChildLogProvider.LEVEL_PROPERTY + "=INFO", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                Child.class.getName(), root.toString(), mapFile.toString(),
                HexFormat.of().formatHex(map.digest().toByteArray()), peers.get(node).getId().toString(),
                Integer.toString(seconds)));
        peers.forEach(peer -> command.add(peer.getId() + "=" + peer.getAddress()));
        process = new ProcessBuilder(command).redirectErrorStream(true).start();
        reader = Thread.ofPlatform().daemon().name("console-" + node).start(this::readConsole);
    }

    /** Waits until every voter has started and the endpoint serves. */
    void awaitReady() throws Exception {
        String ready = answer(90);
        channel = NettyChannelBuilder.forAddress("127.0.0.1", Integer.parseInt(ready)).usePlaintext().disableRetry()
                .build();
    }

    private void readConsole() {
        try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
                var out = Files.newBufferedWriter(console)) {
            for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                if (line.startsWith(ANSWER)) {
                    answers.add(line.substring(ANSWER.length()));
                } else {
                    out.write(line);
                    out.newLine();
                    out.flush();
                }
            }
        } catch (IOException ended) {
            // A killed process can end in the middle of a line.
        }
    }

    private String answer(int seconds) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < until) {
            String line = answers.poll(100, TimeUnit.MILLISECONDS);
            if (line != null) {
                return line;
            }
            if (!process.isAlive()) {
                // Its last answer, to "stop" for example, can still be on the way through the reader.
                reader.join(TimeUnit.SECONDS.toMillis(10));
                line = answers.poll();
                if (line != null) {
                    return line;
                }
                break;
            }
        }
        throw new IOException("The node did not answer; "
                + (process.isAlive() ? "alive" : "exit " + process.exitValue() + " after " + lastWords()) + ", console "
                + console);
    }

    /** The end of the console without the frames of stack traces. */
    private String lastWords() throws IOException {
        var lines = Files.readAllLines(console).stream().filter(line -> !line.strip().startsWith("at ")).toList();
        return String.join(" | ", lines.subList(Math.max(0, lines.size() - 4), lines.size()));
    }

    synchronized String ask(String command) throws Exception {
        process.getOutputStream().write((command + "\n").getBytes(StandardCharsets.UTF_8));
        process.getOutputStream().flush();
        return answer(60);
    }

    /** In a cluster whose map is for collections. */
    io.github.hisardb.v1.CollectionServiceGrpc.CollectionServiceBlockingStub collections() {
        return io.github.hisardb.v1.CollectionServiceGrpc.newBlockingStub(channel);
    }

    PointServiceGrpc.PointServiceBlockingStub stub() {
        return PointServiceGrpc.newBlockingStub(channel);
    }

    /** As a virtual machine that stands still: no thread runs, and the connections stay open. */
    void pause(long millis) throws Exception {
        signal("STOP");
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } finally {
            signal("CONT");
        }
    }

    private void signal(String name) throws Exception {
        int exit = new ProcessBuilder("kill", "-" + name, Long.toString(process.pid())).inheritIO().start().waitFor();
        if (exit != 0) {
            throw new IOException("kill -" + name + " ended with " + exit);
        }
    }

    boolean isAlive() {
        return process.isAlive();
    }

    Path console() {
        return console;
    }

    void kill() throws InterruptedException {
        process.destroyForcibly().waitFor();
        if (channel != null) {
            channel.shutdownNow();
        }
    }

    /** Closes the node in order and waits for its end. */
    void stop() throws Exception {
        ask("stop");
        channel.shutdownNow();
        if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new AssertionError("The node did not stop in order, console " + console);
        }
    }

    @Override
    public void close() throws InterruptedException {
        kill();
    }

    static final class Child {
        /** Accepts and never answers. The garbage collection would close it if nothing held it. */
        private static java.net.ServerSocket nobody;

        public static void main(String[] arguments) {
            try {
                run(arguments);
            } catch (Throwable failure) {
                failure.printStackTrace();
                Runtime.getRuntime().halt(3);
            }
        }

        private static void run(String[] arguments) throws Exception {
            // A voter is founded once, with its node. One that is gone later has lost its disk, and an operator replaces it.
            boolean first = Files.notExists(Path.of(arguments[0]));
            Path root = Files.createDirectories(Path.of(arguments[0]));
            var map = KeyspaceMapFile.read(Path.of(arguments[1]),
                    ByteString.copyFrom(HexFormat.of().parseHex(arguments[2])));
            var id = RaftPeerId.valueOf(arguments[3]);
            Thread.ofPlatform().daemon().name("watchdog").start(() -> {
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(Long.parseLong(arguments[4])));
                Runtime.getRuntime().halt(4);
            });
            var addresses = new java.util.HashMap<String, String>();
            for (int i = 5; i < arguments.length; i++) {
                String[] peer = arguments[i].split("=", 2);
                addresses.put(peer[0], peer[1]);
            }
            String own = addresses.get(id.toString());
            var host = RatisPointHost.open(root, id, Integer.parseInt(own.substring(own.indexOf(':') + 1)), map,
                    properties -> {
                        properties.setInt(RatisPointHost.VOTERS_KEY, map.ranges().size());
                        if (!Boolean.getBoolean(AS_SERVED)) {
                            HostCluster.installing(properties);
                            properties.setLong(RatisPointHost.PLACES_KEY, 1_000);
                            properties.setLong(RatisPointNode.PREFERRED_LEADER_AFTER_KEY, 3_000);
                        }
                        if (Boolean.getBoolean(SNAPSHOTS)) {
                            properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
                            properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 5_000);
                        }
                        // For runs by hand, for example on a small volume.
                        System.getProperties().stringPropertyNames().stream().filter(name ->
                                name.startsWith("hisardb.point.")).forEach(name ->
                                        properties.set(name, System.getProperty(name)));
                        if (Boolean.getBoolean(AS_SERVED)) {
                            return;
                        }
                        // A vote is synced before it is sent. On macOS, where a full sync is slow, a group finds no leader
                        // with 150 to 300 ms while the other groups keep the disk busy. On Linux it does (M1-28).
                        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(1, TimeUnit.SECONDS));
                        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(2, TimeUnit.SECONDS));
                    }, null);
            host.introduce(addresses);
            Map<UUID, Set<String>> cut = new ConcurrentHashMap<>();
            var voters = new ConcurrentHashMap<UUID, RatisPointHost.Voter>();
            var commands = new ConcurrentHashMap<UUID, String>();
            // Two nodes that do not hear each other, in every group.
            Set<String> parted = ConcurrentHashMap.newKeySet();
            var starting = new ArrayList<java.util.concurrent.FutureTask<Void>>();
            var present = new ArrayList<RatisPointHost.Voter>();
            for (var range : map.ranges()) {
                var group = RaftGroup.valueOf(RaftGroupId.valueOf(range.groupId()), range.voters().stream()
                        .map(voter -> RaftPeer.newBuilder().setId(voter).setAddress(addresses.get(voter)).build()).toList());
                cut.put(range.groupId(), Set.of());
                var voter = new RatisPointHost.Voter(root.resolve(range.groupId().toString()), group, map.incarnation(),
                        Ownership.of(map, range.groupId()), index -> {}, (term, index, command) -> {},
                        (sender, receiver) -> !cut.get(range.groupId()).contains(sender.toString())
                                && !cut.get(range.groupId()).contains(receiver.toString())
                                && !(parted.contains(sender.toString()) && parted.contains(receiver.toString())
                                        && !sender.equals(receiver)));
                voters.put(range.groupId(), voter);
                // All at the same time, so that a node with many voters is not away for the sum of their starts.
                var start = new java.util.concurrent.FutureTask<Void>(() -> {
                    if (Files.exists(voter.directory().resolve(RangeDirectory.DELETED))) {
                        host.delete(voter);
                    } else if (Files.exists(voter.directory().resolve(RangeDirectory.RECORD))) {
                        host.recover(voter);
                    } else if (first && range.voters().contains(id.toString())) {
                        host.found(voter);
                    }
                    return null;
                });
                starting.add(start);
                if (Files.exists(voter.directory().resolve(RangeDirectory.RECORD))) {
                    present.add(voter);
                }
            }
            host.announce(present);
            for (var start : starting) {
                Thread.ofPlatform().daemon().name("start-voter").start(start);
            }
            for (var start : starting) {
                start.get();
            }
            if (Boolean.getBoolean(SNAPSHOTS)) {
                var reached = new java.util.HashMap<>(addresses);
                if (Long.getLong(SLOW_PATHS) != null) {
                    for (var other : addresses.entrySet()) {
                        if (!other.getKey().equals(id.toString())) {
                            reached.put(other.getKey(), SlowPath.to(other.getValue(), Long.getLong(SLOW_PATHS)));
                        }
                    }
                }
                if (System.getProperty(DEAD_PATH) != null) {
                    nobody = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
                    reached.put(System.getProperty(DEAD_PATH), "127.0.0.1:" + nobody.getLocalPort());
                }
                host.startSnapshots(reached);
            }
            var server = host.serveLoopback(Clock.systemUTC());
            System.out.println(ANSWER + server.getPort());
            var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            for (String line = input.readLine(); line != null; line = input.readLine()) {
                String[] words = line.split(" ");
                switch (words[0]) {
                    // Every node hears which nodes are cut off from one group: "cut <group> [<node>...]".
                    case "cut" -> {
                        cut.put(UUID.fromString(words[1]), Set.of(java.util.Arrays.copyOfRange(words, 2, words.length)));
                        System.out.println(ANSWER + "ok");
                    }
                    case "part" -> {
                        parted.clear();
                        parted.addAll(List.of(words).subList(1, words.length));
                        System.out.println(ANSWER + "ok");
                    }
                    case "snapshots" -> System.out.println(ANSWER + snapshots(host, map));
                    case "bootstrap" -> {
                        String result = "ok";
                        try {
                            var node = host.node(UUID.fromString(words[1])).orElseThrow();
                            node.submit(new PointCommand.Bootstrap(map.incarnation(), System.currentTimeMillis(),
                                    node.clusterProfile())).get(5, TimeUnit.SECONDS);
                        } catch (Exception failed) {
                            result = "failed " + String.valueOf(failed).replace('\n', ' ');
                        }
                        System.out.println(ANSWER + result);
                    }
                    // The operator's commands take long, so they run aside: "replace <range> <group> <node> <seconds>".
                    case "replace", "delete" -> {
                        var range = UUID.fromString(words[1]);
                        commands.put(range, "running");
                        Thread.ofPlatform().daemon().name("operator-" + range).start(() -> {
                            String result;
                            try {
                                if (words[0].equals("delete")) {
                                    host.delete(voters.get(range));
                                    result = "ok";
                                } else {
                                    var step = host.replace(voters.get(range), UUID.fromString(words[2]), words[3],
                                            java.time.Duration.ofSeconds(Long.parseLong(words[4])));
                                    result = "ok " + step.number() + " " + step.successor() + " " + String.join(",",
                                            step.voters().stream().map(Succession.Voter::node).toList());
                                }
                            } catch (Exception failed) {
                                result = "failed " + String.valueOf(failed).replace('\n', ' ');
                            }
                            System.out.println("The operator's " + String.join(" ", words) + ": " + result);
                            commands.put(range, result);
                        });
                        System.out.println(ANSWER + "ok");
                    }
                    case "result" -> System.out.println(ANSWER + commands.getOrDefault(UUID.fromString(words[1]), "none"));
                    case "voter" -> System.out.println(ANSWER + voterState(host, UUID.fromString(words[1])));
                    case "state" -> System.out.println(ANSWER + state(host, map));
                    case "checkpoint" -> {
                        String result = "ok";
                        try {
                            host.node(UUID.fromString(words[1])).orElseThrow().takeCheckpoint(20).orElseThrow();
                        } catch (IOException | RuntimeException failed) {
                            result = "failed " + String.valueOf(failed).replace('\n', ' ');
                        }
                        System.out.println(ANSWER + result);
                    }
                    case "stop" -> {
                        server.shutdownNow().awaitTermination(20, TimeUnit.SECONDS);
                        host.close();
                        System.out.println(ANSWER + "ok");
                        System.out.flush();
                        System.exit(0);
                    }
                    default -> throw new IllegalArgumentException(line);
                }
            }
            // The test is gone.
            Runtime.getRuntime().halt(5);
        }

        /** Whether nothing of a snapshot is left here, and how many scans over several groups this node coordinated. */
        private static String snapshots(RatisPointHost host, KeyspaceMap map) throws Exception {
            boolean idle = host.snapshots().ask(SnapshotCoordinator::idle);
            for (var range : map.ranges()) {
                var node = host.node(range.groupId()).orElse(null);
                // A node may have no voter of a range.
                idle &= node == null || !node.scans().hold().holds() && node.liveSnapshots() == 0;
            }
            return (idle ? 1 : 0) + " " + host.snapshots().ask(SnapshotCoordinator::counters).taken();
        }

        private static String voterState(RatisPointHost host, UUID range) {
            try {
                return host.status(RaftGroupId.valueOf(range)).state().toString();
            } catch (NullPointerException none) {
                return "NONE";
            }
        }

        /** For each group in key order: leader or not, term, flushed, applied, reloads of an installed base. */
        private static String state(RatisPointHost host, KeyspaceMap map) {
            var all = new ArrayList<String>();
            for (var range : map.ranges()) {
                try {
                    var node = host.node(range.groupId()).orElseThrow();
                    var progress = node.logProgress();
                    all.add((node.isLeader() ? 1 : 0) + "," + node.currentTerm() + "," + progress.flushed() + ","
                            + progress.applied() + "," + node.reloadsStarted());
                } catch (IOException | RuntimeException restarting) {
                    all.add("0,-1,-1,-1,0");
                }
            }
            return String.join(" ", all);
        }
    }
}
