package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;

/**
 * Research harness for M2-04: how much space a node with many voters needs beyond what it holds. Three nodes run in
 * processes of their own, because the background threads of RocksDB belong to a process. The first one has a volume for
 * itself, whose free space is read every 10 ms.
 *
 * <p>Arguments: {@code run MEASURED_DIR OTHERS_DIR VOTERS LIVE_MIB VALUE_BYTES STEADY_SECONDS}. System properties
 * {@code space.*} set the sizes of every voter in MiB: {@code debt}, {@code allowance}, {@code pending}, {@code segment},
 * {@code reserve}, {@code headroom}; {@code space.java} holds options for the JVM of each node.
 *
 * <p>{@code full} instead of {@code run} writes new keys until the volumes are full, and restarts all voters then, first
 * with checkpoints and then without. Each node needs a volume of its own, of the same size, because a follower cannot
 * refuse what the leader sends: {@code OTHERS_DIR/node-1} and {@code OTHERS_DIR/node-2}. With {@code space.left} the last
 * restart finds only that many MiB free on each volume (M2-08): the rest is taken while no node runs.
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-28-space-of-many-voters.md.
 */
public final class VoterSpaceProbe {
    private static final int NODES = 3;
    private static final long MIB = 1L << 20;

    private VoterSpaceProbe() {
    }

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable failure) {
            failure.printStackTrace();
            System.exit(1);
        }
    }

    private static void run(String[] args) throws Exception {
        if (args[0].equals("full")) {
            new Run(Path.of(args[1]), Path.of(args[2]), Integer.parseInt(args[3]), Long.parseLong(args[4]) * MIB,
                    Integer.parseInt(args[5]), Integer.parseInt(args[6])).fillVolumes();
        } else if (args[0].equals("node")) {
            new Node(Path.of(args[1]), Integer.parseInt(args[2]), args[3].split(","), Integer.parseInt(args[4]),
                    ByteString.copyFrom(HexFormat.of().parseHex(args[5]))).serve();
        } else {
            new Run(Path.of(args[1]), Path.of(args[2]), Integer.parseInt(args[3]), Long.parseLong(args[4]) * MIB,
                    Integer.parseInt(args[5]), Integer.parseInt(args[6])).measure();
        }
        // Idle threads of shared pools must not hold the process.
        System.exit(0);
    }

    private static long mib(String name, long byDefault) {
        return Long.getLong("space." + name, byDefault) * MIB;
    }

    private static void tune(RaftProperties properties) {
        properties.setLong(RatisPointNode.PREFERRED_LEADER_AFTER_KEY, 0);
        properties.setLong(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, TimeUnit.HOURS.toMillis(20));
        // One disk carries three nodes, so an entry may wait longer than a disk of its own would let it.
        properties.setLong(RatisPointNode.LEADER_STALL_LIMIT_KEY, TimeUnit.MINUTES.toMillis(10));
        properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, mib("reserve", 1024));
        properties.setLong(RatisPointNode.STORAGE_HEADROOM_KEY, mib("headroom", 1024));
        properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, mib("debt", 204));
        properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, mib("allowance", 16));
        if (Long.getLong("space.pending") != null) {
            var pending = SizeInBytes.valueOf(mib("pending", 0));
            RaftServerConfigKeys.Write.setByteLimit(properties, pending);
            RaftServerConfigKeys.Log.setQueueByteLimit(properties, (int) pending.getSize());
        }
        // Ratis keeps this many entries that a base covers. Its own default is 1,024.
        RaftServerConfigKeys.Log.setPurgeGap(properties, Integer.getInteger("space.purge-gap", 1));
        if (Long.getLong("space.segment") != null) {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(mib("segment", 0)));
        }
    }

    /** One node. It reads its orders from standard input and answers each with a line. */
    private static final class Node {
        private final Path root;
        private final RaftPeerId id;
        private final int port;
        private final List<RaftGroup> groups = new ArrayList<>();
        private final ByteString incarnation;
        private RatisPointHost host;
        private final AtomicInteger suffix;
        private volatile List<Turns.Turn> held = List.of();

        Node(Path root, int index, String[] ports, int voters, ByteString incarnation) {
            this.root = root;
            this.id = RaftPeerId.valueOf("point-" + index);
            this.port = Integer.parseInt(ports[index]);
            this.incarnation = incarnation;
            // Mutation IDs must differ between the nodes and between the runs of one.
            this.suffix = new AtomicInteger((int) (System.currentTimeMillis() / 1000 % 500_000) * 1000 + index * 300);
            var peers = IntStream.range(0, NODES).mapToObj(n -> RaftPeer.newBuilder().setId("point-" + n)
                    .setAddress("127.0.0.1:" + ports[n]).build()).toList();
            for (int g = 0; g < voters; g++) {
                groups.add(RaftGroup.valueOf(RaftGroupId.valueOf(new UUID(incarnation.byteAt(0), g + 1)), peers));
            }
        }

        void serve() throws Exception {
            Files.createDirectories(root);
            host = RatisPointHost.open(root, id, port, groups.size(), VoterSpaceProbe::tune, (reason, cause) -> {
                System.out.println("STOP " + reason + " " + cause);
                for (Throwable link = cause; link != null; link = link.getCause()) {
                    System.out.println("STOP cause " + link);
                    for (var other : link.getSuppressed()) {
                        System.out.println("STOP suppressed " + other);
                    }
                }
                Runtime.getRuntime().halt(3);
            });
            var orders = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            for (String line = orders.readLine(); line != null; line = orders.readLine()) {
                var words = line.split(" ");
                System.out.println("DONE " + switch (words[0]) {
                    case "start" -> start(false);
                    case "recover" -> start(true);
                    case "hold" -> hold();
                    case "release" -> release();
                    case "fill" -> fill(Integer.parseInt(words[1]), Integer.parseInt(words[2]),
                            Double.parseDouble(words[3]), Boolean.parseBoolean(words[4]));
                    case "state" -> state();
                    default -> throw new IllegalArgumentException(line);
                });
            }
            Runtime.getRuntime().halt(0);
        }

        private String start(boolean recover) throws IOException {
            var voters = new ArrayList<RatisPointHost.Voter>();
            for (int g = 0; g < groups.size(); g++) {
                voters.add(new RatisPointHost.Voter(root.resolve("voter-" + g), groups.get(g), incarnation));
            }
            if (recover) {
                host.announce(voters);
            }
            for (var voter : voters) {
                if (recover) {
                    host.recover(voter);
                } else {
                    host.start(voter);
                }
            }
            return "started";
        }

        /** Nobody publishes a checkpoint until the release, as if each took very long. */
        private String hold() throws InterruptedException {
            var turns = new ArrayList<Turns.Turn>();
            for (int i = 0; i < ProcessLimits.DEFAULT_CHECKPOINTS; i++) {
                turns.add(host.limits().checkpoints().take(() -> false));
            }
            held = turns;
            return "held";
        }

        private String release() {
            held.forEach(Turns.Turn::close);
            held = List.of();
            return "released";
        }

        private RatisPointNode node(int g) {
            return host.node(groups.get(g).getGroupId()).orElse(null);
        }

        /**
         * Overwrites {@code keys} keys of each group that this node leads, for {@code seconds} or, if {@code toBound},
         * until its Puts are held by the debt or the space.
         */
        private String fill(int keys, int valueBytes, double seconds, boolean toBound) throws Exception {
            long until = System.nanoTime() + (long) (seconds * 1e9);
            var written = new AtomicLong();
            var refused = new java.util.concurrent.ConcurrentHashMap<String, AtomicLong>();
            var threads = new ArrayList<Thread>();
            int led = 0;
            for (int g = 0; g < groups.size(); g++) {
                var node = node(g);
                if (node == null || !node.isLeader()) {
                    continue;
                }
                led++;
                await(() -> {
                    if (!node.isLeader()) {
                        // The group begins with its new leader, whose Puts fail until then.
                        return true;
                    }
                    try {
                        node.submit(new PointCommand.Bootstrap(incarnation, PointFaultCluster.NOW, node.clusterProfile()))
                                .get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException failure) {
                        // At Critical and at the bound not even this is taken. The group was bootstrapped long before.
                        if (!(failure.getCause() instanceof StorageSpace.SpaceLow
                                || failure.getCause() instanceof ReplayDebt.Backlog)) {
                            throw failure;
                        }
                    }
                    return true;
                });
                var next = new AtomicInteger();
                int group = g;
                for (int w = 0; w < Integer.getInteger("space.writers", 4); w++) {
                    int writer = w;
                    threads.add(Thread.ofPlatform().start(() -> {
                        var random = new Random(group * 31L + writer);
                        var bytes = new byte[valueBytes];
                        int refusals = 0;
                        while (System.nanoTime() < until) {
                            int n = next.getAndIncrement();
                            if (!toBound && seconds > 100_000 && n >= keys) {
                                return;
                            }
                            random.nextBytes(bytes);
                            try {
                                node.submit(new PointCommand.Put(ByteString.copyFromUtf8("key-" + n % keys),
                                        ByteString.copyFrom(bytes), incarnation,
                                        PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix.getAndIncrement()),
                                        PointFaultCluster.NOW)).get(60, TimeUnit.SECONDS);
                                written.addAndGet(valueBytes);
                                refusals = 0;
                            } catch (ExecutionException failure) {
                                refused.computeIfAbsent(name(failure), any -> new AtomicLong()).incrementAndGet();
                                if (toBound && failure.getCause() instanceof ReplayDebt.Backlog && ++refusals == 20) {
                                    return;
                                }
                                java.util.concurrent.locks.LockSupport.parkNanos(50_000_000);
                            } catch (InterruptedException | TimeoutException failure) {
                                refused.computeIfAbsent(name(failure), any -> new AtomicLong()).incrementAndGet();
                            }
                        }
                    }));
                }
            }
            for (var thread : threads) {
                thread.join();
            }
            return "led=" + led + " written_mib=" + written.get() / MIB + " refused=" + refused;
        }

        private static String name(Throwable failure) {
            return (failure.getCause() == null ? failure : failure.getCause()).getClass().getSimpleName();
        }

        private String state() throws IOException {
            var text = new StringBuilder();
            int behind = 0;
            int led = 0;
            int missing = 0;
            var levels = new java.util.TreeMap<String, Integer>();
            for (int g = 0; g < groups.size(); g++) {
                var node = node(g);
                if (node == null) {
                    missing++;
                    continue;
                }
                var progress = node.logProgress();
                behind += progress.applied() < progress.flushed() ? 1 : 0;
                led += node.isLeader() ? 1 : 0;
                if (g == 0) {
                    text.append("reserve ").append(node.storage().reserveBytes() / MIB).append(" MiB,");
                }
                levels.merge(node.storage().level().toString(), 1, Integer::sum);
                node.storage().restartCheck().ifPresent(check -> text.append(check.atMillis()).append('/')
                        .append(check.usableBytes() / MIB).append(','));
            }
            return "missing=" + missing + " behind=" + behind + " led=" + led + " levels=" + levels + " checks=" + text;
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void await(Condition condition) throws Exception {
        long until = System.nanoTime() + TimeUnit.MINUTES.toNanos(10);
        Exception last = null;
        while (System.nanoTime() < until) {
            try {
                if (condition.holds()) {
                    return;
                }
            } catch (ExecutionException | TimeoutException notYet) {
                last = notYet;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("Waited too long", last);
    }

    private static final class Child {
        final Process process;
        private final BufferedReader answers;

        Child(Path root, int index, String ports, int voters, String incarnation) throws IOException {
            var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "--enable-native-access=ALL-UNNAMED"));
            command.addAll(Arrays.asList(System.getProperty("space.java", "-Xmx3g").split(" ")));
            System.getProperties().stringPropertyNames().stream().filter(name -> name.startsWith("space.")
                    && !name.equals("space.java")).forEach(name -> command.add("-D" + name + "="
                            + System.getProperty(name)));
            command.addAll(List.of("-cp", System.getProperty("java.class.path"), VoterSpaceProbe.class.getName(), "node",
                    root.toString(), Integer.toString(index), ports, Integer.toString(voters), incarnation));
            process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.appendTo(
                    Path.of(System.getProperty("java.io.tmpdir"), "voter-space-" + index + ".log").toFile())).start();
            Runtime.getRuntime().addShutdownHook(new Thread(process::destroyForcibly));
            answers = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
        }

        void order(String line) throws IOException {
            process.getOutputStream().write((line + "\n").getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().flush();
        }

        String answer() throws IOException {
            for (String line = answers.readLine(); line != null; line = answers.readLine()) {
                if (line.startsWith("DONE ")) {
                    return line.substring(5);
                }
                System.out.println("  node: " + line);
            }
            throw new IOException("The node ended");
        }

        String ask(String line) throws IOException {
            order(line);
            return answer();
        }
    }

    private static final class Run {
        private final Path measured;
        private final Path others;
        private final int voters;
        private final int keys;
        private final int valueBytes;
        private final int seconds;
        private final String ports;
        private final String incarnation;
        private final Child[] nodes = new Child[NODES];
        /** Milliseconds and usable bytes. */
        private final List<long[]> samples = java.util.Collections.synchronizedList(new ArrayList<>());

        Run(Path measured, Path others, int voters, long liveBytes, int valueBytes, int seconds) throws IOException {
            this.measured = Files.createDirectories(measured);
            this.others = others;
            this.voters = voters;
            this.keys = (int) Math.max(1, liveBytes / valueBytes);
            this.valueBytes = valueBytes;
            this.seconds = seconds;
            var sockets = new ArrayList<ServerSocket>();
            for (int i = 0; i < NODES; i++) {
                sockets.add(new ServerSocket(0));
            }
            this.ports = String.join(",", sockets.stream().map(s -> Integer.toString(s.getLocalPort())).toList());
            for (var socket : sockets) {
                socket.close();
            }
            this.incarnation = HexFormat.of().formatHex(PointFaultCluster.newIncarnation().toByteArray());
        }

        private Child open(int index) throws IOException {
            return nodes[index] = new Child((index == 0 ? measured : others).resolve("node-" + index), index, ports, voters,
                    incarnation);
        }

        private List<String> all(String order) throws IOException {
            for (var node : nodes) {
                node.order(order);
            }
            var answers = new ArrayList<String>();
            for (var node : nodes) {
                answers.add(node.answer());
            }
            return answers;
        }

        private void quiet() throws Exception {
            await(() -> {
                var states = all("state");
                return states.stream().allMatch(state -> state.startsWith("missing=0 behind=0 "))
                        && states.stream().mapToInt(state -> Integer.parseInt(state.replaceAll(".* led=(\\d+) .*", "$1")))
                                .sum() == voters;
            });
        }

        private long usable() throws IOException {
            return Files.getFileStore(measured).getUsableSpace();
        }

        private long logBytes() throws IOException {
            try (Stream<Path> files = Files.walk(measured)) {
                return files.filter(file -> file.getFileName().toString().startsWith("log_")).mapToLong(file -> {
                    try {
                        return Files.size(file);
                    } catch (IOException gone) {
                        return 0;
                    }
                }).sum();
            }
        }

        /** What the files of the node take. A file that a store shares with an image counts for the store. */
        private String parts() throws IOException {
            var sizes = new java.util.HashMap<Object, long[]>();
            try (Stream<Path> files = Files.walk(measured)) {
                for (var file : (Iterable<Path>) files::iterator) {
                    try {
                        var found = Files.readAttributes(file, "unix:ino,size,isRegularFile");
                        if ((Boolean) found.get("isRegularFile")) {
                            String path = file.toString();
                            int part = path.contains("/raft/") ? 0 : path.contains("/checkpoints/") ? 2
                                    : path.endsWith(".log") ? 3 : 1;
                            long[] entry = sizes.computeIfAbsent(found.get("ino"), any -> new long[] {part, 0});
                            entry[0] = entry[0] == 2 ? part : entry[0];
                            entry[1] = (Long) found.get("size");
                        }
                    } catch (IOException gone) {
                        // It was deleted meanwhile.
                    }
                }
            } catch (java.io.UncheckedIOException gone) {
                return "files changed";
            }
            var sums = new long[4];
            sizes.values().forEach(entry -> sums[(int) entry[0]] += entry[1]);
            return "logs " + sums[0] / MIB + ", stores " + sums[1] / MIB + ", images alone " + sums[2] / MIB
                    + ", write-ahead logs " + sums[3] / MIB + " MiB";
        }

        private void say(String phase, String text) throws IOException {
            System.out.printf("%s %s: free %d MiB; %s; %s%n",
                    java.time.LocalTime.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS), phase, usable() / MIB,
                    parts(), text);
        }

        private long least(long from) {
            synchronized (samples) {
                return samples.stream().filter(s -> s[0] >= from).mapToLong(s -> s[1]).min().orElseThrow();
            }
        }

        /** The most that the free space fell within {@code millis}, since {@code from}. */
        private long steepest(long from, long millis) {
            var window = new java.util.ArrayDeque<long[]>();
            long most = 0;
            synchronized (samples) {
                for (var sample : samples) {
                    if (sample[0] < from) {
                        continue;
                    }
                    while (!window.isEmpty() && sample[0] - window.peekFirst()[0] > millis) {
                        window.pollFirst();
                    }
                    while (!window.isEmpty() && window.peekLast()[1] <= sample[1]) {
                        window.pollLast();
                    }
                    window.addLast(sample);
                    most = Math.max(most, window.peekFirst()[1] - sample[1]);
                }
            }
            return most;
        }

        private void sample() {
            Thread.ofPlatform().daemon().start(() -> {
                try {
                    while (true) {
                        samples.add(new long[] {System.currentTimeMillis(), usable()});
                        for (int n = 1; mode != null && n < NODES; n++) {
                            leastOfOthers[n] = Math.min(leastOfOthers[n],
                                    Files.getFileStore(others.resolve("node-" + n)).getUsableSpace());
                        }
                        Thread.sleep(10);
                    }
                } catch (IOException | InterruptedException ended) {
                    System.out.println("No more samples: " + ended);
                }
            });
        }

        /** The least free space of the other nodes, whose volumes are their own only if these are filled. */
        private final long[] leastOfOthers = {Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE};
        private String mode;

        private String others() {
            return "least of the other nodes " + leastOfOthers[1] / MIB + " and " + leastOfOthers[2] / MIB + " MiB";
        }

        void fillVolumes() throws Exception {
            mode = "full";
            sample();
            for (int n = 0; n < NODES; n++) {
                open(n);
            }
            all("start");
            quiet();
            say("empty", nodes[0].ask("state"));
            for (String checkpoints : List.of("with", "without")) {
                long began = System.currentTimeMillis();
                if (checkpoints.equals("without")) {
                    all("hold");
                }
                for (int round = 0; round < 4; round++) {
                    var filled = all("fill 10000000 " + valueBytes + " " + seconds + " false");
                    say(checkpoints + " checkpoints, writes", "least " + least(began) / MIB + " MiB; "
                            + nodes[0].ask("state") + " " + filled);
                }
                quiet();
                Thread.sleep(5_000);
                long before = usable();
                for (var node : nodes) {
                    node.process.destroyForcibly().waitFor();
                }
                boolean tight = checkpoints.equals("without") && Long.getLong("space.left") != null;
                if (tight) {
                    leave(mib("left", 0));
                    say("no node runs", "");
                }
                long restarted = System.currentTimeMillis();
                for (int n = 0; n < NODES; n++) {
                    open(n);
                }
                if (checkpoints.equals("without") && !tight) {
                    all("hold");
                }
                all("recover");
                if (tight) {
                    say("the nodes answer", all("state").toString());
                }
                quiet();
                System.out.printf("All voters serve %.1f s after the start; free at the least %d MiB, %s%n",
                        (System.currentTimeMillis() - restarted) / 1e3, least(restarted) / MIB, others());
                Thread.sleep(5_000);
                say(checkpoints + " checkpoints, restart of all nodes", "free before " + before / MIB + ", least "
                        + least(restarted) / MIB + " MiB; " + all("state"));
            }
            if (Long.getLong("space.left") == null) {
                all("release");
            } else {
                for (var root : roots()) {
                    Files.delete(root.resolve(BALLAST));
                }
            }
            Thread.sleep(40_000);
            say("end", "least of all " + least(0) / MIB + " MiB, " + others() + "; " + all("state"));
        }

        private static final String BALLAST = "ballast";

        private List<Path> roots() {
            return List.of(measured, others.resolve("node-1"), others.resolve("node-2"));
        }

        /** Takes all of each volume but {@code bytes}. */
        private void leave(long bytes) throws IOException {
            var block = java.nio.ByteBuffer.allocate((int) MIB);
            for (var root : roots()) {
                try (var file = java.nio.channels.FileChannel.open(root.resolve(BALLAST),
                        java.nio.file.StandardOpenOption.CREATE_NEW, java.nio.file.StandardOpenOption.WRITE)) {
                    while (Files.getFileStore(root).getUsableSpace() > bytes) {
                        block.clear();
                        file.write(block);
                        // The free space counts a block once it has its place.
                        if (file.size() % (64 * MIB) == 0) {
                            file.force(false);
                        }
                    }
                }
            }
        }

        void measure() throws Exception {
            sample();
            long empty = usable();
            for (int n = 0; n < NODES; n++) {
                open(n);
            }
            all("start");
            quiet();
            say("empty", "taken by the start " + (empty - usable()) / MIB + " MiB");
            say("live data", all("fill " + keys + " " + valueBytes + " 200000 false").toString());
            quiet();
            long began = System.currentTimeMillis();
            long before = usable();
            var filled = all("fill " + keys + " " + valueBytes + " " + seconds + " false");
            say("steady", "at the least " + (before - least(began)) / MIB + " MiB below the start; most in 1 s "
                    + steepest(began, 1_000) / MIB + ", 2 s " + steepest(began, 2_000) / MIB + ", 5 s "
                    + steepest(began, 5_000) / MIB + " MiB; " + filled);
            quiet();
            Thread.sleep(3_000);
            all("hold");
            began = System.currentTimeMillis();
            before = usable();
            filled = all("fill " + keys + " " + valueBytes + " 600 true");
            quiet();
            Thread.sleep(5_000);
            say("at the debt bound", "took " + (before - usable()) / MIB + " MiB; most in 1 s " + steepest(began, 1_000) / MIB
                    + " MiB; " + filled);

            before = usable();
            long log = logBytes();
            nodes[0].process.destroyForcibly().waitFor();
            long killed = usable();
            began = System.currentTimeMillis();
            open(0).ask("hold");
            nodes[0].ask("recover");
            quiet();
            var state = nodes[0].ask("state");
            long least = least(began);
            long replayed = System.currentTimeMillis();
            Thread.sleep(15_000);
            say("restart of all", String.format("%.1f s; log %d MiB; free before the kill %d, after %d, least %d, least"
                    + " later %d MiB; most in 1 s %d MiB; %s", (replayed - began) / 1e3, log / MIB, before / MIB,
                    killed / MIB, least / MIB, least(replayed) / MIB, steepest(began, 1_000) / MIB, state));
            all("release");
            Thread.sleep(20_000);
            say("checkpoints again", "");
            nodes[0].process.destroyForcibly().waitFor();
            // Enough that every log is purged, so that each voter of the first node needs an image.
            await(() -> nodes[1].ask("state").matches(".* led=[^0].*") || nodes[2].ask("state").matches(".* led=[^0].*"));
            for (int round = 0; round < 2; round++) {
                nodes[1].order("fill " + keys + " " + valueBytes + " " + seconds + " false");
                nodes[2].order("fill " + keys + " " + valueBytes + " " + seconds + " false");
                System.out.println("  away: " + nodes[1].answer() + " " + nodes[2].answer());
            }
            before = usable();
            began = System.currentTimeMillis();
            open(0).ask("recover");
            quiet();
            say("back after a purge", String.format("%.1f s; free before %d, least %d MiB; most in 1 s %d MiB; %s",
                    (System.currentTimeMillis() - began) / 1e3, before / MIB, least(began) / MIB,
                    steepest(began, 1_000) / MIB, nodes[0].ask("state")));
            Thread.sleep(10_000);
            say("end", all("state").toString());
        }
    }
}
