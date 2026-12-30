package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.ProtoUtils;

/** One host with a voter of each group in a process of its own, which can die at a step of a voter's restart. */
final class PointHostProcess implements AutoCloseable {
    /** Dies this long after the voter was fenced, instead of at a step. */
    static final String AFTER = "AFTER-";
    /**
     * Dies as soon as this file of the first voter exists, or with a final {@code +} once it has grown. A {@code *} may
     * end the first part of the path.
     */
    static final String CREATED = "CREATED-";

    /** The file with the keyspace map of the node, or empty. */
    private static final String MAP = "hisardb.test.map";
    private static final String PLACES = "hisardb.test.places";

    private final Path control;
    private final Process process;

    private PointHostProcess(Path control, Process process) {
        this.control = control;
        this.process = process;
    }

    static PointHostProcess start(HostCluster cluster, int host, Path control, boolean recover, String dieAt)
            throws IOException {
        Files.createDirectory(control);
        var map = cluster.maps.length == 0 ? null : Files.writeString(control.resolve("map.yaml"),
                PlacementProcesses.yaml(cluster.maps[host]));
        var command = new ArrayList<String>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-D" + MAP + "=" + (map == null ? "" : map),
                "-D" + MAP + ".digest=" + (map == null ? "" : java.util.HexFormat.of()
                        .formatHex(cluster.maps[host].digest().toByteArray())),
                "-D" + HostCluster.TLS_FILES + "=" + HostCluster.tlsFiles(),
                "-D" + PLACES + "=" + String.join(",", cluster.places().entrySet().stream()
                        .map(place -> place.getKey() + "=" + place.getValue()).toList()), "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                Child.class.getName(), cluster.hostRoot(host).toString(), control.toString(),
                cluster.id(host).toString(), Base64.getEncoder().encodeToString(cluster.incarnation.toByteArray()),
                Boolean.toString(recover), dieAt, cluster.id(1).toString()));
        for (var group : cluster.groups) {
            command.add(Base64.getEncoder().encodeToString(ProtoUtils.toRaftGroupProtoBuilder(group).build()
                    .toByteArray()));
        }
        return new PointHostProcess(control, new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(control.resolve("console.log").toFile()).start());
    }

    /** The test reaches only the voters of its own process, so one of them has to lead: this one rarely stands. */
    private static void following(org.apache.ratis.conf.RaftProperties properties) {
        HostCluster.installing(properties);
        org.apache.ratis.server.RaftServerConfigKeys.Rpc.setTimeoutMin(properties,
                org.apache.ratis.util.TimeDuration.valueOf(4, TimeUnit.SECONDS));
        org.apache.ratis.server.RaftServerConfigKeys.Rpc.setTimeoutMax(properties,
                org.apache.ratis.util.TimeDuration.valueOf(5, TimeUnit.SECONDS));
    }

    void awaitFile(String name) throws IOException, InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.exists(control.resolve(name))) {
            if (!process.isAlive() || System.nanoTime() > until) {
                throw new AssertionError("The child did not report " + name + ":" + System.lineSeparator() + console());
            }
            Thread.sleep(10);
        }
    }

    /** Lets the child fence its voter of the first group. */
    void fence() throws IOException {
        Files.createFile(control.resolve("fence"));
    }

    int awaitDeath() throws IOException, InterruptedException {
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            throw new AssertionError("The child did not die:" + System.lineSeparator() + console());
        }
        return process.exitValue();
    }

    String console() throws IOException {
        return Files.readString(control.resolve("console.log"));
    }

    String consoleOrFailure() {
        try {
            return console();
        } catch (IOException unreadable) {
            return unreadable.toString();
        }
    }

    @Override
    public void close() throws InterruptedException {
        process.destroyForcibly().waitFor();
    }

    static final class Child {
        /**
         * The status of a SIGKILL. {@link ProcessExit#now} gives it, not {@link Runtime#halt}: that still runs the exit
         * handlers of the C library, which take RocksDB's static data from under a store that opens.
         */
        static final int KILLED = 137;

        public static void main(String[] arguments) {
            try {
                run(arguments);
            } catch (Throwable failure) {
                failure.printStackTrace();
                Runtime.getRuntime().halt(3);
            }
        }

        private static void run(String[] arguments) throws Exception {
            Path root = Files.createDirectories(Path.of(arguments[0]));
            Path control = Path.of(arguments[1]);
            var id = RaftPeerId.valueOf(arguments[2]);
            var incarnation = ByteString.copyFrom(Base64.getDecoder().decode(arguments[3]));
            boolean recover = Boolean.parseBoolean(arguments[4]);
            String dieAt = arguments[5];
            var groups = new ArrayList<RaftGroup>();
            var reachable = RaftPeerId.valueOf(arguments[6]);
            for (int i = 7; i < arguments.length; i++) {
                groups.add(PointVoterProcess.Child.readGroup(arguments[i]));
            }
            var places = java.util.Arrays.stream(System.getProperty(PLACES).split(",")).map(place -> place.split("="))
                    .collect(java.util.stream.Collectors.toMap(place -> place[0], place -> place[1]));
            int port = HostCluster.port(places.get(id.toString()));
            HostCluster.configure(places);
            var map = System.getProperty(MAP).isEmpty() ? null
                    : io.github.hisardb.placement.KeyspaceMapFile.read(Path.of(System.getProperty(MAP)),
                            ByteString.copyFrom(java.util.HexFormat.of().parseHex(System.getProperty(MAP + ".digest"))));
            var host = map == null ? RatisPointHost.open(root, id, port, groups.size(), PointHostProcess::following)
                    : RatisPointHost.open(root, id, port, map, properties -> {
                        properties.setBoolean(RatisPointNode.NAMED_PEERS_KEY, true);
                        following(properties);
                    }, null);
            if (dieAt.startsWith(CREATED)) {
                String name = dieAt.substring(CREATED.length());
                boolean grows = name.endsWith("+");
                String[] path = (grows ? name.substring(0, name.length() - 1) : name).split("/", 2);
                Thread.ofPlatform().daemon().start(() -> {
                    java.io.File file = null;
                    while (file == null) {
                        String[] first = path[0].endsWith("*") ? root.resolve("group-0").toFile().list((parent, child) ->
                                child.startsWith(path[0].substring(0, path[0].length() - 1))) : new String[] {path[0]};
                        for (String directory : first == null ? new String[0] : first) {
                            var candidate = root.resolve("group-0").resolve(directory)
                                    .resolve(path.length > 1 ? path[1] : "").toFile();
                            // A temporary file may be renamed between two looks. The kill then follows the rename.
                            String kept = candidate.getName().endsWith(".tmp") ? candidate.getName()
                                    .substring(0, candidate.getName().length() - ".tmp".length()) : candidate.getName();
                            if (candidate.exists() || new java.io.File(candidate.getParentFile(), kept).exists()) {
                                file = candidate;
                            }
                        }
                    }
                    long length = file.length();
                    while (grows && file.length() <= length) {
                        Thread.onSpinWait();
                    }
                    ProcessExit.now(KILLED);
                });
            }
            var voters = new java.util.ArrayList<RatisPointHost.Voter>();
            for (int g = 0; g < groups.size(); g++) {
                voters.add(new RatisPointHost.Voter(root.resolve("group-" + g), groups.get(g), incarnation,
                        map == null ? null : Ownership.of(map, groups.get(g).getGroupId().getUuid())));
            }
            host.announce(voters);
            for (var voter : voters) {
                if (map != null) {
                    // The record exists once the founding was asked for here.
                    if (java.nio.file.Files.exists(voter.directory().resolve(RangeDirectory.RECORD))) {
                        host.recover(voter);
                    } else {
                        host.found(voter);
                    }
                    continue;
                }
                // An orchestrator decides in the same way: only a published identity makes a voter.
                if (recover && java.nio.file.Files.exists(voter.directory().resolve(VoterGenesis.MANIFEST))) {
                    host.recover(voter);
                } else {
                    host.start(voter);
                }
            }
            var first = groups.getFirst().getGroupId();
            host.onStep((group, step) -> {
                if (step.name().equals(dieAt)) {
                    // Like a SIGKILL: nothing closes and no hook runs.
                    ProcessExit.now(KILLED);
                }
                if (step == RatisPointHost.Step.FENCED && dieAt.startsWith(AFTER)) {
                    long delay = Long.parseLong(dieAt.substring(AFTER.length()));
                    Thread.ofPlatform().daemon().start(() -> {
                        java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(delay));
                        ProcessExit.now(KILLED);
                    });
                }
            });
            Thread.ofPlatform().daemon().start(() -> followOnly(host, groups, reachable));
            report(control, "ready");
            long until = System.nanoTime() + TimeUnit.MINUTES.toNanos(3);
            while (!Files.exists(control.resolve("fence"))) {
                if (System.nanoTime() > until) {
                    Runtime.getRuntime().halt(3);
                }
                Thread.sleep(5);
            }
            host.node(first).orElseThrow().machine().failStopDivision("test", null);
            // The parent, or the hook, ends the process.
            Thread.sleep(TimeUnit.MINUTES.toMillis(3));
            Runtime.getRuntime().halt(3);
        }

        /** Hands every leadership that it wins all the same to a voter that the test reaches. */
        private static void followOnly(RatisPointHost host, List<RaftGroup> groups, RaftPeerId reachable) {
            var client = org.apache.ratis.protocol.ClientId.randomId();
            for (long call = 0;; call++) {
                for (var group : groups) {
                    try {
                        var node = host.node(group.getGroupId());
                        if (node.isPresent() && node.get().division().getInfo().isLeader()) {
                            var division = node.get().division();
                            // A later group of the range has another ID, and may not have the voter that is asked for.
                            var now = division.getGroup();
                            var next = now.getPeer(reachable) != null ? reachable : now.getPeers().stream()
                                    .map(peer -> peer.getId()).filter(id -> groups.getFirst().getPeer(id) != null
                                            && !id.equals(division.getId())).findFirst().orElseThrow();
                            division.getRaftServer().transferLeadership(
                                    new org.apache.ratis.protocol.TransferLeadershipRequest(client, division.getId(),
                                            now.getGroupId(), call, next, 2_000));
                        }
                    } catch (IOException tryAgain) {
                        // The voter restarts, or it does not lead any more.
                    }
                }
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            }
        }

        private static void report(Path control, String name) throws IOException {
            Path staged = Files.createFile(control.resolve(name + ".tmp"));
            Files.move(staged, control.resolve(name), StandardCopyOption.ATOMIC_MOVE);
        }
    }
}
