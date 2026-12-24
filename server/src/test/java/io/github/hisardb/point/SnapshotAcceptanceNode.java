package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.placement.KeyspaceMapFile;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * One node of the acceptance measurement of ADR 0013 (M2-02e), a process of its own with the limits of the server.
 * {@link SnapshotAcceptanceProbe} starts it and gives it commands, one line each.
 */
final class SnapshotAcceptanceNode {
    static final String ANSWER = "@@";
    static final String STALL = "##";
    /** A wake-up this late says that the machine or the process stood still. */
    private static final long LATE_MILLIS = 50;

    private SnapshotAcceptanceNode() {}

    /** Calls {@code stalled} with how late a thread woke up and for how long the garbage collection ran meanwhile. */
    static void watchStalls(BiConsumer<Long, Long> stalled) {
        Thread.ofPlatform().daemon().name("stalls").start(() -> {
            long last = System.nanoTime();
            long lastCollected = collectedMillis();
            while (true) {
                LockSupport.parkNanos(5_000_000);
                long now = System.nanoTime();
                long late = (now - last) / 1_000_000 - 5;
                long collected = collectedMillis();
                if (late > LATE_MILLIS) {
                    stalled.accept(late, collected - lastCollected);
                }
                last = System.nanoTime();
                lastCollected = collected;
            }
        });
    }

    private static long collectedMillis() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionTime).sum();
    }

    /** ROOT MAP DIGEST NODE SECONDS PEER=ADDRESS... */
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
        var map = KeyspaceMapFile.read(Path.of(arguments[1]), ByteString.copyFrom(HexFormat.of().parseHex(arguments[2])));
        var id = RaftPeerId.valueOf(arguments[3]);
        Thread.ofPlatform().daemon().name("watchdog").start(() -> {
            LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(Long.parseLong(arguments[4])));
            Runtime.getRuntime().halt(4);
        });
        var addresses = new HashMap<String, String>();
        for (int i = 5; i < arguments.length; i++) {
            String[] peer = arguments[i].split("=", 2);
            addresses.put(peer[0], peer[1]);
        }
        String own = addresses.get(id.toString());
        var host = RatisPointHost.open(root, id, Integer.parseInt(own.substring(own.indexOf(':') + 1)), map, properties -> {
            properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
            properties.setLong(RatisPointNode.PREFERRED_LEADER_AFTER_KEY, 5_000);
            System.getProperties().stringPropertyNames().stream().filter(name -> name.startsWith("hisardb.point.")
                    || name.startsWith("raft.server."))
                    .forEach(name -> properties.set(name, System.getProperty(name)));
        }, null);
        // How much longer each write of a group's log takes, before its sync.
        Map<UUID, Long> slow = new ConcurrentHashMap<>();
        var starting = new ArrayList<FutureTask<RatisPointNode>>();
        for (var range : map.ranges()) {
            if (!range.voters().contains(id.toString())) {
                continue;
            }
            var group = RaftGroup.valueOf(RaftGroupId.valueOf(range.groupId()), range.voters().stream()
                    .map(voter -> RaftPeer.newBuilder().setId(voter).setAddress(addresses.get(voter)).build()).toList());
            var voter = new RatisPointHost.Voter(root.resolve(range.groupId().toString()), group, map.incarnation(),
                    Ownership.of(map, range.groupId()), index -> {
                        long millis = slow.getOrDefault(range.groupId(), 0L);
                        if (millis > 0) {
                            LockSupport.parkNanos(millis * 1_000_000);
                        }
                    }, (term, index, command) -> {}, (sender, receiver) -> true);
            var start = new FutureTask<>(() -> Files.exists(voter.directory().resolve(VoterGenesis.MANIFEST))
                    ? host.recover(voter) : host.start(voter));
            starting.add(start);
            Thread.ofPlatform().daemon().name("start-" + range.groupId()).start(start);
        }
        for (var start : starting) {
            start.get();
        }
        host.startSnapshots(addresses);
        var server = host.serveLoopback(Clock.systemUTC());
        watchStalls((late, collected) -> System.out.println(STALL + late + " " + collected));
        System.out.println(ANSWER + server.getPort() + " " + ProcessHandle.current().pid());
        var commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String line = commands.readLine(); line != null; line = commands.readLine()) {
            String[] words = line.split(" ");
            String result;
            try {
                result = answer(host, map, slow, words);
            } catch (Exception | AssertionError failed) {
                result = "failed " + String.valueOf(failed).replace('\n', ' ');
            }
            System.out.println(ANSWER + result);
        }
        // The driver is gone.
        Runtime.getRuntime().halt(5);
    }

    private static String answer(RatisPointHost host, KeyspaceMap map, Map<UUID, Long> slow, String[] words)
            throws Exception {
        List<UUID> own = map.ranges().stream().filter(range -> range.voters().contains(host.id()))
                .map(KeyspaceMap.Range::groupId).toList();
        switch (words[0]) {
            case "bootstrap" -> {
                var node = host.node(UUID.fromString(words[1])).orElseThrow();
                node.submit(new PointCommand.Bootstrap(map.incarnation(), System.currentTimeMillis(),
                        node.clusterProfile())).get(5, TimeUnit.SECONDS);
                return "ok";
            }
            // "slow MILLIS [GROUP...]", without groups for all: the disk of the node is slow.
            case "slow" -> {
                var groups = words.length > 2 ? Arrays.stream(words).skip(2).map(UUID::fromString).toList() : own;
                groups.forEach(group -> slow.put(group, Long.parseLong(words[1])));
                return "ok";
            }
            case "deaf" -> {
                host.snapshots().hearNoCoordinator(Set.of(Arrays.copyOfRange(words, 1, words.length)));
                return "ok";
            }
            // GROUP=LEADS,TERM for each voter.
            case "state" -> {
                var all = new ArrayList<String>();
                for (var group : own) {
                    var node = host.node(group).orElse(null);
                    if (node != null) {
                        all.add(group + "=" + (node.isLeader() ? 1 : 0) + "," + node.currentTerm());
                    }
                }
                return String.join(" ", all);
            }
            // GROUP=APPLIED,BASE,IMAGES for each voter.
            case "logs" -> {
                var all = new ArrayList<String>();
                for (var group : own) {
                    var node = host.node(group).orElse(null);
                    if (node != null) {
                        long[] log = node.logState();
                        all.add(group + "=" + log[0] + "," + log[1] + "," + log[2]);
                    }
                }
                return String.join(" ", all);
            }
            // GROUP=HOLDS,RAN_OUT,ANSWERS,NANOS for each voter.
            case "holds" -> {
                var all = new ArrayList<String>();
                for (var group : own) {
                    var node = host.node(group).orElse(null);
                    if (node != null) {
                        var counters = node.scans().hold().counters();
                        all.add(group + "=" + counters.holds() + "," + counters.ranOut() + "," + counters.answers()
                                + "," + counters.heldNanos());
                    }
                }
                return String.join(" ", all);
            }
            // How many answers waited, in steps of 10 ms, over all groups.
            case "waits" -> {
                var sum = new long[AnswerHold.WAIT_STEPS];
                for (var group : own) {
                    var node = host.node(group).orElse(null);
                    if (node != null) {
                        var waits = node.scans().hold().waits();
                        Arrays.setAll(sum, i -> sum[i] + waits[i]);
                    }
                }
                return Arrays.stream(sum).mapToObj(Long::toString).collect(Collectors.joining(","));
            }
            case "coordinator" -> {
                var counters = host.snapshots().ask(SnapshotCoordinator::counters);
                return counters.rounds() + "," + counters.attempts() + "," + counters.taken() + "," + counters.gaveUp()
                        + "," + counters.sentOn() + "," + counters.unreachable() + "," + counters.mostAttempts();
            }
            // Whether no hold, view or work of a coordinator is left, and what is.
            case "idle" -> {
                var left = new ArrayList<String>();
                if (!host.snapshots().ask(SnapshotCoordinator::idle)) {
                    left.add("coordinator");
                }
                for (var group : own) {
                    var node = host.node(group).orElse(null);
                    if (node != null && (node.scans().hold().holds() || node.liveSnapshots() > 0)) {
                        left.add(group + ":" + node.liveSnapshots());
                    }
                }
                return left.isEmpty() ? "idle" : String.join(" ", left);
            }
            default -> throw new IllegalArgumentException(words[0]);
        }
    }
}
