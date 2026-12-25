import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.SetConfigurationRequest;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.TimeDuration;

/**
 * Feasibility prototype for M2B-01: can one setConfiguration of Ratis 3.2.1 replace a voter whose disk is lost, with a
 * new identity, while the leader is stopped at a random moment? Each round starts three voters, destroys one with its
 * directory, starts a fourth one with a new ID that knows the configuration without itself, and asks for the change
 * until the group has the new voters. A writer counts what was acknowledged. At the end another old voter is stopped
 * for good, and every acknowledged entry must be in the state machine of the group that is left.
 *
 * <p>Only Ratis with the patches of HisarDB, in one process: no HisarDB code, no installs, and a stopped server closes
 * in order instead of losing its power. Arguments: {@code DIR ROUNDS SEED}. Not a test.
 */
public final class MembershipProbe {
    private static final class Counter extends BaseStateMachine {
        private final AtomicLong applied = new AtomicLong();

        @Override
        public CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
            var entry = transaction.getLogEntry();
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            return CompletableFuture.completedFuture(Message.valueOf(Long.toString(applied.incrementAndGet())));
        }
    }

    private record Node(RaftServer server, Counter counter) {}

    private static final RaftGroupId GROUP = RaftGroupId.valueOf(new UUID(7, 7));
    private static int port = 21_000;

    private static RaftProperties properties(Path directory, int port) {
        var properties = new RaftProperties();
        GrpcConfigKeys.Server.setPort(properties, port);
        RaftServerConfigKeys.setStorageDir(properties, List.of(directory.toFile()));
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(300, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(600, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, org.apache.ratis.util.SizeInBytes.valueOf("64KB"));
        return properties;
    }

    private static Node start(Path root, RaftPeer peer, RaftGroup group, boolean fresh) throws Exception {
        if (fresh) {
            // As HisarDB creates a voter (FirstStart), so that Ratis always recovers and never formats.
            Path raft = Files.createDirectories(root.resolve(peer.getId().toString()).resolve(GROUP.getUuid().toString()));
            Path current = Files.createDirectory(raft.resolve("current"));
            org.apache.ratis.server.raftlog.segmented.LogMark.create(raft);
            Files.write(current.resolve("raft-meta.conf"), LogEntryProto.newBuilder().setConfigurationEntry(
                    RaftConfigurationProto.newBuilder().addAllPeers(group.getPeers().stream()
                            .map(RaftPeer::getRaftPeerProto).toList())).build().toByteArray());
            Files.writeString(current.resolve("raft-meta"), "term=0\nvotedFor=\n");
        }
        // Ratis wants a server in the group it is given. The stored configuration, which is read first, decides.
        var with = new ArrayList<>(group.getPeers());
        if (group.getPeer(peer.getId()) == null) {
            with.add(peer);
        }
        var counter = new Counter();
        var server = RaftServer.newBuilder().setServerId(peer.getId()).setStateMachine(counter).setGroup(RaftGroup.valueOf(GROUP, with))
                .setProperties(properties(root.resolve(peer.getId().toString()), Integer.parseInt(peer.getAddress().split(":")[1])))
                .setOption(RaftStorage.StartupOption.RECOVER).build();
        server.start();
        return new Node(server, counter);
    }

    private static RaftClient client(RaftGroup group) {
        var properties = new RaftProperties();
        RaftClientConfigKeys.Rpc.setRequestTimeout(properties, TimeDuration.valueOf(2, TimeUnit.SECONDS));
        return RaftClient.newBuilder().setProperties(properties).setRaftGroup(group)
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(10, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS)))
                .build();
    }

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable failed) {
            failed.printStackTrace();
            Runtime.getRuntime().halt(1);
        }
    }

    private static void run(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        int rounds = Integer.parseInt(args[1]);
        var random = new Random(Long.parseLong(args[2]));
        port += (int) (Long.parseLong(args[2]) % 20) * 1_000;
        int bad = 0;
        var seen = new HashMap<String, Integer>();
        for (int round = 0; round < rounds; round++) {
            Path root = Files.createDirectories(directory.resolve("round-" + round));
            var peers = new ArrayList<RaftPeer>();
            for (String id : List.of("a1", "b1", "c1", "c2")) {
                peers.add(RaftPeer.newBuilder().setId(id).setAddress("127.0.0.1:" + port++).build());
            }
            var old = RaftGroup.valueOf(GROUP, peers.subList(0, 3));
            var next = List.of(peers.get(0), peers.get(1), peers.get(3));
            Map<String, Node> nodes = new HashMap<>();
            for (var peer : old.getPeers()) {
                nodes.put(peer.getId().toString(), start(root, peer, old, true));
            }
            var acknowledged = new AtomicLong();
            var writing = new AtomicBoolean(true);
            var writer = Thread.ofPlatform().start(() -> {
                try (var client = client(RaftGroup.valueOf(GROUP, peers))) {
                    while (writing.get()) {
                        try {
                            if (client.io().send(Message.valueOf("x")).isSuccess()) {
                                acknowledged.incrementAndGet();
                            }
                        } catch (Exception retry) {
                            // The outcome is unknown, so it does not count.
                        }
                    }
                } catch (Exception closing) {
                    // The writer has ended.
                }
            });
            await(() -> acknowledged.get() > 20, "the first writes");
            // The disk of c1 is lost, and c2 joins with an empty one. It knows the configuration without itself.
            nodes.remove("c1").server().close();
            nodes.put("c2", start(root, peers.get(3), old, true));
            int delay = random.nextInt(20);
            var stopper = Thread.ofPlatform().start(() -> {
                try {
                    Thread.sleep(delay);
                    for (String id : List.of("a1", "b1")) {
                        var node = nodes.get(id);
                        if (node.server().getDivision(GROUP).getInfo().isLeader()) {
                            var peer = peers.stream().filter(p -> p.getId().toString().equals(id)).findFirst().orElseThrow();
                            node.server().close();
                            Thread.sleep(700);
                            // It counts again from the start of its log.
                            nodes.put(id, start(root, peer, old, false));
                            return;
                        }
                    }
                } catch (Exception failed) {
                    System.out.println("ERROR stopping the leader: " + failed);
                }
            });
            int asked = 0;
            long began = System.nanoTime();
            String result = "";
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
            try (var client = client(RaftGroup.valueOf(GROUP, peers))) {
                while (System.nanoTime() < until) {
                    asked++;
                    try {
                        var reply = client.admin().setConfiguration(SetConfigurationRequest.Arguments.newBuilder()
                                .setServersInNewConf(next).setServersInCurrentConf(old.getPeers().stream().toList())
                                .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET).build());
                        if (reply.isSuccess()) {
                            result = "changed";
                            break;
                        }
                        result = String.valueOf(reply.getException());
                    } catch (Exception failed) {
                        result = failed.getClass().getSimpleName();
                    }
                    if (settled(nodes, next)) {
                        result = "changed, but the answer was lost (" + result + ")";
                        break;
                    }
                    Thread.sleep(100);
                }
            }
            long took = (System.nanoTime() - began) / 1_000_000;
            stopper.join();
            boolean changed = result.startsWith("changed");
            seen.merge(result + " after " + Math.min(asked, 3) + (asked > 3 ? "+" : "") + " requests", 1, Integer::sum);
            String verdict = "ok";
            if (!changed) {
                verdict = "NOT CHANGED: " + result;
            } else {
                // The group has to survive another failure now.
                long before = acknowledged.get();
                nodes.remove("a1").server().close();
                try {
                    await(() -> acknowledged.get() > before + 20, "writes with b1 and c2");
                } catch (IllegalStateException stuck) {
                    verdict = "STUCK: " + stuck.getMessage();
                }
            }
            writing.set(false);
            writer.join();
            if (verdict.equals("ok")) {
                long expected = acknowledged.get();
                try {
                    await(() -> nodes.values().stream().allMatch(node -> node.counter().applied.get() >= expected), "all applied");
                } catch (IllegalStateException missing) {
                    verdict = "LOST: " + expected + " acknowledged, applied " + nodes.values().stream()
                            .map(node -> node.counter().applied.get()).toList();
                }
            }
            if (!verdict.equals("ok")) {
                bad++;
            }
            System.out.printf("RESULT round %d leader stopped after %d ms, %s in %d ms, %d requests, %d acknowledged: %s%n", round, delay,
                    result, took, asked, acknowledged.get(), verdict);
            for (var node : nodes.values()) {
                node.server().close();
            }
            try (var files = Files.walk(root)) {
                files.sorted(Comparator.reverseOrder()).forEach(file -> file.toFile().delete());
            }
        }
        System.out.println("SUMMARY " + rounds + " rounds, " + bad + " bad, " + seen);
        System.exit(0);
    }

    /** Whether the leader has the new configuration and nothing else. */
    private static boolean settled(Map<String, Node> nodes, List<RaftPeer> next) {
        for (var node : nodes.values()) {
            try {
                var division = node.server().getDivision(GROUP);
                if (division.getInfo().isLeaderReady()) {
                    var conf = division.getRaftConf();
                    return conf.getPreviousPeers(RaftPeerRole.FOLLOWER).isEmpty()
                            && java.util.Set.copyOf(conf.getCurrentPeers(RaftPeerRole.FOLLOWER)).equals(java.util.Set.copyOf(next));
                }
            } catch (Exception closed) {
                // This one is not the leader.
            }
        }
        return false;
    }

    private static void await(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > until) {
                throw new IllegalStateException("no " + what + " within 20 s");
            }
            Thread.sleep(20);
        }
    }
}
