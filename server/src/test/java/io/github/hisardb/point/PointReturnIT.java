package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** M1-62 and M1-67: a voter that was away is reached soon after it is back. */
class PointReturnIT {
    @TempDir
    Path directory;

    /** How the voter that comes back was away. */
    enum Away {
        /** Its connections were refused. gRPC then waits longer after each one, and fails every request until then. */
        REFUSED(45),
        /** An earlier connection to it stays open, and nothing answers there, as after a loss of power. */
        SILENT(10);

        private final long seconds;

        Away(long seconds) {
            this.seconds = seconds;
        }
    }

    /** The voter that comes back has the shorter log, so only the one that was alone can win. */
    @ParameterizedTest
    @EnumSource(Away.class)
    @Timeout(280)
    void aVoterThatWasAloneLeadsSoonAfterTheSecondOneIsBack(Away away) throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {}); var silent = new Silent()) {
            cluster.startAll();
            int stays = cluster.awaitLeader(0, -1);
            int back = (stays + 1) % HostCluster.HOSTS;
            int gone = (stays + 2) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            stop(cluster, back);
            cluster.fill(0, 5, 20, 100, written);
            stop(cluster, gone);
            if (away == Away.SILENT) {
                silent.answerNothingAt(cluster.peers.get(back).getAddress());
            }
            Thread.sleep(TimeUnit.SECONDS.toMillis(away.seconds));
            if (away == Away.SILENT) {
                assertTrue(silent.connections() > 0, "a connection was opened");
                silent.leavePort();
            }
            cluster.recover(back);
            long open = System.nanoTime();
            while (!cluster.node(stays, 0).raftStateSummary().contains("role=LEADER")) {
                assertTrue(System.nanoTime() - open < TimeUnit.SECONDS.toNanos(12), "a leader within 12 s: "
                        + cluster.node(stays, 0).raftStateSummary());
                Thread.sleep(20);
            }
            System.out.printf("%s for %d s: a leader after %d ms%n", away, away.seconds,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - open));
            assertEquals(stays, cluster.awaitLeader(0, -1));
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The leader stays, and its connection to the follower stays open while nothing answers there. */
    @Test
    @Timeout(120)
    void aFollowerThatWasSilentGetsEntriesSoonAfterItIsBack() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {}); var silent = new Silent()) {
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int back = (leader + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            stop(cluster, back);
            silent.answerNothingAt(cluster.peers.get(back).getAddress());
            cluster.fill(0, 5, 20, 100, written);
            cluster.await(() -> silent.connections() > 0, "a connection is opened");
            Thread.sleep(10_000);
            silent.leavePort();
            cluster.recover(back);
            long open = System.nanoTime();
            long target = cluster.node(leader, 0).logProgress().committed();
            while (cluster.node(back, 0).logProgress().applied() < target) {
                assertTrue(System.nanoTime() - open < TimeUnit.SECONDS.toNanos(20), "caught up within 20 s: "
                        + cluster.node(back, 0).raftStateSummary() + ", " + cluster.node(leader, 0).raftStateSummary());
                Thread.sleep(20);
            }
            System.out.printf("SILENT follower: caught up after %d ms%n",
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - open));
            assertEquals(leader, cluster.awaitLeader(0, -1), "the leader stays");
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The follower goes on to answer heartbeats, which have a connection of their own. */
    @Test
    @Timeout(120)
    void aFollowerGetsEntriesAfterOnlyTheirConnectionWentSilent() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int follower = (leader + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            cluster.awaitQuiet();
            try (var relay = new FreezingRelay(cluster.peers.get(follower).getAddress())) {
                var channel = org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder.forTarget(relay.address())
                        .usePlaintext().build();
                try {
                    // The follower is away for a moment, so that the leader opens its next stream through the relay. The
                    // connection may be replaced meanwhile, and then goes straight to the follower.
                    Object client = null;
                    for (int i = 0; client == null || client != clientOf(cluster, leader, follower)
                            || relay.connections() == 0; i++) {
                        assertTrue(i < 10, "entries go through the relay");
                        stop(cluster, follower);
                        client = clientOf(cluster, leader, follower);
                        sendEntriesThrough(channel, client);
                        cluster.recover(follower);
                        cluster.fill(0, 5 + 10 * i, 10, 100, written);
                        cluster.awaitQuiet();
                    }
                    relay.freeze();
                    cluster.fill(0, 200, 20, 100, written);
                    long frozen = System.nanoTime();
                    long target = cluster.node(leader, 0).logProgress().committed();
                    while (cluster.node(follower, 0).logProgress().applied() < target) {
                        assertTrue(System.nanoTime() - frozen < TimeUnit.SECONDS.toNanos(25), "caught up within 25 s: "
                                + cluster.node(follower, 0).raftStateSummary() + ", "
                                + cluster.node(leader, 0).raftStateSummary());
                        Thread.sleep(20);
                    }
                    System.out.printf("SILENT for entries only: caught up after %d ms%n",
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - frozen));
                    assertEquals(leader, cluster.awaitLeader(0, -1), "the leader stays");
                    cluster.requireAll(0, written);
                } finally {
                    channel.shutdownNow();
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** What holds the two connections to a peer. */
    private static Object clientOf(HostCluster cluster, int leader, int follower) throws Exception {
        var rpc = (org.apache.ratis.server.RaftServerRpcWithProxy<?, ?>) cluster.node(leader, 0).division()
                .getRaftServer().getServerRpc();
        return rpc.getProxies().getProxy(cluster.id(follower));
    }

    /** Ratis has no way to give one of the two connections another address. */
    private static void sendEntriesThrough(org.apache.ratis.thirdparty.io.grpc.ManagedChannel channel, Object client)
            throws Exception {
        for (var stub : java.util.Map.of(
                "asyncStub", org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc.newStub(channel),
                "blockingStub", org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc.newBlockingStub(channel))
                .entrySet()) {
            var field = client.getClass().getDeclaredField(stub.getKey());
            field.setAccessible(true);
            field.set(client, stub.getValue());
        }
    }

    private static void stop(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        cluster.hosts[host] = null;
    }
}
