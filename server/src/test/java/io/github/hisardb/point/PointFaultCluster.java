package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerInterceptor;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

final class PointFaultCluster implements AutoCloseable {
    static final int VOTERS = 3;
    static final long NOW = 1_800_000_000_000L;
    static final Clock CLOCK = clockAt(NOW);

    private final Path directory;
    private final ByteString incarnation;
    private final List<RaftPeer> peers;
    private final List<RatisPointNode> nodes;
    private final RaftGroup group;

    private PointFaultCluster(Path directory, ByteString incarnation, List<RaftPeer> peers,
            List<RatisPointNode> nodes, RaftGroup group) {
        this.group = group;
        this.directory = directory;
        this.incarnation = incarnation;
        this.peers = List.copyOf(peers);
        this.nodes = List.copyOf(nodes);
    }

    static PointFaultCluster start(Path directory, List<RocksPointStore.BeforeWrite> beforeWrites,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) throws IOException {
        return start(directory, beforeWrites, allowPeerMessage, properties -> {});
    }

    static PointFaultCluster start(Path directory, List<RocksPointStore.BeforeWrite> beforeWrites,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, Consumer<RaftProperties> tuning)
            throws IOException {
        return start(directory, beforeWrites, allowPeerMessage, tuning, cut -> {});
    }

    static PointFaultCluster start(Path directory, List<RocksPointStore.BeforeWrite> beforeWrites,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, Consumer<RaftProperties> tuning,
            CheckpointPublisher.Hook publisherHook) throws IOException {
        return start(directory, beforeWrites, List.of(index -> {}, index -> {}, index -> {}), allowPeerMessage, tuning,
                publisherHook);
    }

    /** {@code beforeLogFlushes} runs on each voter's log worker thread before it flushes an entry. */
    static PointFaultCluster start(Path directory, List<RocksPointStore.BeforeWrite> beforeWrites,
            List<java.util.function.LongConsumer> beforeLogFlushes, BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage,
            Consumer<RaftProperties> tuning, CheckpointPublisher.Hook publisherHook) throws IOException {
        if (beforeWrites.size() != VOTERS || beforeLogFlushes.size() != VOTERS) {
            throw new IllegalArgumentException("Provide one write hook and one flush hook per voter");
        }
        // Several voters share this JVM: a fail stop fences and stays visible through health() instead of ending the
        // test run. A tuning may still choose another action.
        Consumer<RaftProperties> fenced = properties -> {
            properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
            tuning.accept(properties);
        };
        var incarnation = newIncarnation();
        var peers = newPeers();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var nodes = new ArrayList<RatisPointNode>();
        try {
            for (int slot = 0; slot < VOTERS; slot++) {
                var peer = peers.get(slot);
                nodes.add(RatisPointNode.start(directory.resolve(peer.getId().toString()), peer.getId(), group,
                        incarnation, beforeLogFlushes.get(slot), beforeWrites.get(slot), allowPeerMessage, fenced,
                        publisherHook));
            }
            return new PointFaultCluster(directory, incarnation, peers, nodes, group);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                closeNodes(nodes);
            } catch (IOException closeFailed) {
                failure.addSuppressed(closeFailed);
            }
            throw failure;
        }
    }

    ByteString incarnation() {
        return incarnation;
    }

    List<RatisPointNode> nodes() {
        return nodes;
    }

    RaftPeerId peerId(int slot) {
        return peers.get(slot).getId();
    }

    RaftGroup group() {
        return group;
    }

    Path voterRoot(int slot) {
        return directory.resolve(peerId(slot).toString());
    }

    Path storePath(int slot) {
        return directory.resolve(peerId(slot).toString()).resolve("points");
    }

    int awaitLeader() throws Exception {
        return awaitLeaderExcluding(-1);
    }

    /**
     * Waits until every voter holds an entry durably. Call it before a leader is taken away: Ratis counts no vote of a
     * voter with an empty log for a candidate that has committed entries, so the others could not elect a new leader.
     */
    void awaitNoEmptyLog() throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        for (var node : nodes) {
            while (node.logProgress().flushed() < 0) {
                if (System.nanoTime() > until) {
                    fail("A voter's log stayed empty: " + node.raftStateSummary());
                }
                Thread.sleep(10);
            }
        }
    }

    int awaitLeaderExcluding(int excluded) throws Exception {
        return awaitBootstrap(nodes, incarnation, excluded);
    }

    static int awaitBootstrap(List<RatisPointNode> nodes, ByteString incarnation, int excluded) throws Exception {
        // On a disk that takes a second to sync a vote, elections fail again and again (M1-50). That is not what the
        // callers test, so wait it out.
        long until = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (System.nanoTime() < until) {
            for (int slot = 0; slot < nodes.size(); slot++) {
                if (slot == excluded) {
                    continue;
                }
                // Each voter proposes its own switches as the cluster profile (ADR 0003 decision 8).
                var bootstrap = new PointCommand.Bootstrap(incarnation, NOW, nodes.get(slot).clusterProfile());
                try {
                    assertEquals(PointResult.Ack.OK, nodes.get(slot).submit(bootstrap).get(1, TimeUnit.SECONDS));
                    return slot;
                } catch (ExecutionException failed) {
                    if (!(failed.getCause() instanceof RatisPointNode.UnavailableException
                            || failed.getCause() instanceof TimeoutException)) {
                        throw failed;
                    }
                } catch (TimeoutException pending) {
                    // An earlier matching bootstrap can still commit.
                }
            }
            Thread.sleep(20);
        }
        var states = new StringBuilder();
        for (var node : nodes) {
            states.append(System.lineSeparator()).append(node.raftStateSummary());
        }
        return fail("No eligible voter acknowledged the bootstrap command" + states);
    }

    Rpc rpc(int slot, ServerInterceptor... interceptors) throws IOException {
        return rpc(slot, CLOCK, interceptors);
    }

    Rpc rpc(int slot, Clock clock, ServerInterceptor... interceptors) throws IOException {
        return new Rpc(nodes.get(slot), clock, interceptors);
    }

    PutRequest put(ByteString key, ByteString value, int suffix) {
        return PutRequest.newBuilder().setKey(key).setValue(value).setClusterIncarnation(incarnation)
                .setMutationId(uuidV7(NOW, suffix)).build();
    }

    static GetRequest get(ByteString key) {
        return GetRequest.newBuilder().setKey(key).build();
    }

    static ByteString uuidV7(long timestamp, int suffix) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong((timestamp << 16) | 0x7000)
                .putLong(Long.MIN_VALUE | suffix).array());
    }

    static Clock clockAt(long millis) {
        return Clock.fixed(Instant.ofEpochMilli(millis), ZoneOffset.UTC);
    }

    static ByteString newIncarnation() {
        var bytes = new byte[PointCommand.IDENTITY_BYTES];
        new SecureRandom().nextBytes(bytes);
        return ByteString.copyFrom(bytes);
    }

    /**
     * A free port below the ones that Linux (from 32768) and macOS (from 49152) give to outgoing connections. One of
     * those can be taken by a connection while its voter is down, and then the voter cannot start again.
     */
    private static ServerSocket freePort() throws IOException {
        var random = new SecureRandom();
        for (int attempt = 0;; attempt++) {
            try {
                return new ServerSocket(10_000 + random.nextInt(22_000), 0, InetAddress.getByName("127.0.0.1"));
            } catch (java.net.BindException taken) {
                if (attempt == 100) {
                    throw taken;
                }
            }
        }
    }

    static List<RaftPeer> newPeers() throws IOException {
        var sockets = new ArrayList<ServerSocket>();
        try {
            var peers = new ArrayList<RaftPeer>();
            for (int slot = 0; slot < VOTERS; slot++) {
                var socket = freePort();
                sockets.add(socket);
                peers.add(RaftPeer.newBuilder().setId("point-" + slot)
                        .setAddress("127.0.0.1:" + socket.getLocalPort()).build());
            }
            return peers;
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
    }

    static void closeNodes(List<RatisPointNode> nodes) throws IOException {
        IOException closeFailure = null;
        for (RatisPointNode node : nodes.reversed()) {
            try {
                node.close();
            } catch (IOException failure) {
                if (closeFailure == null) {
                    closeFailure = failure;
                } else {
                    closeFailure.addSuppressed(failure);
                }
            }
        }
        if (closeFailure != null) {
            throw closeFailure;
        }
    }

    @Override
    public void close() throws IOException {
        closeNodes(nodes);
    }

    static final class Partition implements BiPredicate<RaftPeerId, RaftPeerId> {
        private final AtomicReference<RaftPeerId> isolated = new AtomicReference<>();
        private final AtomicBoolean blockedInbound = new AtomicBoolean();
        private final AtomicBoolean blockedOutbound = new AtomicBoolean();

        void isolate(RaftPeerId peer) {
            isolated.set(peer);
        }

        void heal() {
            isolated.set(null);
        }

        @Override
        public boolean test(RaftPeerId sender, RaftPeerId receiver) {
            RaftPeerId peer = isolated.get();
            if (sender.equals(peer)) {
                blockedOutbound.set(true);
                return false;
            }
            if (receiver.equals(peer)) {
                blockedInbound.set(true);
                return false;
            }
            return true;
        }

        boolean blockedBothDirections() {
            return blockedInbound.get() && blockedOutbound.get();
        }
    }

    static final class Rpc implements AutoCloseable {
        private final Server server;
        private final ManagedChannel channel;

        Rpc(RatisPointNode node, Clock clock, ServerInterceptor... interceptors) throws IOException {
            server = PointRpcService.startLoopback(node, clock, interceptors);
            try {
                channel = ManagedChannelBuilder.forAddress(InetAddress.getLoopbackAddress().getHostAddress(),
                        server.getPort()).disableRetry().usePlaintext().build();
            } catch (RuntimeException | Error failure) {
                server.shutdownNow();
                throw failure;
            }
        }

        PointServiceGrpc.PointServiceBlockingStub stub() {
            return PointServiceGrpc.newBlockingStub(channel);
        }

        PointServiceGrpc.PointServiceFutureStub futureStub() {
            return PointServiceGrpc.newFutureStub(channel);
        }

        @Override
        public void close() throws InterruptedException {
            channel.shutdownNow();
            server.shutdownNow();
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS), "gRPC client did not stop");
            assertTrue(server.awaitTermination(5, TimeUnit.SECONDS), "gRPC server did not stop");
        }
    }
}
