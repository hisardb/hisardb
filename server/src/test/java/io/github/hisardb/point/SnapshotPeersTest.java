package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCall;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptors;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The connections of a coordinator to a group that has no voter on the coordinator's node. */
class SnapshotPeersTest {
    private static final UUID GROUP = UUID.randomUUID();

    private final LinkedBlockingQueue<String> steps = new LinkedBlockingQueue<>();
    /** The next snapshot that a coordinator sends does not arrive. */
    private final AtomicBoolean loses = new AtomicBoolean();
    private final java.util.Set<ByteString> views = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.Set<ByteString> endedViews = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final AtomicBoolean opened = new AtomicBoolean();

    /**
     * The leader opens the views, and the connection breaks before its answer. The coordinator then tries the next voter
     * for its probes, but the views are at the leader and only there can they end.
     */
    @Test
    @Timeout(60)
    void theViewsOfALostAnswerEndAtTheNodeThatHasThem() throws Exception {
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, List.of(new KeyspaceMap.Range(ByteString.EMPTY,
                null, GROUP, List.of("leader", "follower", "other"), "leader")));
        var addresses = new java.util.concurrent.ConcurrentHashMap<String, String>();
        var peers = new AtomicReference<SnapshotPeers>();
        var others = new AtomicReference<SnapshotPeers>();
        var coordinating = new AtomicReference<SnapshotPeers>();
        var breaks = new AtomicBoolean(true);
        Server leader = serve(peers, breaks);
        Server follower = serve(others, new AtomicBoolean());
        Server own = serve(coordinating, new AtomicBoolean());
        try {
            addresses.put("leader", "127.0.0.1:" + leader.getPort());
            addresses.put("follower", "127.0.0.1:" + follower.getPort());
            addresses.put("other", "127.0.0.1:" + follower.getPort());
            addresses.put("outside", "127.0.0.1:" + own.getPort());
            peers.set(new SnapshotPeers(map, "leader", any -> Optional.of(new Voter("leader", true)), addresses));
            others.set(new SnapshotPeers(map, "follower", any -> Optional.of(new Voter("follower", false)), addresses));
            coordinating.set(new SnapshotPeers(map, "outside", any -> Optional.empty(), addresses));
            var parts = Map.of(GROUP, new ScanQuery(null, null, 1));
            // On a slow machine the first attempt can take too long. It is canceled without views, and the group takes no
            // part until it answers in time again. A client then asks again.
            String step = null;
            for (int tries = 0; tries < 10 && !"leader opens".equals(step); tries++) {
                coordinating.get().ask(coordinator ->
                        coordinator.arrives(parts, 0, "", Duration.ofSeconds(5), false, any -> {}));
                step = steps.poll(2, TimeUnit.SECONDS);
            }
            assertEquals("leader opens", step);
            assertEquals("leader cancels", steps.poll(20, TimeUnit.SECONDS));
            // What the broken connection may have lost is said again.
            String next = steps.poll(20, TimeUnit.SECONDS);
            while ("leader cancels".equals(next)) {
                next = steps.poll(20, TimeUnit.SECONDS);
            }
            assertTrue(String.valueOf(next).startsWith("leader ends "), next);
        } finally {
            for (var each : java.util.Arrays.asList(coordinating.get(), peers.get(), others.get())) {
                if (each != null) {
                    each.close();
                }
            }
            for (var server : List.of(leader, follower, own)) {
                server.shutdownNow();
            }
        }
    }

    /**
     * The coordinator has sent a snapshot, and it does not arrive. The node that asked leaves the coordinator and takes
     * another snapshot. Nobody reads the first one, so its view must not stay until its lease ends.
     */
    @Test
    @Timeout(60)
    void theViewsOfASnapshotThatDidNotArriveEnd() throws Exception {
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, List.of(new KeyspaceMap.Range(ByteString.EMPTY,
                null, GROUP, List.of("leader", "follower", "other"), "leader")));
        var peers = new AtomicReference<SnapshotPeers>();
        var asking = new AtomicReference<SnapshotPeers>();
        loses.set(true);
        Server leader = serve(peers, new AtomicBoolean());
        Server own = serve(asking, new AtomicBoolean());
        try {
            var addresses = new java.util.HashMap<String, String>();
            addresses.put("leader", "127.0.0.1:" + leader.getPort());
            List.of("follower", "other", "outside").forEach(name -> addresses.put(name, "127.0.0.1:" + own.getPort()));
            peers.set(new SnapshotPeers(map, "leader", any -> Optional.of(new Voter("leader", true)), addresses));
            asking.set(new SnapshotPeers(map, "outside", any -> Optional.empty(), addresses));
            List<SnapshotRouter.Part> parts = null;
            for (int tries = 0; tries < 5 && parts == null; tries++) {
                try {
                    parts = asking.get().acquire(new ScanQuery(null, null, 1), Duration.ofSeconds(5)).get();
                } catch (java.util.concurrent.ExecutionException slowMachine) {
                    // A client then asks again.
                }
            }
            assertTrue(parts != null && !loses.get(), "a snapshot was lost and another one arrived");
            var unread = new java.util.HashSet<>(views);
            // The voter has no real tokens: the token is the ID of the view.
            assertTrue(unread.remove(parts.getFirst().token()));
            assertTrue(!unread.isEmpty());
            long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!endedViews.containsAll(unread) && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            // The view of the snapshot that arrived stays, also a moment later.
            Thread.sleep(300);
            assertEquals(unread, java.util.Set.copyOf(endedViews));
        } finally {
            for (var each : java.util.Arrays.asList(asking.get(), peers.get())) {
                if (each != null) {
                    each.close();
                }
            }
            leader.shutdownNow();
            own.shutdownNow();
        }
    }

    /**
     * When a node counts as silent, its connection is given up, and gRPC cancels the calls of the other groups with it.
     * A round that is about to send over one of them must still let its other groups go: otherwise they would take part
     * in no snapshot of this node any more.
     */
    @Test
    @Timeout(60)
    void aRoundEndsAlthoughAConnectionWasGivenUp() throws Exception {
        var near = UUID.randomUUID();
        var far = UUID.randomUUID();
        var voters = List.of("leader", "follower", "other");
        var one = ByteString.copyFromUtf8("g");
        var two = ByteString.copyFromUtf8("p");
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, List.of(
                new KeyspaceMap.Range(ByteString.EMPTY, one, GROUP, voters, "leader"),
                new KeyspaceMap.Range(one, two, near, voters, "leader"),
                new KeyspaceMap.Range(two, null, far, voters, "follower")));
        var addresses = new java.util.HashMap<String, String>();
        List.of("leader", "follower", "other", "outside").forEach(name -> addresses.put(name, name));
        var sent = new ConcurrentLinkedQueue<SnapshotRoundRequest>();
        var peers = new SnapshotPeers(map, "outside", any -> Optional.empty(), addresses, address -> new Silent(sent));
        try {
            var wait = Duration.ofSeconds(30);
            // The group does not pin, so it is probed.
            var first = peers.ask(coordinator -> coordinator.arrives(Map.of(GROUP, new ScanQuery(null, one, 1)), 0, "",
                    wait, false, any -> {}));
            Thread.sleep(SnapshotCoordinator.WAIT.toMillis() + 30);
            var second = peers.ask(coordinator -> coordinator.arrives(Map.of(near, new ScanQuery(one, two, 1), far,
                    new ScanQuery(two, null, 1)), 0, "", wait, false, any -> {}));
            Thread.sleep(30);
            var id = HostRpcService.bytes(far);
            var pin = sent.stream().filter(message -> message.hasPin() && message.getGroupId().equals(id)).findFirst()
                    .orElseThrow().getPin().getAttempt();
            peers.ask(coordinator -> {
                coordinator.answer(far, "follower", SnapshotRoundAnswer.newBuilder().setPinned(
                        SnapshotRoundAnswer.Pinned.newBuilder().setAttempt(pin)).build());
                coordinator.lost(GROUP, false);
                try {
                    coordinator.cancel(second);
                } catch (IllegalStateException stopped) {
                    // The coordinator goes on with its next step.
                }
                coordinator.cancel(first);
                return null;
            });
            long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (!peers.ask(SnapshotCoordinator::idle) && System.nanoTime() < until) {
                Thread.sleep(20);
            }
            assertTrue(peers.ask(SnapshotCoordinator::idle), "the round has no end");
        } finally {
            peers.close();
        }
    }

    /**
     * Never connects. After {@link #shutdownNow} its calls behave like calls of gRPC that had just got their address:
     * they throw, and their listener hears of the end a moment later.
     */
    private static final class Silent extends io.grpc.ManagedChannel {
        private final Queue<Runnable> ends = new ConcurrentLinkedQueue<>();
        private final Queue<SnapshotRoundRequest> sent;
        private volatile boolean down;

        Silent(Queue<SnapshotRoundRequest> sent) {
            this.sent = sent;
        }

        @Override
        public <Q, A> io.grpc.ClientCall<Q, A> newCall(io.grpc.MethodDescriptor<Q, A> method, io.grpc.CallOptions options) {
            return new io.grpc.ClientCall<>() {
                @Override
                public void start(Listener<A> listener, io.grpc.Metadata headers) {
                    ends.add(() -> listener.onClose(io.grpc.Status.UNAVAILABLE, new io.grpc.Metadata()));
                }

                @Override
                public void request(int messages) {}

                @Override
                public void cancel(String message, Throwable cause) {}

                @Override
                public void halfClose() {}

                @Override
                public void sendMessage(Q message) {
                    if (down) {
                        throw new IllegalStateException("call was cancelled");
                    }
                    try {
                        sent.add(SnapshotRoundRequest.parseFrom((byte[]) message));
                    } catch (com.google.protobuf.InvalidProtocolBufferException impossible) {
                        throw new AssertionError(impossible);
                    }
                }
            };
        }

        @Override
        public io.grpc.ManagedChannel shutdownNow() {
            down = true;
            java.util.concurrent.CompletableFuture.delayedExecutor(50, TimeUnit.MILLISECONDS)
                    .execute(() -> ends.forEach(Runnable::run));
            return this;
        }

        @Override
        public io.grpc.ManagedChannel shutdown() {
            return shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return down;
        }

        @Override
        public boolean isTerminated() {
            return down;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return down;
        }

        @Override
        public String authority() {
            return "silent";
        }
    }

    private static boolean isTaken(ServerCall<?, ?> call, Object message) {
        try {
            return call.getMethodDescriptor().getFullMethodName().equals(SnapshotPeers.ACQUIRE)
                    && io.github.hisardb.v1.SnapshotAcquireAnswer.parseFrom((byte[]) message).hasTaken();
        } catch (com.google.protobuf.InvalidProtocolBufferException other) {
            return false;
        }
    }

    /** With {@code breaks}, the first answer that would tell of views is lost together with its connection. */
    private Server serve(AtomicReference<SnapshotPeers> peers, AtomicBoolean breaks) throws IOException {
        var service = SnapshotPeers.definition(peers::get);
        return NettyServerBuilder.forAddress(new java.net.InetSocketAddress("127.0.0.1", 0))
                .addService(ServerInterceptors.intercept(service, new ServerInterceptor() {
                    @Override
                    public <Q, A> ServerCall.Listener<Q> interceptCall(ServerCall<Q, A> call, Metadata headers,
                            ServerCallHandler<Q, A> next) {
                        return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<Q, A>(call) {
                            private boolean broken;

                            @Override
                            public void sendMessage(A message) {
                                if (broken || isTaken(call, message) && loses.compareAndSet(true, false)) {
                                    return;
                                }
                                if (opened.get() && hasViews((byte[]) message) && breaks.compareAndSet(true, false)) {
                                    broken = true;
                                    super.close(Status.UNAVAILABLE, new Metadata());
                                    return;
                                }
                                super.sendMessage(message);
                            }

                            @Override
                            public void close(Status status, Metadata trailers) {
                                if (!broken) {
                                    super.close(status, trailers);
                                }
                            }
                        }, headers);
                    }
                })).build().start();
    }

    private static boolean hasViews(byte[] message) {
        try {
            return SnapshotRoundAnswer.parseFrom(message).hasEnded();
        } catch (com.google.protobuf.InvalidProtocolBufferException other) {
            return false;
        }
    }

    /** Commits at once and says what happens to its views. */
    private final class Voter implements RoundGroup {
        private final String name;
        private final boolean leads;

        Voter(String name, boolean leads) {
            this.name = name;
            this.leads = leads;
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundPin> pinRound(ByteString attempt, RoundOrder order) {
            return CompletableFuture.completedFuture(new RatisPointNode.RoundPin(true, askRound(order)));
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundEnd> releaseRound(ByteString attempt) {
            return CompletableFuture.completedFuture(new RatisPointNode.RoundEnd(null, 0));
        }

        @Override
        public long cancelRound(ByteString attempt) {
            steps.add(name + " cancels");
            return 0;
        }

        @Override
        public List<ByteString> openViews(ByteString attempt, List<ScanRegistry.Part> parts) {
            steps.add(name + " opens");
            opened.set(true);
            parts.forEach(part -> views.add(part.id()));
            return parts.stream().map(ScanRegistry.Part::id).toList();
        }

        @Override
        public void endViews(List<ByteString> ids) {
            endedViews.addAll(ids);
            steps.add(name + " ends " + ids.size());
        }

        @Override
        public AnswerHold.Standing askRound(RoundOrder order) {
            return new AnswerHold.Standing(0, null, 0);
        }

        @Override
        public void giveBackRound(RoundOrder order) {}

        @Override
        public boolean hasRoom() {
            return true;
        }

        @Override
        public CompletableFuture<Void> probeRound() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean servesRounds() {
            return leads;
        }

        @Override
        public String knownLeader() {
            return "leader";
        }
    }
}
