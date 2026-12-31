package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
                    parts = asking.get().acquire(WholeScan.of(new ScanQuery(null, null, 1)), Duration.ofSeconds(5)).get();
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
            // A round that failed also names views that were never opened.
            endedViews.retainAll(views);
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
            var id = HostRpcService.bytes(far);
            var pin = awaitSent(sent, message -> message.hasPin() && message.getGroupId().equals(id)).getPin()
                    .getAttempt();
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

    private static SnapshotRoundRequest awaitSent(Queue<SnapshotRoundRequest> sent,
            java.util.function.Predicate<SnapshotRoundRequest> wanted) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < until) {
            var found = sent.stream().filter(wanted).findFirst();
            if (found.isPresent()) {
                return found.get();
            }
            Thread.sleep(5);
        }
        throw new AssertionError("not sent; only " + sent);
    }

    private static SnapshotRouter.Part part(String node, int view) {
        var id = ByteString.copyFrom(new byte[] {(byte) view, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0});
        return new SnapshotRouter.Part(GROUP, node, new ScanToken(ScanToken.VERSION, id, ByteString.EMPTY,
                ByteString.copyFrom(new byte[ScanToken.MAC_BYTES])).encode());
    }

    private static java.util.function.Predicate<SnapshotRoundRequest> ends(int view) {
        return message -> message.hasEndViews() && message.getEndViews().getIds(0).byteAt(0) == view;
    }

    /** What ends a view has no answer. If its connection breaks, it is said again over the next one. */
    @Test
    @Timeout(60)
    void theEndOfAViewIsSaidAgainAfterItsConnectionBroke() throws Exception {
        var channels = new java.util.concurrent.ConcurrentHashMap<String, Silent>();
        var peers = giving(channels, new AtomicReference<>("leader"));
        try {
            peers.giveBack(List.of(part("leader", 1)));
            awaitSent(channels.computeIfAbsent("leader", Silent::new).sent, ends(1));
            channels.get("leader").sent.clear();
            channels.get("leader").breaks();
            awaitSent(channels.get("leader").sent, ends(1));
        } finally {
            peers.close();
        }
    }

    /** The stream still goes to the old leader. Another node has taken a view at the new one. */
    @Test
    @Timeout(60)
    void theEndOfAViewReachesTheNewLeader() throws Exception {
        var channels = new java.util.concurrent.ConcurrentHashMap<String, Silent>();
        var leader = new AtomicReference<>("leader");
        var peers = giving(channels, leader);
        try {
            peers.giveBack(List.of(part("leader", 1)));
            awaitSent(channels.computeIfAbsent("leader", Silent::new).sent, ends(1));
            leader.set("follower");
            peers.giveBack(List.of(part("follower", 2)));
            awaitSent(channels.computeIfAbsent("follower", Silent::new).sent, ends(2));
            // This node can also be wrong about the change, so a view ends where it is.
            peers.giveBack(List.of(part("leader", 3)));
            awaitSent(channels.get("leader").sent, ends(3));
        } finally {
            peers.close();
        }
    }

    /**
     * A snapshot arrives while this node stands still, and then its call ends. The coordinator got no receipt and ends
     * the views, so the scan must not have them. It asks again.
     */
    @Test
    @Timeout(60)
    void aSnapshotWhoseCallHasEndedIsNotUsed() throws Exception {
        var channels = new java.util.concurrent.ConcurrentHashMap<String, Silent>();
        var peers = giving(channels, new AtomicReference<>("leader"));
        try {
            var search = peers.acquire(WholeScan.of(new ScanQuery(null, null, 1)), Duration.ofSeconds(5));
            var asked = channels.computeIfAbsent("leader", Silent::new).asked;
            var first = asked.poll(20, TimeUnit.SECONDS);
            peers.ask(coordinator -> {
                // The coordinator's thread is busy with this.
                first.onMessage(taken(1));
                first.onClose(io.grpc.Status.UNAVAILABLE, new io.grpc.Metadata());
                return null;
            });
            var second = asked.poll(20, TimeUnit.SECONDS);
            assertNotNull(second, "the scan uses the snapshot and does not ask again");
            second.onMessage(taken(2));
            assertEquals(List.of(part("leader", 2)), search.get(20, TimeUnit.SECONDS));
        } finally {
            peers.close();
        }
    }

    /**
     * A snapshot waits for the coordinator's thread. Before it a timer finds the node silent for another scan and gives
     * the connection up. gRPC tells of the end of the call only later, but a receipt does not get there any more.
     */
    @Test
    @Timeout(60)
    void aSnapshotFromAConnectionThatWasGivenUpIsNotUsed() throws Exception {
        var channels = new java.util.concurrent.ConcurrentHashMap<String, Silent>();
        var peers = giving(channels, new AtomicReference<>("leader"));
        try {
            var channel = channels.computeIfAbsent("leader", Silent::new);
            var other = peers.acquire(WholeScan.of(new ScanQuery(null, null, 1)), Duration.ofSeconds(5));
            assertNotNull(channel.asked.poll(20, TimeUnit.SECONDS));
            long until = System.nanoTime() + SnapshotCoordinator.WAIT.toNanos() + Duration.ofMillis(100).toNanos();
            Thread.sleep(100);
            var search = peers.acquire(WholeScan.of(new ScanQuery(null, null, 1)), Duration.ofSeconds(5));
            var asked = channel.asked.poll(20, TimeUnit.SECONDS);
            assertNotNull(asked);
            peers.ask(coordinator -> {
                // The thread stands still until the first scan has waited too long, and the snapshot comes after that.
                while (System.nanoTime() < until) {
                    Thread.onSpinWait();
                }
                asked.onMessage(taken(1));
                return null;
            });
            peers.ask(coordinator -> null);
            assertTrue(channel.down, "the connection was given up");
            assertFalse(search.isDone(), "the views of this snapshot are ending");
            assertFalse(other.isDone());
        } finally {
            peers.close();
        }
    }

    /**
     * The connection to the leader is given up while its group is asked to confirm, and the wait for that ends before
     * gRPC tells of it. This node has no voter of the group, so it then believes in the next one.
     */
    @Test
    @Timeout(60)
    void whatEndsARoundGoesToOneNode() throws Exception {
        var near = UUID.randomUUID();
        var voters = List.of("leader", "follower", "other");
        var one = ByteString.copyFromUtf8("g");
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, List.of(
                new KeyspaceMap.Range(ByteString.EMPTY, one, GROUP, voters, "leader"),
                new KeyspaceMap.Range(one, null, near, voters, "leader")));
        var channels = new java.util.concurrent.ConcurrentHashMap<String, Silent>();
        var peers = new SnapshotPeers(map, "outside", any -> Optional.empty(),
                Map.of("leader", "leader", "follower", "follower", "other", "other", "outside", "outside"),
                address -> channels.computeIfAbsent(address, Silent::new));
        try {
            var wait = Duration.ofSeconds(30);
            var leader = channels.computeIfAbsent("leader", Silent::new);
            var id = HostRpcService.bytes(near);
            peers.ask(coordinator -> coordinator.arrives(Map.of(near, new ScanQuery(one, null, 1)), 0, "", wait, false,
                    any -> {}));
            var pin = awaitSent(leader.sent, message -> message.hasPin() && message.getGroupId().equals(id)).getPin()
                    .getAttempt();
            peers.ask(coordinator -> {
                coordinator.answer(near, "leader", SnapshotRoundAnswer.newBuilder().setPinned(SnapshotRoundAnswer.Pinned
                        .newBuilder().setAttempt(pin)).build());
                return null;
            });
            var view = awaitSent(leader.sent, SnapshotRoundRequest::hasRelease).getRelease().getViews(0).getId();
            // Every call on this connection throws from now on, and nobody has said so.
            leader.down = true;
            leader.throwsOnce = true;
            awaitSent(leader.sent, message -> message.hasEndViews() && message.getEndViews().getIdsList().contains(view));
            var steps = leader.sent.stream().filter(message -> message.getGroupId().equals(id))
                    .map(SnapshotRoundRequest::getStepCase).toList();
            assertTrue(steps.indexOf(SnapshotRoundRequest.StepCase.CANCEL) < steps.indexOf(SnapshotRoundRequest.StepCase
                    .END_VIEWS) && steps.contains(SnapshotRoundRequest.StepCase.CANCEL), steps.toString());
        } finally {
            peers.close();
        }
    }

    private static byte[] taken(int view) {
        var part = part("leader", view);
        return io.github.hisardb.v1.SnapshotAcquireAnswer.newBuilder().setTaken(io.github.hisardb.v1.SnapshotAcquireAnswer
                .Taken.newBuilder().addParts(io.github.hisardb.v1.SnapshotAcquireAnswer.Part.newBuilder()
                        .setGroupId(HostRpcService.bytes(part.group())).setNode(part.node()).setToken(part.token())))
                .build().toByteArray();
    }

    private SnapshotPeers giving(Map<String, Silent> channels, AtomicReference<String> leader) {
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, List.of(new KeyspaceMap.Range(ByteString.EMPTY,
                null, GROUP, List.of("leader", "follower", "other"), "leader")));
        var addresses = Map.of("leader", "leader", "follower", "follower", "other", "other", "outside", "outside");
        return new SnapshotPeers(map, "outside", any -> Optional.of(new Voter("outside", false) {
            @Override
            public String knownLeader() {
                return leader.get();
            }
        }), addresses, address -> channels.computeIfAbsent(address, Silent::new));
    }

    /**
     * Never connects. After {@link #shutdownNow} its calls behave like calls of gRPC that had just got their address:
     * they throw, and their listener hears of the end a moment later.
     */
    private static final class Silent extends io.grpc.ManagedChannel {
        private final Queue<Runnable> ends = new ConcurrentLinkedQueue<>();
        private final Queue<SnapshotRoundRequest> sent;
        /** The calls to a coordinator. */
        private final LinkedBlockingQueue<io.grpc.ClientCall.Listener<byte[]>> asked = new LinkedBlockingQueue<>();
        private volatile boolean down;
        /** Only the next message fails. */
        private volatile boolean throwsOnce;

        Silent(Queue<SnapshotRoundRequest> sent) {
            this.sent = sent;
        }

        Silent(String address) {
            this(new ConcurrentLinkedQueue<>());
        }

        /** The connection ends by itself. The next call makes another one. */
        void breaks() {
            for (var end = ends.poll(); end != null; end = ends.poll()) {
                end.run();
            }
        }

        @Override
        public <Q, A> io.grpc.ClientCall<Q, A> newCall(io.grpc.MethodDescriptor<Q, A> method, io.grpc.CallOptions options) {
            boolean asks = method.getFullMethodName().equals(SnapshotPeers.ACQUIRE);
            return new io.grpc.ClientCall<>() {
                @Override
                @SuppressWarnings("unchecked")
                public void start(Listener<A> listener, io.grpc.Metadata headers) {
                    if (asks) {
                        asked.add((Listener<byte[]>) listener);
                        return;
                    }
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
                        down = !throwsOnce;
                        throw new IllegalStateException("call was cancelled");
                    }
                    if (asks) {
                        return;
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
    private class Voter implements RoundGroup {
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
