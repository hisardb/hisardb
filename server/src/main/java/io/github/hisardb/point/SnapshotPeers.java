package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.SnapshotAcquireAnswer;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * Snapshots over several groups between the nodes of a cluster (ADR 0013, M2-02b): this node's coordinator, its search
 * for one, the leader's side of the rounds, and the messages between them on the peer endpoint. A node also sends the
 * messages to itself this way, so that there is one path and not two.
 *
 * <p>The coordinator and the search run on one thread. Messages arrive on threads of gRPC and go there.
 */
final class SnapshotPeers implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.SnapshotRounds";
    static final String ROUNDS = SERVICE + "/Rounds";
    static final String ACQUIRE = SERVICE + "/Acquire";
    /** The node answered that it does not lead the group. The value is the leader it knows, or empty. */
    private static final Metadata.Key<String> LEADER =
            Metadata.Key.of("hisardb-group-leader", Metadata.ASCII_STRING_MARSHALLER);
    private static final org.apache.ratis.thirdparty.io.grpc.Metadata.Key<String> SENT_LEADER =
            org.apache.ratis.thirdparty.io.grpc.Metadata.Key.of("hisardb-group-leader",
                    org.apache.ratis.thirdparty.io.grpc.Metadata.ASCII_STRING_MARSHALLER);
    private static final System.Logger LOG = System.getLogger(SnapshotPeers.class.getName());
    /** For messages that nobody waits for. */
    private static final Duration LAST = Duration.ofSeconds(5);
    /** So long a stream may be busy before it is moved to a new connection in the middle of an attempt. */
    private static final Duration RENEW = Duration.ofSeconds(5);

    private final KeyspaceMap map;
    private final String node;
    private final Function<UUID, Optional<? extends RoundGroup>> voters;
    private final RangePlaces places;
    private final Function<String, ManagedChannel> connect;
    private final ScheduledThreadPoolExecutor thread;
    /** Goes on with the answers of the groups, which can arrive inside a lock of Ratis. */
    private final ExecutorService answers = Executors.newVirtualThreadPerTaskExecutor();
    private final Leaders leaders = new Leaders();
    private final Links links = new Links();
    private final SnapshotCoordinator coordinator;
    private final SnapshotRouter router;
    private volatile boolean closed;
    private volatile Set<String> deaf = Set.of();

    /**
     * @param voters this node's voter of a group, while it has one that runs
     * @param addresses host and port of the peer endpoint of every node of the map, this one included
     * @param places where the ranges are now, which may be on nodes outside the map
     */
    SnapshotPeers(KeyspaceMap map, String node, Function<UUID, Optional<? extends RoundGroup>> voters,
            Map<String, String> addresses, RangePlaces places) {
        this(map, node, voters, addresses, places,
                PeerConnection::open);
    }

    /** For tests: no range goes on in another group. */
    SnapshotPeers(KeyspaceMap map, String node, Function<UUID, Optional<? extends RoundGroup>> voters,
            Map<String, String> addresses) {
        this(map, node, voters, addresses, PeerConnection::open);
    }

    /** For tests: {@code connect} makes the connection to an address. */
    SnapshotPeers(KeyspaceMap map, String node, Function<UUID, Optional<? extends RoundGroup>> voters,
            Map<String, String> addresses, Function<String, ManagedChannel> connect) {
        this(map, node, voters, addresses, nowhereElse(map, node), connect);
    }

    private static RangePlaces nowhereElse(KeyspaceMap map, String node) {
        var own = new RangePlaces.Own() {
            @Override
            public Succession newest(UUID range) {
                return null;
            }

            @Override
            public boolean passes(UUID range, String from, String to) {
                return true;
            }
        };
        try {
            return new RangePlaces(map, null, node, own, LAST);
        } catch (java.io.IOException impossible) {
            throw new java.io.UncheckedIOException(impossible);
        }
    }

    private SnapshotPeers(KeyspaceMap map, String node, Function<UUID, Optional<? extends RoundGroup>> voters,
            Map<String, String> addresses, RangePlaces places, Function<String, ManagedChannel> connect) {
        this.places = Objects.requireNonNull(places, "places");
        places.introduce(addresses);
        this.connect = Objects.requireNonNull(connect, "connect");
        this.map = Objects.requireNonNull(map, "map");
        this.node = Objects.requireNonNull(node, "node");
        this.voters = Objects.requireNonNull(voters, "voters");
        var nodes = new HashSet<String>();
        map.ranges().forEach(range -> nodes.addAll(range.voters()));
        if (!addresses.keySet().containsAll(nodes)) {
            throw new IllegalArgumentException("Snapshots of several groups need the address of every node: " + nodes);
        }
        thread = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().name("hisardb-snapshots").factory());
        // Most timers are for waits that end early. They hold a scan or a round until then.
        thread.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        var loop = new SnapshotCoordinator.Loop() {
            @Override
            public long nanoTime() {
                return System.nanoTime();
            }

            @Override
            public void after(Duration delay, Runnable event) {
                SnapshotPeers.this.after(delay, event);
            }
        };
        var groups = map.ranges().stream().map(KeyspaceMap.Range::groupId).toList();
        var random = new java.security.SecureRandom();
        coordinator = new SnapshotCoordinator(node, random.nextLong(), groups, links, loop, () -> {
            byte[] id = new byte[PointCommand.IDENTITY_BYTES];
            random.nextBytes(id);
            return ByteString.copyFrom(id);
        });
        router = new SnapshotRouter(groups, links, loop);
    }

    private void after(Duration delay, Runnable event) {
        try {
            thread.schedule(() -> {
                try {
                    event.run();
                } catch (RuntimeException | Error failed) {
                    LOG.log(System.Logger.Level.ERROR, node + ": a step of a snapshot of several groups failed", failed);
                }
            }, delay.toNanos(), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException ending) {
            // The node closes. Its scans fail with close().
        }
    }

    private void run(Runnable event) {
        after(Duration.ZERO, event);
    }

    /** What an interval that holds a key reads of each group, in key order. */
    static Map<UUID, ScanQuery> parts(KeyspaceMap map, ScanQuery query) {
        var parts = new LinkedHashMap<UUID, ScanQuery>();
        for (var range : map.ranges()) {
            var lower = query.lower() == null || ScanQuery.ORDER.compare(range.lower(), query.lower()) > 0
                    ? range.lower().isEmpty() ? null : range.lower() : query.lower();
            var upper = query.upper() == null || range.upper() != null
                    && ScanQuery.ORDER.compare(range.upper(), query.upper()) < 0 ? range.upper() : query.upper();
            if (lower == null || upper == null || ScanQuery.ORDER.compare(lower, upper) < 0) {
                parts.put(range.groupId(), new ScanQuery(lower, upper, query.limit()));
            }
        }
        return parts;
    }

    private final Set<CompletableFuture<?>> open = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * One pinned view for each group that the interval touches, all of the same moment. They are on the nodes that the
     * parts name, for as long as every view lasts. Fails with {@link SnapshotRouter.SnapshotUnavailable}.
     */
    CompletableFuture<List<SnapshotRouter.Part>> acquire(ScanQuery query, Duration longest) {
        var result = new CompletableFuture<List<SnapshotRouter.Part>>();
        open.add(result);
        result.whenComplete((parts, failure) -> open.remove(result));
        run(() -> {
            var search = router.acquire(parts(map, query).keySet(), query, longest);
            search.whenComplete((parts, failure) -> {
                if (failure != null) {
                    result.completeExceptionally(failure);
                } else if (!result.complete(parts)) {
                    // Canceled in this moment.
                    giveBack(parts);
                }
            });
            result.whenComplete((parts, failure) -> search.cancel(false));
        });
        if (closed) {
            result.completeExceptionally(new SnapshotRouter.SnapshotUnavailable("The node is closing"));
        }
        return result;
    }

    /** Ends the views of a snapshot that nobody will read. What this does not reach ends with its lease. */
    void giveBack(List<SnapshotRouter.Part> parts) {
        run(() -> links.giveBack(parts));
    }

    /**
     * For tests: this node hears nothing more from these as coordinators, also for the scans that they have now. It
     * still reaches the groups that they lead.
     */
    void hearNoCoordinator(Set<String> nodes) {
        deaf = Set.copyOf(nodes);
    }

    /** The connections to the node were replaced. Streams stay on the old one until they end, so they end. */
    void renew(String target) {
        run(() -> links.renew(target, System.nanoTime() + RENEW.toNanos()));
    }

    /** Runs {@code question} on the coordinator's thread, for tests. */
    <T> T ask(Function<SnapshotCoordinator, T> question) throws Exception {
        return thread.submit(() -> question.apply(coordinator)).get(10, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
        closed = true;
        thread.shutdownNow();
        try {
            if (!thread.awaitTermination(10, TimeUnit.SECONDS)) {
                LOG.log(System.Logger.Level.WARNING, node + ": the thread for snapshots still runs after the close");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        links.close();
        var ending = new SnapshotRouter.SnapshotUnavailable("The node is closing");
        List.copyOf(open).forEach(result -> result.completeExceptionally(ending));
    }

    /** The node that leads each group, as far as this node knows. Used on the coordinator's thread only. */
    private final class Leaders {
        private final Map<UUID, String> learned = new HashMap<>();

        /**
         * What a voter of the group on this node knows comes first, because it hears of a new leader by itself. If it
         * knows none, the group may still have one: this node's voter can be the one that is cut off.
         */
        String of(UUID group) {
            var place = places.at(group);
            // A voter here that the newest group does not name still runs, and may know a leader of its old group.
            var known = !place.nodes().contains(node) ? Optional.<String>empty()
                    : voters.apply(group).map(RoundGroup::knownLeader).filter(place.nodes()::contains);
            return known.orElseGet(() -> learned.compute(group, (unknown, before) ->
                    before != null && place.nodes().contains(before) ? before : place.preferredLeader()));
        }

        void learn(UUID group, String leader) {
            if (places.at(group).nodes().contains(leader)) {
                learned.put(group, leader);
            }
        }

        /** The node did not help, so the next voter may lead. */
        void wrong(UUID group, String asked) {
            var nodes = places.at(group).nodes();
            if (asked.equals(learned.get(group))) {
                learned.put(group, nodes.get((nodes.indexOf(asked) + 1) % nodes.size()));
            }
        }
    }

    /** The client side. Used on the coordinator's thread only, but for what gRPC calls. */
    private final class Links implements SnapshotCoordinator.Groups, SnapshotRouter.Coordinators, AutoCloseable {
        private final Map<String, ManagedChannel> channels = new HashMap<>();
        /** Replaced by others, with their targets. Their calls may go on until the target counts as silent. */
        private final Map<ManagedChannel, String> retired = new HashMap<>();
        private final Map<UUID, Stream> streams = new HashMap<>();
        /** When a node last answered anything. */
        private final Map<String, Long> heard = new HashMap<>();

        /** The ordered way to the leader of one group. */
        private final class Stream extends ClientCall.Listener<byte[]> {
            final UUID group;
            final String target;
            final ClientCall<byte[], byte[]> call;
            /** What the call uses of a connection that can be renewed. */
            private final PeerConnection connection;
            private final ManagedChannel used;
            /** What ended attempts and views here lately. It has no answer, so it may not have arrived. */
            private final ArrayDeque<Ending> endings = new ArrayDeque<>();

            Stream(UUID group, String target) {
                this.group = group;
                this.target = target;
                var channel = channel(target);
                connection = channel instanceof PeerConnection own ? own : null;
                used = connection == null ? null : connection.current();
                call = channel.newCall(ROUNDS_CALL, CallOptions.DEFAULT);
            }

            @Override
            public void onMessage(byte[] encoded) {
                SnapshotRoundAnswer answer;
                try {
                    answer = SnapshotRoundAnswer.parseFrom(encoded);
                } catch (InvalidProtocolBufferException malformed) {
                    call.cancel("Malformed answer", malformed);
                    return;
                }
                call.request(1);
                run(() -> {
                    heard.put(target, System.nanoTime());
                    // What an ended stream still brings belongs to attempts that its leader has canceled.
                    if (streams.get(group) == this) {
                        coordinator.answer(group, target, answer);
                    }
                });
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                run(() -> {
                    if (removed(this)) {
                        boolean reached = answered(group, target, trailers);
                        if (!reached) {
                            leaders.wrong(group, target);
                        }
                        coordinator.lost(group, reached);
                    }
                });
            }

            void send(List<SnapshotRoundRequest.Builder> messages) {
                // All of them before the first one is sent: the connection can turn out to be broken in between.
                for (var message : messages) {
                    if (message.hasCancel() || message.hasEndViews()) {
                        long now = System.nanoTime();
                        while (!endings.isEmpty() && now - endings.getFirst().at() > LAST.toNanos()) {
                            endings.removeFirst();
                        }
                        endings.add(new Ending(now, message));
                    }
                }
                try {
                    for (var message : messages) {
                        call.sendMessage(message.setGroupId(HostRpcService.bytes(group)).setMapDigest(map.digest())
                                .setRequesterId(node).build().toByteArray());
                    }
                } catch (IllegalStateException canceled) {
                    // With the connection of a silent node gRPC cancels the calls that it carries, and those throw. The
                    // coordinator must not stop in the middle of a step for it. It hears of this end as of any other.
                    if (removed(this)) {
                        leaders.wrong(group, target);
                        run(() -> coordinator.lost(group, false));
                    }
                }
            }
        }

        private record Ending(long at, SnapshotRoundRequest.Builder message) {}

        /**
         * Takes a stream that has ended, or ends now, out of use. What it said last about the end of attempts and views
         * is said again over another connection: otherwise a view that nobody knows could stay until its lease ends.
         */
        private boolean removed(Stream stream) {
            if (!streams.remove(stream.group, stream)) {
                return false;
            }
            long now = System.nanoTime();
            var again = stream.endings.stream().filter(ending -> now - ending.at() <= LAST.toNanos())
                    .map(Ending::message).toList();
            if (!again.isEmpty()) {
                // After this step, which can take the connection itself out of use.
                run(() -> sendLast(stream.group, stream.target, again));
            }
            return true;
        }

        @Override
        public String leader(UUID group) {
            return leaders.of(group);
        }

        @Override
        public void send(UUID group, SnapshotRoundRequest.Builder message) {
            send(group, List.of(message));
        }

        @Override
        public void send(UUID group, List<SnapshotRoundRequest.Builder> messages) {
            String target = leaders.of(group);
            var stream = streams.get(group);
            if (stream != null && !stream.target.equals(target)) {
                // Another node leads now, so what was begun at the old one has failed. The coordinator hears that first.
                removed(stream);
                stream.call.cancel("Another node leads the group", null);
                run(() -> coordinator.lost(group, true));
                // Views belong to no attempt of this coordinator. Another one can have taken them at the new leader.
                messages = messages.stream().filter(SnapshotRoundRequest.Builder::hasEndViews).toList();
                if (messages.isEmpty()) {
                    return;
                }
                stream = null;
            }
            if (target == null) {
                run(() -> coordinator.lost(group, false));
                return;
            }
            if (stream == null) {
                stream = new Stream(group, target);
                streams.put(group, stream);
                stream.call.start(stream, new Metadata());
                stream.call.request(1);
            }
            stream.send(messages);
        }

        @Override
        public void sendLast(UUID group, String target, List<SnapshotRoundRequest.Builder> messages) {
            if (!channels.containsKey(target) && !places.knows(target)) {
                // It has no voter any more and nobody said where it is. Its views end with their leases.
                return;
            }
            var call = channel(target).newCall(ROUNDS_CALL, CallOptions.DEFAULT.withDeadlineAfter(LAST.toNanos(),
                    TimeUnit.NANOSECONDS));
            call.start(new ClientCall.Listener<>() {}, new Metadata());
            call.request(1);
            for (var message : messages) {
                call.sendMessage(message.setGroupId(HostRpcService.bytes(group)).setMapDigest(map.digest())
                        .setRequesterId(node).build().toByteArray());
            }
            call.halfClose();
        }

        @Override
        public void unreachable(UUID group) {
            // Without a stream the connection has ended by itself, or no leader is known.
            var stream = streams.get(group);
            if (stream != null) {
                removed(stream);
                stream.call.cancel("The group did not answer", null);
                leaders.wrong(group, stream.target);
                silent(stream.target);
            }
        }

        @Override
        public void giveBack(List<SnapshotRouter.Part> parts) {
            for (var part : parts) {
                SnapshotRoundRequest.Builder end;
                try {
                    end = SnapshotRoundRequest.newBuilder().setEndViews(SnapshotRoundRequest.EndViews.newBuilder()
                            .addIds(ScanToken.decode(part.token()).scanId()));
                } catch (ScanToken.Invalid impossible) {
                    throw new IllegalStateException("A leader sent a token that is none", impossible);
                }
                if (part.node().equals(leaders.of(part.group()))) {
                    send(part.group(), end);
                } else if (places.at(part.group()).nodes().contains(part.node())) {
                    // After a change of the leader the views are gone. But this node can be wrong about the change.
                    sendLast(part.group(), part.node(), List.of(end));
                }
            }
        }

        /** After a cut a connection can hang for minutes. One that still brings answers for other groups stays. */
        @Override
        public void silent(String target) {
            var last = heard.get(target);
            if (last == null || System.nanoTime() - last > SnapshotCoordinator.WAIT.toNanos()) {
                retired.entrySet().removeIf(old -> {
                    if (old.getValue().equals(target)) {
                        old.getKey().shutdownNow();
                        return true;
                    }
                    return false;
                });
                var channel = channels.remove(target);
                if (channel instanceof PeerConnection connection) {
                    connection.giveUp();
                } else if (channel != null) {
                    channel.shutdownNow();
                }
            }
        }

        @Override
        public Runnable ask(String target, SnapshotAcquireRequest.Builder request,
                Consumer<SnapshotAcquireAnswer> result, Consumer<Boolean> lost) {
            var group = SnapshotRouter.uuid(request.getGroupId());
            var channel = channel(target);
            var call = channel.newCall(ACQUIRE_CALL, CallOptions.DEFAULT);
            // Set on the coordinator's thread when the scan leaves, and on gRPC's when the call ends.
            var over = new AtomicBoolean();
            call.start(new ClientCall.Listener<>() {
                @Override
                public void onMessage(byte[] encoded) {
                    SnapshotAcquireAnswer answer;
                    try {
                        answer = SnapshotAcquireAnswer.parseFrom(encoded);
                    } catch (InvalidProtocolBufferException malformed) {
                        call.cancel("Malformed answer", malformed);
                        return;
                    }
                    call.request(1);
                    run(() -> {
                        if (deaf.contains(target)) {
                            return;
                        }
                        heard.put(target, System.nanoTime());
                        if (answer.hasTaken()) {
                            // This node may have given up the connection just now, and the end of the call follows.
                            if (over.get() || channels.get(target) != channel && !retired.containsKey(channel)) {
                                // The coordinator gets no receipt any more and ends the views.
                                return;
                            }
                            try {
                                // The receipt: from now on this node ends the views.
                                call.halfClose();
                            } catch (IllegalStateException canceled) {
                                // By gRPC, with its connection. The coordinator gets no receipt, and the end follows.
                                return;
                            }
                        }
                        result.accept(answer);
                    });
                }

                @Override
                public void onClose(Status status, Metadata trailers) {
                    // At once: the snapshot can still wait for the coordinator's thread, and a receipt over a call that
                    // has ended does not fail.
                    over.set(true);
                    run(() -> lost.accept(answered(group, target, trailers)));
                }
            }, new Metadata());
            call.request(1);
            call.sendMessage(request.setMapDigest(map.digest()).setRequesterId(node).build().toByteArray());
            return () -> {
                over.set(true);
                call.cancel("The scan does not wait here any more", null);
            };
        }

        /** Whether the node answered that it does not lead the group. Learns from it who does. */
        private boolean answered(UUID group, String target, Metadata trailers) {
            String leader = trailers == null ? null : trailers.get(LEADER);
            if (leader == null) {
                return false;
            }
            if (leader.isEmpty() || leader.equals(target)) {
                leaders.wrong(group, target);
            } else {
                leaders.learn(group, leader);
            }
            return true;
        }

        private ManagedChannel channel(String target) {
            if (channels.get(target) instanceof PeerConnection connection && connection.isBroken()) {
                // Another one may find the node at another place.
                channels.remove(target);
                retired.keySet().removeIf(ManagedChannel::isTerminated);
                retired.put(connection, target);
                connection.shutdown();
            }
            var channel = channels.computeIfAbsent(target, name -> connect.apply(places.address(name)));
            // Without this a node that comes back is not tried again for a growing time.
            channel.resetConnectBackoff();
            return channel;
        }

        void renew(String target, long until) {
            boolean again = false;
            for (var stream : List.copyOf(streams.values())) {
                if (!stream.target.equals(target) || stream.connection == null || !stream.connection.hasLeft(stream.used)) {
                    continue;
                }
                if (coordinator.waitsFor(stream.group) && System.nanoTime() < until) {
                    again = true;
                    continue;
                }
                removed(stream);
                stream.call.cancel("The connection is renewed", null);
                coordinator.lost(stream.group, true);
            }
            if (again) {
                after(Duration.ofMillis(5), () -> renew(target, until));
            }
        }

        /** After the coordinator's thread has ended. */
        @Override
        public void close() {
            channels.values().forEach(ManagedChannel::shutdownNow);
            retired.keySet().forEach(ManagedChannel::shutdownNow);
        }
    }

    private static final MethodDescriptor<byte[], byte[]> ROUNDS_CALL = method(ROUNDS, MethodDescriptor.MethodType.BIDI_STREAMING);
    private static final MethodDescriptor<byte[], byte[]> ACQUIRE_CALL = method(ACQUIRE, MethodDescriptor.MethodType.BIDI_STREAMING);

    private static MethodDescriptor<byte[], byte[]> method(String name, MethodDescriptor.MethodType type) {
        var marshaller = new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return bytes(stream);
            }
        };
        return MethodDescriptor.<byte[], byte[]>newBuilder().setType(type).setFullMethodName(name)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static byte[] bytes(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
    }

    // The server side

    /**
     * The service of a peer endpoint. The endpoint starts before the voters and this class, so {@code peers} gives null
     * until snapshots over several groups are switched on.
     */
    static ServerServiceDefinition definition(java.util.function.Supplier<SnapshotPeers> peers) {
        var marshaller = new org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return bytes(stream);
            }
        };
        var rounds = org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.MethodType.BIDI_STREAMING)
                .setFullMethodName(ROUNDS).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        var acquire = org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.MethodType.BIDI_STREAMING)
                .setFullMethodName(ACQUIRE).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE)
                .addMethod(rounds, ServerCalls.asyncBidiStreamingCall(out -> new Incoming(peers,
                        (ServerCallStreamObserver<byte[]>) out)))
                .addMethod(acquire, ServerCalls.asyncBidiStreamingCall(out -> new Asking(peers,
                        (ServerCallStreamObserver<byte[]>) out)))
                .build();
    }

    private static void refuse(StreamObserver<byte[]> out) {
        out.onError(org.apache.ratis.thirdparty.io.grpc.Status.UNAVAILABLE.withDescription(
                "This node takes no part in snapshots of several groups").asRuntimeException());
    }

    /** Tells the other node that it asked the wrong one. */
    private static void notLeading(StreamObserver<byte[]> out, String leader) {
        var trailers = new org.apache.ratis.thirdparty.io.grpc.Metadata();
        trailers.put(SENT_LEADER, leader == null ? "" : leader);
        out.onError(org.apache.ratis.thirdparty.io.grpc.Status.FAILED_PRECONDITION.withDescription(
                "This node does not lead the group").asRuntimeException(trailers));
    }

    private static void send(StreamObserver<byte[]> out, MessageLite message) {
        out.onNext(message.toByteArray());
    }

    private Optional<? extends RoundGroup> voter(ByteString group, ByteString digest, String requester) {
        if (closed || !digest.equals(map.digest()) || !places.knows(requester) || group.size() != 16) {
            return Optional.empty();
        }
        return voters.apply(SnapshotRouter.uuid(group));
    }

    /** The leader's side of one stream. gRPC gives it one message after the other. */
    private static final class Incoming implements StreamObserver<byte[]>, RoundSession.Out {
        private final java.util.function.Supplier<SnapshotPeers> peers;
        private final ServerCallStreamObserver<byte[]> out;
        private ByteString group;
        private volatile RoundSession session;
        /** This side has ended the stream. */
        private boolean refused;

        Incoming(java.util.function.Supplier<SnapshotPeers> peers, ServerCallStreamObserver<byte[]> out) {
            this.peers = peers;
            this.out = out;
            // Also when this side ends the call, as the gate of a restarting voter does.
            out.setOnCloseHandler(this::end);
            out.setOnCancelHandler(this::end);
        }

        @Override
        public void onNext(byte[] encoded) {
            if (refused) {
                return;
            }
            SnapshotRoundRequest request;
            try {
                request = SnapshotRoundRequest.parseFrom(encoded);
            } catch (InvalidProtocolBufferException malformed) {
                invalid("Malformed request");
                return;
            }
            if (session == null) {
                var known = peers.get();
                var voter = known == null ? Optional.<RoundGroup>empty()
                        : known.voter(request.getGroupId(), request.getMapDigest(), request.getRequesterId());
                if (voter.isEmpty()) {
                    refused = true;
                    refuse(out);
                    return;
                }
                group = request.getGroupId();
                session = new RoundSession(voter.get(), this, known.answers);
            }
            if (!group.equals(request.getGroupId())) {
                invalid("A stream belongs to one group");
                return;
            }
            try {
                session.take(request);
            } catch (IllegalArgumentException malformed) {
                invalid(malformed.getMessage());
            }
        }

        @Override
        public void onError(Throwable canceled) {
            end();
        }

        @Override
        public void onCompleted() {
            end();
            out.onCompleted();
        }

        private void invalid(String reason) {
            refused = true;
            // First, so that no answer follows the error.
            end();
            out.onError(org.apache.ratis.thirdparty.io.grpc.Status.INVALID_ARGUMENT.withDescription(reason)
                    .asRuntimeException());
        }

        private void end() {
            var ending = session;
            if (ending != null) {
                ending.end();
            }
        }

        @Override
        public void answer(SnapshotRoundAnswer answer) {
            if (!out.isCancelled()) {
                send(out, answer);
            }
        }

        @Override
        public void notServing(String leader) {
            if (!out.isCancelled()) {
                notLeading(out, leader);
            }
        }
    }

    /**
     * The coordinator's side of one scan. The node that asked sends the scan and closes its half of the call when it has
     * the snapshot. If the call ends before that, the snapshot may not have arrived, and its views end. gRPC gives this
     * one event after the other.
     */
    private static final class Asking implements StreamObserver<byte[]> {
        private final java.util.function.Supplier<SnapshotPeers> peers;
        private final ServerCallStreamObserver<byte[]> out;
        private Handed handed;
        /** This side has ended the call, or it had more than one message. */
        private boolean refused;

        Asking(java.util.function.Supplier<SnapshotPeers> peers, ServerCallStreamObserver<byte[]> out) {
            this.peers = peers;
            this.out = out;
            // The gate of a voter that restarts closes the call without canceling it.
            out.setOnCloseHandler(this::end);
            out.setOnCancelHandler(this::end);
        }

        @Override
        public void onNext(byte[] encoded) {
            if (refused) {
                return;
            }
            var known = peers.get();
            if (handed == null && known != null) {
                handed = known.coordinate(encoded, out);
                refused = handed == null;
                return;
            }
            refused = true;
            if (known == null) {
                refuse(out);
            } else {
                // One call has one scan.
                end();
                out.onError(org.apache.ratis.thirdparty.io.grpc.Status.INVALID_ARGUMENT.withDescription(
                        "Malformed request").asRuntimeException());
            }
        }

        @Override
        public void onError(Throwable canceled) {
            end();
        }

        @Override
        public void onCompleted() {
            if (handed != null) {
                handed.arrived();
            } else if (!refused) {
                refused = true;
                refuse(out);
            }
        }

        private void end() {
            if (handed != null) {
                handed.end();
            }
        }
    }

    /** A scan that waits at the coordinator here for the node that asked. Used on the coordinator's thread. */
    private final class Handed {
        private final ServerCallStreamObserver<byte[]> out;
        private SnapshotCoordinator.Scan scan;
        /** The scan has no snapshot that this side must end. */
        private boolean over;
        private boolean given;
        private long givenAt;

        Handed(ServerCallStreamObserver<byte[]> out) {
            this.out = out;
        }

        void waits(Map<UUID, ScanQuery> parts, SnapshotAcquireRequest request) {
            if (over) {
                return;
            }
            scan = coordinator.arrives(parts, request.getNumber(), request.getNumberedBy(),
                    Duration.ofNanos(Math.clamp(request.getWaitNanos(), 1, SnapshotRouter.LONGEST.toNanos())),
                    request.getSentOn(), this::tell);
        }

        private void tell(SnapshotAcquireAnswer answer) {
            if (over || out.isCancelled()) {
                return;
            }
            // After a snapshot the call stays open for the receipt.
            boolean last = !answer.hasReceived() && !answer.hasAlive() && !answer.hasTaken();
            over = last;
            if (answer.hasTaken()) {
                given = true;
                givenAt = System.nanoTime();
            }
            send(out, answer);
            if (last) {
                out.onCompleted();
            }
        }

        /** The other node has the snapshot, or wants none any more. */
        void arrived() {
            run(() -> {
                if (over) {
                    return;
                }
                over = true;
                if (scan != null) {
                    coordinator.arrived(scan);
                }
                if (!out.isCancelled()) {
                    out.onCompleted();
                }
            });
        }

        void end() {
            run(() -> {
                if (!over) {
                    over = true;
                    if (scan == null) {
                        return;
                    }
                    if (given && System.nanoTime() - givenAt > ScanRegistry.LEASE.toNanos()) {
                        // Only the receipt was lost. A view without a reader has ended by itself, and one that is still
                        // there has a reader. (With a longer lease, which is a setting for tests, it ends with that.)
                        coordinator.arrived(scan);
                    } else {
                        coordinator.cancel(scan);
                    }
                }
            });
        }
    }

    /** Takes a scan that another node, or this one, hands to the coordinator here. Returns null after a refusal. */
    private Handed coordinate(byte[] encoded, ServerCallStreamObserver<byte[]> out) {
        SnapshotAcquireRequest request;
        Map<UUID, ScanQuery> parts;
        try {
            request = SnapshotAcquireRequest.parseFrom(encoded);
            parts = parts(map, new ScanQuery(request.hasLower() ? request.getLower() : null,
                    request.hasUpper() ? request.getUpper() : null, request.getLimit()));
            // Both nodes have the same map, or the digest differs.
            if (parts.isEmpty() || !request.getGroupsList().stream().map(SnapshotRouter::uuid)
                    .collect(Collectors.toSet()).equals(parts.keySet())
                    || request.getNumber() < 0 || request.getNumber() > RoundMessages.LARGEST_NUMBER) {
                throw new IllegalArgumentException("No group, another map, or a number that no coordinator gives");
            }
        } catch (InvalidProtocolBufferException | RuntimeException malformed) {
            out.onError(org.apache.ratis.thirdparty.io.grpc.Status.INVALID_ARGUMENT.withDescription(
                    "Malformed request").asRuntimeException());
            return null;
        }
        var voter = voter(request.getGroupId(), request.getMapDigest(), request.getRequesterId()).orElse(null);
        if (voter == null) {
            refuse(out);
            return null;
        }
        if (!voter.servesRounds()) {
            notLeading(out, voter.knownLeader());
            return null;
        }
        var result = new Handed(out);
        run(() -> result.waits(parts, request));
        return result;
    }
}
