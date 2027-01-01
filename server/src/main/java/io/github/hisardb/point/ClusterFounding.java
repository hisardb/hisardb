package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.ClusterFoundingRequest;
import io.github.hisardb.v1.ClusterFoundingRequest.Step;
import io.github.hisardb.v1.ClusterFoundingResponse;
import io.github.hisardb.v1.FoundingNumber;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * The founding of a whole cluster with one command (ADR 0015 decision 6): this node's part in it, and the command itself,
 * which can run on any node. Each step needs the answers of all nodes of the map before the next one begins, and each node
 * checks it against its {@link ClusterMark}. An interrupted command is not continued: the next one begins again.
 */
final class ClusterFounding implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.ClusterFounding";
    static final String STEP = SERVICE + "/Step";
    private static final System.Logger LOG = System.getLogger(ClusterFounding.class.getName());

    /** A node may have to delete or to create all of its voters. If that takes longer, it is asked again. */
    private static final Duration ANSWER = Duration.ofSeconds(20);
    private static final Duration PAUSE = Duration.ofMillis(200);

    /** So long a step may take before the command tells what it waits for. */
    private static final Duration QUIET = Duration.ofSeconds(2);

    /**
     * How long the command goes on without all answers.
     *
     * @param reach for the first steps, which only ask
     * @param work for each step that creates or deletes voters
     */
    record Limits(Duration reach, Duration work) {
        static final Limits DEFAULT = new Limits(Duration.ofSeconds(30), Duration.ofMinutes(5));
    }

    /** The command ended before the cluster was open. The same command can be given again. */
    static final class NotFounded extends IOException {
        NotFounded(String message) {
            super(message);
        }
    }

    /** Test seam: runs before the command asks {@code node} for a step for the first time. */
    @FunctionalInterface
    interface Hook {
        void before(Step step, String node) throws IOException;
    }

    private final RatisPointHost host;
    private final ClusterMark mark;
    private final KeyspaceMap map;
    /** The first voters that the map gives this node. */
    private final List<RatisPointHost.Voter> voters;
    private final Map<String, String> addresses;
    private final Runnable opened;
    private final FailStop processStop;
    private final PeerChannels channels = new PeerChannels(ANSWER);
    private final Map<UUID, Future<?>> firstEntries = new ConcurrentHashMap<>();
    private final AtomicBoolean hearing = new AtomicBoolean();
    private final AtomicBoolean commanding = new AtomicBoolean();
    /** The highest number that a node has named to the command that runs here. */
    private ClusterMark.Number highest;
    private volatile Hook hook = (step, node) -> {};
    private volatile boolean closed;
    /** Why this node did not take its last step that failed. */
    private volatile String toldReason;

    /**
     * @param addresses of all nodes that this one knows, itself included
     * @param opened runs whenever the node may have become open, also if it was before
     */
    ClusterFounding(RatisPointHost host, ClusterMark mark, KeyspaceMap map, Collection<RatisPointHost.Voter> voters,
            Map<String, String> addresses, Runnable opened, FailStop processStop) {
        this.host = host;
        this.mark = mark;
        this.map = map;
        this.voters = List.copyOf(voters);
        this.addresses = Map.copyOf(addresses);
        this.opened = opened;
        this.processStop = processStop;
    }

    void onStep(Hook hook) {
        this.hook = Objects.requireNonNull(hook, "hook");
    }

    boolean isOpen() {
        return mark.isOpen();
    }

    /** Another node said that it is open. Returns at once. */
    void hearOpen() {
        if (closed || mark.isOpen() || !hearing.compareAndSet(false, true)) {
            return;
        }
        // A step may hold the mark for long.
        Thread.ofVirtual().name("hisardb-hear-open").start(() -> {
            try {
                if (mark.hearOpen()) {
                    LOG.log(System.Logger.Level.INFO, host.id() + " heard that the cluster is founded");
                    opened.run();
                }
            } catch (IOException | RuntimeException failed) {
                stopOnIoError(failed);
                LOG.log(System.Logger.Level.WARNING, host.id() + " could not note that the cluster is founded", failed);
            } finally {
                hearing.set(false);
            }
        });
    }

    private void stopOnIoError(Throwable failed) {
        if (StorageErrors.isIoError(failed)) {
            processStop.stop("The mark of the founding met an I/O error", failed);
        }
    }

    // What a node does.

    private record Answer(String node, ClusterMark.Held held, String waitsFor) {}

    private Answer take(Step step, ClusterMark.Number number) throws IOException, InterruptedException {
        String waitsFor = "";
        switch (step) {
            case STEP_ASK -> { }
            case STEP_PROMISE -> mark.promise(number);
            case STEP_CONFIRM -> mark.confirm(number);
            case STEP_DISCARD -> mark.discard(number, () -> {
                for (var voter : voters) {
                    host.throwAwayFounding(voter);
                }
            });
            case STEP_BEGIN -> mark.begin(number, () -> {
                host.beginIn(ClusterMark.firstTerm(number));
                for (var voter : voters) {
                    if (!host.holds(voter.group().getGroupId())) {
                        host.found(voter);
                    }
                }
            });
            case STEP_WAIT -> {
                var held = mark.confirm(number);
                if (held.mark() != ClusterMark.Mark.FINISHED && !number.equals(held.founding())) {
                    throw new ClusterMark.Refused("The node has no voters of the founding " + number);
                }
                waitsFor = withoutFirstEntry();
            }
            case STEP_FINISH -> mark.finish(number, () -> {
                String missing = withoutFirstEntry();
                if (!missing.isEmpty()) {
                    throw new RatisPointNode.UnavailableException(missing);
                }
            });
            case STEP_ADOPT -> mark.adopt(number);
            case STEP_OPEN -> {
                mark.open(number);
                opened.run();
            }
            case STEP_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException("Unknown step");
        }
        return new Answer(host.id(), mark.held(), waitsFor);
    }

    /** Which voter here has not applied the first entry of its group, or empty. A leader proposes it. */
    private String withoutFirstEntry() {
        String missing = "";
        for (var voter : voters) {
            var group = voter.group().getGroupId();
            var node = host.node(group).orElse(null);
            if (node != null && node.machine().bootstrapApplied()) {
                continue;
            }
            var failure = node != null || !host.holds(group) ? null : host.status(group).failure();
            missing = "the voter of the range " + group.getUuid() + (failure == null ? " has no first entry"
                    : " does not serve: " + failure.getMessage());
            if (node != null && node.leads()) {
                firstEntries.compute(group.getUuid(), (range, asked) -> asked != null && !asked.isDone() ? asked
                        : node.submit(new PointCommand.Bootstrap(map.incarnation(), System.currentTimeMillis(),
                                node.clusterProfile())));
            }
        }
        return missing;
    }

    // The command.

    /**
     * Founds the cluster, or opens the nodes of one that is founded already. It tells {@code say} what it does.
     *
     * @throws NotFounded if a node refuses, or does not answer in time. What was begun is not in the way of the next command
     */
    void found(Limits limits, Consumer<String> say) throws IOException, InterruptedException {
        if (!commanding.compareAndSet(false, true)) {
            throw new NotFounded("The same command runs on this node already");
        }
        try {
            highest = null;
            run(limits, say);
        } finally {
            commanding.set(false);
        }
    }

    private void run(Limits limits, Consumer<String> say) throws IOException, InterruptedException {
        var nodes = new TreeSet<String>();
        map.ranges().forEach(range -> nodes.addAll(range.voters()));
        var known = new TreeSet<>(addresses.keySet());
        known.addAll(nodes);

        // The nodes outside the map may have ranges whose first voters are all gone.
        var asked = round(Step.STEP_ASK, null, known, limits.reach(), say);
        if (asked.values().stream().allMatch(ClusterMark.Mark.OPEN::equals)) {
            say.accept("The cluster is founded and all nodes are open");
            return;
        }
        boolean lives = founded(asked);
        var number = ClusterMark.Number.after(highest, host.id());
        // Asked twice, because a node that loses its disk meanwhile forgets its promise.
        lives |= founded(round(Step.STEP_PROMISE, number, nodes, limits.reach(), say));
        lives |= founded(round(Step.STEP_CONFIRM, number, nodes, limits.reach(), say));
        if (lives) {
            say.accept("The cluster is founded already, so nothing is created. The nodes are opened");
            round(Step.STEP_ADOPT, number, nodes, limits.reach(), say);
        } else {
            say.accept("Founds " + map.ranges().size() + " ranges on the nodes " + nodes);
            round(Step.STEP_DISCARD, number, nodes, limits.work(), say);
            round(Step.STEP_BEGIN, number, nodes, limits.work(), say);
            round(Step.STEP_WAIT, number, nodes, limits.work(), say);
            say.accept("All voters have the first entry of their group");
            round(Step.STEP_FINISH, number, nodes, limits.work(), say);
        }
        round(Step.STEP_OPEN, number, nodes, limits.reach(), say);
        say.accept("The cluster is founded and its nodes are open");
    }

    private static boolean founded(Map<String, ClusterMark.Mark> marks) {
        return marks.values().stream().anyMatch(mark -> mark.compareTo(ClusterMark.Mark.FINISHED) >= 0);
    }

    /** Asks all {@code nodes} until each has taken the step. */
    private Map<String, ClusterMark.Mark> round(Step step, ClusterMark.Number number, Collection<String> nodes,
            Duration limit, Consumer<String> say) throws IOException, InterruptedException {
        var request = ClusterFoundingRequest.newBuilder().setIncarnation(map.incarnation()).setMapDigest(map.digest())
                .setRequesterId(host.id()).setStep(step);
        if (number != null) {
            request.setNumber(encode(number));
        }
        byte[] encoded = request.build().toByteArray();
        var marks = new TreeMap<String, ClusterMark.Mark>();
        var waits = new TreeMap<String, String>();
        for (String node : nodes) {
            hook.before(step, node);
            waits.put(node, "it was not asked");
        }
        var said = new HashMap<String, String>();
        long began = System.nanoTime();
        long until = began + limit.toNanos();
        while (true) {
            var asked = new HashMap<String, Future<byte[]>>();
            for (String node : waits.keySet()) {
                asked.put(node, ask(node, encoded));
            }
            for (var question : asked.entrySet()) {
                String node = question.getKey();
                try {
                    var answer = ClusterFoundingResponse.parseFrom(question.getValue().get());
                    if (!answer.getNodeId().equals(node)) {
                        throw new NotFounded("The address of " + node + " leads to " + answer.getNodeId());
                    }
                    if (answer.hasPromised()) {
                        var promised = decode(answer.getPromised());
                        highest = highest == null || promised.compareTo(highest) > 0 ? promised : highest;
                    }
                    if (answer.getWaitsFor().isEmpty()) {
                        marks.put(node, decode(answer.getMark()));
                        waits.remove(node);
                    } else {
                        waits.put(node, answer.getWaitsFor());
                    }
                } catch (ExecutionException failed) {
                    var status = io.grpc.Status.fromThrowable(failed.getCause());
                    String why = status.getDescription() == null ? status.getCode().toString() : status.getDescription();
                    if (status.getCode() == io.grpc.Status.Code.FAILED_PRECONDITION
                            || status.getCode() == io.grpc.Status.Code.INVALID_ARGUMENT
                            || status.getCode() == io.grpc.Status.Code.UNIMPLEMENTED) {
                        throw new NotFounded("The node " + node + " refused " + name(step) + ": " + why);
                    }
                    waits.put(node, why);
                } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
                    throw new NotFounded("The answer of " + node + " cannot be used: " + malformed.getMessage());
                }
            }
            if (waits.isEmpty()) {
                return marks;
            }
            if (closed) {
                throw new NotFounded("The node stops");
            }
            if (System.nanoTime() - began >= QUIET.toNanos()) {
                // The step may go on for minutes, and the reason may be one that only an operator can take away.
                waits.forEach((node, why) -> {
                    if (!why.equals(said.put(node, why))) {
                        say.accept("Waits for " + node + ": " + why);
                    }
                });
            }
            if (System.nanoTime() - until >= 0) {
                throw new NotFounded("Not all nodes answered " + name(step) + " within " + limit.toSeconds()
                        + " s. Still missing: " + waits);
            }
            Thread.sleep(PAUSE);
        }
    }

    private static String name(Step step) {
        return "'" + step.name().substring("STEP_".length()).toLowerCase(java.util.Locale.ROOT) + "'";
    }

    private Future<byte[]> ask(String node, byte[] request) {
        String address = addresses.get(node);
        try {
            if (address == null) {
                throw new IllegalArgumentException("The address of " + node + " is not known");
            }
            return channels.ask(address, CALL, request);
        } catch (IllegalArgumentException noAddress) {
            return CompletableFuture.failedFuture(
                    io.grpc.Status.FAILED_PRECONDITION.withDescription(noAddress.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void close() {
        closed = true;
        channels.close();
    }

    // Between the nodes.

    /** The endpoint starts before the node knows its mark, so {@code founding} gives null until then. */
    static ServerServiceDefinition definition(Supplier<ClusterFounding> founding) {
        var marshaller = new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return all(stream);
            }
        };
        var step = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(STEP).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE).addMethod(step, ServerCalls.asyncUnaryCall(
                // A step may take long, and the threads of the endpoint carry the votes too.
                (encoded, out) -> Thread.ofVirtual().name("hisardb-founding-step")
                        .start(() -> answer(founding.get(), encoded, out)))).build();
    }

    private static void answer(ClusterFounding founding, byte[] encoded, StreamObserver<byte[]> out) {
        if (founding == null || founding.closed) {
            out.onError(Status.UNAVAILABLE.withDescription("The node starts or closes").asRuntimeException());
            return;
        }
        final ClusterFoundingRequest request;
        try {
            request = ClusterFoundingRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            // It is an IOException, and it says nothing about the disk of this node.
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        final byte[] response;
        try {
            response = founding.answer(request).toByteArray();
        } catch (Throwable failed) {
            founding.stopOnIoError(failed);
            boolean refused = failed instanceof StorageErrors.CheckFailed || failed instanceof IllegalArgumentException
                    || failed instanceof IllegalStateException;
            // The command asks again and again, so the same reason is told once.
            boolean known = String.valueOf(failed.getMessage()).equals(founding.toldReason);
            founding.toldReason = String.valueOf(failed.getMessage());
            LOG.log(refused || !known ? System.Logger.Level.WARNING : System.Logger.Level.DEBUG, founding.host.id()
                    + " did not take a step of the founding", failed);
            out.onError((refused ? Status.FAILED_PRECONDITION : Status.UNAVAILABLE)
                    .withDescription(String.valueOf(failed.getMessage())).asRuntimeException());
            return;
        }
        out.onNext(response);
        out.onCompleted();
    }

    private ClusterFoundingResponse answer(ClusterFoundingRequest request) throws IOException, InterruptedException {
        if (!request.getIncarnation().equals(map.incarnation()) || !request.getMapDigest().equals(map.digest())) {
            throw new IllegalArgumentException("The node has another keyspace map, of epoch "
                    + Long.toUnsignedString(map.epoch()));
        }
        if (!KeyspaceMap.isNodeId(request.getRequesterId())) {
            throw new IllegalArgumentException("Invalid ID of the node that asks");
        }
        var number = request.getStep() == Step.STEP_ASK ? null : decode(request.getNumber());
        var answer = take(request.getStep(), number);
        var response = ClusterFoundingResponse.newBuilder().setNodeId(answer.node()).setWaitsFor(answer.waitsFor())
                .setMark(switch (answer.held().mark()) {
                    case NONE -> ClusterFoundingResponse.Mark.MARK_NONE;
                    case BEGUN -> ClusterFoundingResponse.Mark.MARK_BEGUN;
                    case FINISHED -> ClusterFoundingResponse.Mark.MARK_FINISHED;
                    case OPEN -> ClusterFoundingResponse.Mark.MARK_OPEN;
                });
        if (answer.held().promised() != null) {
            response.setPromised(encode(answer.held().promised()));
        }
        return response.build();
    }

    private static ClusterMark.Mark decode(ClusterFoundingResponse.Mark mark) {
        return switch (mark) {
            case MARK_NONE -> ClusterMark.Mark.NONE;
            case MARK_BEGUN -> ClusterMark.Mark.BEGUN;
            case MARK_FINISHED -> ClusterMark.Mark.FINISHED;
            case MARK_OPEN -> ClusterMark.Mark.OPEN;
            case MARK_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException("Unknown mark");
        };
    }

    private static FoundingNumber encode(ClusterMark.Number number) {
        return FoundingNumber.newBuilder().setRound(number.round()).setNodeId(number.node())
                .setDraw(HostRpcService.bytes(number.draw())).build();
    }

    private static ClusterMark.Number decode(FoundingNumber number) {
        ByteString draw = number.getDraw();
        if (draw.size() != 2 * Long.BYTES || !KeyspaceMap.isNodeId(number.getNodeId())) {
            throw new IllegalArgumentException("Malformed number of a command");
        }
        var bytes = draw.asReadOnlyByteBuffer();
        return new ClusterMark.Number(number.getRound(), number.getNodeId(), new UUID(bytes.getLong(), bytes.getLong()));
    }

    private static final io.grpc.MethodDescriptor<byte[], byte[]> CALL = call();

    private static io.grpc.MethodDescriptor<byte[], byte[]> call() {
        var marshaller = new io.grpc.MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return all(stream);
            }
        };
        return io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(STEP)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static byte[] all(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
