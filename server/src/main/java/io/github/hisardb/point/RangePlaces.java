package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.placement.KeyspaceMap;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * Where each range of the keyspace map is now, as far as this node knows (ADR 0014 decision 9). The nodes tell each other
 * the step to the newest group of each range that has gone on, and the higher number wins.
 *
 * <p>All of it is a hint. A node that is asked for a range by mistake refuses, and a group that has ended answers nothing,
 * so an outdated place costs a retry and never gives a wrong answer. The voters of a range know its newest group and say
 * so again after a restart. Only a node that deletes its voter writes the step down (ADR 0014 decision 8): nothing else
 * there would say that the range exists, and it could be founded a second time.
 */
final class RangePlaces implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.RangePlaces";
    static final String EXCHANGE = SERVICE + "/Exchange";
    private static final System.Logger LOG = System.getLogger(RangePlaces.class.getName());
    /** How often this node looks whether one of its own voters has heard of a step. */
    private static final Duration LOOK = Duration.ofMillis(500);

    /** The nodes with the voters of a range, in the order of the map or of the step. {@code number} is 1 without a step. */
    record Place(long number, List<String> nodes, String preferredLeader) {}

    /** What this node's own voters know. */
    interface Own {
        /** The step to the newest group of a range that a voter here has heard of, or null. */
        Succession newest(UUID range);

        /** Test seam: whether what is said about a range passes between two nodes. */
        boolean passes(UUID range, String from, String to);
    }

    /** Next to the voters' directories. A file is named after its range. */
    static final String LEFT = "ranges-left";
    private static final int LEFT_MAGIC = 0x48445231;
    /** As for a step in a range's directory. */
    private static final int MAX_LEFT_BYTES = 4096;

    private final KeyspaceMap map;
    private final java.nio.file.Path left;
    /** Ranges that had, or may have had, a voter here, whose files cannot be read. */
    private final Map<UUID, IOException> unreadable = new ConcurrentHashMap<>();
    private final String node;
    private final Own own;
    private final Duration deadline;
    private final Map<UUID, Succession> learned = new ConcurrentHashMap<>();
    /** The peer endpoints of the nodes that this one was told of. A step names those of its voters. */
    private final Map<String, String> introduced = new ConcurrentHashMap<>();
    private final Map<String, ManagedChannel> channels = new HashMap<>();
    private Thread thread;
    private volatile boolean closed;

    /** @param directory of the node, which has what {@link #writeDown} wrote. Null for one that deletes no voter. */
    RangePlaces(KeyspaceMap map, java.nio.file.Path directory, String node, Own own, Duration deadline)
            throws IOException {
        this.map = map;
        this.left = directory == null ? null : directory.toAbsolutePath().resolve(LEFT);
        this.node = node;
        this.own = own;
        this.deadline = deadline;
        for (var range : map.ranges()) {
            if (left == null) {
                continue;
            }
            try {
                if (RangeDirectory.exists(left.resolve(range.groupId().toString()))) {
                    learn(readLeft(range.groupId()));
                }
            } catch (IOException unknown) {
                // Also if only the look for the file failed: it may be there. The voters of the node do not need it.
                LOG.log(System.Logger.Level.ERROR, "This node may have had a voter of the range " + range.groupId()
                        + " that was deleted, and cannot read what it left behind", unknown);
                unreadable.put(range.groupId(), unknown);
            }
        }
    }

    /** Before the voter of this node is deleted: from now on the node knows for good that the range went on. */
    synchronized void writeDown(Succession step) throws IOException {
        java.nio.file.Files.createDirectories(left);
        StoreGenerations.syncDirectory(left.getParent());
        var encoded = step.encode();
        RangeDirectory.store(left, step.rangeId().toString(), RangeDirectory.seal(java.nio.ByteBuffer.allocate(
                Integer.BYTES + PointCommand.IDENTITY_BYTES + encoded.size() + Integer.BYTES).putInt(LEFT_MAGIC)
                .put(map.incarnation().toByteArray()).put(encoded.toByteArray())));
        unreadable.remove(step.rangeId());
        learn(step);
    }

    private Succession readLeft(UUID range) throws IOException {
        String damaged = "The step that a deleted voter left behind is damaged";
        var file = left.resolve(range.toString());
        var body = RangeDirectory.unseal(file, MAX_LEFT_BYTES, damaged);
        byte[] cluster = new byte[PointCommand.IDENTITY_BYTES];
        try {
            if (body.getInt() == LEFT_MAGIC) {
                body.get(cluster);
                var step = Succession.decode(ByteString.copyFrom(body));
                if (map.incarnation().equals(ByteString.copyFrom(cluster)) && step.rangeId().equals(range)) {
                    return step;
                }
            }
        } catch (java.nio.BufferUnderflowException | IllegalArgumentException malformed) {
            throw new StorageErrors.CheckFailed(damaged + ": " + file, malformed);
        }
        throw new StorageErrors.CheckFailed("The step that a deleted voter left behind is of another cluster, range or"
                + " format: " + file);
    }

    /** Fails if this node had, or may have had, a voter of the range whose remainder cannot be read. */
    void requireReadable(UUID range) throws StorageErrors.CheckFailed {
        var damaged = unreadable.get(range);
        if (damaged != null) {
            throw new StorageErrors.CheckFailed("The range " + range + " may exist: this node cannot read what a deleted"
                    + " voter of it left behind. It is not founded again", damaged);
        }
    }

    /** Tells the others every {@code interval} what this node knows, and at once when a voter here heard of a step. */
    synchronized void start(Duration interval) {
        if (thread == null && !closed) {
            thread = Thread.ofPlatform().daemon().name("hisardb-range-places").start(() -> run(interval));
        }
    }

    /** Where to reach other nodes of the cluster. */
    void introduce(Map<String, String> addresses) {
        introduced.putAll(addresses);
    }

    /** The step to the newest group of the range, or null if this node knows of none after the first group. */
    Succession newest(UUID range) {
        return newer(own.newest(range), learned.get(range));
    }

    Place at(UUID range) {
        var step = newest(range);
        if (step == null) {
            var first = map.range(range);
            return new Place(1, first.voters(), first.preferredLeader());
        }
        return new Place(step.number(), step.voters().stream().map(Succession.Voter::node).toList(),
                step.preferredLeader());
    }

    /** The peer endpoint of a node, or null. What a step says is newer than what this node was told. */
    String address(String other) {
        Succession latest = null;
        String address = null;
        for (var range : map.ranges()) {
            var step = newest(range.groupId());
            if (step != null) {
                for (var voter : step.voters()) {
                    if (voter.node().equals(other) && (latest == null || step.number() > latest.number())) {
                        latest = step;
                        address = voter.address();
                    }
                }
            }
        }
        return address == null ? introduced.get(other) : address;
    }

    /** Whether the node is one that this node was told of or that has a voter of a range now. */
    boolean knows(String other) {
        return address(other) != null;
    }

    private static Succession newer(Succession one, Succession other) {
        return one == null || other != null && other.number() > one.number() ? other : one;
    }

    private void run(Duration interval) {
        var told = new HashMap<UUID, Long>();
        long next = System.nanoTime();
        try {
            while (!closed) {
                boolean news = false;
                for (var range : map.ranges()) {
                    var step = own.newest(range.groupId());
                    if (step != null && !Long.valueOf(step.number()).equals(told.put(range.groupId(), step.number()))) {
                        news = true;
                    }
                }
                if (news || System.nanoTime() - next >= 0) {
                    next = System.nanoTime() + interval.toNanos();
                    exchange();
                }
                Thread.sleep(Math.min(LOOK.toMillis(), interval.toMillis()));
            }
        } catch (InterruptedException ending) {
            // The host closes.
        } catch (RuntimeException | Error failed) {
            LOG.log(System.Logger.Level.ERROR, node + " no longer tells where the ranges are", failed);
        }
    }

    /** Tells every node that this one can reach what it knows, and hears what they know. Waits for them. */
    void exchange() throws InterruptedException {
        var asked = new HashMap<String, Future<byte[]>>();
        for (var target : targets().entrySet()) {
            var request = says(target.getKey(), Map.of());
            synchronized (this) {
                if (closed) {
                    return;
                }
                try {
                    var channel = channels.computeIfAbsent(target.getValue(),
                            address -> ManagedChannelBuilder.forTarget(address).usePlaintext().build());
                    // As in NewestGroup.askOnce: a node that was away long is reached as soon as it is back.
                    channel.resetConnectBackoff();
                    asked.put(target.getKey(), ClientCalls.futureUnaryCall(channel.newCall(CALL, CallOptions.DEFAULT
                            .withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS).withWaitForReady()),
                            request.toByteArray()));
                } catch (IllegalArgumentException noAddress) {
                    // gRPC takes less than a step does. The others are told.
                }
            }
        }
        for (var answer : asked.entrySet()) {
            try {
                hear(io.github.hisardb.v1.RangePlaces.parseFrom(answer.getValue().get()), answer.getKey());
            } catch (ExecutionException | InvalidProtocolBufferException | IllegalArgumentException unusable) {
                // Told again later.
            }
        }
    }

    private Map<String, String> targets() {
        var targets = new TreeMap<String, String>(introduced);
        for (var range : map.ranges()) {
            var step = newest(range.groupId());
            if (step != null) {
                step.voters().forEach(voter -> targets.put(voter.node(), voter.address()));
            }
        }
        targets.remove(node);
        return targets;
    }

    /** What this node says to another one, without what that one knows already. */
    private io.github.hisardb.v1.RangePlaces says(String other, Map<UUID, Long> knows) {
        var says = io.github.hisardb.v1.RangePlaces.newBuilder().setIncarnation(map.incarnation())
                .setMapDigest(map.digest()).setNodeId(node);
        for (var range : map.ranges()) {
            var step = newest(range.groupId());
            if (step != null && step.number() > knows.getOrDefault(range.groupId(), 0L)
                    && own.passes(range.groupId(), node, other)) {
                says.addSteps(step.encode());
            }
        }
        return says.build();
    }

    /** Takes all steps or, if one is malformed, none. Returns the numbers that the other node knows. */
    private Map<UUID, Long> hear(io.github.hisardb.v1.RangePlaces said, String other) {
        if (!said.getIncarnation().equals(map.incarnation()) || !said.getMapDigest().equals(map.digest())) {
            throw new IllegalArgumentException("Another cluster or keyspace map");
        }
        if (!said.getNodeId().equals(other) || !KeyspaceMap.isNodeId(other)) {
            throw new IllegalArgumentException("Another node than " + other);
        }
        var steps = new ArrayList<Succession>();
        for (ByteString encoded : said.getStepsList()) {
            var step = Succession.decode(encoded);
            // Fails for a range that the map does not have.
            map.range(step.rangeId());
            steps.add(step);
        }
        var numbers = new HashMap<UUID, Long>();
        for (var step : steps) {
            if (own.passes(step.rangeId(), other, node)) {
                numbers.put(step.rangeId(), step.number());
                learn(step);
            }
        }
        return numbers;
    }

    /** Only for a step that is known to be committed. */
    void learn(Succession step) {
        learned.merge(step.rangeId(), step, (known, heard) -> newer(known, heard));
    }

    @Override
    public void close() {
        Thread ending;
        synchronized (this) {
            closed = true;
            ending = thread;
            channels.values().forEach(ManagedChannel::shutdownNow);
        }
        if (ending != null) {
            ending.interrupt();
        }
    }

    /** The endpoint starts before the host is complete, so {@code places} gives null until then. */
    static ServerServiceDefinition definition(java.util.function.Supplier<RangePlaces> places) {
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
        var exchange = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(EXCHANGE).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE).addMethod(exchange, ServerCalls.asyncUnaryCall(
                (encoded, out) -> answer(places.get(), encoded, out))).build();
    }

    private static void answer(RangePlaces places, byte[] encoded, StreamObserver<byte[]> out) {
        if (places == null || places.closed) {
            out.onError(Status.UNAVAILABLE.withDescription("The node starts or closes").asRuntimeException());
            return;
        }
        byte[] says;
        try {
            var said = io.github.hisardb.v1.RangePlaces.parseFrom(encoded);
            says = places.says(said.getNodeId(), places.hear(said, said.getNodeId())).toByteArray();
        } catch (InvalidProtocolBufferException | IllegalArgumentException refused) {
            out.onError(Status.FAILED_PRECONDITION.withDescription(refused.getMessage()).asRuntimeException());
            return;
        }
        out.onNext(says);
        out.onCompleted();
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
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(EXCHANGE)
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
