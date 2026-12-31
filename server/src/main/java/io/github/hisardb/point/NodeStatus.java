package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.NodeStatusRequest;
import io.github.hisardb.v1.NodeStatusResponse;
import io.github.hisardb.v1.PeerCertificates;
import io.github.hisardb.v1.VoterState;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * What this node and its voters do, for the probes, the metrics, the operator and the other nodes (ADR 0015 decision 8).
 * A thread looks again every {@link #LOOK} whether the node is ready ({@link Readiness}).
 */
final class NodeStatus implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.NodeStatus";
    static final String ASK = SERVICE + "/Ask";
    private static final System.Logger LOG = System.getLogger(NodeStatus.class.getName());
    private static final Duration LOOK = Duration.ofMillis(500);
    private static final Duration ANSWER = Duration.ofSeconds(2);
    /** For so long {@link #tell} waits until all voters have what the leaders had committed. */
    private static final Duration FOLLOW = Duration.ofSeconds(5);

    private final RatisPointHost host;
    private final KeyspaceMap map;
    private final Supplier<String> closedToClients;
    private final Supplier<NodeStatusResponse> certificates;
    private final Readiness readiness;
    private final PeerChannels channels = new PeerChannels(ANSWER);
    private volatile List<String> missing = List.of("the node starts");
    private volatile boolean leaving;
    private volatile boolean closed;
    private final Thread thread;

    /**
     * @param closedToClients why the node serves no clients, or null if it does
     * @param certificates only those towards other nodes and towards clients are set, as far as there are any
     */
    NodeStatus(RatisPointHost host, KeyspaceMap map, Supplier<String> closedToClients,
            Supplier<NodeStatusResponse> certificates) {
        this.certificates = certificates;
        this.host = host;
        this.map = map;
        this.closedToClients = closedToClients;
        this.readiness = new Readiness(host.id(), map.ranges().stream().map(KeyspaceMap.Range::groupId).toList(),
                host.places()::at);
        this.thread = Thread.ofPlatform().daemon().name("hisardb-readiness").unstarted(this::run);
    }

    void start() {
        thread.start();
    }

    /** Why the node is not ready. Empty if it is. */
    List<String> missing() {
        return leaving ? List.of("the node stops") : missing;
    }

    /** The node stops, so it is not ready any more, whatever its voters do. */
    void leave() {
        leaving = true;
    }

    private void run() {
        try {
            while (!closed) {
                look();
                Thread.sleep(LOOK);
            }
        } catch (InterruptedException ending) {
            // The node ends.
        } catch (RuntimeException | Error failed) {
            // Not ready for good, and the reason says so. The node serves on.
            missing = List.of("the node cannot tell whether it is ready, and its log says why");
            LOG.log(System.Logger.Level.ERROR, host.id() + " cannot tell any more whether it is ready", failed);
        }
    }

    private void look() throws InterruptedException {
        var own = host.voters();
        if (readiness.mustAsk(own)) {
            var others = new HashMap<String, List<Readiness.Voter>>();
            ask().forEach((node, answer) -> {
                if (answer.voters() != null) {
                    others.put(node, answer.voters());
                }
            });
            readiness.hear(own, others);
            own = host.voters();
        }
        var now = new ArrayList<String>();
        String shut = closedToClients.get();
        if (shut != null) {
            now.add(shut);
        }
        now.addAll(readiness.missing(own));
        if (!leaving && !now.equals(missing)) {
            if (now.isEmpty()) {
                LOG.log(System.Logger.Level.INFO, host.id() + " is ready");
            } else if (missing.isEmpty()) {
                LOG.log(System.Logger.Level.WARNING, host.id() + " is not ready any more: " + now);
            }
            missing = List.copyOf(now);
        }
    }

    // What the other nodes say.

    /**
     * @param voters null if the node did not answer. Then {@code missing} says why
     * @param certificates only the certificates of it count, or null
     */
    record Answer(List<String> missing, List<Readiness.Voter> voters, NodeStatusResponse certificates) {
        Answer(List<String> missing, List<Readiness.Voter> voters) {
            this(missing, voters, null);
        }

        boolean ready() {
            return voters != null && missing.isEmpty();
        }

        /** The voter of the range, or null. */
        Readiness.Voter voter(UUID range) {
            return voters == null ? null
                    : voters.stream().filter(voter -> voter.range().equals(range)).findFirst().orElse(null);
        }
    }

    /** Asks all other nodes that this one can reach, at once, and waits for them. */
    private Map<String, Answer> ask() throws InterruptedException {
        byte[] request = NodeStatusRequest.newBuilder().setIncarnation(map.incarnation()).setMapDigest(map.digest())
                .setRequesterId(host.id()).build().toByteArray();
        var asked = new TreeMap<String, Future<byte[]>>();
        host.places().targets().forEach((node, address) -> {
            try {
                asked.put(node, channels.ask(address, CALL, request));
            } catch (IllegalArgumentException noAddress) {
                asked.put(node, CompletableFuture.failedFuture(
                        io.grpc.Status.INVALID_ARGUMENT.withDescription(noAddress.getMessage()).asRuntimeException()));
            }
        });
        var answers = new TreeMap<String, Answer>();
        for (var question : asked.entrySet()) {
            String node = question.getKey();
            try {
                var answer = NodeStatusResponse.parseFrom(question.getValue().get());
                if (!answer.getNodeId().equals(node)) {
                    throw new IllegalArgumentException("its address leads to " + answer.getNodeId());
                }
                answers.put(node, new Answer(answer.getMissingList(), decode(answer.getVotersList()), answer));
            } catch (ExecutionException failed) {
                answers.put(node, new Answer(List.of("it does not answer: "
                        + PeerChannels.failure(question.getValue())), null));
            } catch (InvalidProtocolBufferException | IllegalArgumentException unusable) {
                answers.put(node, new Answer(List.of("its answer cannot be used: " + unusable.getMessage()), null));
            }
        }
        return answers;
    }

    private Map<String, Answer> askAll() throws InterruptedException {
        var answers = new TreeMap<>(ask());
        answers.put(host.id(), new Answer(missing(), host.voters().stream().map(Readiness.Own::voter).toList(),
                certificates.get()));
        return answers;
    }

    /** What the leader of each range has committed. A range without a leader is left out. */
    private Map<UUID, Long> committed(Map<String, Answer> answers) {
        var committed = new HashMap<UUID, Long>();
        for (var range : map.ranges()) {
            var place = host.places().at(range.groupId());
            answers.forEach((node, answer) -> {
                var voter = answer.voter(range.groupId());
                if (voter != null && voter.leads() && voter.group() == place.number() && place.nodes().contains(node)) {
                    committed.merge(range.groupId(), voter.committed(), Math::max);
                }
            });
        }
        return committed;
    }

    /** Whether the voter that {@code node} has to have of the range serves and has applied {@code index}. */
    private boolean hasApplied(Map<String, Answer> answers, UUID range, String node, long index) {
        var answer = answers.get(node);
        var voter = answer == null ? null : answer.voter(range);
        return voter != null && voter.serving() && voter.group() == host.places().at(range).number()
                && voter.applied() >= index;
    }

    private static boolean allAnswer(Map<String, Answer> answers, Collection<String> nodes) {
        return nodes.stream().allMatch(node -> answers.containsKey(node) && answers.get(node).voters() != null);
    }

    private boolean allHaveApplied(Map<String, Answer> answers, Map<UUID, Long> committed) {
        return committed.entrySet().stream().allMatch(range -> host.places().at(range.getKey()).nodes().stream()
                .allMatch(node -> hasApplied(answers, range.getKey(), node, range.getValue())));
    }

    /**
     * Tells an operator what all nodes and ranges do. Returns whether one node may be stopped now: every node that has a
     * range is ready, every range has a leader, and each of its voters has applied what the leader had committed when
     * this began. A node stays ready while one of its voters gets nothing any more, so the last part is needed too.
     */
    boolean tell(Consumer<String> say) throws InterruptedException {
        var needed = new TreeSet<String>();
        map.ranges().forEach(range -> needed.addAll(host.places().at(range.groupId()).nodes()));
        var answers = askAll();
        var committed = committed(answers);
        // The others learn of the last writes a moment later.
        for (long until = System.nanoTime() + FOLLOW.toNanos(); System.nanoTime() < until
                && allAnswer(answers, needed) && !allHaveApplied(answers, committed);) {
            Thread.sleep(100);
            answers = askAll();
            // A range may have had no leader before.
            committed(answers).forEach(committed::putIfAbsent);
        }
        boolean good = true;
        for (String node : needed) {
            answers.putIfAbsent(node, new Answer(List.of("its address is not known"), null));
        }
        for (var answer : answers.entrySet()) {
            boolean counts = needed.contains(answer.getKey());
            say.accept("node " + answer.getKey() + ": " + (answer.getValue().ready() ? "ready"
                    : "not ready" + (counts ? "" : ", and no range is there")));
            answer.getValue().missing().forEach(reason -> say.accept("  " + reason));
            good &= answer.getValue().ready() || !counts;
        }
        for (var range : map.ranges()) {
            var place = host.places().at(range.groupId());
            var newest = host.places().newest(range.groupId());
            say.accept("range " + range.groupId() + ": group " + place.number() + " on " + place.nodes() + ", ID of the group "
                    + (newest == null ? range.groupId() : newest.successor()));
            boolean led = false;
            for (var answer : answers.entrySet()) {
                for (var voter : answer.getValue().voters() == null ? List.<Readiness.Voter>of()
                        : answer.getValue().voters()) {
                    if (!voter.range().equals(range.groupId())) {
                        continue;
                    }
                    boolean here = voter.group() == place.number() && place.nodes().contains(answer.getKey());
                    led |= here && voter.leads();
                    Long index = committed.get(range.groupId());
                    boolean behind = here && index != null && voter.applied() < index;
                    good &= !behind;
                    say.accept("  " + answer.getKey() + ": " + (voter.leads() ? "leads" : voter.state())
                            + (voter.detail().isEmpty() ? "" : " (" + voter.detail() + ")")
                            + (here ? "" : " in group " + voter.group()) + ", applied " + voter.applied()
                            + (behind ? " and does not get to " + index : "") + ", committed " + voter.committed());
                }
            }
            if (!led) {
                say.accept("  no leader");
                good = false;
            }
        }
        tellCertificates(answers, say, false);
        tellCertificates(answers, say, true);
        return good;
    }

    /**
     * What an operator needs to know to renew certificates and to exchange a CA. It does not count for the exit code: open
     * connections go on, and to stop a node does not make this worse.
     */
    private static void tellCertificates(Map<String, Answer> answers, Consumer<String> say, boolean clients) {
        var names = new TreeMap<String, String>();
        var neededBy = new TreeMap<String, List<String>>();
        var silent = new ArrayList<String>();
        answers.forEach((node, answer) -> {
            var all = answer.certificates();
            var of = all == null ? null : clients ? all.hasClientCertificates() ? all.getClientCertificates() : null
                    : all.hasCertificates() ? all.getCertificates() : null;
            if (of == null) {
                silent.add(node);
                return;
            }
            var ends = Instant.ofEpochSecond(of.getEndsAtSeconds());
            say.accept("certificate of " + node + " for " + (clients ? "clients" : "other nodes") + ": " + (ends.isBefore(Instant.now()) ? "ENDED at "
                    : ends.isBefore(Instant.now().plus(CertificateWatch.WARNING)) ? "ENDS SOON, at " : "ends at ") + ends);
            if (!of.getProblem().isEmpty()) {
                say.accept("  the new files cannot be used: " + of.getProblem());
            }
            new TreeMap<>(of.getNotRenewedMap()).forEach((other, why) -> say.accept("  its connections to " + other
                    + " are not renewed: " + why));
            for (var authority : of.getAuthoritiesList()) {
                names.put(authority.getSha256(), authority.getName() + ", SHA-256 " + authority.getSha256() + ", ends at "
                        + Instant.ofEpochSecond(authority.getEndsAtSeconds()));
                var by = neededBy.computeIfAbsent(authority.getSha256(), unknown -> new ArrayList<>());
                authority.getNeededByList().forEach(what -> by.add(node + " (" + what + ")"));
            }
        });
        if (names.isEmpty()) {
            return;
        }
        names.forEach((sha256, name) -> {
            var by = neededBy.get(sha256);
            say.accept("CA of the " + (clients ? "clients " : "nodes ") + name);
            String unknown = silent.isEmpty() ? "" : ", and nothing is known of " + silent;
            say.accept(!by.isEmpty() ? "  needed by " + String.join(", ", by)
                    // Unlike a node, a client that has no connection now may still come with an old certificate.
                    : clients ? "  no open connection of a client needs it" + unknown
                    : silent.isEmpty() ? "  not needed by any node"
                    : "  not needed by the nodes that answer" + unknown);
        });
    }

    @Override
    public void close() {
        closed = true;
        thread.interrupt();
        channels.close();
    }

    // Between the nodes.

    private static List<Readiness.Voter> decode(Collection<VoterState> states) {
        var voters = new ArrayList<Readiness.Voter>();
        for (var state : states) {
            if (state.getRangeId().size() != 2 * Long.BYTES) {
                throw new IllegalArgumentException("Malformed ID of a range");
            }
            var id = state.getRangeId().asReadOnlyByteBuffer();
            voters.add(new Readiness.Voter(new UUID(id.getLong(), id.getLong()), state.getGroup(), state.getServing(),
                    state.getLeads(), state.getCommittedIndex(), state.getAppliedIndex(), state.getState(), state.getDetail()));
        }
        return List.copyOf(voters);
    }

    private NodeStatusResponse answer(NodeStatusRequest request) {
        if (!request.getIncarnation().equals(map.incarnation()) || !request.getMapDigest().equals(map.digest())) {
            throw new IllegalArgumentException("Another cluster or keyspace map");
        }
        var response = NodeStatusResponse.newBuilder().setNodeId(host.id()).addAllMissing(missing());
        for (var own : host.voters()) {
            var voter = own.voter();
            response.addVoters(VoterState.newBuilder().setRangeId(HostRpcService.bytes(voter.range()))
                    .setGroup(voter.group()).setServing(voter.serving()).setLeads(voter.leads())
                    .setCommittedIndex(voter.committed()).setAppliedIndex(voter.applied()).setState(voter.state())
                    .setDetail(voter.detail()));
        }
        var shown = certificates.get();
        if (shown != null) {
            response.mergeFrom(shown);
        }
        return response.build();
    }

    /** The endpoint starts before the node can answer, so {@code status} gives null until then. */
    static ServerServiceDefinition definition(Supplier<NodeStatus> status) {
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
        var ask = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(ASK).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE).addMethod(ask, ServerCalls.asyncUnaryCall(
                // It may wait for a voter that starts or ends, and the threads of the endpoint carry the votes too.
                (encoded, out) -> Thread.ofVirtual().name("hisardb-node-status")
                        .start(() -> answer(status.get(), encoded, out)))).build();
    }

    private static void answer(NodeStatus status, byte[] encoded, StreamObserver<byte[]> out) {
        if (status == null || status.closed) {
            out.onError(Status.UNAVAILABLE.withDescription("The node starts or closes").asRuntimeException());
            return;
        }
        final byte[] response;
        try {
            response = status.answer(NodeStatusRequest.parseFrom(encoded)).toByteArray();
        } catch (InvalidProtocolBufferException | IllegalArgumentException refused) {
            out.onError(Status.FAILED_PRECONDITION.withDescription(refused.getMessage()).asRuntimeException());
            return;
        } catch (RuntimeException failed) {
            out.onError(Status.UNAVAILABLE.withDescription(String.valueOf(failed.getMessage())).asRuntimeException());
            return;
        }
        out.onNext(response);
        out.onCompleted();
    }

    static final io.grpc.MethodDescriptor<byte[], byte[]> CALL = call();

    /** A question that a node refuses once it knows who asks. */
    static byte[] question(String requester) {
        return NodeStatusRequest.newBuilder().setRequesterId(requester).build().toByteArray();
    }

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
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(ASK)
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
