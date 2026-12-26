package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.v1.FoundingRequest;
import io.github.hisardb.v1.FoundingState;
import io.github.hisardb.v1.FoundingVoter;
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
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.Function;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * Lets the first voters of a range agree on who they are before any of them starts (ADR 0014 decision 4). Each asks the
 * others what they hold durably, and writes only its own state:
 * <ol>
 *   <li>once it knows the IDs of all, it fixes them for good;
 *   <li>once all others have fixed the same ones, or one of them has begun with the same ones, it may start. A voter
 *       begins only after all had fixed them, so the second case passes on what a voter confirmed that is gone now.
 * </ol>
 * What a voter answers never becomes wrong, so an answer may be late. A voter that lost its disk has another ID and is in
 * no set that was fixed before: the others never start with it, and it never starts with them.
 */
final class Founding implements AutoCloseable {
    static final String SERVICE = "hisardb.v1.Founding";
    static final String ASK = SERVICE + "/Ask";

    /** A range that this node answers for. {@code leader} ends its group if the voter here leads it. */
    record Served(RangeDirectory range, RaftGroup group, BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage,
            Replacement.Leader leader) {}

    private final RaftPeerId localId;
    private final RangeDirectory range;
    private final Duration deadline;
    private final byte[] request;
    private final Map<String, ManagedChannel> others = new LinkedHashMap<>();

    /** Why others refused to answer when they were asked last. */
    private final Map<String, String> refusals = new java.util.TreeMap<>();

    /** The founding of {@code group} as its voter on {@code localId} sees it. */
    Founding(RaftPeerId localId, RangeDirectory range, RaftGroup group, Duration deadline) {
        this.localId = localId;
        this.range = range;
        this.deadline = deadline;
        this.request = FoundingRequest.newBuilder()
                .setGroupId(ByteString.copyFrom(group.getGroupId().toByteString().asReadOnlyByteBuffer()))
                .setIncarnation(range.incarnation()).setMapDigest(range.ownership().mapDigest())
                .setRequesterId(localId.toString()).build().toByteArray();
        for (var peer : group.getPeers()) {
            if (!peer.getId().equals(localId)) {
                others.put(peer.getId().toString(),
                        ManagedChannelBuilder.forTarget(peer.getAddress()).usePlaintext().build());
            }
        }
    }

    /** Asks the others once and goes on as far as they allow. Returns why the voter cannot start yet, or null. */
    String step() throws IOException, InterruptedException {
        String waiting = advance(localId.toString(), range, others.keySet(), ask());
        return waiting == null || refusals.isEmpty() ? waiting : waiting + ". Refused by " + refusals;
    }

    /**
     * Why the voter, which has not begun, should not be given up, or null. The others keep the voters that they have
     * fixed, so giving up one of those can cost the range a voter.
     */
    String objection() throws IOException, InterruptedException {
        final Map<String, ByteString> fixed;
        try {
            fixed = range.fixedByOneThatHasNotBegun();
        } catch (StorageErrors.CheckFailed damagedOrBegun) {
            return damagedOrBegun.getMessage();
        }
        // Before it has fixed the others, none of them can have begun.
        return fixed == null ? null : objection(localId.toString(), fixed, ask());
    }

    static String objection(String local, Map<String, ByteString> fixed, Map<String, RangeDirectory.Held> answers) {
        var silent = new ArrayList<String>();
        boolean hopeless = false;
        for (var voter : fixed.entrySet()) {
            if (voter.getKey().equals(local)) {
                continue;
            }
            var answer = answers.get(voter.getKey());
            if (answer == null) {
                silent.add(voter.getKey());
            } else if (fixed.equals(answer.voters())) {
                if (answer.begun()) {
                    return "The voter on " + voter.getKey() + " has begun together with this one, which starts as soon as"
                            + " it hears of it. Given up, it counts as lost and has to be replaced.";
                }
            } else if (answer.voters() != null || !answer.voterId().equals(voter.getValue())) {
                hopeless = true;
            }
        }
        if (!silent.isEmpty()) {
            return "Nothing is known of the voters on " + String.join(", ", silent) + ". One of them may have begun"
                    + " together with this one, which would then count as lost.";
        }
        return hopeless ? null : "The three first voters fit together, so the founding goes on by itself.";
    }

    /** What the others hold, by node, without those that did not say. */
    private Map<String, RangeDirectory.Held> ask() throws InterruptedException {
        refusals.clear();
        var calls = new LinkedHashMap<String, Future<byte[]>>();
        // As in NewestGroup: a node that was away long is reached as soon as it is back.
        others.values().forEach(ManagedChannel::resetConnectBackoff);
        others.forEach((node, channel) -> calls.put(node, ClientCalls.futureUnaryCall(channel.newCall(CALL,
                CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)), request)));
        var answers = new HashMap<String, RangeDirectory.Held>();
        for (var call : calls.entrySet()) {
            try {
                var held = held(call.getKey(), FoundingState.parseFrom(call.getValue().get()));
                if (held != null) {
                    answers.put(call.getKey(), held);
                }
            } catch (ExecutionException missing) {
                // Asked again in the next step.
                var status = io.grpc.Status.fromThrowable(missing);
                if (status.getCode() == io.grpc.Status.Code.FAILED_PRECONDITION) {
                    refusals.put(call.getKey(), String.valueOf(status.getDescription()));
                }
            } catch (InvalidProtocolBufferException malformed) {
                refusals.put(call.getKey(), "Malformed answer");
            }
        }
        return answers;
    }

    /** What the answer of {@code node} says, or null if it makes no sense. */
    private static RangeDirectory.Held held(String node, FoundingState answer) {
        var voters = new TreeMap<String, ByteString>();
        for (FoundingVoter voter : answer.getVotersList()) {
            if (voter.getVoterId().size() != VoterId.BYTES || voters.put(voter.getNodeId(), voter.getVoterId()) != null) {
                return null;
            }
        }
        if (!node.equals(answer.getNodeId()) || answer.getVoterId().size() != VoterId.BYTES
                || voters.isEmpty() && answer.getBegun() || answer.getGroupNumber() < 1
                || answer.getGroupNumber() > 1 && !answer.getBegun()
                || !voters.isEmpty() && !answer.getVoterId().equals(voters.get(node))) {
            return null;
        }
        return new RangeDirectory.Held(answer.getVoterId(), voters.isEmpty() ? null : voters, answer.getBegun(),
                answer.getGroupNumber());
    }

    /** Fixes the first voters and begins, if the answers allow it. Returns why the voter cannot start yet, or null. */
    static String advance(String local, RangeDirectory range, Iterable<String> others,
            Map<String, RangeDirectory.Held> answers) throws IOException {
        var own = range.held();
        if (own == null) {
            throw new StorageErrors.Inactive("The founding was abandoned");
        }
        if (own.begun()) {
            return null;
        }
        var silent = new ArrayList<String>();
        others.forEach(node -> {
            if (!answers.containsKey(node)) {
                silent.add(node);
            }
        });
        if (own.voters() == null) {
            var voters = new TreeMap<String, ByteString>();
            voters.put(local, own.voterId());
            answers.forEach((node, answer) -> voters.put(node, answer.voterId()));
            for (var answer : answers.entrySet()) {
                var fixed = answer.getValue().voters();
                if (answer.getValue().number() > 1) {
                    return wentOn(answer.getKey(), answer.getValue());
                }
                if (fixed != null && (!own.voterId().equals(fixed.get(local))
                        || silent.isEmpty() && !fixed.equals(voters))) {
                    // Fixing anything now could only add a second set that no one can start with.
                    return disagreement(answer.getKey(), answer.getValue());
                }
            }
            if (!silent.isEmpty()) {
                return waiting(silent);
            }
            range.fix(voters);
            own = range.held();
            if (own == null) {
                throw new StorageErrors.Inactive("The founding was abandoned");
            }
        }
        String obstacle = null;
        var unconfirmed = new ArrayList<>(silent);
        for (var answer : answers.entrySet()) {
            if (answer.getValue().number() > 1) {
                obstacle = wentOn(answer.getKey(), answer.getValue());
            } else if (own.voters().equals(answer.getValue().voters())) {
                if (answer.getValue().begun()) {
                    range.begin();
                    return null;
                }
            } else if (answer.getValue().voters() == null
                    && answer.getValue().voterId().equals(own.voters().get(answer.getKey()))) {
                unconfirmed.add(answer.getKey());
            } else {
                obstacle = disagreement(answer.getKey(), answer.getValue());
            }
        }
        if (obstacle != null) {
            return obstacle;
        }
        if (!unconfirmed.isEmpty()) {
            return waiting(unconfirmed);
        }
        range.begin();
        return null;
    }

    private static String waiting(java.util.List<String> nodes) {
        return "The founding waits for the voters on " + String.join(", ", new java.util.TreeSet<>(nodes));
    }

    /** The voters of a later group are not the first ones, also if they name this voter. */
    private static String wentOn(String node, RangeDirectory.Held answer) {
        return "The voter on " + node + " is in the group " + answer.number() + " of the range already. A founding makes"
                + " only the first group, so none can add a voter to this range any more.";
    }

    private static String disagreement(String node, RangeDirectory.Held answer) {
        return "The voter on " + node + (answer.begun() ? " has begun" : answer.voters() == null
                ? " is another one than the one fixed" : " has fixed other first voters")
                + ". One of the voters lost its disk or was created again. A voter that began is kept, and the one that"
                + " does not fit is replaced; if none began, all are abandoned and the founding is asked for again.";
    }

    @Override
    public void close() {
        others.values().forEach(ManagedChannel::shutdownNow);
    }

    static ServerServiceDefinition definition(RaftPeerId localId, Function<ByteString, Served> ranges) {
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
        var ask = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(ASK).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE).addMethod(ask, ServerCalls.asyncUnaryCall(
                (encoded, out) -> answer(localId, ranges, encoded, out))).build();
    }

    private static void answer(RaftPeerId localId, Function<ByteString, Served> ranges, byte[] encoded,
            StreamObserver<byte[]> out) {
        FoundingRequest request;
        try {
            request = FoundingRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        var served = ranges.apply(request.getGroupId());
        var held = served == null ? null : served.range().held();
        if (held == null || held.number() == 0) {
            out.onError(Status.NOT_FOUND.withDescription("No voter of this range here").asRuntimeException());
            return;
        }
        if (request.getRequesterId().isEmpty()
                || served.group().getPeer(RaftPeerId.valueOf(request.getRequesterId())) == null
                || !request.getIncarnation().equals(served.range().incarnation())
                || !request.getMapDigest().equals(served.range().ownership().mapDigest())) {
            out.onError(Status.FAILED_PRECONDITION.withDescription("Another cluster or keyspace map")
                    .asRuntimeException());
            return;
        }
        if (!served.allowPeerMessage().test(RaftPeerId.valueOf(request.getRequesterId()), localId)) {
            out.onError(Status.UNAVAILABLE.withDescription("Raft peer path is unavailable").asRuntimeException());
            return;
        }
        var state = FoundingState.newBuilder().setNodeId(localId.toString()).setVoterId(held.voterId())
                .setBegun(held.begun()).setGroupNumber(held.number());
        if (held.voters() != null) {
            held.voters().forEach((node, id) -> state.addVoters(FoundingVoter.newBuilder().setNodeId(node)
                    .setVoterId(id)));
        }
        out.onNext(state.build().toByteArray());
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
                return bytes(stream);
            }
        };
        return io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(ASK)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
    }

    private static byte[] bytes(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
