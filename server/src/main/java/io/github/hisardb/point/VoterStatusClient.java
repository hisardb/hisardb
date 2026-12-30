package io.github.hisardb.point;

import io.github.hisardb.point.CheckpointManifest.Identity;
import io.github.hisardb.v1.VoterStatusRequest;
import io.github.hisardb.v1.VoterStatusResponse;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Asks other voters for their status over the peer endpoint (ADR 0009, M1-15), all at once. */
final class VoterStatusClient {
    private static final System.Logger LOG = System.getLogger(VoterStatusClient.class.getName());

    private VoterStatusClient() {}

    /** The answers that arrived within {@code deadline}. {@code targets} maps a voter's id to its host:port. */
    static List<LeaderHandover.Voter> ask(Map<String, String> targets, Identity identity, String requesterId,
            long committed, Duration deadline) throws InterruptedException {
        return ask(targets, identity, requesterId, committed, false, deadline);
    }

    /** With {@code withoutSync} the voters answer sooner and do not say how fast their disks are. */
    static List<LeaderHandover.Voter> ask(Map<String, String> targets, Identity identity, String requesterId,
            long committed, boolean withoutSync, Duration deadline) throws InterruptedException {
        return ask(targets, identity, requesterId, committed, withoutSync, List.of(), deadline);
    }

    /** The voters also say which of the nodes in {@code next} their configuration does not name. */
    static List<LeaderHandover.Voter> ask(Map<String, String> targets, Identity identity, String requesterId,
            long committed, boolean withoutSync, List<String> next, Duration deadline) throws InterruptedException {
        byte[] request = VoterStatusRequest.newBuilder().setGroupId(identity.groupId())
                .setIncarnation(identity.incarnation()).setVoterDigest(identity.voterDigest())
                .setRequesterId(requesterId).setCommittedIndex(committed)
                .setWithoutSync(withoutSync).addAllNextNodeIds(next).build().toByteArray();
        var channels = new ArrayList<ManagedChannel>();
        try {
            var calls = new LinkedHashMap<String, Future<byte[]>>();
            targets.forEach((id, target) -> {
                var channel = PeerConnection.open(target);
                channels.add(channel);
                calls.put(id, ClientCalls.futureUnaryCall(channel.newCall(method(),
                        CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)), request));
            });
            var answers = new ArrayList<LeaderHandover.Voter>();
            for (var call : calls.entrySet()) {
                try {
                    var answer = VoterStatusResponse.parseFrom(call.getValue().get());
                    answers.add(new LeaderHandover.Voter(call.getKey(), answer.getServing(),
                            answer.getReplayDebtBytes(), answer.getAppliedIndex(), answer.getSpaceNormal(),
                            answer.getSyncNanos(), answer.getRoomForNextGroup(),
                            !answer.getImageUnreadable(), List.copyOf(answer.getUnknownNodeIdsList())));
                } catch (ExecutionException | com.google.protobuf.InvalidProtocolBufferException missing) {
                    LOG.log(System.Logger.Level.INFO, requesterId + ": voter " + call.getKey()
                            + " did not say whether it can take over: " + missing.getMessage());
                }
            }
            return answers;
        } finally {
            channels.forEach(ManagedChannel::shutdownNow);
        }
    }

    private static MethodDescriptor<byte[], byte[]> method() {
        var marshaller = new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                try {
                    return stream.readAllBytes();
                } catch (IOException failure) {
                    throw new IllegalStateException(failure);
                }
            }
        };
        return MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(CheckpointTransferService.STATUS).setRequestMarshaller(marshaller)
                .setResponseMarshaller(marshaller).build();
    }
}
