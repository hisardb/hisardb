package io.github.hisardb.point;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.v1.CheckImageRequest;
import io.github.hisardb.v1.CheckpointFetchRequest;
import io.github.hisardb.v1.ClusterFoundingRequest;
import io.github.hisardb.v1.EndGroupRequest;
import io.github.hisardb.v1.FoundingRequest;
import io.github.hisardb.v1.IdentifyRequest;
import io.github.hisardb.v1.KnownCollectionRequest;
import io.github.hisardb.v1.NewestGroupRequest;
import io.github.hisardb.v1.NodeStatusRequest;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import io.github.hisardb.v1.SnapshotRoundRequest;
import io.github.hisardb.v1.VoterStatusRequest;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.RaftProtos.StartLeaderElectionRequestProto;
import org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;

/**
 * Who asks, and who is asked, for every message at the peer endpoint (ADR 0015 decisions 1 and 2). It stands in front of
 * all methods, and one that does not state here how its sender is read is not offered.
 *
 * <p><b>Who is asked.</b> A wrong place in a configuration, or a pod that took over the address of another one, would
 * otherwise let one node count as two. Each answer names this node. The status is {@code UNAVAILABLE}, so that the caller
 * connects anew and tries the next place.
 *
 * <p><b>Who asks.</b> With TLS the certificate of the connection has to be for the node that the message names as its
 * sender. Ratis does not compare them. And its CA has to be one that this node trusts now, also if the connection is older
 * than the CA file (decision 3). Otherwise the status is {@code UNAVAILABLE}: with another one Ratis would stay on the
 * connection, although the sender may have a new certificate already.
 */
final class PeerIdentity implements ServerInterceptor {
    static final Metadata.Key<String> NODE =
            Metadata.Key.of(NodePlaces.NODE_HEADER, Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> ANEW =
            Metadata.Key.of(NodePlaces.ANEW_HEADER, Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> RENEWED =
            Metadata.Key.of(NodePlaces.RENEWED_HEADER, Metadata.ASCII_STRING_MARSHALLER);
    private static final System.Logger LOG = System.getLogger(PeerIdentity.class.getName());
    private static final int LOGGED = 100;

    @FunctionalInterface
    private interface Read {
        String sender(byte[] request) throws InvalidProtocolBufferException;
    }

    /** How the sender of a message is read, for every method of the endpoint. */
    private static final Map<String, Function<Object, String>> SENDERS = Map.ofEntries(
            ofRatis(RaftServerProtocolServiceGrpc.getRequestVoteMethod().getFullMethodName()),
            ofRatis(RaftServerProtocolServiceGrpc.getStartLeaderElectionMethod().getFullMethodName()),
            ofRatis(RaftServerProtocolServiceGrpc.getAppendEntriesMethod().getFullMethodName()),
            ofRatis(RaftServerProtocolServiceGrpc.getInstallSnapshotMethod().getFullMethodName()),
            own(CheckpointTransferService.FETCH, request -> CheckpointFetchRequest.parseFrom(request).getRequesterId()),
            own(CheckpointTransferService.STATUS, request -> VoterStatusRequest.parseFrom(request).getRequesterId()),
            own(SnapshotPeers.ROUNDS, request -> SnapshotRoundRequest.parseFrom(request).getRequesterId()),
            own(SnapshotPeers.ACQUIRE, request -> SnapshotAcquireRequest.parseFrom(request).getRequesterId()),
            own(Founding.ASK, request -> FoundingRequest.parseFrom(request).getRequesterId()),
            own(NewestGroup.ASK, request -> NewestGroupRequest.parseFrom(request).getRequesterId()),
            own(Replacement.IDENTIFY, request -> IdentifyRequest.parseFrom(request).getRequesterId()),
            own(Replacement.END_GROUP, request -> EndGroupRequest.parseFrom(request).getRequesterId()),
            own(Replacement.CHECK_IMAGE, request -> CheckImageRequest.parseFrom(request).getRequesterId()),
            own(RangePlaces.EXCHANGE, request -> io.github.hisardb.v1.RangePlaces.parseFrom(request).getNodeId()),
            own(KnownCollection.FIND, request -> KnownCollectionRequest.parseFrom(request).getRequesterId()),
            own(ClusterFounding.STEP, request -> ClusterFoundingRequest.parseFrom(request).getRequesterId()),
            own(NodeStatus.ASK, request -> NodeStatusRequest.parseFrom(request).getRequesterId()));

    private final RaftPeerId localId;
    private final boolean named;
    private final boolean proven;
    /** The nodes for which a request came here, each reported once. */
    private final Set<String> misled = ConcurrentHashMap.newKeySet();
    /** Who named another node as the sender, each reported once. */
    private final Set<String> pretended = ConcurrentHashMap.newKeySet();

    /**
     * With {@code named} the nodes know each other by their IDs, and every request has to say for which it is. With
     * {@code proven} the connections have certificates.
     */
    PeerIdentity(RaftPeerId localId, boolean named, boolean proven) {
        this.localId = localId;
        this.named = named;
        this.proven = proven;
    }

    private static Map.Entry<String, Function<Object, String>> ofRatis(String method) {
        return Map.entry(method, message -> {
            var header = header(message);
            return header == null ? null : header.getRequestorId().toStringUtf8();
        });
    }

    private static Map.Entry<String, Function<Object, String>> own(String method, Read read) {
        return Map.entry(method, message -> {
            try {
                return message instanceof byte[] request ? read.sender(request) : null;
            } catch (InvalidProtocolBufferException malformed) {
                return null;
            }
        });
    }

    static Set<String> methods() {
        return SENDERS.keySet();
    }

    /** @throws IllegalStateException if a method of the service does not state how its sender is read */
    static ServerServiceDefinition requireSenders(ServerServiceDefinition service) {
        for (var method : service.getMethods()) {
            if (!SENDERS.containsKey(method.getMethodDescriptor().getFullMethodName())) {
                throw new IllegalStateException("Nothing says who sends " + method.getMethodDescriptor().getFullMethodName());
            }
        }
        return service;
    }

    static RaftRpcRequestProto header(Object message) {
        return switch (message) {
            case RequestVoteRequestProto vote -> vote.getServerRequest();
            case StartLeaderElectionRequestProto election -> election.getServerRequest();
            case AppendEntriesRequestProto append -> append.getServerRequest();
            case InstallSnapshotRequestProto install -> install.getServerRequest();
            case null, default -> null;
        };
    }

    @Override
    public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> original, Metadata headers,
            ServerCallHandler<Req, Resp> next) {
        // Set for every connection if the nodes prove who they are.
        var connection = proven ? original.getAttributes().get(PeerInbound.CONNECTION) : null;
        // A refusal in the middle of a stream meets an answer of a thread of Ratis, or the gate that closes the call.
        var call = new SimpleForwardingServerCall<>(new PeerGate.GuardedCall<>(original)) {
            private boolean introduced;

            @Override
            public void sendHeaders(Metadata answer) {
                introduced = true;
                introduce(answer);
                super.sendHeaders(answer);
            }

            @Override
            public void close(Status status, Metadata trailers) {
                if (!introduced) {
                    introduce(trailers);
                }
                super.close(status, trailers);
            }

            private void introduce(Metadata answer) {
                answer.put(NODE, localId.toString());
                if (connection != null && connection.isOutdated()) {
                    answer.put(RENEWED, "true");
                }
            }
        };
        if (proven && (connection == null || !connection.isTrusted())) {
            return anew(call, connection);
        }
        String method = original.getMethodDescriptor().getFullMethodName();
        var sender = SENDERS.get(method);
        if (sender == null) {
            // Ratis registers more services than the profile has.
            return refuse(call, Status.UNIMPLEMENTED.withDescription("Only voting and log replication are enabled"));
        }
        // Those of Ratis carry it in each message.
        if (!RaftServerProtocolServiceGrpc.SERVICE_NAME.equals(original.getMethodDescriptor().getServiceName())) {
            String meant = headers.get(NODE);
            var refusal = meant == null && !named ? null : misled(meant, "a call of " + method);
            if (refusal != null) {
                return refuse(call, refusal);
            }
        }
        var proof = proven ? connection.names : null;
        return new SimpleForwardingServerCallListener<>(next.startCall(call, headers)) {
            private boolean refused;

            @Override
            public void onMessage(Req message) {
                if (refused) {
                    return;
                }
                if (proven && !connection.isTrusted()) {
                    refused = true;
                    anew(call, connection);
                    return;
                }
                var refusal = refusal(message, sender.apply(message), proof, method);
                if (refusal == null) {
                    super.onMessage(message);
                } else {
                    refused = true;
                    call.close(refusal, new Metadata());
                }
            }

            @Override
            public void onHalfClose() {
                // gRPC runs the handler of a call with one request here.
                if (!refused) {
                    super.onHalfClose();
                }
            }
        };
    }

    private static <Req> ServerCall.Listener<Req> refuse(ServerCall<Req, ?> call, Status status) {
        call.close(status, new Metadata());
        return new ServerCall.Listener<>() {};
    }

    private <Req> ServerCall.Listener<Req> anew(ServerCall<Req, ?> call, Inbound.Connection connection) {
        LOG.log(System.Logger.Level.DEBUG, () -> localId + " refused a call of " + (connection == null ? "nobody"
                : connection.names) + ", whose CA it trusts no more");
        var trailers = new Metadata();
        trailers.put(ANEW, "true");
        call.close(Status.UNAVAILABLE.withDescription("The node " + localId + " does not trust the CA of this connection any"
                + " more"), trailers);
        return new ServerCall.Listener<>() {};
    }

    /** Why this node does not take a message, or null. {@code proof} is null if nobody proves anything here. */
    private Status refusal(Object message, String sender, Set<String> proof, String method) {
        var raft = header(message);
        if (raft != null) {
            var misled = misled(raft.getReplyId().toStringUtf8(), "a Raft message from " + sender);
            if (misled != null) {
                return misled;
            }
        }
        if (sender == null || sender.isEmpty()) {
            return Status.INVALID_ARGUMENT.withDescription("The request does not say who sends it");
        }
        if (proof == null || proof.contains(sender)) {
            return null;
        }
        if (pretended.size() < LOGGED && pretended.add(sender + " " + proof)) {
            LOG.log(System.Logger.Level.WARNING, "Refused a call of " + method + " that names the node " + sender
                    + " as its sender. Its certificate is for " + proof);
        }
        return Status.PERMISSION_DENIED.withDescription("The certificate is not for the node " + sender);
    }

    private Status misled(String meant, String what) {
        if (meant == null || meant.isEmpty()) {
            return Status.INVALID_ARGUMENT.withDescription("The request does not say for which node it is");
        }
        if (meant.equals(localId.toString())) {
            return null;
        }
        if (misled.size() < LOGGED && misled.add(meant)) {
            LOG.log(System.Logger.Level.WARNING, "This is the node " + localId + ", and " + what + " for the node " + meant
                    + " came here. The configuration of the sender has a wrong place for that node");
        }
        return Status.UNAVAILABLE.withDescription("This is the node " + localId + ", not " + meant);
    }
}
