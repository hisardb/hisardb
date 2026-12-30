package io.github.hisardb.point;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;

/**
 * Refuses the requests that are meant for another node (ADR 0015 decision 1). A wrong place in a configuration, or a pod
 * that took over the address of another one, would otherwise let one node count as two. Each answer names this node.
 *
 * <p>The status is {@code UNAVAILABLE}, so that the caller connects anew and tries the next place.
 */
final class PeerIdentity implements ServerInterceptor {
    static final Metadata.Key<String> NODE =
            Metadata.Key.of(NodePlaces.NODE_HEADER, Metadata.ASCII_STRING_MARSHALLER);
    private static final System.Logger LOG = System.getLogger(PeerIdentity.class.getName());
    private static final int LOGGED = 100;

    private final RaftPeerId localId;
    private final boolean named;
    /** The nodes for which a request came here, each reported once. */
    private final Set<String> misled = ConcurrentHashMap.newKeySet();

    /** With {@code named} the nodes know each other by their IDs, and every request has to say for which it is. */
    PeerIdentity(RaftPeerId localId, boolean named) {
        this.localId = localId;
        this.named = named;
    }

    @Override
    public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> original, Metadata headers,
            ServerCallHandler<Req, Resp> next) {
        var call = new SimpleForwardingServerCall<>(original) {
            private boolean introduced;

            @Override
            public void sendHeaders(Metadata answer) {
                introduced = true;
                answer.put(NODE, localId.toString());
                super.sendHeaders(answer);
            }

            @Override
            public void close(Status status, Metadata trailers) {
                if (!introduced) {
                    trailers.put(NODE, localId.toString());
                }
                super.close(status, trailers);
            }
        };
        // Those of Ratis carry it in each message.
        if (!RaftServerProtocolServiceGrpc.SERVICE_NAME.equals(original.getMethodDescriptor().getServiceName())) {
            String meant = headers.get(NODE);
            var refusal = meant == null && !named ? null : refusal(meant, "a call of "
                    + original.getMethodDescriptor().getFullMethodName());
            if (refusal != null) {
                call.close(refusal, new Metadata());
                return new ServerCall.Listener<>() {};
            }
        }
        return next.startCall(call, headers);
    }

    /** Why this node does not take a message of Ratis, or null. */
    Status refusal(RaftRpcRequestProto request) {
        return refusal(request.getReplyId().toStringUtf8(), "a Raft message from "
                + request.getRequestorId().toStringUtf8());
    }

    private Status refusal(String meant, String what) {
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
