package io.github.hisardb.point;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerRpc;
import org.apache.ratis.thirdparty.io.grpc.Status;

/**
 * Lets a voter without a leader reach a peer as soon as that is back (M1-62). Ratis asks for votes on the connection that
 * it has. gRPC waits longer after each refused connection, up to two minutes, and fails every request until then. A
 * connection to a node that went silent, for example without power, may hang for as long. If only this voter can win, the
 * group has no leader meanwhile.
 *
 * <p>So while a voter of this process has no leader, its peers get a question on that same connection. If one does not
 * answer, Ratis is told to replace the connection. The voters of all groups share it, and it is replaced only when
 * nothing comes through.
 */
final class PeerReturn implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(PeerReturn.class.getName());
    private static final long INTERVAL_MILLIS = 2_000;

    private final RaftServerRpc rpc;
    private final Supplier<Set<RaftPeerId>> wanted;
    private final Thread thread;

    /** {@code wanted} names the peers of the voters that have no leader. */
    PeerReturn(RaftServerRpc rpc, Supplier<Set<RaftPeerId>> wanted) {
        this.rpc = rpc;
        this.wanted = wanted;
        this.thread = Thread.ofPlatform().daemon().name("hisardb-peer-return").unstarted(this::run);
    }

    void start() {
        thread.start();
    }

    private void run() {
        try {
            while (true) {
                TimeUnit.MILLISECONDS.sleep(INTERVAL_MILLIS);
                // Side by side: a silent peer takes the whole time limit of a request.
                var asking = new ArrayList<Thread>();
                for (var peer : wanted.get()) {
                    asking.add(Thread.ofVirtual().name("hisardb-peer-return-" + peer).start(() -> ask(peer)));
                }
                for (var one : asking) {
                    one.join();
                }
            }
        } catch (InterruptedException closed) {
            // The server closes.
        }
    }

    private void ask(RaftPeerId peer) {
        try {
            // A request without a sender ends at the peer's PeerServer. Neither its voters nor its Ratis see it.
            rpc.requestVote(RequestVoteRequestProto.newBuilder().setServerRequest(RaftRpcRequestProto.newBuilder()
                    .setReplyId(peer.toByteString())).build());
        } catch (IOException | RuntimeException failure) {
            var code = Status.fromThrowable(failure).getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) {
                return;
            }
            try {
                rpc.handleException(peer, new IOException("No answer from " + peer, failure), true);
            } catch (RuntimeException closing) {
                LOG.log(System.Logger.Level.DEBUG, "The connection to " + peer + " was not replaced", closing);
            }
        }
    }

    @Override
    public void close() {
        thread.interrupt();
    }
}
