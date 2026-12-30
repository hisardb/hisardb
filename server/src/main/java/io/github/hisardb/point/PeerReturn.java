package io.github.hisardb.point;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerRpc;
import org.apache.ratis.thirdparty.io.grpc.Status;

/**
 * Lets a voter reach a peer as soon as that is back (M1-62, M1-67). Ratis asks for votes on the connection that
 * it has. gRPC waits longer after each refused connection, up to two minutes, and fails every request until then. A
 * connection to a node that went silent, for example without power, may hang for as long. If only this voter can win, the
 * group has no leader meanwhile. A leader goes on, but its follower gets no entries on such a silent connection.
 *
 * <p>So while a voter of this process has no leader, its peers get a question on that same connection, and so do the
 * followers of a leader here. If one does not answer, Ratis is told to replace the connection. How long a leader has not
 * heard a follower does not tell: heartbeats have a connection of their own, and their answers count too. The voters of all groups share it, and it is replaced only when
 * nothing comes through.
 */
final class PeerReturn implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(PeerReturn.class.getName());
    static final long INTERVAL_MILLIS = 2_000;

    private final RaftServerRpc rpc;
    /** Every how many rounds the others are asked too. */
    static final int ALL_ROUNDS = 5;

    private final Supplier<Set<RaftPeerId>> wanted;
    private final Supplier<Set<RaftPeerId>> all;
    /** The peers whose question or replacement still runs. A silent one must not hold up the others. */
    private final Set<RaftPeerId> asked = ConcurrentHashMap.newKeySet();
    /** The peers that did not answer the last question. */
    private final Set<RaftPeerId> missing = ConcurrentHashMap.newKeySet();
    private final Thread thread;

    /**
     * {@code wanted} names the peers that voters here send requests to, and {@code all} those to which they may have to.
     * A follower that becomes the leader needs its connections at once, and one of them may still lead to a place that the
     * peer has left.
     */
    PeerReturn(RaftServerRpc rpc, Supplier<Set<RaftPeerId>> wanted, Supplier<Set<RaftPeerId>> all) {
        this.all = all;
        this.rpc = rpc;
        this.wanted = wanted;
        this.thread = Thread.ofPlatform().daemon().name("hisardb-peer-return").unstarted(this::run);
    }

    void start() {
        thread.start();
    }

    private void run() {
        try {
            for (long round = 1;; round++) {
                TimeUnit.MILLISECONDS.sleep(INTERVAL_MILLIS);
                try {
                    var known = all.get();
                    var peers = new java.util.HashSet<>(round % ALL_ROUNDS == 0 ? known : wanted.get());
                    // Who did not answer is asked until it does.
                    missing.stream().filter(known::contains).forEach(peers::add);
                    for (var peer : Set.copyOf(missing)) {
                        // Its next absence is another one.
                        if (!peers.contains(peer) && missing.remove(peer)) {
                            LOG.log(System.Logger.Level.INFO, "No voter here has a peer on " + peer + " any more");
                        }
                    }
                    for (var peer : peers) {
                        if (!asked.add(peer)) {
                            continue;
                        }
                        boolean started = false;
                        try {
                            Thread.ofVirtual().name("hisardb-peer-return-" + peer).start(() -> {
                                try {
                                    ask(peer);
                                } finally {
                                    asked.remove(peer);
                                }
                            });
                            started = true;
                        } finally {
                            if (!started) {
                                asked.remove(peer);
                            }
                        }
                    }
                } catch (RuntimeException unexpected) {
                    LOG.log(System.Logger.Level.WARNING, "The peers were not asked; the next round tries again", unexpected);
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
            var trailers = Status.trailersFromThrowable(failure);
            String who = trailers == null ? null : trailers.get(PeerIdentity.NODE);
            // Where nodes are found by their IDs, only an answer that names the peer comes from it. Any server may listen at
            // a place that the peer has left.
            if (trailers != null && trailers.containsKey(PeerIdentity.RENEWED)) {
                NodePlaces.PROCESS.renewed(peer.toString());
            }
            boolean anew = trailers != null && trailers.containsKey(PeerIdentity.ANEW);
            if (!anew && (NodePlaces.PROCESS.findsForRatis(peer.toString()) ? peer.toString().equals(who)
                    : code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED)) {
                NodePlaces.PROCESS.ratisAnswered(peer.toString());
                if (missing.remove(peer)) {
                    LOG.log(System.Logger.Level.INFO, peer + " answers again");
                }
                return;
            }
            if (anew) {
                // The place is right. Only the connection is older than the CA file of the peer.
                NodePlaces.PROCESS.ratisAnswered(peer.toString());
                LOG.log(System.Logger.Level.INFO, peer + " does not trust the certificate of this connection any more. The"
                        + " connection is replaced");
                replace(peer, failure);
                return;
            }
            if (missing.add(peer)) {
                LOG.log(System.Logger.Level.INFO, peer + " does not answer (" + code + "), and voters here have peers there. Its connection is replaced until it does");
            }
            NodePlaces.PROCESS.ratisFailed(peer.toString(), who);
            replace(peer, failure);
        }
    }

    private void replace(RaftPeerId peer, Exception why) {
        try {
            rpc.handleException(peer, new IOException("The connection to " + peer + " is replaced", why), true);
        } catch (RuntimeException closing) {
            LOG.log(System.Logger.Level.DEBUG, "The connection to " + peer + " was not replaced", closing);
        }
    }

    /** Replaces a connection that works, and opens the new one at once if a voter here has the peer. */
    void renew(RaftPeerId peer) {
        replace(peer, null);
        if (all.get().contains(peer)) {
            ask(peer);
        }
    }

    @Override
    public void close() {
        thread.interrupt();
    }
}
