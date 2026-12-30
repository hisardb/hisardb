package io.github.hisardb.point;

import io.grpc.CallOptions;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

/**
 * Renews the certificates while the node runs (ADR 0015 decision 3). A thread looks at the files every {@link #LOOK}. If
 * they have changed and can be used, every new connection uses them, and the open ones to other nodes are replaced, one
 * node after the other, and each only after that node has answered over a new one. The same happens to the connections to a
 * node that says that it has a new certificate itself. If the others do not trust the new CA
 * yet, all connections of a voter would otherwise be gone at once, and its group would have no leader any more.
 */
final class PeerRenewal implements AutoCloseable {
    static final Duration LOOK = Duration.ofSeconds(10);
    /** From when on the end of a certificate is reported. */
    static final Duration WARNING = Duration.ofDays(14);
    private static final Duration WARN_AGAIN = Duration.ofDays(1);
    private static final Duration ANSWER = Duration.ofSeconds(5);
    /** For whoever has got the old connection and has not begun the call. */
    private static final Duration BEGIN = Duration.ofSeconds(1);
    private static final System.Logger LOG = System.getLogger(PeerRenewal.class.getName());

    /** Replaces what this node has of connections to another one, besides those that {@link PeerConnection} knows. */
    @FunctionalInterface
    interface Others {
        void renew(String node);
    }

    private final PeerTls tls;
    private final String node;
    private final Others others;
    private final Thread thread;
    /** The nodes to which old connections may be open, and why. */
    private final Map<String, String> waiting = new TreeMap<>();
    private volatile Map<String, String> shown = Map.of();
    private String reported;
    /** When the end was last reported, or null, and whether it was over then. */
    private Instant warned;
    private boolean warnedOfEnd;

    PeerRenewal(PeerTls tls, String node, Others others) {
        this.tls = tls;
        this.node = node;
        this.others = others;
        this.thread = Thread.ofPlatform().daemon().name("hisardb-peer-certificates").unstarted(this::run);
    }

    void start() {
        thread.start();
    }

    /** The nodes to which connections with the certificate from before may be open, and why. */
    Map<String, String> waiting() {
        return shown;
    }

    private void run() {
        try {
            warn();
            while (true) {
                TimeUnit.NANOSECONDS.sleep(LOOK.toNanos());
                try {
                    look();
                } catch (RuntimeException unexpected) {
                    LOG.log(System.Logger.Level.WARNING, node + ": the certificates were not renewed; the next round tries"
                            + " again", unexpected);
                }
            }
        } catch (InterruptedException closed) {
            // The node ends.
        }
    }

    /** One round. Only the thread and tests call it. */
    void look() throws InterruptedException {
        var before = tls.loaded();
        if (tls.readAgain()) {
            var loaded = tls.loaded();
            LOG.log(System.Logger.Level.INFO, node + " uses new files for its connections to other nodes. Its certificate ends"
                    + " at " + loaded.ends + ", and it trusts " + loaded.authorities.size() + " CAs");
            warned = null;
            // If a CA has left, others may still show a certificate of it on connections that this node has opened.
            if (!Arrays.equals(before.chain, loaded.chain) || !loaded.authorities.containsAll(before.authorities)) {
                NodePlaces.PROCESS.contacted().forEach(this::mustRenew);
            }
        }
        NodePlaces.PROCESS.takeRenewed().forEach(this::mustRenew);
        shown = Map.copyOf(waiting);
        String problem = tls.problem();
        if (problem != null && !problem.equals(reported)) {
            LOG.log(System.Logger.Level.WARNING, node + " goes on with the certificate and the CAs that it has. The new files"
                    + " cannot be used: " + problem);
        }
        reported = problem;
        warn();
        for (String other : new TreeSet<>(waiting.keySet())) {
            String refusal = ask(other);
            if (refusal == null) {
                renew(other);
                waiting.remove(other);
                LOG.log(System.Logger.Level.INFO, node + " has replaced its connections to " + other);
            } else if (!refusal.equals(waiting.put(other, refusal))) {
                LOG.log(System.Logger.Level.WARNING, node + " keeps its old connections to " + other
                        + ", because a new one does not work: " + refusal);
            }
            shown = Map.copyOf(waiting);
        }
    }

    private void mustRenew(String other) {
        // Also this node itself: the command that founds the cluster asks all nodes in the same way.
        waiting.putIfAbsent(other, "it was not asked yet");
    }

    private void warn() {
        var now = Instant.now();
        var ends = tls.loaded().ends;
        boolean ended = now.isAfter(ends);
        if (now.isAfter(ends.minus(WARNING))
                && (warned == null || now.isAfter(warned.plus(WARN_AGAIN)) || ended && !warnedOfEnd)) {
            warned = now;
            warnedOfEnd = ended;
            LOG.log(System.Logger.Level.WARNING, ended
                    ? node + " has a certificate for other nodes that has ended at " + ends + ", or its CA has. Open connections go"
                    + " on, and new ones fail"
                    : node + " has a certificate for other nodes that ends at " + ends + ", or its CA does. After that, new"
                    + " connections fail");
        }
    }

    /** Asks the node over a new connection. Returns null if it answers, or why it does not. */
    private String ask(String other) {
        var connection = PeerConnection.open(NodePlaces.address(other));
        try {
            // The node refuses an empty question, but only after it has looked who asks.
            ClientCalls.blockingUnaryCall(connection, NodeStatus.CALL, CallOptions.DEFAULT.withDeadlineAfter(
                    ANSWER.toMillis(), TimeUnit.MILLISECONDS), NodeStatus.question(node));
            return null;
        } catch (StatusRuntimeException refused) {
            var trailers = refused.getTrailers();
            boolean answered = trailers != null && other.equals(trailers.get(PeerConnection.NODE))
                    && !trailers.containsKey(PeerConnection.ANEW);
            if (answered && refused.getStatus().getCode() != Status.Code.PERMISSION_DENIED) {
                return null;
            }
            // Without the numbers and times that differ each time.
            Throwable reason = refused;
            while (reason.getCause() != null) {
                reason = reason.getCause();
            }
            return reason == refused || refused.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED
                    ? refused.getStatus().getCode().toString() : refused.getStatus().getCode() + ", " + reason.getMessage();
        } finally {
            connection.shutdownNow();
        }
    }

    private void renew(String other) throws InterruptedException {
        var old = PeerConnection.renew(other);
        others.renew(other);
        TimeUnit.NANOSECONDS.sleep(BEGIN.toNanos());
        old.forEach(io.grpc.ManagedChannel::shutdown);
    }

    @Override
    public void close() {
        thread.interrupt();
    }
}
