package io.github.hisardb.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * One gRPC channel to each node. It only connects: which node to ask, and when to ask again, is up to the caller. The
 * {@code hisardb-leader} trailer has the ID of a node, for {@link #to}.
 *
 * <p>It looks every 10 s whether the files of {@link NodeTls} have changed, and new connections use the new ones. Open
 * connections stay. Only if a CA has left the file, all are replaced, and calls that have begun may still end on the old
 * ones.
 */
final class NodeChannels implements AutoCloseable {
    private static final Duration LOOK = Duration.ofSeconds(10);
    private static final long BEGIN_MILLIS = 1_000;
    /** After this silence in spite of calls, a connection has to show that it still works. The shortest that gRPC takes. */
    private static final Duration KEEP_ALIVE = Duration.ofSeconds(10);
    private static final Duration KEEP_ALIVE_ANSWER = Duration.ofSeconds(5);
    private static final System.Logger LOG = System.getLogger(NodeChannels.class.getName());

    private final Map<String, Node> channels = new TreeMap<>();
    private final NodeTls tls;
    private final Thread thread;
    /** Those that count for the open connections. */
    private List<X509Certificate> authorities;
    private String reported;

    /**
     * Opens nothing yet: a channel connects with its first call.
     *
     * @param places the host and the port of each node by its ID, such as {@code node-a.example:7500}
     * @param tls null only if all of them are on 127.0.0.1. Then neither side proves anything
     * @throws IllegalArgumentException if a place cannot be used
     */
    NodeChannels(Map<String, String> places, NodeTls tls) {
        this.tls = tls;
        places.forEach((node, place) -> check(node, place, tls != null));
        places.forEach((node, place) -> channels.put(node, new Node(node, place)));
        if (tls == null) {
            thread = null;
            return;
        }
        authorities = tls.files().loaded().authorities;
        thread = new Thread(() -> {
            try {
                while (true) {
                    TimeUnit.NANOSECONDS.sleep(LOOK.toNanos());
                    try {
                        look();
                    } catch (RuntimeException unexpected) {
                        LOG.log(System.Logger.Level.WARNING, "The files for connections to the nodes were not looked at; the"
                                + " next round tries again", unexpected);
                    }
                }
            } catch (InterruptedException closed) {
                // Nobody needs the files any more.
            }
        }, "hisardb-client-certificates");
        thread.setDaemon(true);
        thread.start();
    }

    private static void check(String node, String place, boolean tls) {
        int colon = place.lastIndexOf(':');
        String port = place.substring(colon + 1);
        if (colon <= 0 || !port.matches("[1-9][0-9]{0,4}") || Integer.parseInt(port) > 65_535) {
            throw new IllegalArgumentException("The place of " + node + ", '" + place + "', is not a host and a port");
        }
        if (!tls && !place.substring(0, colon).equals("127.0.0.1")) {
            throw new IllegalArgumentException("The place of " + node + ", " + place + ", is not on 127.0.0.1. That needs TLS");
        }
        if (tls && !io.github.hisardb.tls.Certificates.canName(node)) {
            throw new IllegalArgumentException("The node ID '" + node + "' cannot be in a certificate");
        }
    }

    /** The way to one node. gRPC cannot replace the connection of a channel that is in use, so there is one more channel in it. */
    final class Node extends Channel {
        private final String node;
        private final String host;
        private final int port;
        private volatile ManagedChannel now;
        /** Those whose calls may not have ended. Guarded by this, and so is the end. */
        private final List<ManagedChannel> before = new ArrayList<>();
        private boolean closed;

        Node(String node, String place) {
            int colon = place.lastIndexOf(':');
            this.node = node;
            this.host = place.substring(0, colon);
            this.port = Integer.parseInt(place.substring(colon + 1));
            this.now = open();
        }

        String id() {
            return node;
        }

        private ManagedChannel open() {
            // A proxy that the program has set for the web is not a way to the nodes.
            // The machine of a node can disappear without a word, and the node comes back elsewhere. Without the questions
            // whether it still hears, calls would use the dead connection until the system gives it up, after many minutes.
            var builder = NettyChannelBuilder.forAddress(host, port).proxyDetector(address -> null)
                    .keepAliveTime(KEEP_ALIVE.toSeconds(), TimeUnit.SECONDS)
                    .keepAliveTimeout(KEEP_ALIVE_ANSWER.toSeconds(), TimeUnit.SECONDS);
            return (tls == null ? builder.usePlaintext() : builder.sslContext(tls.context()).overrideAuthority(node))
                    .build();
        }

        @Override
        public <Q, A> ClientCall<Q, A> newCall(MethodDescriptor<Q, A> method, CallOptions options) {
            return now.newCall(method, options);
        }

        @Override
        public String authority() {
            return now.authority();
        }

        synchronized void replace() {
            if (closed) {
                return;
            }
            before.removeIf(ManagedChannel::isTerminated);
            var old = now;
            before.add(old);
            now = open();
            // A call that has just got the old one can still begin.
            CompletableFuture.delayedExecutor(BEGIN_MILLIS, TimeUnit.MILLISECONDS).execute(old::shutdown);
        }

        synchronized void close() {
            closed = true;
            before.forEach(ManagedChannel::shutdownNow);
            now.shutdownNow();
        }
    }

    /** The channel to a node, always the same one. Empty if nothing says where the node is, because it is new. */
    Optional<Node> to(String node) {
        return Optional.ofNullable(channels.get(node));
    }

    /** The IDs of the nodes that have a channel. */
    Set<String> nodes() {
        return Collections.unmodifiableSet(channels.keySet());
    }

    /** Why the files, as they are now, are not in use, or empty if they are or there are none. */
    Optional<String> problem() {
        return tls == null ? Optional.empty() : Optional.ofNullable(tls.files().problem());
    }

    void look() {
        var files = tls.files();
        files.readAgain();
        String problem = files.problem();
        if (problem != null && !problem.equals(reported)) {
            LOG.log(System.Logger.Level.WARNING, "The new files for connections to the nodes cannot be used, and the old ones"
                    + " stay in use: " + problem);
        }
        reported = problem;
        var loaded = files.loaded();
        if (!loaded.authorities.containsAll(authorities)) {
            // A node may show a certificate that this client would not believe any more.
            channels.values().forEach(Node::replace);
        }
        authorities = loaded.authorities;
    }

    /** Ends all calls and connections. */
    @Override
    public void close() {
        if (thread != null) {
            thread.interrupt();
        }
        channels.values().forEach(Node::close);
    }
}
