package io.github.hisardb.point;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * Where the nodes are (ADR 0015 decision 1). What is on disk names a node only by its ID, as {@code hisardb:///node-a}. The
 * configuration of this node says where that is, and it may name several places, so that a node can move to other hosts and
 * ports without a new voter.
 *
 * <p>A connection uses one place for as long as it lives. If the right node does not answer there, the next connection
 * tries the next place, and the one at which it answered is kept. gRPC alone would not get past a place that accepts the
 * connection and stays silent.
 *
 * <p>gRPC looks for name resolvers in a registry of the process, and so there is one instance for the process.
 */
final class NodePlaces {
    static final NodePlaces PROCESS = new NodePlaces(System::nanoTime);
    /** Names the node that a request is for, and in each answer the one that gives it. */
    static final String NODE_HEADER = "hisardb-node";
    /** In a refusal: the node trusts this connection no more, but may trust a new one. */
    static final String ANEW_HEADER = "hisardb-connect-anew";
    /** In any answer: the node has another certificate by now than the one that it showed on this connection. */
    static final String RENEWED_HEADER = "hisardb-certificate-renewed";

    private static final System.Logger LOG = System.getLogger(NodePlaces.class.getName());
    private static final String SCHEME = "hisardb";
    private static final String PREFIX = SCHEME + ":///";
    /** Before DNS, which has 5, does not matter: the scheme decides. */
    private static final int PRIORITY = 5;

    static {
        io.grpc.NameResolverRegistry.getDefaultRegistry().register(new Own());
        org.apache.ratis.thirdparty.io.grpc.NameResolverRegistry.getDefaultRegistry().register(new OfRatis());
    }

    /** What is known of one node. */
    private static final class Known {
        final List<InetSocketAddress> places;
        int current;
        /** The node answered at the current place. */
        boolean confirmed;
        /** Whether a connection to that place has failed since the last answer, and when the first one did. */
        boolean suspected;
        long suspectedSince;
        /** The place that the newest connection of Ratis got. */
        InetSocketAddress ratis;
        /** Reported once until the right node answers. */
        final Set<String> wrong = new HashSet<>();
        /** The node said that its certificate is another one than when a connection was opened. */
        boolean renewed;

        Known(List<InetSocketAddress> places) {
            this.places = places;
        }
    }

    /**
     * How long failures at a place that has worked do not count. Several connections notice together that a node restarts,
     * and nodes restart more often than they move.
     */
    static final Duration PATIENCE = Duration.ofSeconds(3);

    private final LongSupplier nanoTime;
    private Function<String, List<InetSocketAddress>> configured = node -> List.of();
    private volatile PeerTls tls;
    private final Map<String, Known> known = new HashMap<>();

    NodePlaces(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
    }

    /** The address that stands for the node wherever it is written down. */
    static String address(String node) {
        return PREFIX + node;
    }

    /** The node that an address names, or null if it is a host and a port. */
    static String nodeOf(String address) {
        return address != null && address.startsWith(PREFIX) ? address.substring(PREFIX.length()) : null;
    }

    /** {@code places} gives the places of a node, in the order in which they are tried, or nothing. */
    synchronized void configure(Function<String, List<InetSocketAddress>> places) {
        configure(places, null);
    }

    /** With {@code tls} every connection to a node that is found by its ID uses it. Without, all nodes are on this host. */
    synchronized void configure(Function<String, List<InetSocketAddress>> places, PeerTls tls) {
        configured = Objects.requireNonNull(places, "places");
        this.tls = tls;
        known.clear();
    }

    /** How the nodes prove who they are, or null if they do not. */
    PeerTls tls() {
        return tls;
    }

    /** The nodes to which this process has opened connections. */
    synchronized Set<String> contacted() {
        return Set.copyOf(known.keySet());
    }

    /** The node has another certificate than when a connection to it was opened. */
    synchronized void renewed(String node) {
        var found = known.get(node);
        if (found != null) {
            found.renewed = true;
        }
    }

    /** The nodes that said so since the last call. */
    synchronized Set<String> takeRenewed() {
        var renewed = new HashSet<String>();
        known.forEach((node, of) -> {
            if (of.renewed) {
                of.renewed = false;
                renewed.add(node);
            }
        });
        return renewed;
    }

    /** Keeps nothing, because others may ask for any name. */
    synchronized boolean knows(String node) {
        if (known.containsKey(node)) {
            return true;
        }
        var places = configured.apply(node);
        return places != null && !places.isEmpty();
    }

    private Known find(String node) {
        var found = known.get(node);
        if (found == null) {
            var places = configured.apply(node);
            if (places == null || places.isEmpty()) {
                return null;
            }
            found = new Known(List.copyOf(places));
            known.put(node, found);
        }
        return found;
    }

    /** The place that a new connection to the node uses, or null. */
    synchronized InetSocketAddress current(String node) {
        var found = find(node);
        return found == null ? null : found.places.get(found.current);
    }

    private synchronized InetSocketAddress currentForRatis(String node) {
        var found = find(node);
        return found == null ? null : (found.ratis = found.places.get(found.current));
    }

    /** The node answered at the place. */
    synchronized void answered(String node, InetSocketAddress place) {
        var found = find(node);
        int at = found == null ? -1 : found.places.indexOf(place);
        if (at >= 0) {
            found.current = at;
            found.confirmed = true;
            found.suspected = false;
            found.wrong.clear();
        }
    }

    /**
     * A connection to the place did not reach the node. Where it has answered before it keeps its place for
     * {@link #PATIENCE}. Only a report about the current place counts, so that several connections that
     * failed together do not skip a place.
     */
    synchronized void failed(String node, InetSocketAddress place) {
        var found = find(node);
        if (found == null || !found.places.get(found.current).equals(place)) {
            return;
        }
        if (found.confirmed && !found.suspected) {
            found.suspected = true;
            found.suspectedSince = nanoTime.getAsLong();
        } else if (!found.confirmed || nanoTime.getAsLong() - found.suspectedSince >= PATIENCE.toNanos()) {
            found.confirmed = false;
            found.current = (found.current + 1) % found.places.size();
        }
    }

    /** Another node answered at the place. */
    void wrong(String node, InetSocketAddress place, String other) {
        boolean first;
        synchronized (this) {
            var found = find(node);
            first = found != null && found.wrong.add(place + " " + other);
        }
        if (first) {
            LOG.log(System.Logger.Level.WARNING, "The configuration says that the node " + node + " is at " + text(place)
                    + ", but the node " + other + " is there");
        }
        failed(node, place);
    }

    /** Whether Ratis has or had a connection to the node that found it by its ID. */
    boolean findsForRatis(String node) {
        return ofRatis(node) != null;
    }

    /** What the newest connection of Ratis to the node met. {@code other} is the node that answered, if it said so. */
    void ratisFailed(String node, String other) {
        var place = ofRatis(node);
        if (place != null && other != null && !other.equals(node)) {
            wrong(node, place, other);
        } else if (place != null) {
            failed(node, place);
        }
    }

    void ratisAnswered(String node) {
        var place = ofRatis(node);
        if (place != null) {
            answered(node, place);
        }
    }

    private synchronized InetSocketAddress ofRatis(String node) {
        var found = known.get(node);
        return found == null ? null : found.ratis;
    }

    private static String text(InetSocketAddress place) {
        return place.getHostString() + ":" + place.getPort();
    }

    /** Finds the numeric addresses of a place, each time anew, and gives them to {@code found} or says why there are none. */
    private static void lookUp(String node, InetSocketAddress place, Executor executor,
            Consumer<List<InetSocketAddress>> found, Consumer<String> failed) {
        if (place == null) {
            failed.accept("The configuration does not say where the node " + node + " is");
            return;
        }
        executor.execute(() -> {
            try {
                found.accept(Arrays.stream(InetAddress.getAllByName(place.getHostString()))
                        .map(address -> new InetSocketAddress(address, place.getPort())).toList());
            } catch (UnknownHostException unknown) {
                failed.accept("The host of the node " + node + " at " + text(place) + " is not known");
            }
        });
    }

    private static String nodeOf(URI target) {
        return nodeOf(target.toString());
    }

    /** For the connections of HisarDB. */
    private static final class Own extends io.grpc.NameResolverProvider {
        @Override
        protected boolean isAvailable() {
            return true;
        }

        @Override
        protected int priority() {
            return PRIORITY;
        }

        @Override
        public String getDefaultScheme() {
            return SCHEME;
        }

        @Override
        public io.grpc.NameResolver newNameResolver(URI target, io.grpc.NameResolver.Args arguments) {
            String node = nodeOf(target);
            if (node == null) {
                return null;
            }
            var place = PROCESS.current(node);
            var connection = arguments.getArg(PeerConnection.ITSELF);
            if (connection != null) {
                connection.uses(place);
            }
            return new io.grpc.NameResolver() {
                private Listener2 listener;

                @Override
                public String getServiceAuthority() {
                    return node;
                }

                @Override
                public void start(Listener2 listener) {
                    this.listener = listener;
                    refresh();
                }

                @Override
                public void refresh() {
                    lookUp(node, place, arguments.getOffloadExecutor(), found -> listener.onResult(
                            ResolutionResult.newBuilder().setAddressesOrError(io.grpc.StatusOr.fromValue(List.of(
                                    new io.grpc.EquivalentAddressGroup(List.copyOf(found))))).build()),
                            why -> listener.onError(io.grpc.Status.UNAVAILABLE.withDescription(why)));
                }

                @Override
                public void shutdown() {}
            };
        }
    }

    /** The same for the gRPC that Ratis brings. */
    private static final class OfRatis extends org.apache.ratis.thirdparty.io.grpc.NameResolverProvider {
        @Override
        protected boolean isAvailable() {
            return true;
        }

        @Override
        protected int priority() {
            return PRIORITY;
        }

        @Override
        public String getDefaultScheme() {
            return SCHEME;
        }

        @Override
        public org.apache.ratis.thirdparty.io.grpc.NameResolver newNameResolver(URI target,
                org.apache.ratis.thirdparty.io.grpc.NameResolver.Args arguments) {
            String node = nodeOf(target);
            if (node == null) {
                return null;
            }
            var place = PROCESS.currentForRatis(node);
            return new org.apache.ratis.thirdparty.io.grpc.NameResolver() {
                private Listener2 listener;

                @Override
                public String getServiceAuthority() {
                    return node;
                }

                @Override
                public void start(Listener2 listener) {
                    this.listener = listener;
                    refresh();
                }

                @Override
                public void refresh() {
                    lookUp(node, place, arguments.getOffloadExecutor(), found -> listener.onResult(
                            ResolutionResult.newBuilder().setAddressesOrError(
                                    org.apache.ratis.thirdparty.io.grpc.StatusOr.fromValue(List.of(
                                            new org.apache.ratis.thirdparty.io.grpc.EquivalentAddressGroup(
                                                    List.copyOf(found))))).build()),
                            why -> listener.onError(org.apache.ratis.thirdparty.io.grpc.Status.UNAVAILABLE
                                    .withDescription(why)));
                }

                @Override
                public void shutdown() {}
            };
        }
    }
}
