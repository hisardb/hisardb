package io.github.hisardb.point;

import io.github.hisardb.placement.KeyspaceMap;
import io.grpc.Server;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * The node that a process runs (ADR 0015 decision 7): it recovers the voters that its data directory has, serves the
 * other nodes and clients, and stops in order. It creates no voter by itself: a node with an empty disk waits. It serves no
 * clients before the whole cluster is founded (decision 6).
 *
 * <p>A fail stop ends the process with {@link FailStop#EXIT_STATUS}, also while the node starts or stops.
 */
public final class NodeRuntime {
    /** The time for the stop was over, and the process ended as if killed. */
    public static final int STOP_TOOK_TOO_LONG = 75;
    /** The node stopped at once, for example because its disk reported an I/O error (ADR 0007). */
    public static final int FAIL_STOP = FailStop.EXIT_STATUS;
    /** The directory of the voters in the data directory. Each has the ID of its range. */
    static final String VOTERS = "voters";
    static final String LOCK_FILE = "node.lock";
    static final Duration STOP_LIMIT = Duration.ofSeconds(30);
    /** How long a stop hands leaderships over. What is left then is elected anew. */
    static final Duration LEAVE_LIMIT = Duration.ofSeconds(15);
    /** How long the requests under way may take during a stop. */
    static final Duration REQUESTS_LIMIT = Duration.ofSeconds(5);

    private static final int CLOSE_AT_ONCE = 8;

    /** Below this a node with many voters and much data may run out of descriptors. */
    private static final long FILES = 65_536;

    /** The command that founds the cluster (ADR 0015 decision 6). */
    public static final String FOUND = "found";
    /** The command that shows what all nodes and ranges do. Its exit code is 0 if one node may be stopped now. */
    public static final String STATUS = "status";
    /**
     * The command that gives a range a voter on this node in the place of another one (ADR 0014 decision 7). It goes on with
     * the ID of the range, the ID of the group that it has now, and the node whose voter is replaced. It ends when its caller
     * goes away, and can be repeated.
     */
    public static final String REPLACE = "replace";
    /** The command that deletes a voter of this node which its range does not need any more. The ID of the range follows. */
    public static final String DELETE = "delete";
    /** A command could not do what it was asked for. */
    private static final int FAILED = 1;

    private static final System.Logger LOG = System.getLogger(NodeRuntime.class.getName());

    /**
     * What a node needs to know.
     *
     * @param nodes all that the configuration names, this one included
     * @param places gives the places of a node, in the order in which they are tried, or nothing if it is not known
     * @param peerHost where the node listens for others. Anything but 127.0.0.1 needs {@code peerTls}
     * @param peerTls how the nodes prove who they are, or null if all are on this host
     * @param clientHost where the node listens for clients. Anything but 127.0.0.1 needs {@code clientTls}
     * @param clientTls how the node and its clients prove who they are, or null if all clients are on this host
     * @param health where the node listens for probes. Unlike the other endpoints it may be outside loopback
     */
    public record Settings(String node, Path data, KeyspaceMap map, java.util.Set<String> nodes,
            java.util.function.Function<String, List<java.net.InetSocketAddress>> places, String peerHost, int peerPort,
            PeerTls peerTls, String clientHost, int clientPort, ClientTls clientTls, java.net.InetSocketAddress health,
            Limits limits) {
        public Settings {
            Objects.requireNonNull(node, "node");
            Objects.requireNonNull(data, "data");
            Objects.requireNonNull(map, "map");
            Objects.requireNonNull(health, "health");
            Objects.requireNonNull(limits, "limits");
            nodes = java.util.Set.copyOf(nodes);
            Objects.requireNonNull(places, "places");
            Objects.requireNonNull(peerHost, "peerHost");
            Objects.requireNonNull(clientHost, "clientHost");
        }

        private java.net.InetSocketAddress clients() {
            return new java.net.InetSocketAddress(clientHost, clientPort);
        }
    }

    /**
     * What an operator may change. Null means the default.
     *
     * @param voters how many voters the node may have. The default is what the map gives it.
     * @param connections how many connections of clients the node takes at once
     */
    public record Limits(Integer voters, Long reserveBytes, Long headroomBytes, Long blockCacheBytes, Long memtableBytes,
            Long logCacheBytes, Integer connections) {}

    private final Settings settings;
    /** Voters that did not start, and why. The others serve. */
    private final Map<UUID, Throwable> failed = new ConcurrentHashMap<>();
    private volatile boolean stopping;
    private volatile Throwable failedWhileStopping;
    private volatile RatisPointHost host;
    private volatile Server clients;
    private volatile ClusterFounding founding;
    private volatile NodeStatus status;
    /** Null if all nodes are on this host and prove nothing. */
    private volatile PeerRenewal renewal;
    /** Null if clients prove nothing, because all of them are on this host. */
    private final ClientIdentity identity;
    private final ConnectionLimit connections;
    /**
     * Bound to the port of the clients, without listening, until the node serves them. It finds a process that listens there
     * at the start. On Linux another one can still take the port later. Guarded by this.
     */
    private java.net.Socket clientPort;
    /** Guarded by this. */
    private boolean triesToServe;
    /** Whether all voters that the start found were asked to start. */
    private boolean recovered;
    private final java.util.concurrent.CountDownLatch serves = new java.util.concurrent.CountDownLatch(1);
    /** Held until the process ends. */
    private DirectoryLock lock;

    public NodeRuntime(Settings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.identity = settings.clientTls() == null ? null : new ClientIdentity(settings.clientTls());
        this.connections = ConnectionLimit.ofClients(settings.limits().connections());
    }

    /** Why no node with this map can have these limits, or null. It writes nothing. */
    public static String objection(KeyspaceMap map, String node, Limits limits) {
        if (!map.numbered()) {
            return "The keyspace map has bounds of keys and no group numbers, so it is not one for collections";
        }
        int first = map.votersOn(node);
        int voters = limits.voters() == null ? first : limits.voters();
        if (voters < first) {
            return "The map has " + first + " voters on this node, and it may have only " + voters;
        }
        if (voters < 1) {
            return "The map has no voter on this node, so the number of voters that it may have is needed";
        }
        if (voters > ProcessLimits.MAX_VOTERS) {
            return "A node holds at most " + ProcessLimits.MAX_VOTERS + " voters, not " + voters;
        }
        long memtables = or(limits.memtableBytes(), ProcessLimits.DEFAULT_MEMTABLE_BYTES);
        if (memtables / voters < ProcessLimits.MIN_MEMTABLE_BYTES) {
            return "The memtables need at least " + ProcessLimits.MIN_MEMTABLE_BYTES + " bytes for each of " + voters
                    + " voters";
        }
        long log = or(limits.logCacheBytes(), ProcessLimits.DEFAULT_LOG_CACHE_BYTES);
        if (log / voters < ProcessLimits.MIN_LOG_SEGMENT_BYTES) {
            return "The cache of the Raft log needs at least " + ProcessLimits.MIN_LOG_SEGMENT_BYTES
                    + " bytes for each of " + voters + " voters";
        }
        if (or(limits.headroomBytes(), StorageSpace.DEFAULT_HEADROOM_BYTES)
                > Long.MAX_VALUE - or(limits.reserveBytes(), StorageSpace.DEFAULT_RESERVE_BYTES)) {
            return "The reserve and the headroom are too large together";
        }
        try {
            // A voter checks this too, but only when it starts, and then it would be tried again for ever.
            RatisPointNode.replayDebtLimits(RatisPointNode.properties(Path.of(VOTERS), 1, properties -> {
                tune(properties, limits);
                ProcessLimits.divideLogCache(voters, properties);
            }));
        } catch (IllegalArgumentException unusable) {
            return "The reserve of the storage cannot be used: " + unusable.getMessage();
        }
        return null;
    }

    private static long or(Long value, long byDefault) {
        return value == null ? byDefault : value;
    }

    /**
     * Starts the node and returns when each voter that is here serves, follows its range, waits for room or has failed,
     * and clients are served if the cluster is founded. After a {@link #stop} it may throw or return with a part of that.
     */
    public void start() throws IOException, InterruptedException {
        Path voters = settings.data().resolve(VOTERS);
        // The parent exists, so a volume that is not mounted there is noticed.
        createDirectory(settings.data());
        try {
            Files.createFile(settings.data().resolve(LOCK_FILE));
        } catch (FileAlreadyExistsException before) {
            // From an earlier start.
        }
        lock = DirectoryLock.acquire(settings.data().resolve(LOCK_FILE));
        createDirectory(voters);
        final boolean any;
        try (var files = Files.list(voters)) {
            any = files.findAny().isPresent();
        }
        var mark = ClusterMark.open(settings.data(), settings.map().incarnation(), any);
        var id = RaftPeerId.valueOf(settings.node());
        NodePlaces.PROCESS.configure(settings.places(), settings.peerTls());
        var addresses = settings.nodes().stream().collect(java.util.stream.Collectors.toMap(node -> node,
                NodePlaces::address));
        var opened = RatisPointHost.open(voters, id, settings.peerPort(), settings.map(),
                properties -> {
                    tune(properties, settings.limits());
                    org.apache.ratis.grpc.GrpcConfigKeys.Server.setHost(properties, settings.peerHost());
                }, null);
        host = opened;
        if (ConnectionLimit.mostFiles() < FILES) {
            LOG.log(System.Logger.Level.WARNING, "The process may have only " + ConnectionLimit.mostFiles() + " open files."
                    + " Every data file of every voter needs one, and the process ends if there are none left. " + FILES
                    + " or more are better");
        }
        opened.introduce(addresses);
        if (opened.mayTakeSnapshots()) {
            opened.startSnapshots(addresses);
        }
        if (settings.peerTls() != null) {
            renewal = new PeerRenewal(settings.peerTls(), settings.node(), opened::renew);
        }
        status = new NodeStatus(opened, settings.map(),
                () -> isServing() ? null : "the node serves no clients: it starts, or the cluster is not founded",
                this::certificates);
        opened.tells(status);
        if (stopping) {
            status.leave();
        }
        status.start();
        if (renewal != null) {
            renewal.start();
        }
        if (settings.clientTls() != null) {
            new CertificateWatch(settings.clientTls().files(), settings.node(), "clients").start("hisardb-client-certificates");
        }
        // Before the voters start, so that a probe can tell a long start from a dead process.
        listen("probes on " + settings.health(), () -> HealthServer.open(settings.health(), status::missing, this::metrics));
        listen("commands in " + settings.data(), () -> ControlSocket.open(settings.data(), this::command));
        // A conflict has to show now, and not when the cluster has just been founded.
        listen("clients on " + settings.clients(), () -> {
            var held = new java.net.Socket();
            // Connections of the process before may still be closing.
            held.setReuseAddress(true);
            held.bind(settings.clients());
            return clientPort = held;
        });
        if (mark.held().founding() != null) {
            // Those whose first start was cut short begin where the others do.
            opened.beginIn(ClusterMark.firstTerm(mark.held().founding()));
        }
        recover(opened, voters, mark.held().mark().compareTo(ClusterMark.Mark.FINISHED) >= 0);
        if (stopping) {
            return;
        }
        founding = new ClusterFounding(opened, mark, settings.map(), settings.map().ranges().stream()
                .filter(range -> range.voters().contains(settings.node())).map(range -> voter(voters, range)).toList(),
                addresses, this::serveClients, FailStop.EXIT);
        opened.take(founding);
        synchronized (this) {
            recovered = true;
        }
        if (mark.isOpen()) {
            serveClients();
        } else {
            LOG.log(System.Logger.Level.WARNING, "The node " + settings.node() + " waits until the cluster is founded: "
                    + mark.held().mark());
        }
    }

    @FunctionalInterface
    private interface Endpoint<T> {
        T open() throws IOException;
    }

    /** A port that is taken, for example, says nothing about the disk, so it must not count as an I/O error. */
    private static <T> T listen(String to, Endpoint<T> endpoint) throws IOException {
        try {
            return endpoint.open();
        } catch (IOException failed) {
            for (Throwable link = failed; link != null; link = link.getCause()) {
                if (link instanceof java.net.SocketException) {
                    // Without the cause, which would decide what kind of failure it is.
                    throw new StorageErrors.CheckFailed("The node cannot listen for " + to + ": " + link);
                }
            }
            throw failed;
        }
    }

    /**
     * Runs when the cluster is founded, also if it was before. If the endpoint cannot be opened, the node goes on trying,
     * because nobody may call this again.
     */
    private synchronized void serveClients() {
        if (!recovered || clients != null || stopping) {
            return;
        }
        try {
            if (clientPort != null) {
                clientPort.close();
                clientPort = null;
            }
            try {
                clients = host.serve(Clock.systemUTC(), settings.clients(), identity, connections);
            } catch (IOException failed) {
                // It touches no file. On Linux the failure of gRPC is no SocketException, and it is not kept as the cause,
                // which would count as an I/O error of the disk.
                throw new StorageErrors.CheckFailed("The node cannot listen for clients on " + settings.clients()
                        + ": " + failed + (failed.getCause() == null ? "" : ", " + failed.getCause()));
            }
        } catch (IOException failed) {
            if (!triesToServe) {
                triesToServe = true;
                LOG.log(System.Logger.Level.WARNING, "The node " + settings.node() + " cannot serve clients yet", failed);
                Thread.ofPlatform().daemon().name("hisardb-serve-clients").start(this::keepTryingToServe);
            }
            throw new java.io.UncheckedIOException("The node cannot serve clients", failed);
        }
        if (stopping) {
            // The stop may have looked before.
            clients.shutdown();
        }
        serves.countDown();
    }

    private void keepTryingToServe() {
        while (!stopping && !isServing()) {
            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());
            try {
                serveClients();
            } catch (java.io.UncheckedIOException again) {
                LOG.log(System.Logger.Level.DEBUG, "The node " + settings.node() + " cannot serve clients yet", again);
            }
        }
    }

    /** Waits until the node serves clients, which it does once the cluster is founded. */
    public void awaitServing() throws InterruptedException {
        serves.await();
    }

    public boolean isServing() {
        return serves.getCount() == 0;
    }

    /** A command of an operator. Returns the exit code. */
    private int command(String command, java.util.function.Consumer<String> say, java.util.function.BooleanSupplier gone)
            throws IOException, InterruptedException {
        if (command.equals(STATUS)) {
            return status.tell(say) ? 0 : FAILED;
        }
        var words = command.split(" ");
        if (words[0].equals(REPLACE) && words.length == 4 || words[0].equals(DELETE) && words.length == 2) {
            return commandForVoter(words, say, gone);
        }
        if (!command.equals(FOUND)) {
            say.accept("The node does not know the command '" + command + "'");
            return FAILED;
        }
        var part = founding;
        if (part == null || stopping) {
            say.accept("The node starts or stops");
            return FAILED;
        }
        try {
            part.found(ClusterFounding.Limits.DEFAULT, say);
            return 0;
        } catch (ClusterFounding.NotFounded ended) {
            say.accept(ended.getMessage());
            say.accept("The founding did not come to its end. Put that right and give the command again");
            return FAILED;
        }
    }

    private int commandForVoter(String[] words, java.util.function.Consumer<String> say,
            java.util.function.BooleanSupplier gone) throws InterruptedException {
        if (stopping || !isServing()) {
            // An empty node learns from the others that the cluster is founded. Before that a founding might need its place.
            say.accept("The node does not serve clients: it starts or stops, cannot open its port for them, or does not know yet"
                    + " that the cluster is founded. Nothing was done");
            return FAILED;
        }
        final UUID id;
        final KeyspaceMap.Range range;
        try {
            id = UUID.fromString(words[1]);
            range = settings.map().ranges().stream().filter(one -> one.groupId().equals(id)).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("The keyspace map has no range " + id));
        } catch (IllegalArgumentException unknown) {
            say.accept(unknown.getMessage());
            return FAILED;
        }
        var voter = voter(settings.data().resolve(VOTERS), range);
        try {
            if (words[0].equals(DELETE)) {
                host.delete(voter);
                failed.remove(id);
                say.accept("The node " + settings.node() + " has no voter of the range " + id + " any more");
                return 0;
            }
            var group = UUID.fromString(words[2]);
            var step = host.replace(voter, group, words[3], () -> stopping || gone.getAsBoolean(), say);
            failed.remove(id);
            say.accept("The voter on " + settings.node() + " serves. The range " + id + " has the group " + step.number()
                    + " on " + step.voters().stream().map(Succession.Voter::node).toList() + ", ID of the group "
                    + step.successor());
            return 0;
        } catch (IOException | RuntimeException failure) {
            // These two are no failures of the storage. One that a voter meets meanwhile ends the process by itself.
            boolean answered = failure instanceof Replacement.Refused || failure instanceof Replacement.Unfinished;
            if (!answered && StorageErrors.isIoError(failure)) {
                FailStop.EXIT.stop("The command '" + String.join(" ", words) + "' met an I/O error", failure);
            }
            LOG.log(System.Logger.Level.WARNING, "The command '" + String.join(" ", words) + "' did not come to its end",
                    failure);
            say.accept(String.valueOf(failure.getMessage()));
            return FAILED;
        }
    }

    /** Only the certificates are set. */
    private io.github.hisardb.v1.NodeStatusResponse certificates() {
        var shown = io.github.hisardb.v1.NodeStatusResponse.newBuilder();
        if (settings.peerTls() != null) {
            shown.setCertificates(certificates(settings.peerTls().files(), host.inbound().authorities())
                    .putAllNotRenewed(renewal.waiting()));
        }
        if (settings.clientTls() != null) {
            shown.setClientCertificates(certificates(settings.clientTls().files(), identity.authorities()));
        }
        return shown.build();
    }

    private static io.github.hisardb.v1.PeerCertificates.Builder certificates(io.github.hisardb.tls.TlsFiles files,
            List<Inbound.Authority> authorities) {
        String problem = files.problem();
        var shown = io.github.hisardb.v1.PeerCertificates.newBuilder().setEndsAtSeconds(files.loaded().ends.getEpochSecond())
                .setProblem(problem == null ? "" : problem);
        for (var authority : authorities) {
            shown.addAuthorities(io.github.hisardb.v1.PeerAuthority.newBuilder().setName(authority.name())
                    .setSha256(authority.sha256()).setEndsAtSeconds(authority.ends().getEpochSecond())
                    .addAllNeededBy(authority.neededBy()));
        }
        return shown;
    }

    /** In the text format of Prometheus. */
    private String metrics() {
        var text = new StringBuilder();
        metric(text, "hisardb_node_ready", "gauge", "Whether the node has caught up since its start.",
                Map.of("", status.missing().isEmpty() ? 1L : 0L));
        metric(text, "hisardb_node_serves_clients", "gauge", "Whether the client endpoint is open.",
                Map.of("", isServing() ? 1L : 0L));
        var voters = host.voters();
        metric(text, "hisardb_voter_serving", "gauge", "Whether the voter serves in its group.",
                byRange(voters, voter -> voter.serving() ? 1 : 0));
        metric(text, "hisardb_voter_leads", "gauge", "Whether the voter leads its group.",
                byRange(voters, voter -> voter.leads() ? 1 : 0));
        metric(text, "hisardb_voter_group", "gauge", "The number of the voter's group within its range.",
                byRange(voters, Readiness.Voter::group));
        metric(text, "hisardb_voter_committed_index", "gauge",
                "The last log entry that the voter knows to be committed.", byRange(voters, Readiness.Voter::committed));
        metric(text, "hisardb_voter_applied_index", "gauge", "The last log entry that the voter has applied.",
                byRange(voters, Readiness.Voter::applied));
        metric(text, "hisardb_voter_rebuilding", "gauge", "Whether the voter gets its damaged image from another one now.",
                byRange(voters, voter -> voter.state().equals("rebuilding") ? 1 : 0));
        storageMetrics(text, voters);
        var peers = host.connections();
        metric(text, "hisardb_connections", "gauge", "The open connections at an endpoint, also those that prove nothing.",
                Map.of("{endpoint=\"clients\"}", (long) connections.open(), "{endpoint=\"nodes\"}", (long) peers.open()));
        metric(text, "hisardb_connections_limit", "gauge", "The most connections that an endpoint takes at once.",
                Map.of("{endpoint=\"clients\"}", (long) connections.most(), "{endpoint=\"nodes\"}", (long) peers.most()));
        metric(text, "hisardb_connections_refused_total", "counter", "Connections refused because the limit was reached.",
                Map.of("{endpoint=\"clients\"}", connections.refused(), "{endpoint=\"nodes\"}", peers.refused()));
        metric(text, "hisardb_open_files", "gauge", "The file descriptors that the process has, sockets included.",
                Map.of("", ConnectionLimit.openFiles()));
        metric(text, "hisardb_open_files_limit", "gauge", "How many file descriptors the process may have.",
                Map.of("", ConnectionLimit.mostFiles()));
        var tls = settings.peerTls();
        if (tls != null) {
            metric(text, "hisardb_peer_certificate_end_timestamp_seconds", "gauge",
                    "When no other node believes this one any more, because its certificate or its CA has ended.",
                    Map.of("", tls.loaded().ends.getEpochSecond()));
            metric(text, "hisardb_peer_certificate_files_usable", "gauge",
                    "Whether the files for connections to other nodes are in use as they are now.",
                    Map.of("", tls.problem() == null ? 1L : 0L));
            metric(text, "hisardb_peer_connections_not_renewed", "gauge",
                    "The number of nodes to which this one may have connections from before a renewal.",
                    Map.of("", (long) renewal.waiting().size()));
        }
        if (settings.clientTls() != null) {
            var files = settings.clientTls().files();
            metric(text, "hisardb_client_certificate_end_timestamp_seconds", "gauge",
                    "When no client believes this node any more, because its certificate has ended. Its CA may end before.",
                    Map.of("", files.loaded().ends.getEpochSecond()));
            metric(text, "hisardb_client_certificate_files_usable", "gauge",
                    "Whether the files for connections of clients are in use as they are now.",
                    Map.of("", files.problem() == null ? 1L : 0L));
        }
        return text.toString();
    }

    private void storageMetrics(StringBuilder text, List<Readiness.Own> voters) {
        try {
            var volume = Files.getFileStore(settings.data());
            metric(text, "hisardb_volume_usable_bytes", "gauge", "What the volume of the data has left for this process.",
                    Map.of("", volume.getUsableSpace()));
            metric(text, "hisardb_volume_size_bytes", "gauge", "The size of the volume of the data.",
                    Map.of("", volume.getTotalSpace()));
        } catch (IOException unknown) {
            // The voters notice it too. The rest is still of use.
        }
        metric(text, "hisardb_voter_storage_level", "gauge",
                "0: enough space. 1: low, the voter frees some. 2: critical, the voter refuses writes that need more.",
                byNode(voters, node -> (long) node.storage().level().ordinal()));
        metric(text, "hisardb_voter_kept_log_bytes", "gauge", "The log that the voter keeps only for voters that are behind.",
                byNode(voters, RatisPointNode::keptLogBytes));
        metric(text, "hisardb_voter_replay_debt_bytes", "gauge", "The log that a restart of the voter would apply again.",
                byNode(voters, node -> Math.max(0, node.replayDebt())));
        metric(text, "hisardb_voter_scan_views", "gauge", "The views of scans that the voter keeps.",
                byNode(voters, node -> (long) node.scans().size()));
        metric(text, "hisardb_voter_compaction_steps_total", "counter", "Steps that gave the space of deleted values back.",
                byNode(voters, RatisPointNode::compactions));
        metric(text, "hisardb_voter_compaction_steps_canceled_total", "counter", "Such steps that were canceled.",
                byNode(voters, RatisPointNode::canceledCompactions));
        // From the history in the directory of the voter, so a restart does not begin again at 0.
        metric(text, "hisardb_voter_rebuilds_total", "counter", "How often the voter replaced a damaged image.",
                byNode(voters, node -> node.rebuildCounters().total()));
        metric(text, "hisardb_voter_last_rebuild_timestamp_seconds", "gauge", "When it last did so.",
                byNode(voters, node -> node.rebuildCounters().lastMillis() < 0 ? null
                        : node.rebuildCounters().lastMillis() / 1000));
    }

    @FunctionalInterface
    private interface NodeValue {
        /** Null if there is nothing to tell. */
        Long of(RatisPointNode node) throws IOException;
    }

    /** Only for voters that have an instance. */
    private static Map<String, Long> byNode(List<Readiness.Own> voters, NodeValue value) {
        var values = new java.util.TreeMap<String, Long>();
        for (var own : voters) {
            if (own.instance() instanceof RatisPointNode node) {
                try {
                    var found = value.of(node);
                    if (found != null) {
                        values.put("{range=\"" + own.voter().range() + "\"}", found);
                    }
                } catch (IOException | RuntimeException ending) {
                    // The instance ends at this moment, or its file cannot be read.
                }
            }
        }
        return values;
    }

    private static Map<String, Long> byRange(java.util.Collection<Readiness.Own> voters,
            java.util.function.ToLongFunction<Readiness.Voter> value) {
        var values = new java.util.TreeMap<String, Long>();
        voters.forEach(own -> values.put("{range=\"" + own.voter().range() + "\"}", value.applyAsLong(own.voter())));
        return values;
    }

    private static void metric(StringBuilder text, String name, String type, String help, Map<String, Long> values) {
        text.append("# HELP ").append(name).append(' ').append(help).append('\n')
                .append("# TYPE ").append(name).append(' ').append(type).append('\n');
        values.forEach((labels, value) -> text.append(name).append(labels).append(' ').append(value).append('\n'));
    }

    private void recover(RatisPointHost opened, Path directory, boolean founded) throws IOException, InterruptedException {
        var map = settings.map();
        var present = new ArrayList<RatisPointHost.Voter>();
        for (var range : map.ranges()) {
            Path voter = directory.resolve(range.groupId().toString());
            if (!founded && Files.exists(voter.resolve(RangeDirectory.DELETED))) {
                // The next command that founds the cluster goes on with it.
                LOG.log(System.Logger.Level.INFO, "The directory " + voter + " has a voter that is being thrown away");
            } else if (Files.exists(voter.resolve(RangeDirectory.RECORD)) || Files.exists(voter.resolve(RangeDirectory.DELETED))) {
                present.add(voter(directory, range));
            } else if (Files.exists(voter)) {
                LOG.log(System.Logger.Level.WARNING, "The directory " + voter + " holds no voter that was created completely");
            }
        }
        if (present.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, "The node " + settings.node() + " has no data. It creates no voter by itself");
        }
        opened.announce(present.stream()
                .filter(voter -> !Files.exists(voter.directory().resolve(RangeDirectory.DELETED))).toList());
        // At the same time, so that a node with many voters is not away for the sum of their starts.
        var starting = new ArrayList<Thread>();
        for (var voter : present) {
            starting.add(Thread.ofPlatform().daemon().name("hisardb-start-" + voter.group().getGroupId())
                    .start(() -> recover(opened, voter)));
        }
        for (var start : starting) {
            start.join();
        }
    }

    /** The voter that this node has or would have of the range. */
    private RatisPointHost.Voter voter(Path directory, KeyspaceMap.Range range) {
        var group = RaftGroup.valueOf(RaftGroupId.valueOf(range.groupId()), range.voters().stream()
                .map(node -> RaftPeer.newBuilder().setId(node).setAddress(NodePlaces.address(node)).build()).toList());
        return new RatisPointHost.Voter(directory.resolve(range.groupId().toString()), group,
                settings.map().incarnation(), Ownership.of(settings.map(), range.groupId()));
    }

    private void recover(RatisPointHost opened, RatisPointHost.Voter voter) {
        try {
            if (Files.exists(voter.directory().resolve(RangeDirectory.DELETED))) {
                // An operator asked for it, and the process stopped meanwhile.
                opened.delete(voter);
            } else {
                opened.recover(voter);
            }
        } catch (Throwable failure) {
            if (stopping) {
                if (StorageErrors.isIoError(failure)) {
                    // The stop goes on for the other voters, and reports it at its end.
                    failedWhileStopping = failure;
                }
                return;
            }
            if (StorageErrors.isIoError(failure)) {
                FailStop.EXIT.stop("The voter of " + voter.group().getGroupId() + " met an I/O error at its start", failure);
            }
            failed.put(voter.group().getGroupId().getUuid(), failure);
            LOG.log(System.Logger.Level.ERROR, "The voter of " + voter.group().getGroupId()
                    + " did not start. The others of this node go on", failure);
        }
    }

    /** Test seam: what tests turn on that operators cannot. */
    static volatile java.util.function.Consumer<RaftProperties> alsoTune = properties -> {};

    private static void tune(RaftProperties properties, Limits limits) {
        alsoTune.accept(properties);
        properties.setBoolean(RatisPointNode.NAMED_PEERS_KEY, true);
        if (limits.voters() != null) {
            properties.setInt(RatisPointHost.VOTERS_KEY, limits.voters());
        }
        set(properties::setLong, RatisPointNode.STORAGE_RESERVE_KEY, limits.reserveBytes());
        set(properties::setLong, RatisPointNode.STORAGE_HEADROOM_KEY, limits.headroomBytes());
        set(properties::setLong, ProcessLimits.BLOCK_CACHE_KEY, limits.blockCacheBytes());
        set(properties::setLong, ProcessLimits.MEMTABLES_KEY, limits.memtableBytes());
        set(properties::setLong, ProcessLimits.LOG_CACHE_KEY, limits.logCacheBytes());
    }

    private static void set(java.util.function.ObjLongConsumer<String> to, String key, Long value) {
        if (value != null) {
            to.accept(key, value);
        }
    }

    private static void createDirectory(Path directory) throws IOException {
        boolean posix = Files.getFileStore(directory.toAbsolutePath().getParent()).supportsFileAttributeView("posix");
        try {
            // The files hold keys and values.
            Files.createDirectory(directory, posix ? new java.nio.file.attribute.FileAttribute<?>[] {
                    java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))}
                    : new java.nio.file.attribute.FileAttribute<?>[0]);
        } catch (FileAlreadyExistsException before) {
            if (!Files.isDirectory(directory)) {
                throw before;
            }
            if (posix && Files.getPosixFilePermissions(directory).stream()
                    .anyMatch(permission -> permission.name().startsWith("OTHERS_"))) {
                LOG.log(System.Logger.Level.WARNING, "Every user of this host may look into " + directory
                        + ", which holds keys and values");
            }
        }
    }

    /** The range IDs of the voters that did not start, and why. */
    public Map<UUID, Throwable> failed() {
        return Map.copyOf(failed);
    }

    /** How many voters are here, whatever their state is. */
    public int voters() {
        var opened = host;
        return opened == null ? 0 : opened.size();
    }

    /**
     * Stops the node in order, after which the process has to end. If that takes more than {@link #STOP_LIMIT}, the process ends with
     * {@link #STOP_TOOK_TOO_LONG}: every start can deal with a kill.
     */
    public void stop() throws IOException, InterruptedException {
        stopping = true;
        Thread.ofPlatform().daemon().name("hisardb-stop-limit").start(() -> {
            long until = System.nanoTime() + STOP_LIMIT.toNanos();
            for (long left = STOP_LIMIT.toNanos(); left > 0; left = until - System.nanoTime()) {
                java.util.concurrent.locks.LockSupport.parkNanos(left);
            }
            exit(failedWhileStopping == null ? STOP_TOOK_TOO_LONG : FAIL_STOP);
        });
        var told = status;
        if (told != null) {
            // First, so that nobody stops another node because this one is ready.
            told.leave();
        }
        var opened = host;
        if (opened == null) {
            return;
        }
        var part = founding;
        if (part != null) {
            // Before the voters close. Its next step would find a node that is not there.
            part.close();
        }
        var renewing = renewal;
        if (renewing != null) {
            renewing.close();
        }
        long began = System.nanoTime();
        int left = opened.leave(LEAVE_LIMIT);
        LOG.log(System.Logger.Level.INFO, "The node " + settings.node() + " stops. It handed its leaderships over in "
                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) + " ms, except for " + left);
        var serving = clients;
        if (serving != null && !serving.shutdown().awaitTermination(REQUESTS_LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
            serving.shutdownNow().awaitTermination(1, TimeUnit.SECONDS);
        }
        long closing = System.nanoTime();
        try {
            opened.closeVoters(CLOSE_AT_ONCE);
        } catch (IOException | RuntimeException failure) {
            if (failedWhileStopping != null) {
                failure.addSuppressed(failedWhileStopping);
            }
            throw failure;
        }
        LOG.log(System.Logger.Level.INFO, "The node " + settings.node() + " closed its voters in "
                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closing) + " ms");
        var ioError = failedWhileStopping;
        if (ioError != null) {
            throw new IOException("A voter met an I/O error at its start while the node stopped", ioError);
        }
        // The lock of the directory and the endpoint for the other nodes go with the process.
    }

    /** Whether the storage reported an I/O error, after which the process ends with {@link #FAIL_STOP}. */
    public static boolean isIoError(Throwable failure) {
        return StorageErrors.isIoError(failure);
    }

    /**
     * Ends the process at once. Unlike {@link System#exit} it waits for nothing, such as a compaction of RocksDB. A fail
     * stop that has begun goes first: it says why, and the status is its own.
     */
    public static void exit(int status) {
        if (ProcessExit.failsStop()) {
            long until = System.nanoTime() + FailStop.REPORT_LIMIT.plusSeconds(1).toNanos();
            for (long left = until - System.nanoTime(); left > 0; left = until - System.nanoTime()) {
                java.util.concurrent.locks.LockSupport.parkNanos(left);
            }
            ProcessExit.now(FAIL_STOP);
        }
        System.out.flush();
        System.err.flush();
        ProcessExit.now(status);
    }
}
