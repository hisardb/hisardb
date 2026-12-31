package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.tls.TestCertificates;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;

/** Three hosts with one voter of each group. A host may live in another process: its slot is then null. */
final class HostCluster implements AutoCloseable {
    static final int HOSTS = 3;
    /** The first of the nodes that the keyspace map does not have. A test opens one with {@link #openSpare}. */
    static final int SPARE = 3;
    static final int SPARES = 3;

    final Path directory;
    final ByteString incarnation = PointFaultCluster.newIncarnation();
    /** With a keyspace map the address of a node is its ID, as in the program. {@link #place} says where it is. */
    final List<RaftPeer> peers;
    final List<RaftGroup> groups;
    final List<RaftPeer> spares;
    private final Map<String, String> places = new java.util.HashMap<>();
    final RatisPointHost[] hosts = new RatisPointHost[HOSTS + SPARES];
    /** Fail stops that would have ended a host's process. */
    final List<String> processStops = new CopyOnWriteArrayList<>();
    private final Set<String> cut = ConcurrentHashMap.newKeySet();
    private final Map<Integer, LongConsumer> logHooks = new ConcurrentHashMap<>();
    private final Map<Integer, RocksPointStore.BeforeWrite> applyHooks = new ConcurrentHashMap<>();
    private final Consumer<RaftProperties> tuning;

    /** What each host believes the groups own; empty in a cluster without a keyspace map. A test may change it. */
    final KeyspaceMap[] maps;
    /** Whether the nodes know each other by their IDs, as those of the program do. */
    private final boolean named;

    HostCluster(Path directory, int groupCount, Consumer<RaftProperties> tuning) throws IOException {
        this(directory, groupCount, tuning, new String[0]);
    }

    /** With {@code bounds}, which divide the keys between the groups, the cluster has a keyspace map. */
    HostCluster(Path directory, int groupCount, Consumer<RaftProperties> tuning, String... bounds) throws IOException {
        this(directory, groupCount, tuning, Arrays.stream(bounds).map(ByteString::copyFromUtf8).toList(), bounds.length > 0);
    }

    /** With a map, but the voters have a host and a port as their addresses, so that one can have a wrong one. */
    static HostCluster withPlaces(Path directory, int groupCount, String... bounds) throws IOException {
        return new HostCluster(directory, groupCount, properties -> {},
                Arrays.stream(bounds).map(ByteString::copyFromUtf8).toList(), false);
    }

    static HostCluster withBounds(Path directory, Consumer<RaftProperties> tuning, ByteString... bounds)
            throws IOException {
        return new HostCluster(directory, bounds.length + 1, tuning, List.of(bounds), true);
    }

    /** With a map for collections (ADR 0016). */
    static HostCluster forCollections(Path directory, int groupCount, Consumer<RaftProperties> tuning) throws IOException {
        var cluster = new HostCluster(directory, groupCount, tuning, java.util.stream.IntStream.range(1, groupCount)
                .mapToObj(number -> ByteString.copyFrom(new byte[] {0, (byte) number})).toList(), true);
        var numbered = KeyspaceMap.ofGroups(cluster.incarnation, 1, cluster.maps[0].ranges().stream()
                .map(range -> new KeyspaceMap.Group(range.groupId(), range.voters(), range.preferredLeader())).toList());
        Arrays.fill(cluster.maps, numbered);
        return cluster;
    }

    private HostCluster(Path directory, int groupCount, Consumer<RaftProperties> tuning, List<ByteString> bounds,
            boolean named) throws IOException {
        this.named = named;
        this.directory = directory;
        // Leaders stay where a test puts them unless it asks for the preferred ones.
        this.tuning = properties -> {
            properties.setLong(RatisPointNode.PREFERRED_LEADER_AFTER_KEY, 0);
            tuning.accept(properties);
        };
        var local = PointFaultCluster.newPeers();
        var localSpares = spares(local);
        local.forEach(peer -> places.put(peer.getId().toString(), peer.getAddress()));
        localSpares.forEach(peer -> places.put(peer.getId().toString(), peer.getAddress()));
        // Nodes that do not exist.
        places.put("a-new-node", "127.0.0.1:9");
        places.put("another-new-node", "127.0.0.1:10");
        this.peers = named ? named(local) : local;
        this.spares = named ? named(localSpares) : localSpares;
        if (named) {
            configure(places);
        }
        var made = new ArrayList<RaftGroup>();
        for (int g = 0; g < groupCount; g++) {
            made.add(RaftGroup.valueOf(RaftGroupId.randomId(), peers));
        }
        this.groups = List.copyOf(made);
        this.maps = new KeyspaceMap[bounds.isEmpty() ? 0 : HOSTS];
        Arrays.fill(maps, bounds.isEmpty() ? null : map(bounds));
    }

    private static List<RaftPeer> named(List<RaftPeer> peers) {
        return peers.stream().map(peer -> RaftPeer.newBuilder().setId(peer.getId())
                .setAddress(NodePlaces.address(peer.getId().toString())).build()).toList();
    }

    /** Tells this process where the nodes are. */
    static void configure(Map<String, String> places) {
        configure(places, tls());
    }

    static void configure(Map<String, String> places, PeerTls tls) {
        NodePlaces.PROCESS.configure(node -> !places.containsKey(node) ? List.of()
                : List.of(java.net.InetSocketAddress.createUnresolved("127.0.0.1", port(places.get(node)))), tls);
    }

    /** Where the parent process of a {@link PointHostProcess} has put the files. */
    static final String TLS_FILES = "hisardb.test.tls";

    /**
     * The nodes of this process share one certificate for all of them, as pods of a StatefulSet would. It is in
     * {@code all.crt} with its key, and its CA in {@code ca.crt}. Processes with a certificate each are in NodeProgramIT.
     */
    private static final class Tls {
        static final Path FILES;
        static final PeerTls SHARED;
        /** Null in a child process. */
        static final TestCertificates.Issued ISSUER;

        static {
            try {
                String given = System.getProperty(TLS_FILES);
                if (given == null) {
                    FILES = java.nio.file.Files.createTempDirectory("hisardb-tls-");
                    var ids = new ArrayList<>(List.of("a-new-node", "another-new-node"));
                    for (int i = 0; i < 2 * HOSTS; i++) {
                        ids.add("point-" + i);
                    }
                    var ca = TestCertificates.ca();
                    ca.issue(ids.toArray(String[]::new)).make().write(FILES, "all");
                    java.nio.file.Files.writeString(FILES.resolve("ca.crt"), TestCertificates.pem(ca.certificate()));
                    ISSUER = ca;
                } else {
                    FILES = Path.of(given);
                    ISSUER = null;
                }
                SHARED = PeerTls.read("point-0", FILES.resolve("all.crt"), FILES.resolve("all.key"),
                        FILES.resolve("ca.crt"));
            } catch (Exception failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
    }

    static PeerTls tls() {
        return Tls.SHARED;
    }

    /** The CA of the nodes. */
    static TestCertificates.Issued issuer() {
        return Tls.ISSUER;
    }

    static Path tlsFiles() {
        return Tls.FILES;
    }

    Map<String, String> places() {
        return Map.copyOf(places);
    }

    static int port(String place) {
        return Integer.parseInt(place.substring(place.indexOf(':') + 1));
    }

    /** The host and the port at which the peer endpoint of the host listens. */
    String place(int host) {
        return places.get(id(host).toString());
    }

    KeyspaceMap mapOf(int host) {
        return maps.length == 0 ? null : maps[host >= SPARE ? 0 : host];
    }

    private static List<RaftPeer> spares(List<RaftPeer> others) throws IOException {
        while (true) {
            var spares = new ArrayList<RaftPeer>();
            for (var free : PointFaultCluster.newPeers()) {
                spares.add(RaftPeer.newBuilder().setId("point-" + (SPARE + spares.size())).setAddress(free.getAddress())
                        .build());
            }
            if (others.stream().noneMatch(peer -> spares.stream().anyMatch(spare ->
                    spare.getAddress().equals(peer.getAddress())))) {
                return spares;
            }
        }
    }

    RaftPeer peer(int host) {
        return host >= SPARE ? spares.get(host - SPARE) : peers.get(host);
    }

    /** A map of epoch 1 that gives the groups the keys between {@code bounds}. Host {@code g % 3} should lead group g. */
    KeyspaceMap map(String... bounds) {
        return map(Arrays.stream(bounds).map(ByteString::copyFromUtf8).toList());
    }

    private KeyspaceMap map(List<ByteString> bounds) {
        assertEquals(groups.size(), bounds.size() + 1, "one bound between two groups");
        var ranges = new ArrayList<KeyspaceMap.Range>();
        for (int g = 0; g < groups.size(); g++) {
            ranges.add(new KeyspaceMap.Range(g == 0 ? ByteString.EMPTY : bounds.get(g - 1),
                    g == bounds.size() ? null : bounds.get(g), groupId(g).getUuid(),
                    peers.stream().map(peer -> peer.getId().toString()).toList(), id(g % HOSTS).toString()));
        }
        return new KeyspaceMap(incarnation, 1, ranges);
    }

    /** Small segments and a purge at every base, so that a voter that lags soon needs an install. */
    static void installing(RaftProperties properties) {
        properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 100);
        properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 100);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
    }

    /** Runs on the log worker of every voter of {@code group} in this process. Set it before the voters start. */
    void onLogFlush(int group, LongConsumer hook) {
        logHooks.put(group, hook);
    }

    /** As {@link #onApply(int, RocksPointStore.BeforeWrite)}, for one voter. Null removes it. */
    void onApply(int host, int group, RocksPointStore.BeforeWrite hook) {
        if (hook == null) {
            voterHooks.remove(host + "/" + group);
        } else {
            voterHooks.put(host + "/" + group, hook);
        }
    }

    private final Map<String, RocksPointStore.BeforeWrite> voterHooks = new ConcurrentHashMap<>();

    /** Runs inside the apply of every voter of {@code group} in this process, before its store writes. */
    void onApply(int group, RocksPointStore.BeforeWrite hook) {
        applyHooks.put(group, hook);
    }

    /** Moves the leadership of {@code group} to {@code host} by cutting off whoever leads instead. */
    void lead(int group, int host) throws Exception {
        for (int leader = awaitLeader(group, -1); leader != host; leader = awaitLeader(group, -1)) {
            isolate(leader, group);
            awaitLeader(group, leader);
            heal(leader, group);
        }
    }

    void startAll() throws Exception {
        for (int h = 0; h < HOSTS; h++) {
            start(h);
        }
        for (int g = 0; g < groups.size(); g++) {
            awaitLeader(g, -1);
        }
        for (int host = 0; host < HOSTS; host++) {
            for (int group = 0; group < groups.size(); group++) {
                awaitConfigured(host, group);
            }
        }
    }

    /**
     * Waits until the voter applied its first configuration entry. Only the file that Ratis then writes has a term
     * ({@link FirstStart}). Before it the voter's log may be empty, and then its vote does not count.
     */
    void awaitConfigured(int host, int group) throws Exception {
        var file = voterRoot(host, group).resolve("raft").resolve(groupId(group).getUuid().toString())
                .resolve("current").resolve("raft-meta.conf");
        await(() -> org.apache.ratis.proto.RaftProtos.LogEntryProto.parseFrom(java.nio.file.Files.readAllBytes(file))
                .getTerm() > 0, "voter " + host + " of group " + group + " is configured");
    }

    void start(int host) throws IOException {
        Files.createDirectories(hostRoot(host));
        hosts[host] = open(host);
        for (int g = 0; g < groups.size(); g++) {
            if (mapOf(host) == null) {
                hosts[host].start(voter(host, g));
            } else {
                hosts[host].found(voter(host, g));
            }
        }
    }

    /**
     * Starts all voters as if they had been founded together, whatever each host believes. A founding refuses hosts that
     * disagree, so only this gives a test voters that meet with different maps.
     */
    void startAsFounded() throws IOException {
        for (int g = 0; g < groups.size(); g++) {
            var ranges = new ArrayList<RangeDirectory>();
            var ids = new TreeMap<String, ByteString>();
            for (int h = 0; h < HOSTS; h++) {
                Files.createDirectories(hostRoot(h));
                if (mapOf(h) == null) {
                    ids.put(id(h).toString(), VoterId.draw());
                    continue;
                }
                var voter = voter(h, g);
                var range = RangeDirectory.found(voter.directory(), id(h), voter.group(), incarnation, voter.ownership(),
                        step -> {});
                ranges.add(range);
                ids.put(id(h).toString(), range.held().voterId());
            }
            for (var range : ranges) {
                try (range) {
                    range.fix(ids);
                    range.begin();
                }
            }
        }
        for (int h = 0; h < HOSTS; h++) {
            if (mapOf(h) == null) {
                start(h);
            } else {
                recover(h);
            }
        }
    }

    /** The hosts that are open. */
    List<RatisPointHost> running() {
        return Arrays.stream(hosts).filter(java.util.Objects::nonNull).toList();
    }

    /** Opens the host without any voter. */
    void openHost(int host) throws IOException {
        hosts[host] = open(host);
    }

    void recover(int host) throws IOException {
        hosts[host] = open(host);
        var present = new ArrayList<RatisPointHost.Voter>();
        for (int g = 0; g < groups.size(); g++) {
            if (host < SPARE || Files.exists(rangeRoot(host, g))) {
                present.add(voter(host, g));
            }
        }
        hosts[host].announce(present);
        for (int g = 0; g < groups.size(); g++) {
            if (host < SPARE || Files.exists(rangeRoot(host, g))) {
                hosts[host].recover(voter(host, g));
            }
        }
    }

    /** Opens a node that the map does not have, without any voter. */
    void openSpare() throws IOException {
        openSpare(SPARE);
    }

    void openSpare(int host) throws IOException {
        Files.createDirectories(hostRoot(host));
        openHost(host);
    }

    private RatisPointHost open(int host) throws IOException {
        int port = port(place(host));
        FailStop stop = (reason, cause) -> {
            var text = new java.io.StringWriter();
            if (cause != null) {
                cause.printStackTrace(new java.io.PrintWriter(text));
            }
            processStops.add(host + ": " + reason + " " + text);
        };
        var opened = mapOf(host) == null
                ? RatisPointHost.open(hostRoot(host), id(host), port, groups.size(), tuning, stop)
                : RatisPointHost.open(hostRoot(host), id(host), port, mapOf(host), properties -> {
                    properties.setBoolean(RatisPointNode.NAMED_PEERS_KEY, named);
                    if (host >= SPARE) {
                        properties.setInt(RatisPointHost.VOTERS_KEY, groups.size());
                    }
                    tuning.accept(properties);
                }, stop);
        if (stayInEndedGroups) {
            opened.stayInEndedGroups();
        }
        opened.onStep((group, step) -> steps.at(host, step));
        opened.onFounding(step -> rangeSteps.at(host, step));
        return opened;
    }

    /** Voters whose group has ended do not go on in the next one. */
    volatile boolean stayInEndedGroups;

    @FunctionalInterface
    interface HostStep {
        void at(int host, RatisPointHost.Step step) throws IOException, InterruptedException;
    }

    /** Runs at the steps of every host that is opened from now on. */
    volatile HostStep steps = (host, step) -> {};

    @FunctionalInterface
    interface RangeStep {
        void at(int host, RangeDirectory.Step step) throws IOException;
    }

    /** Runs at the durable steps in the range directories of every host, unless a test sets a hook of its own there. */
    volatile RangeStep rangeSteps = (host, step) -> {};

    /** The step that puts a new node, which does not exist, in the place of {@code gone}. */
    Succession replacing(Membership group, String gone) {
        var voters = new ArrayList<Succession.Voter>();
        for (var peer : peers) {
            String node = peer.getId().toString();
            if (!node.equals(gone)) {
                voters.add(new Succession.Voter(node, group.voters().get(node), peer.getAddress()));
            }
        }
        voters.add(new Succession.Voter("a-new-node", VoterId.draw(), NodePlaces.address("a-new-node")));
        return new Succession(group.rangeId(), group.groupId(), java.util.UUID.randomUUID(), group.number() + 1, voters,
                voters.getFirst().node());
    }

    /** The step that puts the voter with this ID on {@code host} in the place of the one on node {@code gone}. */
    Succession replacing(Membership group, int gone, int host, ByteString voterId) {
        var voters = new ArrayList<Succession.Voter>();
        for (var voter : voters(group)) {
            if (!voter.node().equals(id(gone).toString())) {
                voters.add(voter);
            }
        }
        voters.add(new Succession.Voter(id(host).toString(), voterId, peer(host).getAddress()));
        return new Succession(group.rangeId(), group.groupId(), java.util.UUID.randomUUID(), group.number() + 1, voters,
                voters.getFirst().node());
    }

    /** The voters of a group as a step names them. */
    Succession.Voter[] voters(Membership group) {
        return group.voters().entrySet().stream().map(voter -> new Succession.Voter(voter.getKey(), voter.getValue(),
                java.util.stream.IntStream.range(0, HOSTS + SPARES).filter(h -> id(h).toString().equals(voter.getKey()))
                        .mapToObj(h -> peer(h).getAddress()).findFirst().orElseThrow())).toArray(Succession.Voter[]::new);
    }

    /** Peers that send no messages of their own, by group and peer as in {@link #cut}. They still answer. */
    final java.util.Set<String> muted = java.util.concurrent.ConcurrentHashMap.newKeySet();
    /** What a host takes for the voters of its groups, if not the truth. */
    final java.util.Map<Integer, java.util.function.UnaryOperator<RaftGroup>> mistaken =
            new java.util.concurrent.ConcurrentHashMap<>();

    RatisPointHost.Voter voter(int host, int group) {
        BiPredicate<RaftPeerId, RaftPeerId> connected = (sender, receiver) ->
                !muted.contains(group + sender.toString()) && !cut.contains(group + sender.toString()) && !cut.contains(group + receiver.toString());
        return new RatisPointHost.Voter(rangeRoot(host, group),
                mistaken.getOrDefault(host, known -> known).apply(groups.get(group)), incarnation,
                mapOf(host) == null ? null : Ownership.of(mapOf(host), groupId(group).getUuid()),
                index -> logHooks.getOrDefault(group, i -> {}).accept(index), (term, index, command) -> {
                    var hook = applyHooks.get(group);
                    if (hook != null) {
                        hook.beforeWrite(term, index, command);
                    }
                    var own = voterHooks.get(host + "/" + group);
                    if (own != null) {
                        own.beforeWrite(term, index, command);
                    }
                }, connected);
    }

    /** Cuts one host's voter of one group off from the group. The other groups keep their paths. */
    void isolate(int host, int group) {
        cut.add(group + id(host).toString());
    }

    void heal(int host, int group) {
        cut.remove(group + id(host).toString());
    }

    RaftPeerId id(int host) {
        return peer(host).getId();
    }

    RaftGroupId groupId(int group) {
        return groups.get(group).getGroupId();
    }

    Path hostRoot(int host) {
        return directory.resolve("host-" + host);
    }

    /** What the host is told to use for the group. With a keyspace map the voter's directory lies in it. */
    Path rangeRoot(int host, int group) {
        return hostRoot(host).resolve("group-" + group);
    }

    Path voterRoot(int host, int group) {
        return mapOf(host) == null ? rangeRoot(host, group)
                : rangeRoot(host, group).resolve(RangeDirectory.GROUP_PREFIX + 1);
    }

    RatisPointNode node(int host, int group) {
        return hosts[host].node(groupId(group)).orElse(null);
    }

    RatisPointHost.Status status(int host, int group) {
        return hosts[host].status(groupId(group));
    }

    /** Where the clock of each group begins. A test with real clocks sets it to its own time. */
    long bootstrapAt = PointFaultCluster.NOW;

    /** Bootstraps the group if needed and returns the host whose voter leads and serves. */
    int awaitLeader(int group, int excluded) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < until) {
            for (int h = 0; h < hosts.length; h++) {
                var node = h == excluded || hosts[h] == null ? null : node(h, group);
                if (node == null) {
                    continue;
                }
                try {
                    node.submit(new PointCommand.Bootstrap(incarnation, bootstrapAt, node.clusterProfile()))
                            .get(1, TimeUnit.SECONDS);
                    return h;
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException notLeading) {
                    // The next voter may lead.
                }
            }
            Thread.sleep(20);
        }
        return fail("No leader of group " + group + "; process stops: " + processStops + states());
    }

    /** One write, sent to the voters in turn until one acknowledges it. Repeating it is safe: its mutation ID is one. */
    void put(int group, String key, String value, int suffix) throws Exception {
        commit(group, new PointCommand.Put(ByteString.copyFromUtf8(key), ByteString.copyFromUtf8(value), incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW));
    }

    /** One command that can be repeated, sent to the voters in turn until one acknowledges it. */
    void commit(int group, PointCommand command) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        Throwable last = null;
        while (System.nanoTime() < until) {
            for (int h = 0; h < hosts.length; h++) {
                var node = hosts[h] == null ? null : node(h, group);
                if (node == null) {
                    continue;
                }
                try {
                    assertEquals(PointResult.Ack.OK, node.submit(command).get(6, TimeUnit.SECONDS));
                    return;
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failed) {
                    last = failed;
                }
            }
            Thread.sleep(10);
        }
        throw new AssertionError("No voter of group " + group + " acknowledged " + command + "; process stops: "
                + processStops + System.lineSeparator() + states(), last);
    }

    void fill(int group, int first, int count, int bytes, Map<String, String> written) throws Exception {
        for (int i = first; i < first + count; i++) {
            // The keys of the later groups of a map come after its bounds.
            String key = (maps.length > 0 && group > 0 ? "z-" : "key-") + i % 7;
            String value = i + "-" + "v".repeat(bytes);
            put(group, key, value, i);
            written.put(key, value);
        }
    }

    /** Reads every key through the leader and compares it with what was acknowledged last. */
    void requireAll(int group, Map<String, String> written) throws Exception {
        int leader = awaitLeader(group, -1);
        var read = new TreeMap<String, String>();
        for (var key : written.keySet()) {
            var result = node(leader, group).submit(new PointCommand.Get(ByteString.copyFromUtf8(key)))
                    .get(20, TimeUnit.SECONDS);
            read.put(key, result instanceof PointResult.Found found ? found.value().toStringUtf8() : "missing");
        }
        assertEquals(new TreeMap<>(written), read);
    }

    /** Waits until every voter has flushed and applied all that its group committed. */
    void awaitQuiet() throws Exception {
        for (int g = 0; g < groups.size(); g++) {
            int group = g;
            long target = node(awaitLeader(group, -1), group).logProgress().flushed();
            for (int h = 0; h < HOSTS; h++) {
                int host = h;
                await(() -> node(host, group).logProgress().flushed() >= target
                        && node(host, group).logProgress().applied() >= target, "group " + group + " is quiet");
            }
        }
    }

    /** The last entry of a voter's log once none came for a while: Ratis logs each commit in an entry of its own. */
    long settled(RatisPointNode node) throws Exception {
        long last = -1;
        while (last != node.logProgress().flushed()) {
            last = node.logProgress().flushed();
            Thread.sleep(1_500);
        }
        return last;
    }

    @FunctionalInterface
    interface Condition {
        boolean holds() throws Exception;
    }

    void await(Condition condition, String what) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.holds()) {
            if (System.nanoTime() > until) {
                fail("Timed out waiting until " + what + "; process stops: " + processStops + states());
            }
            Thread.sleep(10);
        }
    }

    String states() throws IOException {
        var text = new StringBuilder();
        for (int h = 0; h < hosts.length; h++) {
            for (int g = 0; hosts[h] != null && g < groups.size(); g++) {
                if (h >= SPARE && !Files.exists(rangeRoot(h, g))) {
                    continue;
                }
                var node = node(h, g);
                text.append(System.lineSeparator()).append("host ").append(h).append(" group ").append(g).append(' ')
                        .append(status(h, g)).append(' ').append(node == null ? "no instance"
                                : node.raftStateSummary() + " base " + node.publishedBase() + " reloads "
                                        + node.reloadsStarted() + " install " + node.installFailure() + " "
                                        + node.health());
            }
        }
        return text.toString();
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        for (var host : hosts) {
            try {
                if (host != null) {
                    host.close();
                    assertTrue(host.limits().idle(), "a closed voter leaves no turn behind");
                }
            } catch (IOException failed) {
                failure = failed;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
