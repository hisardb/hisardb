package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import io.grpc.Server;
import io.grpc.ServerInterceptor;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;

/**
 * Several voters in one process, one for each Raft group, behind one peer endpoint (M2-00). Each voter keeps its own
 * directory, store and log.
 *
 * <p>When an install leaves one voter's state in doubt, only that voter restarts (ADR 0003 decision 6): the host ends
 * the instance, proves that nothing of it is left that could write, and recovers a fresh one through the same checks
 * as a restarted process. The other voters serve meanwhile. If the old instance does not end within a deadline, the
 * process stops, as it does for every other reason to fail stop.
 */
final class RatisPointHost implements AutoCloseable {
    /**
     * How long a voter's old instance may take to end, in milliseconds (default 30 seconds). After it the process fails
     * stop.
     */
    static final String RETIRE_DEADLINE_KEY = "hisardb.point.retire.deadline-ms";

    static final Duration DEFAULT_RETIRE_DEADLINE = Duration.ofSeconds(30);

    /**
     * An instance that served this long before it stopped, in milliseconds, is not part of a series: the next recovery
     * starts at once (default five minutes). Within a series the pause doubles from one second to five minutes. Internal,
     * for tests.
     */
    static final String SETTLED_KEY = "hisardb.point.retire.settled-ms";

    /**
     * Whether the node takes part in snapshots over several groups (default off). Until they have passed their
     * acceptance measurement nothing but tests turns this on (ADR 0013).
     */
    static final String SNAPSHOTS_KEY = "hisardb.point.snapshots.enabled";
    /**
     * How often a node tells the others in which groups the ranges are now, in milliseconds (default 10 s). It does so at
     * once when one of its own voters hears of a step.
     */
    static final String PLACES_KEY = "hisardb.point.places.interval-ms";
    private static final long DEFAULT_PLACES_MILLIS = 10_000;

    /** How often a first voter asks the others, and how long it waits for their answers. */
    private static final Duration FOUNDING_INTERVAL = Duration.ofMillis(200);
    private static final Duration FOUNDING_DEADLINE = Duration.ofSeconds(2);
    /** How often a voter that may have missed the end of its group asks the others, and how long it waits for them. */
    private static final Duration ASK_INTERVAL = Duration.ofMillis(500);
    private static final Duration ASK_DEADLINE = Duration.ofSeconds(1);
    /** One that is not named by the newest group asks only in every so many rounds, for a group that still needs it. */
    volatile int roundsForEnded = 20;
    /** After a later group could not give its state, a rebuild for the old group may go on this long, then longer. */
    private static final Duration REBUILD_UNDISTURBED = Duration.ofSeconds(10);
    /** The longest deadline that a rebuild can have. A shorter limit here could cut every rebuild short. */
    private static final Duration REBUILD_UNDISTURBED_MAX = Duration.ofDays(1);
    /**
     * How many voters this node has room for. The memory of the process is divided by it. By default as many as the
     * keyspace map gives it, so a node that is to take over voters of others needs more.
     */
    static final String VOTERS_KEY = "hisardb.point.host.voters";
    /** How long a voter whose group has ended waits for an image of the end before it starts afresh. */
    private static final Duration SUCCEED_DEADLINE = Duration.ofMinutes(1);
    /**
     * How long a voter of a group that has ended waits for the other voters that go on ({@link
     * RatisPointNode#awaitEndKnownTo}). A follower that was cut off for a moment hears of the last commit only after the
     * pause of the leader's appender, which took 10 s in a test, or after an election. The range serves nowhere meanwhile,
     * so nobody waits that long for a voter that does not even answer: it fetches the state when it is back.
     */
    private static final Duration END_KNOWN_DEADLINE = Duration.ofSeconds(30);
    private static final Duration ANSWER_DEADLINE = Duration.ofSeconds(2);

    private static final System.Logger LOG = System.getLogger(RatisPointHost.class.getName());

    /** What a voter of this process does. */
    enum State {
        STARTING,
        /** The first voters of the range have not all agreed on each other yet (ADR 0014 decision 4). */
        FOUNDING,
        SERVING,
        /** The old instance ends. */
        RETIRING,
        /** No instance exists; the next one starts, now or after a pause. */
        RECOVERING,
        /** This voter goes on in the next group of its range, or joins a later one (ADR 0014 decision 5). */
        MOVING,
        /**
         * The voter met a committed command against the definition of its collection (ADR 0016 decision 6). Nothing of it
         * runs, and it starts again only with another version of the software.
         */
        STOPPED,
        /** The range went on without this voter. It only keeps the state. */
        ENDED,
        /**
         * The voter has its ID and runs in no group. It waits until a step to a later group names it and a voter of that
         * group gives it the state.
         */
        PREPARED,
        CLOSED
    }

    /** Test seam: the steps of a founding and of a retirement at which a test may stop the process. */
    enum Step {
        /** The first voter serves, and the thread that founded it has not ended. */
        FOUNDED,
        /** The voter is fenced and nothing of it has ended yet. */
        FENCED,
        /** The old instance has ended and released its directory. */
        RELEASED,
        /** The fresh instance serves. */
        RECOVERED,
        /** The group has ended and nothing of the next one is here yet. */
        ENDED,
        /** The next group has its directory and the old instance still runs. */
        FILLED,
        /** The old instance has ended and released its directory; the next group has not started. */
        LEFT,
        /** The voter serves in the next group. */
        MOVED,
        /** The next group has committed, and the directories of older ones are deleted. */
        FORGOTTEN
    }

    @FunctionalInterface
    interface Hook {
        void at(RaftGroupId group, Step step) throws IOException, InterruptedException;
    }

    /**
     * A voter's directory, group and test hooks, which stay the same for every instance. In a cluster with a keyspace
     * map {@code directory} is the one of the range, which holds one for each of its groups ({@link RangeDirectory}).
     */
    record Voter(Path directory, RaftGroup group, ByteString incarnation, Ownership ownership, LongConsumer beforeLogFlush,
            RocksPointStore.BeforeWrite beforeWrite, BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) {
        Voter {
            Objects.requireNonNull(directory, "directory");
            Objects.requireNonNull(group, "group");
            Objects.requireNonNull(incarnation, "incarnation");
            Objects.requireNonNull(beforeLogFlush, "beforeLogFlush");
            Objects.requireNonNull(beforeWrite, "beforeWrite");
            Objects.requireNonNull(allowPeerMessage, "allowPeerMessage");
        }

        /** A voter of a cluster without a keyspace map. */
        Voter(Path directory, RaftGroup group, ByteString incarnation) {
            this(directory, group, incarnation, null);
        }

        Voter(Path directory, RaftGroup group, ByteString incarnation, Ownership ownership) {
            this(directory, group, incarnation, ownership, index -> {}, (term, index, command) -> {},
                    (sender, receiver) -> true);
        }
    }

    /** What an operator needs to know about one voter. {@code failure} is why it does not serve, or did not lately. */
    record Status(State state, long retirements, long failedRecoveries, Throwable failure) {}

    private final RaftPeerId localId;
    private final Consumer<RaftProperties> tuning;
    private volatile long firstTerm;
    private final FailStop processStop;
    private final Duration retireDeadline;
    private final long settledMillis;
    private final PeerServer peers;
    private final ProcessLimits limits;
    /** The cluster's keyspace map, or null without one. */
    private final KeyspaceMap map;
    private final int scanPageLimit;
    private final boolean scanRpc;
    private final ConcurrentMap<RaftGroupId, Slot> slots = new ConcurrentHashMap<>();
    /** The ranges of the map that this node has, by the bytes of their ID, for the peer endpoint. */
    private final ConcurrentMap<ByteString, Founding.Served> ranges;
    private final int peerPort;
    /** Asks other nodes where the ranges went on. Null without a keyspace map. */
    private final NewestGroup newestGroups;
    /** Where the ranges are now. Null without a keyspace map. */
    private final RangePlaces places;
    /** Null if the keyspace map is not one for collections. */
    private final CollectionCatalog collections;
    private Thread watch;
    /** Null unless {@link #SNAPSHOTS_KEY} is on. Holds null until {@link #startSnapshots}. */
    private final java.util.concurrent.atomic.AtomicReference<SnapshotPeers> snapshots;
    private volatile Hook hook = (group, step) -> {};
    private volatile RangeDirectory.Hook foundingHook = step -> {};
    private volatile boolean staysInEndedGroups;
    private volatile boolean closed;
    private volatile ClusterFounding founding;
    private volatile NodeStatus status;
    /** One founding is given up at a time. */
    private final Object givingUp = new Object();

    private RatisPointHost(RaftPeerId localId, Consumer<RaftProperties> tuning, FailStop processStop,
            Duration retireDeadline, long settledMillis, PeerServer peers, ProcessLimits limits, KeyspaceMap map,
            int scanPageLimit, boolean scanRpc, java.util.concurrent.atomic.AtomicReference<SnapshotPeers> snapshots,
            ConcurrentMap<ByteString, Founding.Served> ranges, int peerPort, long placesMillis, Path directory)
            throws IOException {
        this.snapshots = snapshots;
        this.ranges = ranges;
        this.peerPort = peerPort;
        this.newestGroups = map == null ? null : new NewestGroup(localId, ASK_DEADLINE);
        this.localId = localId;
        this.tuning = properties -> {
            tuning.accept(properties);
            if (firstTerm > 0) {
                properties.setLong(RatisPointNode.FIRST_TERM_KEY, firstTerm);
            }
        };
        this.processStop = processStop;
        this.retireDeadline = retireDeadline;
        this.settledMillis = settledMillis;
        this.peers = peers;
        this.limits = limits;
        this.map = map;
        this.scanPageLimit = scanPageLimit;
        this.scanRpc = scanRpc;
        this.places = map == null ? null : new RangePlaces(map, directory, localId.toString(), new RangePlaces.Own() {
            @Override
            public Succession newest(UUID range) {
                var served = ranges.get(HostRpcService.bytes(range));
                return served == null ? null : served.range().newest();
            }

            @Override
            public boolean passes(UUID range, String from, String to) {
                var served = ranges.get(HostRpcService.bytes(range));
                return served == null
                        || served.allowPeerMessage().test(RaftPeerId.valueOf(from), RaftPeerId.valueOf(to));
            }
        }, ASK_DEADLINE);
        this.collections = map == null || !map.numbered() ? null : new CollectionCatalog(map, places,
                new KnownCollection(map, localId.toString(), (range, from) -> {
                    var served = ranges.get(HostRpcService.bytes(range));
                    return served == null || !served.allowPeerMessage().test(RaftPeerId.valueOf(from), localId) ? null
                            : node(range).map(RatisPointNode::definitions).orElse(null);
                }, places, CollectionCatalog.FIND_DEADLINE));
        if (places != null) {
            places.start(Duration.ofMillis(placesMillis));
        }
    }

    /**
     * Opens the peer endpoint on a loopback port, without a voter. {@code directory} exists and holds nothing of the
     * host; the voters' directories may lie in it. {@code voters} is how many voters the process will have, which share
     * its limits. More than 48 are refused.
     */
    static RatisPointHost open(Path directory, RaftPeerId localId, int port, int voters,
            Consumer<RaftProperties> tuning) throws IOException {
        return open(directory, localId, port, voters, tuning, null);
    }

    /** {@code processStop} replaces the action that ends the process, for tests with several hosts in one JVM. */
    static RatisPointHost open(Path directory, RaftPeerId localId, int port, int voters,
            Consumer<RaftProperties> given, FailStop processStop) throws IOException {
        return open(directory, localId, port, voters, null, given, processStop);
    }

    /** A node of a cluster with a keyspace map. It takes exactly the voters that the map gives it. */
    static RatisPointHost open(Path directory, RaftPeerId localId, int port, KeyspaceMap map,
            Consumer<RaftProperties> given, FailStop processStop) throws IOException {
        var asked = new RaftProperties();
        given.accept(asked);
        int first = map.votersOn(localId.toString());
        int voters = asked.getInt(VOTERS_KEY, first);
        if (voters < first || voters == 0) {
            throw new IllegalArgumentException("The keyspace map gives " + first + " voters to node " + localId + ", and "
                    + VOTERS_KEY + " is " + voters);
        }
        Consumer<RaftProperties> tuning = properties -> {
            given.accept(properties);
            if (!properties.getBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true)) {
                throw new IllegalArgumentException("A cluster with a keyspace map needs "
                        + RatisPointNode.CHECKPOINT_TRANSFER_KEY + ": without it no voter confirms its map");
            }
        };
        return open(directory, localId, port, voters, map, tuning, processStop);
    }

    private static RatisPointHost open(Path directory, RaftPeerId localId, int port, int voters, KeyspaceMap map,
            Consumer<RaftProperties> given, FailStop processStop) throws IOException {
        // A build that does not know its version could not keep a voter down (ADR 0016), so it opens none.
        SoftwareVersion.current();
        if (voters < 1 || voters > ProcessLimits.MAX_VOTERS) {
            throw new IllegalArgumentException("A node holds 1 to " + ProcessLimits.MAX_VOTERS + " voters, not "
                    + voters);
        }
        Consumer<RaftProperties> tuning = properties -> {
            given.accept(properties);
            ProcessLimits.divideLogCache(voters, properties);
        };
        Path nothing = directory.resolve("no-raft-storage");
        var properties = RatisPointNode.properties(nothing, port, tuning);
        long deadline = properties.getLong(RETIRE_DEADLINE_KEY, DEFAULT_RETIRE_DEADLINE.toMillis());
        if (deadline <= 0 || deadline > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The retirement deadline must be between 1 ms and one day");
        }
        var snapshots = map == null || !properties.getBoolean(SNAPSHOTS_KEY, false) ? null
                : new java.util.concurrent.atomic.AtomicReference<SnapshotPeers>();
        long interval = properties.getLong(PLACES_KEY, DEFAULT_PLACES_MILLIS);
        if (interval < 10 || interval > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("Nodes tell where the ranges are every 10 ms to one day");
        }
        var limits = ProcessLimits.shared(voters, properties);
        var ranges = new ConcurrentHashMap<ByteString, Founding.Served>();
        var opened = new java.util.concurrent.atomic.AtomicReference<RatisPointHost>();
        PeerServer peers;
        try {
            peers = PeerServer.empty(localId, properties, nothing,
                    properties.getBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true),
                    snapshots == null ? null : snapshots::get, map == null ? null : ranges::get,
                    () -> opened.get() == null ? null : opened.get().places,
                    () -> opened.get() == null || opened.get().collections == null ? null : opened.get().collections.copies(),
                    () -> opened.get() == null ? null : opened.get().founding,
                    () -> opened.get() == null ? null : opened.get().status);
        } catch (IOException | RuntimeException | Error failure) {
            limits.close();
            throw failure;
        }
        try {
            opened.set(new RatisPointHost(localId, tuning,
                    processStop == null ? RatisPointNode.failStop(properties) : processStop, Duration.ofMillis(deadline),
                    properties.getLong(SETTLED_KEY, CheckpointBackoff.MAX.toMillis()), peers, limits, map,
                    RatisPointNode.scanPageLimit(properties), properties.getBoolean(RatisPointNode.SCAN_RPC_KEY, true),
                    snapshots, ranges, port, interval, directory));
        } catch (IOException | RuntimeException | Error failure) {
            try {
                peers.close();
            } catch (IOException | RuntimeException notClosed) {
                failure.addSuppressed(notClosed);
            }
            limits.close();
            throw failure;
        }
        return opened.get();
    }

    /**
     * Tells this node where to reach other nodes of the cluster, by their IDs. It knows those of its own voters' groups.
     * With the others, it also learns of ranges that it has no voter of, and it can ask them before a founding.
     */
    void introduce(java.util.Map<String, String> addresses) {
        places.introduce(addresses);
    }

    /** From now on the node takes part in the founding of the cluster, and hears and tells whether it is founded. */
    void take(ClusterFounding founding) {
        this.founding = founding;
        places.follow(founding::isOpen, founding::hearOpen);
    }

    /** From now on the node tells others what it and its voters do. */
    void tells(NodeStatus status) {
        this.status = status;
    }

    /** What the voters of this node do now. */
    List<Readiness.Own> voters() {
        return slots.values().stream().map(Slot::state).toList();
    }

    /** Whether the node has a voter of the range, whatever its state is. */
    boolean holds(RaftGroupId range) {
        return slots.containsKey(range);
    }

    /** Where the ranges are now, or null without a keyspace map. */
    RangePlaces places() {
        return places;
    }

    /** The collections of the cluster, or null if its keyspace map is not one for them. */
    CollectionCatalog collections() {
        return collections;
    }

    /** Those of the other nodes to this one. */
    ConnectionLimit connections() {
        return peers.connections();
    }

    PeerInbound inbound() {
        return peers.inbound();
    }

    /** Replaces the connections to the node that calls keep open for long. */
    void renew(String node) {
        peers.renew(node);
        var part = snapshots();
        if (part != null) {
            part.renew(node);
        }
    }

    /** Whether {@link #SNAPSHOTS_KEY} is on. */
    boolean mayTakeSnapshots() {
        return snapshots != null;
    }

    /** This node's part in snapshots over several groups, or null while it takes none. */
    SnapshotPeers snapshots() {
        return snapshots == null ? null : snapshots.get();
    }

    /**
     * Starts this node's part in snapshots over several groups. {@code addresses} names the peer endpoint of every node
     * of the map, this one included, because a coordinator may need a group that has no voter here.
     */
    SnapshotPeers startSnapshots(java.util.Map<String, String> addresses) {
        if (snapshots == null) {
            throw new IllegalStateException("Snapshots over several groups need a keyspace map and " + SNAPSHOTS_KEY);
        }
        places.introduce(addresses);
        var started = new SnapshotPeers(map, id(), this::node, addresses, places);
        synchronized (this) {
            if (!closed && snapshots.compareAndSet(null, started)) {
                return started;
            }
        }
        started.close();
        throw new IllegalStateException("The host is closed or takes part in snapshots already");
    }

    /**
     * The voters that are created from now on, and those whose first start was cut short, begin in this term
     * ({@link ClusterMark#firstTerm}). It has no effect on voters that have a term.
     */
    void beginIn(long term) {
        firstTerm = term;
    }

    /** Creates a new voter of a cluster without a keyspace map. Only tests have such clusters. */
    void start(Voter voter) throws IOException {
        if (map != null) {
            throw new IllegalArgumentException("The first voters of a keyspace map are founded");
        }
        add(voter, StartupOption.FORMAT, Request.RECOVER);
    }

    /**
     * The operator's request to found the range: this node gets its first voter, which starts by itself once the
     * voters of all three nodes have agreed on each other (ADR 0014 decision 4). It is one action and never a standing
     * setting, because a node with a lost disk must not found its range a second time. A process that stops meanwhile goes
     * on with {@link #recover}.
     */
    void found(Voter voter) throws IOException {
        if (map == null) {
            throw new IllegalArgumentException("Only a range of a keyspace map is founded");
        }
        requireNeverGoneOn(voter);
        add(voter, StartupOption.RECOVER, Request.FOUND);
    }

    /**
     * A range whose voters were all replaced may have none of its first ones left. The others then know where it is. A
     * node that does not answer is no reason to refuse: the three first voters each ask.
     */
    private void requireNeverGoneOn(Voter voter) throws IOException {
        places.requireReadable(voter.group().getGroupId().getUuid());
        introduceFirst(voter);
        try {
            places.exchange();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new java.io.InterruptedIOException("Interrupted while asking whether the range exists");
        }
        var newest = places.newest(voter.group().getGroupId().getUuid());
        if (newest != null) {
            throw new StorageErrors.CheckFailed("The range " + newest.rangeId() + " exists and has gone on in the group "
                    + newest.number() + " with voters on " + newest.membership().voters().keySet()
                    + ", so it is not founded again");
        }
    }

    /** The nodes of the first voters. */
    private void introduceFirst(Voter voter) {
        voter.group().getPeers().forEach(peer -> places.introduce(java.util.Map.of(peer.getId().toString(),
                peer.getAddress())));
    }

    /**
     * The operator's request for a voter that is to replace another one: it only draws its ID, which is returned, and
     * serves once a step to a next group of the range names it (ADR 0014 decision 3). The node need not be one of the
     * keyspace map. A process that stops meanwhile goes on with {@link #recover}.
     */
    ByteString prepare(Voter voter) throws IOException {
        if (map == null) {
            throw new IllegalArgumentException("Only a range of a keyspace map gets another voter");
        }
        var present = slots.get(voter.group().getGroupId());
        var waiting = present == null || !present.voter.directory().equals(voter.directory()) ? null : present.waiting();
        if (waiting != null) {
            // The request is repeated.
            return waiting;
        }
        add(voter, StartupOption.RECOVER, Request.PREPARE);
        return slots.get(voter.group().getGroupId()).range.held().voterId();
    }

    /**
     * The operator's request that a voter which waits to be named copies the state of its range in advance, from a voter
     * that stays when the one on node {@code gone} is replaced (ADR 0014 decision 6). The range goes on meanwhile. Asking
     * again brings the copy up to date, which costs only the files that are new. It goes on in the background until
     * {@link #copyOf} says that it ended; one that runs already is left alone.
     */
    void copyInAdvance(RaftGroupId range, String gone) throws IOException {
        requireVoter(range).copyInAdvance(java.util.Set.of(gone));
    }

    /** What a voter has copied in advance, whether it copies now, and why the last try failed. */
    CopyStatus copyOf(RaftGroupId range) {
        return requireVoter(range).copyStatus();
    }

    /** A copy that is older than this is brought up to date before the step, so that little is left after it. */
    volatile Duration copyIsOld = Duration.ofMinutes(1);
    /** So often at most, or a range that changes fast would never be replaced. */
    private static final int COPIES = 4;
    private static final Duration COPY_IS_TOLD = Duration.ofSeconds(5);
    private static final Duration END_DEADLINE = Duration.ofSeconds(40);
    /** The answer waits for no read, but may wait for a publication that ends. */
    private static final Duration IMAGE_DEADLINE = Duration.ofSeconds(5);
    /** For each of the two questions that are asked while clients wait. */
    private static final Duration QUIET_DEADLINE = Duration.ofSeconds(1);

    /**
     * The operator's command that gives the range another voter, on this node, in the place of the one on node
     * {@code gone} (ADR 0014 decision 7). {@code group} is the Raft group that the range has now, as the operator knows it.
     * It prepares the voter, copies the state, lets the leader end the group and returns once the new voter serves.
     *
     * <p>The command can be repeated after any failure, a stop of this process included, and goes on where it was. If the
     * replacement has happened, it says so. {@link Replacement.Refused} says that the range changed otherwise or that the
     * replacement is not possible, {@link Replacement.Unfinished} that {@code limit} ended first.
     *
     * <p>That it has happened means: the group that follows {@code group} has a voter on this node and none on
     * {@code gone}, or this one is {@code gone} itself. It does not mean that the one took the place of the other: the
     * step does not say so.
     *
     * @param voter as for {@link #prepare}
     * @return the step to the newest group of the range, which names the voter
     */
    Succession replace(Voter voter, java.util.UUID group, String gone, Duration limit)
            throws IOException, InterruptedException {
        long until = System.nanoTime() + limit.toNanos();
        return replace(voter, group, gone, () -> System.nanoTime() - until >= 0);
    }

    Succession replace(Voter voter, java.util.UUID group, String gone, java.util.function.BooleanSupplier late)
            throws IOException, InterruptedException {
        return replace(voter, group, gone, late, text -> {});
    }

    /**
     * @param late whether the limit has ended, which stays so
     * @param say hears what the command waits for whenever that changes, and how far a copy is
     */
    Succession replace(Voter voter, java.util.UUID group, String gone, java.util.function.BooleanSupplier late,
            java.util.function.Consumer<String> say) throws IOException, InterruptedException {
        if (map == null || voter.ownership() == null) {
            throw new IllegalArgumentException("Only a range of a keyspace map gets another voter");
        }
        java.util.function.BooleanSupplier over = () -> closed || late.getAsBoolean();
        var change = new Change(voter, group, gone, over, say);
        try (var turn = change.takeTurn()) {
            while (turn != null && !over.getAsBoolean()) {
                var done = change.goOn();
                if (done != null) {
                    return done;
                }
                change.tell();
                Thread.sleep(ASK_INTERVAL.toMillis());
            }
        }
        throw new Replacement.Unfinished(change.obstacle + ". The same command goes on from here", change.cause);
    }

    /** What one run of {@link #replace} knows. All of it can be found out again. */
    private final class Change {
        private final Voter voter;
        private final java.util.UUID rangeId;
        private final java.util.UUID group;
        private final String gone;
        private final java.util.function.BooleanSupplier over;
        /** When the copy that is here was begun, or null without one of the group that the range has now. */
        private Long copiedAt;
        /** Without a change it still takes as long as reading the state. A large one would be copied without an end. */
        private long copyTook;
        /** Why the newest group that was found may not be the one that the range has now, or null. */
        private String notKnown;
        private String obstacle = "Another voter of this node is being replaced or replaces one";
        private Throwable cause;

        private final java.util.function.Consumer<String> say;
        private String told;
        private long toldAt;

        Change(Voter voter, java.util.UUID group, String gone, java.util.function.BooleanSupplier over,
                java.util.function.Consumer<String> say) {
            this.say = say;
            this.voter = voter;
            this.rangeId = voter.group().getGroupId().getUuid();
            this.group = group;
            this.gone = gone;
            this.over = over;
        }

        Turns.Turn takeTurn() throws InterruptedException {
            var free = limits.replacements().tryTake();
            if (free != null) {
                return free;
            }
            tell();
            return limits.replacements().take(over);
        }

        /** Tells what there is to wait for, if that is new. Reasons that take turns are told once in a while. */
        void tell() {
            tell(cause == null || obstacle.contains(String.valueOf(cause.getMessage())) ? obstacle
                    : obstacle + ": " + cause.getMessage(), Duration.ofSeconds(2));
        }

        private void tell(String text, Duration pause) {
            if (!text.equals(told) && (told == null || System.nanoTime() - toldAt >= pause.toNanos())) {
                told = text;
                toldAt = System.nanoTime();
                say.accept(text);
            }
        }

        /** One try. Returns the step once all is done, and null if there is something to wait for. */
        Succession goOn() throws IOException, InterruptedException {
            var slot = slots.get(voter.group().getGroupId());
            var held = slot == null || slot.range == null ? null : slot.range.held();
            var newest = newest(slot);
            if (newest == null && obstacle != null) {
                return null;
            }
            var members = newest == null ? map.range(rangeId).voters()
                    : List.copyOf(newest.membership().voters().keySet());
            var current = newest == null ? rangeId : newest.successor();
            boolean named = held != null && newest != null
                    && held.voterId().equals(newest.membership().voters().get(id()));
            if (named && newest.ended().equals(group) && (gone.equals(id()) || !members.contains(gone))) {
                slot.range.hear(newest);
                if (held.number() >= newest.number() && slot.status().state() == State.SERVING) {
                    return newest;
                }
                return waits("The voter is named, and does not serve in the group " + newest.number() + " yet",
                        slot.status().failure());
            }
            if (!current.equals(group) && notKnown != null) {
                // Those that answer may only be behind.
                return waits("The range " + rangeId + " may be in a later group than " + current + ". " + notKnown, null);
            }
            if (!current.equals(group)) {
                throw new Replacement.Refused("The range " + rangeId + " is in the group " + current + " now, with voters on "
                        + members + ", and not in " + group);
            }
            if (slot != null && slot.range != null && slot.range.staysDown() != null) {
                throw new Replacement.Refused("This node has the voter of the range that was stopped. " + slot.range.staysDown()
                        + " Before the node gets another voter, delete this one or move its directory away");
            }
            boolean founded = held != null && newest == null && held.number() == 1;
            if (!members.contains(gone) || named || founded || members.contains(id()) && !gone.equals(id())) {
                throw new Replacement.Refused("The group " + group + " has voters on " + members + ", so the one on " + gone
                        + " cannot be replaced by one on " + id());
            }
            // The leader asks the voters that stay whether they know this node. All have to reach each other.
            var unknown = members.stream().filter(node -> peers.namesPeers() && !node.equals(gone) && !node.equals(id())
                    && !NodePlaces.PROCESS.knows(node)).toList();
            if (!unknown.isEmpty()) {
                throw new Replacement.Refused("The configuration of this node does not say where " + unknown
                        + " are, which have voters of the range that stay");
            }
            if (slot == null) {
                try {
                    prepare(voter);
                } catch (StorageSpace.VolumeTooSmall | VolumeCheck.UnsafeVolume | NoPlace refused) {
                    throw new Replacement.Refused(refused.getMessage());
                }
                return waits("The voter was prepared", null);
            }
            if (newest != null) {
                slot.range.hear(newest);
            }
            slot.requirePlace();
            boolean copies = copiedAt == null || System.nanoTime() - copiedAt >= Math.max(copyIsOld.toNanos(), 2 * copyTook);
            var here = slot.status().state();
            if (copies && (here != State.PREPARED && here != State.ENDED || slot.range == null || slot.range.held() == null)) {
                return waits("The voter on this node is " + here, slot.status().failure());
            }
            // The copy comes from a voter that stays. If their images are damaged, one of them needs a whole one first. And
            // an I/O error stops a voter that gives a copy (ADR 0007), but not one that reads its image for this question.
            if (copies && !askLeader(slot, newest, null)) {
                return null;
            }
            // It also asks again whether there is room for it. The voters that stay may have been waited for long.
            if (copies && !copy(slot, newest)) {
                return null;
            }
            if (askLeader(slot, newest, group)) {
                waits("The group " + group + " has ended", null);
            }
            return null;
        }

        private Succession waits(String why, Throwable failure) {
            obstacle = why;
            cause = failure;
            return null;
        }

        /** The step to the newest group that anybody knows, or null for the first one. Without an answer it waits. */
        private Succession newest(Slot slot) throws InterruptedException {
            var addresses = new java.util.TreeSet<String>();
            var steps = new ArrayList<Succession>();
            voter.group().getPeers().forEach(peer -> addresses.add(peer.getAddress()));
            if (slot != null && slot.range != null) {
                steps.addAll(slot.range.heard());
                var own = slot.range.newest();
                if (own != null) {
                    steps.add(own);
                }
                steps.forEach(step -> step.voters().forEach(other -> addresses.add(other.address())));
            }
            var elsewhere = places.newest(rangeId);
            if (elsewhere != null) {
                steps.add(elsewhere);
                elsewhere.voters().forEach(other -> addresses.add(other.address()));
            }
            addresses.remove(address());
            var asked = newestGroups.ask(voter.ownership(), voter.incarnation(), addresses);
            var answers = NewestGroup.answers(asked);
            obstacle = null;
            if (answers.isEmpty()) {
                // None of the first voters may be left. Their nodes know where the range went, and the next round asks there.
                introduceFirst(voter);
                places.exchange();
                return waits("No node says which group the range " + rangeId + " has now", null);
            }
            for (var answer : answers.values()) {
                for (var step : new Succession[] {answer.newest(), answer.begun()}) {
                    if (step != null) {
                        steps.add(step);
                    }
                }
            }
            var newest = steps.stream().max(java.util.Comparator.comparingLong(Succession::number)).orElse(null);
            // Whether the range went beyond the named group is certain once a step says so.
            var held = slot == null || slot.range == null ? null : slot.range.held();
            notKnown = steps.stream().anyMatch(step -> step.ended().equals(group)) ? null
                    : unheard(newest == null ? voter.group() : newest.group(), held != null && held.number() > 0, asked,
                            answers);
            if (newest != null) {
                // The next try also asks the voters that it names.
                places.learn(newest);
            }
            return newest;
        }

        /** What the voters said when all of them were asked last. The limit may end before the next round is over. */
        private java.util.Map<String, String> said = java.util.Map.of();

        /** The voters that stay and did not say lately whether their image is whole. */
        private java.util.Set<String> silent = java.util.Set.of();

        /** Whether the copy in advance is here and as fresh as it can get. */
        private boolean copy(Slot slot, Succession newest) throws IOException, InterruptedException {
            var state = slot.status().state();
            if (state != State.PREPARED && state != State.ENDED) {
                waits("The voter on this node is " + state, slot.status().failure());
                return false;
            }
            var notFrom = new java.util.HashSet<>(silent);
            notFrom.add(gone);
            // A copy that is there is brought up to date once: the leader is asked again soon.
            int rounds = copyTook == 0 ? COPIES : 1;
            copiedAt = null;
            long started = 0;
            for (int round = 0; round < rounds; round++) {
                started = System.nanoTime();
                slot.copyInAdvance(notFrom);
                while (slot.copyStatus().running()) {
                    if (over.getAsBoolean()) {
                        waits("The state is being copied, which goes on", null);
                        return false;
                    }
                    var progress = slot.copyProgress();
                    // What is small arrives before anybody has read how far it is.
                    if (progress.expected() >= 1 << 20) {
                        tell("The state is being copied: " + (progress.arrived() >> 20) + " of "
                                + (progress.expected() >> 20) + " MiB", COPY_IS_TOLD);
                    }
                    Thread.sleep(50);
                }
                var status = slot.copyStatus();
                if (status.failure() instanceof VolumeCheck.UnsafeVolume unsafe) {
                    throw new Replacement.Refused(unsafe.getMessage());
                }
                if (status.failure() != null) {
                    if (status.failure() instanceof StorageSpace.SpaceLow || java.util.Arrays.stream(status.failure()
                            .getSuppressed()).anyMatch(StorageSpace.SpaceLow.class::isInstance)) {
                        throw new Replacement.Refused("This node has no room for the state of the range " + rangeId);
                    }
                    waits("The state could not be copied", status.failure());
                    return false;
                }
                copyTook = System.nanoTime() - started;
                if (copyTook < copyIsOld.toNanos()) {
                    break;
                }
            }
            if (slot.copyStatus().copied() == null
                    || slot.copyStatus().copied().number() != (newest == null ? 1 : newest.number())) {
                waits("The copy is one of an earlier group", null);
                return false;
            }
            var progress = slot.copyProgress();
            if (progress.arrived() >= 1 << 20) {
                tell("The state was copied: " + (progress.arrived() >> 20) + " MiB arrived", Duration.ZERO);
            }
            copiedAt = started;
            return true;
        }

        /**
         * Asks the leader to end the group, or without a copy to look after the images. It asks one voter after the
         * other, because only the leader does it. Returns whether one did, and otherwise says what there is to wait for.
         */
        private boolean askLeader(Slot slot, Succession newest, java.util.UUID copied) throws IOException {
            var wish = new Replacement.Wish(group, gone, id(), slot.range.held().voterId(), address(), copied);
            var reasons = new java.util.LinkedHashMap<String, String>();
            var peers = newest == null ? voter.group() : newest.group();
            Throwable last = null;
            boolean all = true;
            for (var peer : peers.getPeers()) {
                if (peer.getId().equals(localId)) {
                    continue;
                }
                if (over.getAsBoolean()) {
                    all = false;
                    break;
                }
                try {
                    var done = Replacement.end(peer.getAddress(), voter.ownership(), voter.incarnation(), wish,
                            END_DEADLINE);
                    silent = done.silent();
                    if (done.step() != null) {
                        // Whether it names this voter is seen in the next round, as after an answer that was lost.
                        slot.range.hear(done.step());
                    }
                    return true;
                } catch (Replacement.Refused refused) {
                    throw refused;
                } catch (IOException failed) {
                    reasons.put(peer.getId().toString(), failed.getMessage());
                    last = failed;
                }
            }
            if (all) {
                said = reasons;
            } else {
                // Whoever was not asked again may be the leader, which says what there is to do.
                said.forEach(reasons::putIfAbsent);
            }
            waits(reasons.isEmpty() ? "The voters of the group " + group + " were not asked yet"
                    : "No voter of the group " + group + " could end it: " + reasons, last);
            return false;
        }
    }

    /** Where the other nodes reach this one. */
    private String address() {
        return peers.namesPeers() ? NodePlaces.address(id()) : "127.0.0.1:" + peerPort;
    }

    /** {@code copied} is null before the first copy is whole, and {@code failure} after a success. */
    record CopyStatus(boolean running, RangeDirectory.Copy copied, Throwable failure) {}

    /**
     * The operator's request to delete a voter of this node with all that it has (ADR 0014 decision 8): one that has
     * ended, or one that was prepared and is not wanted. Nothing else deletes them. It is refused while the range may
     * need the voter. What the node knows of the range's newest group stays ({@link RangePlaces#writeDown}). After a
     * stop the same request goes on, and {@link #recover} refuses until then.
     */
    void delete(Voter voter) throws IOException, InterruptedException {
        if (map == null || voter.ownership() == null) {
            throw new IllegalArgumentException("Only a voter of a range of a keyspace map is deleted");
        }
        // Not while a command of this node may have it named.
        try (var turn = limits.replacements().take(() -> true)) {
            if (turn == null) {
                throw new StorageErrors.CheckFailed("A voter of this node is being replaced or replaces one. Try again.");
            }
            var slot = slots.get(voter.group().getGroupId());
            if (slot == null) {
                if (!RangeDirectory.finishDeletion(voter.directory(), localId, voter.group(), voter.incarnation(),
                        voter.ownership(), foundingHook)) {
                    deleteUnopened(voter);
                }
                return;
            }
            if (slot.range == null || !slot.voter.directory().equals(voter.directory())) {
                throw new IllegalArgumentException("The voter's directory is " + slot.voter.directory());
            }
            slot.delete();
        }
    }

    /**
     * Deletes a voter that did not start, for example because files of its group are damaged. The same has to hold as for
     * one that runs. Otherwise everything stays as it was.
     */
    private void deleteUnopened(Voter voter) throws IOException, InterruptedException {
        if (!java.nio.file.Files.exists(voter.directory().resolve(RangeDirectory.RECORD))) {
            try (var left = java.nio.file.Files.exists(voter.directory()) ? java.nio.file.Files.list(voter.directory()) : null) {
                if (left != null && left.anyMatch(file -> !file.endsWith(RangeDirectory.LOCK_FILE))) {
                    throw new StorageErrors.CheckFailed("The voter is kept: its directory " + voter.directory()
                            + " is not empty, and the record of the groups that it was in is missing");
                }
            }
            throw new IllegalArgumentException("The node has no voter of the range "
                    + voter.group().getGroupId().getUuid());
        }
        introduceFirst(voter);
        var slot = new Slot(voter, true);
        synchronized (this) {
            if (closed) {
                throw new StorageErrors.Inactive("The host is closed");
            }
            if (slots.putIfAbsent(slot.groupId(), slot) != null) {
                throw new StorageErrors.Inactive("The voter of " + slot.groupId() + " is being opened. Try again.");
            }
        }
        try {
            slot.openToDelete();
            slot.delete();
        } finally {
            slot.leftUnopened();
        }
    }

    /**
     * Stops and deletes the first voter of this node with all that it has, also if it has begun: the founding of the cluster
     * that made it is thrown away (ADR 0015 decision 6). Only {@link ClusterMark#discard} may lead here, because it makes
     * sure that no node has served a client. A node without such a voter has nothing to do. A call that failed or was cut
     * short is repeated.
     */
    void throwAwayFounding(Voter voter) throws IOException, InterruptedException {
        if (map == null || voter.ownership() == null) {
            throw new IllegalArgumentException("Only the founding of a range of a keyspace map is thrown away");
        }
        synchronized (givingUp) {
            var slot = slots.get(voter.group().getGroupId());
            if (slot != null) {
                if (!slot.voter.directory().equals(voter.directory())) {
                    throw new IllegalArgumentException("The voter's directory is " + slot.voter.directory());
                }
                var held = slot.range == null ? null : slot.range.held();
                if (held != null && held.number() != 1) {
                    throw new StorageErrors.CheckFailed("The voter of " + slot.groupId()
                            + " is not one of the first ones, so no founding made it");
                }
                slot.throwAway();
            }
            try {
                RangeDirectory.throwAway(voter.directory(), localId, voter.group(), voter.incarnation(), voter.ownership(),
                        foundingHook);
            } catch (IOException | RuntimeException failed) {
                if (StorageErrors.isIoError(failed)) {
                    processStop.stop("The voter of " + voter.group().getGroupId() + " could not be deleted", failed);
                }
                throw failed;
            }
        }
    }

    private Slot requireVoter(RaftGroupId range) {
        var slot = slots.get(range);
        if (slot == null) {
            throw new IllegalArgumentException("The node has no voter of the range " + range);
        }
        return slot;
    }

    /**
     * Tells the node which voters this process start will recover, before the first one starts. Those that serve then
     * leave the room free that the others need to replay their logs. A voter without the room for now is recovered in the
     * background, after others, and {@link #recover} returns before it serves.
     */
    void announce(java.util.Collection<Voter> voters) throws IOException {
        for (var voter : voters) {
            limits.restarts().announce(voter.group().getGroupId(), RatisPointNode.logsIn(voter.directory()));
        }
    }

    /**
     * Recovers a voter from its directory, as a process start does. A founding that was under way goes on. Without a
     * voter here it fails: a node never gets one by itself.
     */
    void recover(Voter voter) throws IOException {
        add(voter, StartupOption.RECOVER, Request.RECOVER);
    }

    /**
     * Gives up the first voter of this node if it has not begun, and removes what it had. Then the founding can be asked
     * for again. The voters of the other nodes see another voter from then on. The voter need not have been opened, so
     * this also works if it does not fit the node's keyspace map any more.
     *
     * <p>Once the voter has fixed the first voters, another one may have begun with it, and for that one it is lost then.
     * So this refuses if another one has, or if one does not answer, unless the operator {@code insist}s. It never gives
     * up a voter that has begun.
     */
    void abandonFounding(Voter voter, boolean insist) throws IOException {
        if (map == null || voter.ownership() == null) {
            throw new IllegalArgumentException("Only the founding of a range of a keyspace map is given up");
        }
        synchronized (givingUp) {
            var fresh = new Slot(voter, true);
            Slot slot;
            synchronized (this) {
                if (closed) {
                    throw new StorageErrors.Inactive("The host is closed");
                }
                // Keeps the place, so that nobody opens the voter meanwhile and a close of the host waits.
                slot = slots.putIfAbsent(fresh.groupId(), fresh);
            }
            if (slot != null && !slot.voter.directory().equals(voter.directory())) {
                throw new IllegalArgumentException("The voter's directory is " + slot.voter.directory());
            }
            boolean founding = false;
            try {
                if (slot == null) {
                    slot = fresh;
                    slot.range = RangeDirectory.openToAbandon(voter.directory(), localId, voter.group(),
                            voter.incarnation(), voter.ownership(), foundingHook);
                } else {
                    slot.giveUp();
                    founding = slot.stopFounding();
                    if (Thread.interrupted()) {
                        // Not later: it would cut the first write of the directory short.
                        throw new InterruptedException();
                    }
                }
                var range = slot.range;
                if (range == null) {
                    throw new StorageErrors.Inactive("The voter could not be opened. Try again.");
                }
                range.requireNotBegun();
                if (!insist) {
                    try (var others = new Founding(localId, range, voter.group(), FOUNDING_DEADLINE)) {
                        String objection = others.objection();
                        if (objection != null) {
                            throw new StorageErrors.CheckFailed("The voter of " + slot.groupId() + " is kept: "
                                    + objection + " The operator can insist.");
                        }
                    }
                }
                range.abandon();
                slot.givenUp();
            } catch (IOException | InterruptedException | RuntimeException | Error failed) {
                if (StorageErrors.isIoError(failed)) {
                    processStop.stop("The founding of " + voter.group().getGroupId() + " could not be given up", failed);
                }
                if (slot != null) {
                    slot.kept();
                }
                if (slot == null) {
                    fresh.givenUp();
                } else if (slot == fresh || slot.range != null && slot.range.held() == null) {
                    // Nothing goes on here. If something is left, the next call starts from the directory.
                    slot.givenUp();
                } else if (founding) {
                    slot.startFounding();
                }
                if (failed instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    throw new StorageErrors.Inactive("Interrupted while giving up a founding");
                }
                switch (failed) {
                    case IOException storage -> throw storage;
                    case RuntimeException unexpected -> throw unexpected;
                    case Error error -> throw error;
                    default -> throw new AssertionError(failed);
                }
            }
        }
    }

    private static final class NoPlace extends IllegalStateException {
        NoPlace(String message) {
            super(message);
        }
    }

    /** What is asked for when a voter is added. */
    private enum Request { RECOVER, FOUND, PREPARE }

    private void add(Voter voter, StartupOption option, Request request) throws IOException {
        var expected = map == null ? null : Ownership.of(map, voter.group().getGroupId().getUuid());
        if (!Objects.equals(expected, voter.ownership())) {
            throw new IllegalArgumentException("The voter's range is not the one of this node's keyspace map");
        }
        if (map != null && !voter.incarnation().equals(map.incarnation())) {
            throw new IllegalArgumentException("The voter's cluster incarnation is not the one of the keyspace map");
        }
        if (map != null) {
            // Two disjoint sets of voters for one group would both have a majority.
            var peers = voter.group().getPeers().stream().map(peer -> peer.getId().toString()).sorted().toList();
            var voters = map.range(voter.group().getGroupId().getUuid()).voters();
            // A later voter need not be one of the first ones. Then its directory says that it was prepared.
            if (!peers.equals(voters) || request == Request.FOUND && !voters.contains(id())) {
                throw new IllegalArgumentException("The keyspace map gives the group voters on " + voters
                        + ", and node " + id() + " was told to hold one of " + peers);
            }
        }
        if (map != null) {
            introduceFirst(voter);
        }
        var slot = new Slot(voter, false);
        synchronized (this) {
            if (closed) {
                throw new StorageErrors.Inactive("The host is closed");
            }
            var present = slots.get(slot.groupId());
            if (present != null) {
                throw new IllegalStateException(present.onlyToGiveUp
                        ? "The founding of the group " + slot.groupId() + " is being given up here"
                        : "The group " + slot.groupId() + " already has a voter here");
            }
            // A voter that the range went on without may not know so yet after a restart, so what is here already is
            // not refused. Only new voters are.
            if ((map == null || request != Request.RECOVER)
                    && slots.values().stream().filter(Slot::counts).count() >= limits.voters()) {
                throw new NoPlace("The host was opened for " + limits.voters() + " voters and has them");
            }
            slots.put(slot.groupId(), slot);
            if (map != null && watch == null) {
                watch = Thread.ofPlatform().daemon().name("hisardb-newest-groups").start(this::watchNewestGroups);
            }
        }
        try {
            if (map == null || slot.openRange(request)) {
                slot.launchOrFollow(option);
            }
        } catch (IOException | RuntimeException | Error failure) {
            // First: a close of the host may wait for the next line.
            slot.notReleased = failure instanceof RatisPointNode.NotReleased;
            slot.neverStarted();
            limits.restarts().ended(slot.groupId());
            if (request != Request.RECOVER) {
                limits.restarts().forget(slot.groupId());
            }
            if (slot.notReleased) {
                processStop.stop("A voter failed to start and could not be released", failure);
            } else {
                slot.releaseRange(failure);
                slots.remove(slot.groupId(), slot);
            }
            throw failure;
        }
    }

    /** Asks, for the voters that may have missed the end of their group, where their range went on. */
    private void watchNewestGroups() {
        try {
            boolean crowded = false;
            for (int round = 0; !closed; round++) {
                var asked = new java.util.LinkedHashMap<Slot, NewestGroup.Asked>();
                for (var slot : slots.values()) {
                    slot.forgetMark();
                    if (slot.asksForNewest(round % roundsForEnded == 0)) {
                        asked.put(slot, slot.ask());
                    }
                }
                for (var question : asked.entrySet()) {
                    question.getKey().hear(NewestGroup.answers(question.getValue()));
                }
                if (!crowded && round % roundsForEnded == 1) {
                    long voters = slots.values().stream().filter(Slot::counts).count();
                    crowded = voters > limits.voters();
                    if (crowded) {
                        LOG.log(System.Logger.Level.WARNING, "The node has " + voters + " voters and was opened for "
                                + limits.voters() + ", so together they may use more memory than planned. Raise "
                                + VOTERS_KEY);
                    }
                }
                Thread.sleep(ASK_INTERVAL.toMillis());
            }
        } catch (InterruptedException closing) {
            // The host is closing.
        } catch (Throwable failed) {
            processStop.stop("The node cannot ask for the newest groups of its ranges any more", failed);
        }
    }

    /**
     * Why it is not known what a range has now, or null. {@code newest} is the newest group that was found. Two voters of
     * it have to say so, because one alone may not know that it has ended. A node that lost its disk and only has a new
     * voter that waits to be named knows nothing, so it does not count. {@code own} says whether the voter of this node
     * counts if it is one of them.
     */
    private String unheard(RaftGroup newest, boolean own, NewestGroup.Asked asked,
            java.util.Map<String, NewestGroup.Answer> answers) {
        var silent = new java.util.TreeMap<String, String>();
        int heard = 0;
        for (var peer : newest.getPeers()) {
            if (peer.getId().equals(localId)) {
                heard += own ? 1 : 0;
                continue;
            }
            var answer = answers.get(peer.getAddress());
            if (answer != null && answer.group() > 0) {
                heard++;
            } else {
                silent.put(peer.getId().toString(), answer != null ? "in no group"
                        : PeerChannels.failure(asked.answers().get(peer.getAddress())));
            }
        }
        return heard >= 2 ? null
                : "Fewer than two voters of the newest group say what the range has now. Not heard: " + silent + ".";
    }

    /** The instance of a group that serves now, or empty while the group has none. */
    Optional<RatisPointNode> node(RaftGroupId group) {
        var slot = slots.get(group);
        return slot == null ? Optional.empty() : Optional.ofNullable(slot.node());
    }

    Status status(RaftGroupId group) {
        return Objects.requireNonNull(slots.get(group), "no voter of this group").status();
    }

    /** Starts the client endpoint for all groups of this node on a loopback port. The caller stops it. */
    Server serveLoopback(Clock clock, ServerInterceptor... interceptors) throws IOException {
        if (map == null) {
            throw new IllegalStateException("Without a keyspace map no key says which group holds it");
        }
        return HostRpcService.startLoopback(this, map, clock, scanPageLimit, scanRpc, interceptors);
    }

    /**
     * As {@link #serveLoopback}, at the given address.
     *
     * @param identity what clients have to prove, or null, which is only for loopback
     * @param limit counts the connections of clients
     */
    Server serve(Clock clock, java.net.InetSocketAddress at, ClientIdentity identity, ConnectionLimit limit)
            throws IOException {
        return PointRpcService.start(new HostRpcService(this, Objects.requireNonNull(map, "map"), clock, scanPageLimit,
                scanRpc).services(), at, identity, limit);
    }

    /** How many voters are here, whatever their state is. */
    int size() {
        return slots.size();
    }

    /**
     * Begins an orderly stop of the node: from now on no other voter hands a leadership to one of this node, and those
     * that they have go to other voters. Returns how many are left at the end of {@code limit}.
     */
    int leave(Duration limit) throws InterruptedException {
        limits.leave();
        long until = System.nanoTime() + limit.toNanos();
        var waiting = new java.util.concurrent.ConcurrentLinkedQueue<>(slots.values());
        var left = new java.util.concurrent.atomic.AtomicInteger();
        var threads = new ArrayList<Thread>();
        for (int i = 0; i < Math.min(LEAVE_AT_ONCE, slots.size()); i++) {
            threads.add(Thread.ofPlatform().daemon().name("hisardb-leave-" + i).start(() -> {
                for (var slot = waiting.poll(); slot != null; slot = waiting.poll()) {
                    if (!slot.leave(until)) {
                        left.incrementAndGet();
                    }
                }
            }));
        }
        for (var thread : threads) {
            // One that hangs, on its disk for example, ends with the process.
            thread.join(Duration.ofNanos(Math.max(1, until - System.nanoTime() + LEAVE_GRACE.toNanos())));
        }
        return left.get() + waiting.size() + (int) threads.stream().filter(Thread::isAlive).count();
    }

    private static final int LEAVE_AT_ONCE = 8;
    private static final Duration LEAVE_GRACE = Duration.ofSeconds(2);

    /** The ID of this node. */
    String id() {
        return localId.toString();
    }

    Optional<RatisPointNode> node(UUID group) {
        return node(RaftGroupId.valueOf(group));
    }

    ProcessLimits limits() {
        return limits;
    }

    /** Test hook. */
    void onStep(Hook hook) {
        this.hook = Objects.requireNonNull(hook, "hook");
    }

    /** Test seam: runs at the durable steps of the foundings that start from now on. */
    void onFounding(RangeDirectory.Hook hook) {
        this.foundingHook = Objects.requireNonNull(hook, "hook");
    }

    /** Test seam: voters do not go on in the next group, as if none of them had got that far. Set before they are added. */
    void stayInEndedGroups() {
        this.staysInEndedGroups = true;
    }

    /** Closes every voter in order, then the peer endpoint. A recovery under way ends first. */
    @Override
    public void close() throws IOException {
        final boolean first;
        try {
            first = closeVoters(1);
        } catch (IOException | RuntimeException failure) {
            // A store may still be open, so the memory it uses stays.
            try (peers) {
                throw failure;
            }
        }
        if (first) {
            peers.close();
            limits.close();
        }
    }

    /**
     * Closes every voter, up to {@code atOnce} at a time, and nothing else. The process can end after that: the peer
     * endpoint would only wait for the streams of the other nodes. Returns false if the host is closed already.
     */
    boolean closeVoters(int atOnce) throws IOException {
        List<Slot> ending;
        synchronized (this) {
            if (closed) {
                return false;
            }
            closed = true;
            ending = new ArrayList<>(slots.values());
            if (watch != null) {
                watch.interrupt();
            }
        }
        if (newestGroups != null) {
            newestGroups.close();
            places.close();
        }
        if (collections != null) {
            collections.close();
        }
        if (snapshots != null && snapshots.get() != null) {
            snapshots.get().close();
        }
        var failures = new java.util.concurrent.ConcurrentLinkedQueue<Throwable>();
        var waiting = new java.util.concurrent.ConcurrentLinkedQueue<>(ending);
        Runnable closing = () -> {
            for (var slot = waiting.poll(); slot != null; slot = waiting.poll()) {
                try {
                    slot.close();
                } catch (IOException | RuntimeException failed) {
                    failures.add(failed);
                }
            }
        };
        var others = new ArrayList<Thread>();
        for (int i = 1; i < Math.min(atOnce, ending.size()); i++) {
            others.add(Thread.ofPlatform().daemon().name("hisardb-close-voters-" + i).start(closing));
        }
        closing.run();
        boolean interrupted = false;
        for (var other : others) {
            while (other.isAlive()) {
                try {
                    other.join();
                } catch (InterruptedException later) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (!failures.isEmpty()) {
            var failure = new IOException("A voter did not close", failures.poll());
            failures.forEach(failure::addSuppressed);
            throw failure;
        }
        return true;
    }

    /** One voter of this process and the instance it has now. Its monitor is never held across a wait for Ratis. */
    private final class Slot implements Replacement.Served {
        private final Voter voter;
        private final CheckpointBackoff pause = new CheckpointBackoff(CheckpointBackoff.INITIAL, CheckpointBackoff.MAX,
                System::nanoTime);
        private volatile State state = State.STARTING;
        private RatisPointNode node;
        private Instance current;
        private long servingSince;
        private long retirements;
        private long failedRecoveries;
        private Throwable failure;
        private Thread supervisor;
        /** What the node has of the range, for as long as the voter is here. Null without a keyspace map. */
        private volatile RangeDirectory range;
        private Founding.Served served;
        /** The founding thread has not finished with the founding yet. */
        private boolean founding;
        /** The founding thread should end, because the operator gives up the voter. */
        private boolean stopFounding;
        /** A thread is about to join a later group. */
        private volatile boolean following;
        /** The thread that copies a state in advance. */
        private Thread copier;
        private Throwable copyFailure;
        private volatile CheckpointFetcher.Progress copyProgress = new CheckpointFetcher.Progress();
        /** The step to a group that did not give this voter its state yet, once that was logged. */
        private Succession toldOf;
        /** The later groups whose state another node gave to this voter when it was asked last, the newest first. */
        private List<Succession> offers = List.of();
        /** Until the next try to fetch one of them, a rebuild for the old group goes on. */
        private final CheckpointBackoff offerPause = new CheckpointBackoff(REBUILD_UNDISTURBED, REBUILD_UNDISTURBED_MAX,
                System::nanoTime);
        /** The voter's own log holds the end, so its next start needs no other voter's state. */
        private boolean knowsEnd;
        /** The founding of the cluster is thrown away with this voter. From then on it is as if the host closed. */
        private volatile boolean thrownAway;
        /** The operator gives up the founding, so the voter joins nothing meanwhile. */
        private volatile boolean beingGivenUp;
        /** An instance could not be stopped, so nobody else may take the directory while the process lives. */
        private volatile boolean notReleased;
        /** No voter: it only keeps the place while a founding is given up. */
        private final boolean onlyToGiveUp;

        Slot(Voter voter, boolean onlyToGiveUp) {
            this.voter = Objects.requireNonNull(voter, "voter");
            this.onlyToGiveUp = onlyToGiveUp;
        }

        private boolean closed() {
            return closed || thrownAway;
        }

        private Path directory() {
            return range == null ? voter.directory() : range.groupDirectory();
        }

        /** Opens the range's directory. Returns whether the voter may start; otherwise its founding goes on. */
        boolean openRange(Request request) throws IOException {
            if (request != Request.RECOVER) {
                // Before anything is written, so that a refused new voter leaves nothing behind.
                RatisPointNode.requireRoomForNew(voter.directory(), peerPort, tuning, limits, groupId());
            } else {
                // A voter that waits to be named, or whose founding goes on, starts no instance that would look.
                RatisPointNode.requireSafeVolume(voter.directory(), peerPort, tuning, limits);
            }
            RangeDirectory opened = switch (request) {
                case FOUND -> RangeDirectory.found(voter.directory(), localId, voter.group(), voter.incarnation(),
                        voter.ownership(), foundingHook);
                case PREPARE -> RangeDirectory.prepareToBeNamed(voter.directory(), localId, voter.group(),
                        voter.incarnation(), voter.ownership(), foundingHook);
                case RECOVER -> RangeDirectory.open(voter.directory(), localId, voter.group(), voter.incarnation(),
                        voter.ownership(), foundingHook);
            };
            range = opened;
            served = new Founding.Served(opened, voter.group(), voter.allowPeerMessage(), this);
            ranges.put(rangeKey(), served);
            if (staysDown()) {
                return false;
            }
            if (opened.held().begun()) {
                finishStep();
                return true;
            }
            if (opened.held().number() == 0) {
                synchronized (this) {
                    state = State.PREPARED;
                    notifyAll();
                }
            } else {
                startFounding();
            }
            return false;
        }

        /** Leaves the voter as it is if it must not start. It still says what it knows of the range, and hears more. */
        private boolean staysDown() {
            String reason = range == null ? null : range.staysDown();
            if (reason == null) {
                return false;
            }
            synchronized (this) {
                node = null;
                failure = new StorageErrors.CheckFailed(reason);
                state = closed() ? State.CLOSED : State.STOPPED;
                notifyAll();
            }
            limits.restarts().staysDown(groupId());
            LOG.log(System.Logger.Level.ERROR, "The voter of " + groupId() + " stays down. " + reason);
            return true;
        }

        /** A voter of a later version forgets what an earlier one met, once its own image holds that. */
        void forgetMark() throws IOException {
            final RatisPointNode serving;
            synchronized (this) {
                serving = state == State.SERVING ? node : null;
            }
            if (serving == null || range == null || range.mark() == null) {
                return;
            }
            var base = serving.machine().publishedBase();
            if (base.isPresent()) {
                try {
                    range.passed(serving.machine().membership().number(), base.get().getIndex());
                } catch (IOException failed) {
                    throw new IOException("Could not remove the mark of a voter that another version stopped", failed);
                }
            }
        }

        /** Whether the voter takes one of the places of this process. One that only keeps an old state does not. */
        synchronized boolean counts() {
            return !onlyToGiveUp && state != State.ENDED;
        }

        /** Whether other nodes may know a newer group than this voter does. */
        boolean asksForNewest(boolean alsoEnded) {
            final RatisPointNode serving;
            final boolean ended;
            synchronized (this) {
                ended = state == State.ENDED;
                if (closed() || staysInEndedGroups || onlyToGiveUp || range == null) {
                    return false;
                }
                switch (state) {
                    case STARTING, PREPARED, FOUNDING, RECOVERING, STOPPED -> {
                        return true;
                    }
                    case ENDED -> serving = null;
                    case SERVING -> serving = node;
                    default -> {
                        return false;
                    }
                }
            }
            if (ended) {
                // It may be named again by a command of its own node. The range waits for it then.
                return alsoEnded || isNamedAgain();
            }
            return serving != null && serving.leaderless();
        }

        private boolean isNamedAgain() {
            var held = range.held();
            var newest = range.newest();
            return held != null && newest != null && newest.number() > held.number()
                    && held.voterId().equals(newest.membership().voters().get(id()));
        }

        /** Asks every node that this voter knows of: the first ones, those of its group and those of later groups. */
        NewestGroup.Asked ask() {
            // All that this voter knew of may be gone, while another node of the map knows where the range is.
            var elsewhere = places.newest(groupId().getUuid());
            if (elsewhere != null) {
                range.hear(elsewhere);
            }
            var addresses = new java.util.TreeSet<String>();
            var known = new ArrayList<>(voter.group().getPeers());
            if (range.group() != null) {
                known.addAll(range.group().getPeers());
            }
            range.heard().forEach(step -> known.addAll(step.group().getPeers()));
            known.stream().filter(peer -> !peer.getId().equals(localId)).forEach(peer -> addresses.add(peer.getAddress()));
            return newestGroups.ask(range, addresses);
        }

        /**
         * Whether one of the {@code unaware} nodes answers and still needs this group. Those that do not are taken out: a
         * voter that has gone on already is not in it any more, so its commits are not known here.
         */
        private boolean waitsForOne(Succession step, java.util.Set<String> unaware) throws InterruptedException {
            var asked = step.voters().stream().filter(voter -> unaware.contains(voter.node())).toList();
            var answers = NewestGroup.answers(newestGroups.ask(range, asked.stream().map(Succession.Voter::address)
                    .toList()));
            boolean waits = false;
            for (var voter : asked) {
                var answer = answers.get(voter.address());
                if (answer != null && answer.isDoneBefore(step)) {
                    unaware.remove(voter.node());
                } else {
                    waits |= answer != null;
                }
            }
            return waits;
        }

        /** What the other nodes say about the range. */
        void hear(java.util.Map<String, NewestGroup.Answer> answers) {
            var opened = range;
            for (var answer : answers.values()) {
                for (var step : new Succession[] {answer.newest(), answer.begun()}) {
                    if (step != null) {
                        opened.hear(step);
                    }
                }
            }
            var held = opened.held();
            if (held == null) {
                return;
            }
            var found = opened.offers(answers.values());
            var newest = opened.newest();
            synchronized (this) {
                boolean newer = !found.isEmpty() && (offers.isEmpty()
                        || found.getFirst().number() > offers.getFirst().number());
                offers = found;
                if (closed()) {
                    return;
                }
                if (state == State.STARTING || state == State.RECOVERING) {
                    // Whoever starts it takes the step after that. A long pause before the next try ends for it.
                    if (state == State.RECOVERING && newer) {
                        pause.succeeded();
                        notifyAll();
                    }
                    return;
                }
                if (found.isEmpty() || state == State.STOPPED) {
                    if ((state == State.SERVING || state == State.STOPPED) && newest != null && newest.number() > held.number()
                            && !opened.goesOn(newest)) {
                        state = State.ENDED;
                        notifyAll();
                    }
                    return;
                }
                if (following || beingGivenUp || opened.staysDown() != null
                        || state != State.PREPARED && state != State.FOUNDING && state != State.SERVING && state != State.ENDED) {
                    return;
                }
                following = true;
            }
            Thread.ofPlatform().daemon().name("hisardb-voter-follows-" + groupId()).start(() -> follow(found));
        }

        /** Runs on a thread of its own until the voter serves in one of the groups that are offered, or keeps its state. */
        private void follow(List<Succession> offered) {
            RatisPointNode ending = null;
            Instance instance = null;
            try {
                if (status().state() == State.FOUNDING && !stopFounding()) {
                    return;
                }
                final State before;
                synchronized (this) {
                    while (copier != null) {
                        // It gives up as soon as it sees that the voter joins.
                        wait();
                    }
                    before = state;
                    if (closed() || before != State.PREPARED && before != State.FOUNDING && before != State.SERVING
                            && before != State.ENDED) {
                        return;
                    }
                    ending = node;
                    instance = ending == null ? null : current;
                    state = State.MOVING;
                    supervisor = Thread.currentThread();
                    notifyAll();
                }
                long began = System.nanoTime();
                LOG.log(System.Logger.Level.INFO, "The range " + groupId() + " went on to the group "
                        + offered.getFirst().number() + ". The voter fetches a state");
                var old = instance;
                // An instance that asks for its restart, or hears of the end itself, is not kept waiting.
                java.util.function.BooleanSupplier leaves = () -> old != null
                        && (old.retiring.get() || before == State.SERVING && old.end != null);
                if (!fetched(offered, leaves)) {
                    final boolean restarts;
                    synchronized (this) {
                        // Nobody listened to it meanwhile. A fresh instance finds the end in its base or its log.
                        restarts = leaves.getAsBoolean();
                        knowsEnd = restarts && old.end != null;
                        if (!restarts) {
                            supervisor = null;
                            state = before;
                            notifyAll();
                        }
                    }
                    if (restarts) {
                        leave(ending, instance, began, "");
                    } else if (before == State.FOUNDING) {
                        startFounding();
                    }
                    return;
                }
                hook.at(groupId(), Step.FILLED);
                leave(ending, instance, began, "state " + millisSince(began) + " ms, ");
            } catch (TimeoutException late) {
                processStop.stop("The voter of " + groupId() + " did not leave its group within " + retireDeadline, late);
            } catch (Throwable failed) {
                notReleased |= failed instanceof RatisPointNode.NotReleased;
                processStop.stop("The voter of " + groupId() + " could not go on in the next group", failed);
            } finally {
                synchronized (this) {
                    following = false;
                    if (supervisor == Thread.currentThread()) {
                        supervisor = null;
                    }
                    notifyAll();
                }
            }
        }

        /** Hands the leadership of the voter to another one, if it has it. Returns false if it still leads at the end. */
        boolean leave(long until) {
            String why = null;
            while (true) {
                var serving = node();
                try {
                    if (serving == null || !serving.leads()) {
                        return true;
                    }
                    if (System.nanoTime() - until >= 0) {
                        break;
                    }
                    why = serving.handLeadershipAway();
                    if (why == null) {
                        return true;
                    }
                    Thread.sleep(200);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                } catch (IOException | RuntimeException failed) {
                    // The voter may restart or end just now, or no other one answers.
                    why = String.valueOf(failed.getMessage());
                    java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(200).toNanos());
                }
            }
            LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " still leads: " + why);
            return false;
        }

        /** A voter that has ended takes no place of its node, and needs one again when it is named. */
        void requirePlace() throws Replacement.Refused {
            if (!counts() && slots.values().stream().filter(Slot::counts).count() >= limits.voters()) {
                throw new Replacement.Refused("The host was opened for " + limits.voters() + " voters and has them");
            }
        }

        @Override
        public ImageRead.Answer image(Replacement.ImageWish wish) throws IOException {
            final RatisPointNode serving;
            synchronized (this) {
                serving = closed() || state != State.SERVING ? null : node;
            }
            var membership = serving == null ? null : serving.machine().membership();
            if (membership == null || !membership.groupId().equals(wish.group())) {
                throw new RatisPointNode.UnavailableException("The voter on " + id() + " does not serve in the group "
                        + wish.group());
            }
            return serving.image(wish);
        }

        /**
         * Lets the group end only if both voters that stay have recently read the image from which they would start:
         * after the end a damaged one may have no peer that can replace it (ADR 0009, amendment M2B-07). Otherwise it
         * throws, and does what the next try needs. One damaged voter after the other restarts and takes an image from a
         * peer, and only while another voter has just read a whole one. A leader hands its role over first.
         *
         * @param beforeCopy the group does not end now. The new voter may copy the state while a voter that stays does not
         *     answer, so that the wait for that one is not followed by a long copy.
         * @return the voters that stay and did not answer. Only {@code beforeCopy} there can be any.
         */
        private java.util.Set<String> requireWholeImages(RatisPointNode serving, org.apache.ratis.protocol.RaftGroup peers,
                List<String> staying, String gone, boolean beforeCopy) throws IOException, InterruptedException {
            java.util.UUID group = peers.getGroupId().getUuid();
            var damaged = new java.util.TreeMap<String, Damage>();
            // Each begins to read when it is asked, so they read at the same time.
            var silent = new java.util.TreeMap<String, IOException>();
            boolean reading = reads(serving, peers, staying, false, damaged, silent);
            String leads = "";
            if (serving.imageUnreadable()) {
                // It would stop at the next read of the bad place. It gives its image to nobody, not even to a follower that
                // needs one. And its node may be stopped for a repair of the disk, while nobody else knows yet that its last
                // entries are committed. So any other voter should lead, also the one that goes.
                damaged.putIfAbsent(id(), new Damage("an I/O error", "its disk reports an I/O error"));
                var stays = serving.handLeadershipTo(staying.stream().filter(node -> !damaged.containsKey(node))
                        .findFirst().orElse(gone));
                if (stays == null) {
                    throw new RatisPointNode.UnavailableException("Another voter leads now, because the one on " + id()
                            + " may stop. Damaged: " + damaged);
                }
                leads = "another voter has to lead first, and " + stays.why();
            }
            String known = (damaged.isEmpty() ? "" : ". Damaged: " + damaged)
                    + (leads.isEmpty() ? "" : ". Do not stop the node " + id() + " yet: " + leads);
            if (reading) {
                throw new RatisPointNode.UnavailableException("The voters on " + staying
                        + " read their images, from which the next group starts" + known);
            }
            if (!silent.isEmpty() && !(damaged.isEmpty() && beforeCopy)) {
                var each = silent.firstEntry();
                throw new RatisPointNode.UnavailableException("The voter on " + each.getKey()
                        + " cannot be asked for its image (" + each.getValue().getMessage() + ")" + known);
            }
            if (damaged.isEmpty()) {
                return silent.keySet();
            }
            var sources = staying.stream().filter(node -> !damaged.containsKey(node)).toList();
            if (sources.isEmpty()) {
                sources = List.of(gone);
            }
            String third = null;
            try {
                // What was read minutes ago may be damaged by now, and a voter that restarts depends on it.
                if (reads(serving, peers, sources, true, damaged, null)) {
                    throw new Waits("Damaged images: " + damaged + ". The voter on " + sources
                            + " reads its own, which is to replace it");
                }
                third = damaged.containsKey(gone) ? damaged.get(gone).toString() : null;
            } catch (Waits waits) {
                throw waits;
            } catch (IOException noAnswer) {
                if (!sources.equals(List.of(gone))) {
                    throw noAnswer;
                }
                third = "cannot be asked (" + noAnswer.getMessage() + ")";
            }
            if (damaged.keySet().containsAll(staying) && !sources.equals(List.of(gone))) {
                // The last source was damaged meanwhile. The next try asks the voter that goes.
                throw new RatisPointNode.UnavailableException("The images of both voters that stay are damaged: " + damaged);
            }
            if (third != null) {
                damaged.remove(gone);
                throw new Replacement.Refused("The group " + group + " does not end, because no voter is known to have a"
                        + " whole image. Damaged: " + damaged + ". The voter on " + gone + ": " + third + ". If it can come"
                        + " back with a whole image, start it and repeat the command. The range still serves, but the first"
                        + " read, write or compaction that meets a damaged block stops that voter, and it cannot come back"
                        + " by itself. Without the voter on " + gone + " the whole range stops with it. If that one is lost,"
                        + " take the data out of the copies before that, and keep both");
            }
            throw new RatisPointNode.UnavailableException(repair(serving, peers, damaged, sources, leads));
        }

        /**
         * Has one of the {@code damaged} voters take a whole image, if one can, and says what happens or why nothing does.
         * It names at most one node that can be stopped for a repair of its disk, and none while another voter may restart:
         * the range needs the others meanwhile. With such a node the command ends, because the operator is next.
         *
         * @param sources the voters that have just read a whole image: those that stay, or else the one that goes
         * @param leads why this voter still leads although its image has an I/O error, or empty
         */
        private String repair(RatisPointNode serving, org.apache.ratis.protocol.RaftGroup peers,
                java.util.SortedMap<String, Damage> damaged, List<String> sources, String leads)
                throws IOException, InterruptedException {
            var stay = new java.util.TreeMap<String, String>();
            var mayStop = new ArrayList<String>();
            String restarts = null;
            boolean waitsForRoom = false;
            var others = damaged.keySet().stream().filter(node -> !node.equals(id())).toList();
            for (String node : others) {
                var answer = askToRepair(serving, peers, node, sources, IMAGE_DEADLINE);
                if (answer != null && answer.ahead()) {
                    // Under writes the voter has nearly always applied more than was committed a moment ago.
                    var again = serving.whileQuiet(() -> askToRepair(serving, peers, node, sources,
                            QUIET_DEADLINE));
                    answer = again == null ? answer : again;
                }
                if (answer != null && answer.state() != ImageRead.State.DAMAGED) {
                    return "The image on " + node + " is damaged (" + damaged.get(node).what() + "). "
                            + (answer.state() == ImageRead.State.REPAIRING
                            ? "The voter restarts and takes a whole one from a peer" : "It is asked again");
                }
                if (damaged.get(node).notRepaired().isEmpty()) {
                    restarts = node;
                }
                if (answer != null && answer.mayStop()) {
                    mayStop.add(node);
                }
                waitsForRoom |= answer != null && answer.waitsForRoom();
                stay.put(node, answer != null ? answer.notRepaired() : "the voter on " + sources
                        + " with a whole image has not applied yet what is committed");
            }
            if (damaged.containsKey(id())) {
                String kept = leads.isEmpty() ? damaged.get(id()).notRepaired() : leads;
                boolean room = RatisPointNode.NO_ROOM_FOR_IMAGE.equals(kept);
                waitsForRoom |= room;
                // An operator can stop its node only while another voter leads. With another damaged voter, that one is first.
                boolean stops = leads.isEmpty() && !kept.isEmpty() && !room && others.isEmpty();
                if (kept.isEmpty() || stops) {
                    var stays = serving.handLeadershipTo(others.isEmpty() ? sources.getFirst() : null);
                    if (stays == null) {
                        return "Another voter leads now, so that the one on " + id() + (stops ? " can stop"
                                : " can take a whole image") + ". Damaged: " + damaged;
                    }
                    kept = (stops ? kept + ", and " : "") + "another voter has to lead first, and " + stays.why();
                    if (stays.passing()) {
                        // It can still be repaired without an operator.
                        restarts = id();
                    }
                }
                stay.put(id(), kept);
            }
            String first = restarts != null || mayStop.isEmpty() ? null : mayStop.getFirst();
            String before = restarts != null ? ": first the voter on " + restarts + " has to take a whole image"
                    : first != null ? ": first the one on " + first : "";
            var said = new ArrayList<String>();
            String leading = id();
            stay.forEach((node, why) -> said.add("The image on " + node + " is damaged (" + damaged.get(node).what()
                    + "). It stays: " + why + (!node.equals(first)
                    ? ". Do not stop its node yet" + (!node.equals(leading) && (mayStop.contains(node) || first != null) ? before : "")
                    : ". Its node can be stopped now: put that right, keep the files of the node, and start it again"
                            + (damaged.size() == 1 ? "" : ", and keep the voter on " + sources
                            + " running: no other one has a whole image"))));
            if (first != null && !waitsForRoom) {
                // The command has nothing left to wait for, and it is true now: more writes could change it.
                throw new Replacement.Refused(String.join(". ", said) + ". Then repeat the command");
            }
            return String.join(". ", said);
        }

        /**
         * Asks the voter on {@code node} to take a whole image. Returns null, and asks nothing, if none of the {@code sources}
         * has applied all that is committed: the damaged voter may be the only one left that has the last entries if the
         * replaced one is lost, and then nobody could give it an image that holds them.
         */
        private ImageRead.Answer askToRepair(RatisPointNode serving, org.apache.ratis.protocol.RaftGroup peers, String node,
                List<String> sources, Duration deadline) throws IOException, InterruptedException {
            var settled = serving.settledPosition();
            if (settled == null) {
                throw new RatisPointNode.UnavailableException("The image on " + node
                        + " is damaged, and this leader is not ready yet to have it replaced");
            }
            return !serving.anyHasApplied(sources, settled.committed(), deadline) ? null
                    : image(serving, peers, node, new Replacement.ImageWish(peers.getGroupId().getUuid(), false, settled),
                            deadline);
        }

        /** What is wrong with an image, and why a restart would not get another one, or empty if it would. */
        private record Damage(String what, String notRepaired) {
            @Override
            public String toString() {
                return what + (notRepaired.isEmpty() ? "" : "; it is not replaced: " + notRepaired);
            }
        }

        /**
         * Asks each of {@code nodes} for its image and adds the damaged ones, and to {@code silent} the others that do not
         * answer. If that is null, it throws for them. Returns whether there is an image to wait for.
         */
        private boolean reads(RatisPointNode serving, org.apache.ratis.protocol.RaftGroup peers, List<String> nodes,
                boolean asSource, java.util.Map<String, Damage> damaged, java.util.Map<String, IOException> silent)
                throws IOException {
            boolean waits = false;
            for (String node : nodes) {
                final ImageRead.Answer answer;
                try {
                    answer = image(serving, peers, node,
                            new Replacement.ImageWish(peers.getGroupId().getUuid(), asSource, null));
                } catch (IOException failed) {
                    if (silent == null || node.equals(id()) || failed instanceof Replacement.Refused) {
                        throw failed;
                    }
                    silent.put(node, failed);
                    continue;
                }
                switch (answer.state()) {
                    case WHOLE -> { }
                    // Without an image a voter can end its group, but it has none to give.
                    case NONE -> waits |= asSource;
                    case DAMAGED -> damaged.put(node, new Damage(answer.damage(), answer.notRepaired()));
                    case READING, REPAIRING -> waits = true;
                }
            }
            return waits;
        }

        /** Something to wait for, apart from a voter that does not answer. */
        private static final class Waits extends IOException {
            Waits(String message) {
                super(message);
            }
        }

        private ImageRead.Answer image(RatisPointNode serving, org.apache.ratis.protocol.RaftGroup peers, String node,
                Replacement.ImageWish wish) throws IOException {
            return image(serving, peers, node, wish, IMAGE_DEADLINE);
        }

        private ImageRead.Answer image(RatisPointNode serving, org.apache.ratis.protocol.RaftGroup peers, String node,
                Replacement.ImageWish wish, Duration deadline) throws IOException {
            if (node.equals(id())) {
                return serving.image(wish);
            }
            var peer = peers.getPeer(org.apache.ratis.protocol.RaftPeerId.valueOf(node));
            return Replacement.image(peer.getAddress(), voter.ownership(), voter.incarnation(), id(), wish, deadline);
        }

        /** Checks a replacement and ends the group with it, if this voter leads (ADR 0014 decisions 6 and 7). */
        @Override
        public Replacement.End end(Replacement.Wish wish) throws IOException, InterruptedException {
            final RatisPointNode serving;
            synchronized (this) {
                serving = closed() || state != State.SERVING ? null : node;
            }
            if (serving == null || !serving.leads()) {
                throw new RatisPointNode.UnavailableException("This voter does not lead");
            }
            var membership = serving.machine().membership();
            var peers = range.group();
            if (membership == null || peers == null || !membership.groupId().equals(wish.group())
                    || !peers.getGroupId().getUuid().equals(wish.group())) {
                throw new RatisPointNode.UnavailableException("This voter is in another group than " + wish.group());
            }
            if (wish.copied() != null && !wish.group().equals(wish.copied())) {
                throw new Replacement.Refused("The new voter has no copy of the state of the group " + wish.group());
            }
            var voters = new ArrayList<Succession.Voter>();
            for (var peer : peers.getPeers()) {
                String node = peer.getId().toString();
                if (!node.equals(wish.gone())) {
                    // The addresses of this group, never what somebody says.
                    voters.add(new Succession.Voter(node, membership.voters().get(node), peer.getAddress()));
                }
            }
            var staying = voters.stream().map(Succession.Voter::node).toList();
            final Succession step;
            try {
                voters.add(new Succession.Voter(wish.node(), wish.voterId(), wish.address()));
                String preferred = preferredLeader();
                step = new Succession(membership.rangeId(), membership.groupId(), java.util.UUID.randomUUID(),
                        membership.number() + 1, voters, staying.contains(preferred) ? preferred : staying.getFirst());
            } catch (IllegalArgumentException malformed) {
                throw new Replacement.Refused(malformed.getMessage());
            }
            var refusal = membership.refusal(step);
            if (refusal != null) {
                throw new Replacement.Refused("The group " + wish.group() + " cannot end so: " + refusal);
            }
            if (wish.copied() == null) {
                return new Replacement.End(null, requireWholeImages(serving, peers, staying, wish.gone(), true));
            }
            // After the end there is no way back: a group with a voter that nobody reaches, or whose address this build
            // cannot use, would never begin.
            for (var each : voters) {
                String unusable = RatisPointNode.unusable(each.address(), RatisPointHost.this.peers.namesPeers());
                if (unusable != null) {
                    throw new Replacement.Refused("The voter on " + each.node() + " at " + each.address() + ": " + unusable);
                }
                if (!each.node().equals(id())) {
                    var found = Replacement.identify(each.address(), voter.ownership(), voter.incarnation(),
                            id(), ASK_DEADLINE);
                    if (!found.equals(new Replacement.Identity(each.node(), each.id()))) {
                        throw new Replacement.Refused("At " + each.address() + " is another voter than the one on "
                                + each.node() + " that the step would name");
                    }
                }
            }
            requireWholeImages(serving, peers, staying, wish.gone(), false);
            var notReady = serving.notReady(staying,
                    RatisPointHost.this.peers.namesPeers() ? wish.node() : null);
            if (!notReady.isEmpty()) {
                throw new RatisPointNode.UnavailableException("These voters stay and cannot go on yet: " + notReady);
            }
            LOG.log(System.Logger.Level.INFO, "Ends the group " + wish.group() + " with " + step);
            try {
                return new Replacement.End(switch (serving.submit(new PointCommand.Succeed(step)).get()) {
                    case PointResult.Ack _ -> step;
                    case PointResult.Ended before -> before.succession();
                    case PointResult.NotEnded why ->
                            throw new Replacement.Refused("The group " + wish.group() + " did not end: " + why);
                    case PointResult other -> throw new RatisPointNode.UnavailableException("Unexpected " + other);
                }, java.util.Set.of());
            } catch (java.util.concurrent.ExecutionException failed) {
                throw new IOException("It is unknown whether the group has ended: " + failed.getCause().getMessage(),
                        failed.getCause());
            }
        }

        void copyInAdvance(java.util.Set<String> notFrom) throws StorageErrors.Inactive {
            synchronized (this) {
                if (closed() || following || beingGivenUp || state != State.PREPARED && state != State.ENDED) {
                    throw new StorageErrors.Inactive("The voter of " + groupId() + " does not wait to be named: " + state);
                }
                if (copier == null) {
                    copyFailure = null;
                    copyProgress = new CheckpointFetcher.Progress();
                    copier = Thread.ofPlatform().daemon().name("hisardb-voter-copies-" + groupId())
                            .start(() -> copy(notFrom));
                }
            }
        }

        /** Of the last copy in advance, also while it runs. */
        CheckpointFetcher.Progress copyProgress() {
            return copyProgress;
        }

        synchronized CopyStatus copyStatus() {
            return new CopyStatus(copier != null, range == null ? null : range.copied(), copyFailure);
        }

        private void copy(java.util.Set<String> notFrom) {
            Throwable failure = null;
            try {
                // The range would go on with this voter in the place of one whose volume may be good.
                RatisPointNode.requireSafeVolume(voter.directory(), peerPort, tuning, limits);
                var newest = range.newest();
                var group = newest == null ? voter.group() : newest.group();
                var sources = new ArrayList<>(group.getPeers().stream().filter(peer -> !peer.getId().equals(localId)
                        && !notFrom.contains(peer.getId().toString())).toList());
                if (sources.isEmpty()) {
                    failure = new RatisPointNode.UnavailableException("No voter that stays can give its state now");
                }
                preferSourceOfCopy(sources, peer -> peer.getId().toString());
                for (var peer : sources) {
                    try {
                        range.copy(newest, peer.getId().toString(), RatisPointNode.copyFrom(peer.getAddress(), localId,
                                range.held().voterId(), voter.directory(), tuning, limits, this::needsNoCopy, copyProgress));
                        failure = null;
                        break;
                    } catch (IOException | RuntimeException failed) {
                        if (StorageErrors.isIoError(failed)) {
                            throw failed;
                        }
                        if (failure != null) {
                            failed.addSuppressed(failure);
                        }
                        failure = failed;
                        if (needsNoCopy()) {
                            break;
                        }
                    }
                }
                if (failure != null) {
                    LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " did not get a copy in advance",
                            failure);
                }
            } catch (VolumeCheck.UnsafeVolume | VolumeCheck.NotShown refused) {
                failure = refused;
                LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " takes no copy", refused);
            } catch (Throwable failed) {
                failure = failed;
                processStop.stop("The voter of " + groupId() + " could not copy a state in advance", failed);
            } finally {
                synchronized (this) {
                    copyFailure = failure;
                    copier = null;
                    notifyAll();
                }
            }
        }

        /** Its voter joins a group or starts again, which may find it named. Both wait until the copy was given up. */
        private boolean needsNoCopy() {
            var now = state;
            return closed() || following || beingGivenUp || now != State.PREPARED && now != State.ENDED;
        }

        /** The node that gave the copy in advance comes first, because its images share files with it. */
        private <T> void preferSourceOfCopy(List<T> sources, java.util.function.Function<T, String> node) {
            var copied = range.copied();
            if (copied != null) {
                sources.sort(java.util.Comparator.comparing(source -> !node.apply(source).equals(copied.node())));
            }
        }

        /**
         * Gets the state of one of these groups, of the newest one if possible. An I/O error of the own storage is thrown.
         */
        private boolean fetched(List<Succession> offered, java.util.function.BooleanSupplier givenUp) throws IOException {
            for (var step : offered) {
                if (closed() || givenUp.getAsBoolean()) {
                    break;
                }
                var others = new ArrayList<>(step.voters().stream().filter(other -> !other.node().equals(id())).toList());
                preferSourceOfCopy(others, Succession.Voter::node);
                var addresses = others.stream().map(Succession.Voter::address).toList();
                try {
                    range.follow(step, RatisPointNode.sourceFrom(addresses, localId, voter.directory(), groupId(), tuning, limits,
                            () -> closed() || givenUp.getAsBoolean()));
                    synchronized (this) {
                        pause.succeeded();
                        offerPause.succeeded();
                        offers = List.of();
                    }
                    return true;
                } catch (IOException | RuntimeException failed) {
                    if (StorageErrors.isIoError(failed)) {
                        throw failed;
                    }
                    final boolean told;
                    synchronized (this) {
                        failure = failed;
                        told = step.equals(toldOf);
                        toldOf = step;
                    }
                    // The voters of the group may need a moment themselves, so the first one says enough.
                    LOG.log(told ? System.Logger.Level.DEBUG : System.Logger.Level.WARNING, "The voter of " + groupId()
                            + " did not get the state of the group " + step.number() + " and tries again", failed);
                }
            }
            return false;
        }

        /** Whether a rebuild for the old group should end, because the voter can go on in a later one instead. */
        private synchronized boolean joinsLater() {
            return offerPause.ready() && !offers().isEmpty();
        }

        /** What was offered to the voter when it was in this group already. */
        private synchronized List<Succession> offers() {
            var held = range == null ? null : range.held();
            return held == null ? List.of() : offers.stream().filter(step -> step.number() > held.number()).toList();
        }

        /**
         * Before a start: goes on to a later group whose state another node gives. If that fails, a rebuild for the old
         * group gets its time: a voter that the range went on without may be the last one that has the state.
         */
        private void followOffered() throws IOException {
            final List<Succession> offered;
            synchronized (this) {
                offered = knowsEnd ? List.of() : offers();
                knowsEnd = false;
            }
            if (!offered.isEmpty() && !fetched(offered, () -> false)) {
                synchronized (this) {
                    offerPause.failed();
                }
            }
        }

        /**
         * The first start in this process. If the voter cannot start in its group and a later one names it, then it tries
         * both again until one succeeds, like a voter that has to restart.
         */
        void launchOrFollow(StartupOption option) throws IOException {
            try {
                launch(option, false);
            } catch (IOException | RuntimeException failed) {
                if (!(failed instanceof RatisPointNode.NotReleased) && !StorageErrors.isIoError(failed) && staysDown()) {
                    // It met the command while it started.
                    return;
                }
                if (failed instanceof RestartRoom.NoRoom && limits.voters() > 1) {
                    // The others serve meanwhile, and one of them may be what gives the room.
                    if (recoverInBackground(failed)) {
                        return;
                    }
                    throw failed;
                }
                if (range == null || staysInEndedGroups || failed instanceof RatisPointNode.NotReleased
                        || StorageErrors.isIoError(failed)) {
                    throw failed;
                }
                synchronized (this) {
                    if (closed()) {
                        throw failed;
                    }
                    // So that a close of the host waits.
                    state = State.STARTING;
                }
                try {
                    hear(NewestGroup.answers(ask()));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                var held = range.held();
                if (held == null || range.heard().stream().noneMatch(step -> step.number() > held.number()
                        && range.goesOn(step))) {
                    throw failed;
                }
                LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " cannot start in its group, and a later"
                        + " one names it", failed);
                if (!recoverInBackground(failed)) {
                    throw failed;
                }
            }
        }

        /** Goes on trying, after a first start that failed. Returns false if the host is closed. */
        private synchronized boolean recoverInBackground(Throwable failed) {
            failure = failed;
            if (closed()) {
                return false;
            }
            state = State.RECOVERING;
            // It cannot overtake the next line, because it needs this monitor.
            supervisor = Thread.ofPlatform().daemon().name("hisardb-voter-recovers-" + groupId())
                    .start(this::recoverLater);
            notifyAll();
            return true;
        }

        private void recoverLater() {
            try {
                if (recover()) {
                    LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " serves"
                            + (range == null ? "" : " in the group " + range.membership().number()));
                    hook.at(groupId(), Step.RECOVERED);
                }
            } catch (Throwable failed) {
                notReleased |= failed instanceof RatisPointNode.NotReleased;
                processStop.stop("The voter of " + groupId() + " could not be started", failed);
            } finally {
                synchronized (this) {
                    if (supervisor == Thread.currentThread()) {
                        supervisor = null;
                    }
                    notifyAll();
                }
            }
        }

        /** The ID of a voter that waits to be named, or null. */
        ByteString waiting() {
            var held = range == null ? null : range.held();
            return held != null && held.number() == 0 ? held.voterId() : null;
        }

        /** Finishes a step to the next group that a stop cut short, before anything of the old group starts. */
        private void finishStep() throws IOException {
            if (range != null && !staysInEndedGroups && range.succeedFromBase(limits.memory())) {
                LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " goes on in the group "
                        + range.membership().number());
            }
        }

        /** Opens the directory of a voter that runs in no group. No other node hears of it. */
        void openToDelete() throws IOException {
            range = RangeDirectory.open(voter.directory(), localId, voter.group(), voter.incarnation(), voter.ownership(),
                    foundingHook);
            synchronized (this) {
                state = State.ENDED;
                notifyAll();
            }
        }

        /** After {@link #openToDelete}, whether or not the voter was deleted. */
        void leftUnopened() throws IOException {
            synchronized (this) {
                state = State.CLOSED;
                notifyAll();
            }
            releaseRange();
            slots.remove(groupId(), this);
        }

        /** See {@link RatisPointHost#delete}. */
        void delete() throws IOException, InterruptedException {
            stopForDeletion();
            final RatisPointNode ending;
            final Instance instance;
            try {
                String objection = objection();
                if (objection != null) {
                    throw new StorageErrors.CheckFailed("The voter of " + groupId() + " is kept: " + objection);
                }
                synchronized (this) {
                    if (closed() || state != State.PREPARED && state != State.ENDED) {
                        throw new StorageErrors.Inactive("The voter of " + groupId() + " is " + state);
                    }
                    // An ended voter may still run, without a leader. A close of the host waits from here.
                    state = State.MOVING;
                    supervisor = Thread.currentThread();
                    ending = node;
                    instance = current;
                    node = null;
                    range.serves(0);
                    notifyAll();
                }
            } catch (IOException | InterruptedException | RuntimeException refused) {
                kept();
                throw refused;
            }
            try {
                if (ending != null) {
                    retire(ending, ending.logOpen() ? (Long) System.nanoTime() : instance.logOpenAt);
                }
                var known = range.newest();
                if (known != null) {
                    // The others do not hear of a voter that did not start, and so this node may not know its steps.
                    places.learn(known);
                }
                var newest = places.newest(groupId().getUuid());
                if (newest != null) {
                    places.writeDown(newest);
                }
                range.delete();
            } catch (Throwable failed) {
                notReleased |= failed instanceof RatisPointNode.NotReleased || failed instanceof TimeoutException;
                if (notReleased || StorageErrors.isIoError(failed)) {
                    processStop.stop("The voter of " + groupId() + " could not be deleted", failed);
                }
                switch (failed) {
                    case IOException storage -> throw storage;
                    case InterruptedException interrupted -> throw interrupted;
                    case RuntimeException wrong -> throw wrong;
                    default -> throw new IOException("The voter could not be deleted", failed);
                }
            } finally {
                // Also after a failure: then the directory says whether there still is a voter to open.
                synchronized (this) {
                    supervisor = null;
                }
                givenUp();
            }
        }

        /**
         * Stops the voter in whatever it does and lets go of its directory. If that takes too long it throws, and the next
         * call goes on. The voter never comes back.
         */
        void throwAway() throws IOException, InterruptedException {
            thrownAway = true;
            final RatisPointNode ending;
            final Instance instance;
            long until = System.nanoTime() + retireDeadline.toNanos();
            synchronized (this) {
                notifyAll();
                while (supervisor != null || copier != null || state == State.STARTING) {
                    long left = until - System.nanoTime();
                    if (left <= 0) {
                        throw new StorageErrors.Inactive("The voter of " + groupId() + " is still " + state
                                + " and did not stop yet. Try again.");
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, left);
                }
                state = State.CLOSED;
                ending = node;
                instance = current;
                node = null;
                if (range != null) {
                    range.serves(0);
                }
            }
            try {
                if (ending != null) {
                    retire(ending, ending.logOpen() ? (Long) System.nanoTime() : instance.logOpenAt);
                }
            } catch (Throwable failed) {
                // Another instance on the same files would not be safe while this one may write.
                notReleased = true;
                processStop.stop("The voter of " + groupId() + " could not be thrown away", failed);
                throw new IOException("The voter could not be stopped", failed);
            }
            givenUp();
        }

        /** Keeps the voter from joining and copying. Refused unless it waits to be named or has ended. */
        private synchronized void stopForDeletion() throws IOException, InterruptedException {
            if (closed() || beingGivenUp) {
                throw new StorageErrors.Inactive("The host is closing or the voter is being deleted");
            }
            if (following || state != State.PREPARED && state != State.ENDED) {
                throw new StorageErrors.CheckFailed("The voter of " + groupId() + " is " + (following ? State.MOVING : state)
                        + ". Only one that was never named or is not named any more is deleted.");
            }
            beingGivenUp = true;
            try {
                while (copier != null) {
                    wait();
                }
            } catch (InterruptedException interrupted) {
                beingGivenUp = false;
                throw interrupted;
            }
        }

        /**
         * Why the voter must stay, or null. The range must not count on it, and if it was in a group then a later one
         * must have committed an entry of its own: until then this voter may have the only copy of the state at the end.
         * Two voters of the newest group have to answer, see {@link #unheard}.
         */
        private String objection() throws InterruptedException {
            var held = range.held();
            var asked = ask();
            var answers = NewestGroup.answers(asked);
            for (var answer : answers.values()) {
                if (answer.newest() != null) {
                    range.hear(answer.newest());
                }
            }
            var newest = range.newest();
            if (newest != null && held.voterId().equals(newest.membership().voters().get(id()))) {
                return "The group " + newest.number() + " of the range names it.";
            }
            String unheard = unheard(newest == null ? voter.group() : newest.group(), false, asked, answers);
            if (unheard != null) {
                return unheard;
            }
            if (held.number() > 0 && answers.values().stream().noneMatch(answer -> answer.settled() > held.number())) {
                return "No voter says that a later group has committed an entry, so this one may have the only copy of the"
                        + " state.";
            }
            return null;
        }

        /** Either the operator gives up the founding or the voter joins a later group, never both. */
        synchronized void giveUp() throws StorageErrors.Inactive {
            if (following) {
                throw new StorageErrors.Inactive("The voter of " + groupId() + " joins a later group of its range");
            }
            beingGivenUp = true;
        }

        synchronized void kept() {
            beingGivenUp = false;
        }

        synchronized void startFounding() {
            stopFounding = false;
            if (closed()) {
                state = State.CLOSED;
            } else {
                var opened = range;
                // It cannot overtake the next lines, because it needs this monitor. If it cannot start, nothing has changed.
                supervisor = Thread.ofPlatform().daemon().name("hisardb-founding-" + groupId())
                        .start(() -> found(opened));
                state = State.FOUNDING;
                founding = true;
            }
            notifyAll();
        }

        /**
         * Waits until the founding thread is done with the founding. Returns whether it stopped because of this call;
         * otherwise the voter begins or ended before. An interrupt does not cut the wait short, which lasts one step at
         * most: the caller has to know the result, or nobody would start the founding again.
         */
        synchronized boolean stopFounding() throws StorageErrors.Inactive {
            if (state == State.STARTING) {
                throw new StorageErrors.Inactive("The voter of " + groupId() + " is being opened. Try again.");
            }
            stopFounding = true;
            notifyAll();
            boolean interrupted = false;
            while (founding) {
                try {
                    wait();
                } catch (InterruptedException later) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            return state == State.FOUNDING;
        }

        /** Nothing of the voter is left, or it was never opened. */
        void givenUp() throws IOException {
            synchronized (this) {
                state = State.CLOSED;
                notifyAll();
            }
            limits.restarts().forget(groupId());
            releaseRange();
            slots.remove(groupId(), this);
        }

        private ByteString rangeKey() {
            return ByteString.copyFrom(groupId().toByteString().asReadOnlyByteBuffer());
        }

        synchronized void neverStarted() {
            if (state == State.STARTING) {
                state = State.CLOSED;
                notifyAll();
            }
        }

        void releaseRange(Throwable failure) {
            try {
                releaseRange();
            } catch (IOException closing) {
                failure.addSuppressed(closing);
            }
        }

        void releaseRange() throws IOException {
            if (range != null && !notReleased) {
                if (served != null) {
                    // A voter that was opened after this one was given up has the same key.
                    ranges.remove(rangeKey(), served);
                }
                range.close();
            }
        }

        /** Runs on a thread of its own until the first voters have agreed and this one serves. */
        private void found(RangeDirectory opened) {
            try (var protocol = new Founding(localId, opened, voter.group(), FOUNDING_DEADLINE)) {
                String told = null;
                for (String waiting; (waiting = step(protocol)) != null; ) {
                    if (!waiting.equals(told)) {
                        LOG.log(System.Logger.Level.INFO, "The range " + groupId() + ": " + waiting);
                        told = waiting;
                    }
                    synchronized (this) {
                        failure = new StorageErrors.Inactive(waiting);
                        if (!closed() && !stopFounding) {
                            TimeUnit.MILLISECONDS.timedWait(this, FOUNDING_INTERVAL.toMillis());
                        }
                        if (closed()) {
                            state = State.CLOSED;
                            return;
                        }
                        if (stopFounding) {
                            return;
                        }
                    }
                }
                synchronized (this) {
                    failure = null;
                    founding = false;
                    state = State.RECOVERING;
                    notifyAll();
                }
                if (recover()) {
                    hook.at(groupId(), Step.FOUNDED);
                }
            } catch (Throwable failed) {
                if (failed instanceof RatisPointNode.NotReleased) {
                    notReleased = true;
                }
                if (StorageErrors.isIoError(failed) || notReleased) {
                    processStop.stop("The voter of " + groupId() + " could not be founded", failed);
                } else {
                    LOG.log(System.Logger.Level.ERROR, "The voter of " + groupId() + " could not be founded", failed);
                }
                synchronized (this) {
                    failure = failed;
                    state = State.CLOSED;
                }
            } finally {
                synchronized (this) {
                    founding = false;
                    // The instance may restart already, and then its supervisor is another thread.
                    if (supervisor == Thread.currentThread()) {
                        supervisor = null;
                    }
                    notifyAll();
                }
            }
        }

        /** One step of the founding. A full volume is no reason to end it: it goes on once there is room (ADR 0007). */
        private String step(Founding protocol) throws IOException, InterruptedException {
            try {
                return protocol.step();
            } catch (IOException failed) {
                if (StorageErrors.classify(failed) == StorageErrors.Kind.OUT_OF_SPACE) {
                    return "The founding waits for free space on the volume of " + voter.directory();
                }
                throw failed;
            }
        }

        RaftGroupId groupId() {
            return voter.group().getGroupId();
        }

        private String preferredLeader() {
            String later = range == null ? null : range.preferredLeader();
            return later != null || map == null ? later : map.range(groupId().getUuid()).preferredLeader();
        }

        synchronized RatisPointNode node() {
            return node;
        }

        Readiness.Own state() {
            final RatisPointNode instance;
            final State does;
            final Throwable failed;
            synchronized (this) {
                instance = node;
                does = state;
                failed = failure;
            }
            var opened = range;
            var held = opened == null ? null : opened.held();
            long number = held == null ? 0 : held.number();
            var id = groupId().getUuid();
            if (instance != null && does == State.SERVING) {
                try {
                    var health = instance.health();
                    var leads = instance.settledPosition();
                    var progress = instance.logProgress();
                    return new Readiness.Own(new Readiness.Voter(id, number, health.serving(),
                            health.serving() && leads != null, leads == null ? progress.committed() : leads.committed(),
                            progress.applied(), health.serving() ? "serves" : "does not serve", health.reason()), instance);
                } catch (IOException | RuntimeException ending) {
                    // The instance ends at this moment.
                }
            }
            return new Readiness.Own(new Readiness.Voter(id, number, false, false, 0, 0,
                    BaseRebuild.runs(voter.directory()) ? "rebuilding" : does.name().toLowerCase(java.util.Locale.ROOT),
                    failed == null ? "" : String.valueOf(failed.getMessage())), this);
        }

        synchronized Status status() {
            return new Status(state, retirements, failedRecoveries, failure);
        }

        /** Starts an instance on the calling thread and makes it the current one. */
        RatisPointNode launch(StartupOption option, boolean waitsForRoom) throws IOException {
            if (range != null && range.staysDown() != null) {
                throw new StorageErrors.CheckFailed("The voter must not start. " + range.staysDown());
            }
            var instance = new Instance(this);
            synchronized (this) {
                current = instance;
            }
            RatisPointNode started = null;
            try {
                started = RatisPointNode.launchHosted(directory(), localId,
                        range == null ? voter.group() : range.group(), voter.incarnation(),
                        voter.ownership(), voter.beforeLogFlush(), voter.beforeWrite(), voter.allowPeerMessage(), option, tuning,
                        new RatisPointNode.Hosting(peers, instance, limits, preferredLeader(),
                                range == null ? null : range.membership(), instance::ended, () -> closed() || joinsLater(),
                                range == null ? null : range.takeWrittenBase(), waitsForRoom,
                                range == null ? null : range::keepDown));
                return started;
            } finally {
                if (started == null) {
                    limits.restarts().ended(groupId());
                }
                synchronized (this) {
                    node = started;
                    instance.node = started;
                    instance.launched = true;
                    if (range != null) {
                        range.serves(started == null ? 0 : range.membership().number());
                    }
                    if (started != null) {
                        state = State.SERVING;
                        servingSince = System.nanoTime();
                    } else if (state == State.STARTING) {
                        // Never served. A failed recovery stays with its supervisor.
                        state = State.CLOSED;
                    }
                    notifyAll();
                }
                if (started != null && range != null) {
                    var serving = started;
                    if (range.membership().number() > 1) {
                        Thread.ofPlatform().daemon().name("hisardb-voter-forgets-" + groupId())
                                .start(() -> forgetOlder(serving));
                    }
                }
            }
        }

        /** Runs on a thread of its own from the fence of an instance until a fresh one serves. */
        private void supervise(Instance instance, String reason, Throwable cause) {
            try {
                var ending = awaitLaunched(instance);
                if (ending == null) {
                    // The instance never started, and whoever started it knows.
                    return;
                }
                synchronized (this) {
                    if (state != State.SERVING && state != State.ENDED || node != ending) {
                        // The host closes the voter, or it leaves the group anyway, or did so already.
                        LOG.log(System.Logger.Level.WARNING, "An instance of the voter of " + groupId()
                                + " failed on its way out: " + reason, cause);
                        if (state == State.MOVING && node == ending) {
                            failure = cause == null ? new IllegalStateException(reason) : cause;
                        }
                        return;
                    }
                    state = State.RETIRING;
                    node = null;
                    if (range != null) {
                        range.serves(0);
                    }
                    retirements++;
                    failure = cause;
                    supervisor = Thread.currentThread();
                    if (System.nanoTime() - servingSince >= TimeUnit.MILLISECONDS.toNanos(settledMillis)) {
                        pause.succeeded();
                    }
                }
                LOG.log(System.Logger.Level.WARNING, "Restarting the voter of " + groupId() + ": " + reason, cause);
                hook.at(groupId(), Step.FENCED);
                retire(ending, instance.logOpenAt);
                limits.restarts().ended(groupId());
                hook.at(groupId(), Step.RELEASED);
                if (recover()) {
                    LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " serves again");
                    hook.at(groupId(), Step.RECOVERED);
                }
            } catch (TimeoutException late) {
                processStop.stop("The voter of " + groupId() + " did not end within " + retireDeadline, late);
            } catch (Throwable failed) {
                notReleased |= failed instanceof RatisPointNode.NotReleased;
                // Without a clean end there is no safe second instance.
                processStop.stop("The voter of " + groupId() + " could not be restarted", failed);
            } finally {
                synchronized (this) {
                    if (supervisor == Thread.currentThread()) {
                        supervisor = null;
                    }
                    notifyAll();
                }
            }
        }

        /** Runs on a thread of its own from the end of an instance's group until the voter serves in the next one. */
        private void goOn(Instance instance, Succession step) {
            long began = System.nanoTime();
            String took = "";
            try {
                var ending = awaitLaunched(instance);
                if (ending == null) {
                    return;
                }
                synchronized (this) {
                    if (state != State.SERVING || node != ending) {
                        // The instance restarts or closes. The next one hears of the end again.
                        return;
                    }
                    if (!range.goesOn(step)) {
                        state = State.ENDED;
                        notifyAll();
                        return;
                    }
                    state = State.MOVING;
                    supervisor = Thread.currentThread();
                    notifyAll();
                }
                LOG.log(System.Logger.Level.INFO, "The group " + step.ended() + " of the range " + groupId()
                        + " has ended. The voter goes on in the group " + step.number());
                hook.at(groupId(), Step.ENDED);
                try {
                    ending.succeed(range, step, limits.memory(), System.nanoTime() + SUCCEED_DEADLINE.toNanos(),
                            () -> closed());
                    synchronized (this) {
                        // The fresh instance follows no failure.
                        pause.succeeded();
                    }
                    hook.at(groupId(), Step.FILLED);
                    took = "state " + millisSince(began) + " ms, ";
                    // By voter and not by node: a node that got a new voter for a lost one has none in the ended group.
                    var own = ending.machine().membership().voters();
                    var staying = new java.util.HashSet<String>();
                    step.membership().voters().forEach((node, id) -> {
                        if (id.equals(own.get(node))) {
                            staying.add(node);
                        }
                    });
                    long until = System.nanoTime() + END_KNOWN_DEADLINE.toNanos();
                    java.util.Set<String> unaware = staying;
                    do {
                        unaware = ending.awaitEndKnownTo(unaware, Math.min(until, System.nanoTime()
                                + ANSWER_DEADLINE.toNanos()), () -> closed());
                    } while (!unaware.isEmpty() && !closed() && !ending.isFenced() && System.nanoTime() - until < 0
                            && waitsForOne(step, unaware));
                    if (!unaware.isEmpty()) {
                        LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " leaves its group although "
                                + unaware + " may not know that it has ended");
                    }
                    took += "end known " + millisSince(began) + " ms, ";
                } catch (IOException | RuntimeException failed) {
                    if (StorageErrors.isIoError(failed)) {
                        throw failed;
                    }
                    // A fresh instance finds the end in its base or its log and tries again.
                    LOG.log(System.Logger.Level.WARNING, "The next group of " + groupId() + " could not be prepared",
                            failed);
                    synchronized (this) {
                        failure = failed;
                    }
                }
                leave(ending, instance, began, took);
            } catch (TimeoutException late) {
                processStop.stop("The voter of " + groupId() + " did not leave its group within " + retireDeadline, late);
            } catch (Throwable failed) {
                notReleased |= failed instanceof RatisPointNode.NotReleased;
                processStop.stop("The voter of " + groupId() + " could not go on in the next group", failed);
            } finally {
                synchronized (this) {
                    if (supervisor == Thread.currentThread()) {
                        supervisor = null;
                    }
                    notifyAll();
                }
            }
        }

        private static long millisSince(long began) {
            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
        }

        /** Ends the instance of the old group, if there is one, and serves in the group whose directory is newest. */
        private void leave(RatisPointNode ending, Instance instance, long began, String took) throws Throwable {
            synchronized (this) {
                if (closed()) {
                    // The close ends the instance.
                    return;
                }
                node = null;
                range.serves(0);
            }
            if (ending != null) {
                retire(ending, ending.logOpen() ? (Long) System.nanoTime() : instance.logOpenAt);
                limits.restarts().ended(groupId());
            }
            hook.at(groupId(), Step.LEFT);
            took += "old instance gone " + millisSince(began) + " ms, ";
            if (recover()) {
                LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " serves in the group "
                        + range.membership().number() + ". It took: " + took + "started "
                        + millisSince(began) + " ms");
                hook.at(groupId(), Step.MOVED);
            }
        }

        /**
         * Runs on a thread of its own for an instance of a later group. Once this group has committed an entry it says so
         * to those who ask, and deletes the directories of the older groups (ADR 0014 decision 8). Until then one voter
         * may hold the only copy of the state at the end. Before that it reads its base if the start did not.
         */
        private void forgetOlder(RatisPointNode serving) {
            try {
                // Of the group of this instance: the voter may go on in a later one meanwhile.
                long number = serving.machine().membership().number();
                var from = range.settlesBeyond(number);
                if (from.isEmpty()) {
                    return;
                }
                // A group whose end is known has committed that. The voter may have fetched its state with the end in it.
                while (serving.machine().appliedTermIndex().getIndex() <= from.getAsLong() && !range.knowsEndOf(number)) {
                    synchronized (this) {
                        if (closed() || node != serving) {
                            return;
                        }
                        TimeUnit.MILLISECONDS.timedWait(this, 200);
                    }
                }
                if (!serving.machine().baseIsWhole(() -> closed() || node() != serving)) {
                    return;
                }
                if (range.settled(number)) {
                    hook.at(groupId(), Step.FORGOTTEN);
                }
            } catch (StorageErrors.Inactive closing) {
                // The next start does it.
            } catch (Throwable failed) {
                if (StorageErrors.isIoError(failed)) {
                    processStop.stop("The older groups of " + groupId() + " could not be deleted", failed);
                } else {
                    LOG.log(System.Logger.Level.WARNING, "The older groups of " + groupId() + " are not deleted", failed);
                }
            }
        }

        private synchronized RatisPointNode awaitLaunched(Instance instance) throws InterruptedException {
            while (!instance.launched) {
                wait();
            }
            return instance.node;
        }

        /** Ends the old instance on a thread of its own, because Ratis can wait for good. */
        private void retire(RatisPointNode ending, Long logOpenAt) throws Throwable {
            long until = System.nanoTime() + retireDeadline.toNanos();
            var failed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var worker = Thread.ofPlatform().daemon().name("hisardb-retire-" + groupId()).start(() -> {
                try {
                    ending.retire(until, logOpenAt);
                } catch (Throwable failure) {
                    failed.set(failure);
                }
            });
            if (!worker.join(retireDeadline)) {
                var stuck = new TimeoutException("The retirement still waits");
                stuck.setStackTrace(worker.getStackTrace());
                throw stuck;
            }
            if (failed.get() != null) {
                throw failed.get();
            }
        }

        /** Tries until an instance serves, or returns false when the host closes. Other voters serve meanwhile. */
        private boolean recover() throws IOException, InterruptedException {
            while (true) {
                if (staysDown()) {
                    return false;
                }
                synchronized (this) {
                    state = State.RECOVERING;
                    notifyAll();
                    while (copier != null || !closed() && !pause.ready()) {
                        TimeUnit.MILLISECONDS.timedWait(this, 50);
                    }
                    if (closed()) {
                        state = State.CLOSED;
                        return false;
                    }
                    pause.failed();
                }
                try {
                    finishStep();
                    followOffered();
                    launch(StartupOption.RECOVER, true);
                } catch (IOException | RuntimeException failed) {
                    if (failed instanceof RatisPointNode.NotReleased || StorageErrors.isIoError(failed)) {
                        // ADR 0007: an I/O error of the local storage concerns the whole process.
                        throw failed;
                    }
                    synchronized (this) {
                        failedRecoveries++;
                        failure = failed;
                    }
                    LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " could not be recovered and is"
                            + " tried again", failed);
                    continue;
                }
                return true;
            }
        }

        /**
         * Closes the voter, after a restart under way. A voter whose end cannot be proven in time ends the process, as
         * in a restart: the other voters may still serve.
         */
        void close() throws IOException {
            var closing = new java.util.concurrent.FutureTask<Void>(() -> {
                RatisPointNode ending;
                synchronized (this) {
                    notifyAll();
                    while (supervisor != null || copier != null || state == State.STARTING) {
                        wait();
                    }
                    state = State.CLOSED;
                    ending = node;
                    node = null;
                }
                if (ending != null) {
                    ending.close();
                }
                releaseRange();
                return null;
            });
            // Not on the caller's thread: an interrupt would cut Ratis's waits short.
            Thread.ofPlatform().daemon().name("hisardb-close-" + groupId()).start(closing);
            long until = System.nanoTime() + retireDeadline.toNanos();
            boolean interrupted = false;
            try {
                while (true) {
                    try {
                        closing.get(until - System.nanoTime(), TimeUnit.NANOSECONDS);
                        return;
                    } catch (InterruptedException again) {
                        interrupted = true;
                    }
                }
            } catch (TimeoutException late) {
                processStop.stop("The voter of " + groupId() + " did not close within " + retireDeadline, late);
                throw new IOException("The voter did not close", late);
            } catch (java.util.concurrent.ExecutionException failed) {
                processStop.stop("The voter of " + groupId() + " did not close", failed.getCause());
                throw new IOException("The voter did not close", failed.getCause());
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /** What one instance does once it must stop. An instance asks at most once for its own restart. */
    private final class Instance implements FailStop {
        private final Slot slot;
        private final AtomicBoolean retiring = new AtomicBoolean();
        /** Guarded by the slot. */
        private boolean launched;
        private volatile RatisPointNode node;
        private final AtomicBoolean leaving = new AtomicBoolean();
        /** The step that ended the group of this instance, or null. */
        private volatile Succession end;
        /** A time at which the log was open when the instance asked for its restart, or null. */
        private volatile Long logOpenAt;

        Instance(Slot slot) {
            this.slot = slot;
        }

        @Override
        public void stop(String reason, Throwable cause) {
            processStop.stop(reason, cause);
        }

        /** The group of this instance has ended. The caller holds the voter's monitor. */
        void ended(Succession step) {
            end = step;
            slot.range.ended(step);
            if (staysInEndedGroups || !leaving.compareAndSet(false, true)) {
                return;
            }
            try {
                Thread.ofPlatform().daemon().name("hisardb-voter-next-" + slot.groupId())
                        .start(() -> slot.goOn(this, step));
            } catch (Throwable noThread) {
                processStop.stop("The voter of " + slot.groupId() + " could not go on in the next group", noThread);
            }
        }

        @Override
        public void retire(String reason, Throwable cause) {
            if (!retiring.compareAndSet(false, true)) {
                return;
            }
            // Now: after a failed reload Ratis closes the division as soon as this returns.
            var started = node;
            long now = System.nanoTime();
            if (started != null && started.logOpen()) {
                logOpenAt = now;
            }
            try {
                // The caller holds the voter's monitor, which the retirement needs.
                Thread.ofPlatform().daemon().name("hisardb-voter-restart-" + slot.groupId())
                        .start(() -> slot.supervise(this, reason, cause));
            } catch (Throwable noThread) {
                processStop.stop(reason, cause);
            }
        }
    }
}
