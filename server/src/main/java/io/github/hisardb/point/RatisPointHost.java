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

    /** How often a first voter asks the others, and how long it waits for their answers. */
    private static final Duration FOUNDING_INTERVAL = Duration.ofMillis(200);
    private static final Duration FOUNDING_DEADLINE = Duration.ofSeconds(2);
    /** How long a voter whose group has ended waits for an image of the end before it starts afresh. */
    private static final Duration SUCCEED_DEADLINE = Duration.ofMinutes(1);
    /**
     * How long a voter of a group that has ended waits for the other voters that go on ({@link
     * RatisPointNode#awaitEndKnownTo}). A follower that was cut off for a moment hears of the last commit only after the
     * pause of the leader's appender, which took 10 s in a test, or after an election.
     */
    private static final Duration END_KNOWN_DEADLINE = Duration.ofSeconds(30);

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
        /** The group has ended and this voter goes on in the next one (ADR 0014 decision 5). */
        MOVING,
        /** The group has ended and the next one does not name this voter. It only keeps the state. */
        ENDED,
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
    /** Null unless {@link #SNAPSHOTS_KEY} is on. Holds null until {@link #startSnapshots}. */
    private final java.util.concurrent.atomic.AtomicReference<SnapshotPeers> snapshots;
    private volatile Hook hook = (group, step) -> {};
    private volatile RangeDirectory.Hook foundingHook = step -> {};
    private volatile boolean staysInEndedGroups;
    private volatile boolean closed;
    /** One founding is given up at a time. */
    private final Object givingUp = new Object();

    private RatisPointHost(RaftPeerId localId, Consumer<RaftProperties> tuning, FailStop processStop,
            Duration retireDeadline, long settledMillis, PeerServer peers, ProcessLimits limits, KeyspaceMap map,
            int scanPageLimit, boolean scanRpc, java.util.concurrent.atomic.AtomicReference<SnapshotPeers> snapshots,
            ConcurrentMap<ByteString, Founding.Served> ranges) {
        this.snapshots = snapshots;
        this.ranges = ranges;
        this.localId = localId;
        this.tuning = tuning;
        this.processStop = processStop;
        this.retireDeadline = retireDeadline;
        this.settledMillis = settledMillis;
        this.peers = peers;
        this.limits = limits;
        this.map = map;
        this.scanPageLimit = scanPageLimit;
        this.scanRpc = scanRpc;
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
        int voters = map.votersOn(localId.toString());
        if (voters == 0) {
            throw new IllegalArgumentException("The keyspace map gives no voter to node " + localId);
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
        var limits = ProcessLimits.shared(voters, properties);
        var ranges = new ConcurrentHashMap<ByteString, Founding.Served>();
        PeerServer peers;
        try {
            peers = PeerServer.empty(localId, properties, nothing,
                    properties.getBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true),
                    snapshots == null ? null : snapshots::get, map == null ? null : ranges::get);
        } catch (IOException | RuntimeException | Error failure) {
            limits.close();
            throw failure;
        }
        return new RatisPointHost(localId, tuning,
                processStop == null ? RatisPointNode.failStop(properties) : processStop, Duration.ofMillis(deadline),
                properties.getLong(SETTLED_KEY, CheckpointBackoff.MAX.toMillis()), peers, limits, map,
                RatisPointNode.scanPageLimit(properties),
                properties.getBoolean(RatisPointNode.SCAN_RPC_KEY, true), snapshots, ranges);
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
        var started = new SnapshotPeers(map, id(), this::node, addresses);
        synchronized (this) {
            if (!closed && snapshots.compareAndSet(null, started)) {
                return started;
            }
        }
        started.close();
        throw new IllegalStateException("The host is closed or takes part in snapshots already");
    }

    /** Creates a new voter of a cluster without a keyspace map. Only tests have such clusters. */
    void start(Voter voter) throws IOException {
        if (map != null) {
            throw new IllegalArgumentException("The first voters of a keyspace map are founded");
        }
        add(voter, StartupOption.FORMAT, false);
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
        add(voter, StartupOption.RECOVER, true);
    }

    /**
     * Recovers a voter from its directory, as a process start does. A founding that was under way goes on. Without a
     * voter here it fails: a node never gets one by itself.
     */
    void recover(Voter voter) throws IOException {
        add(voter, StartupOption.RECOVER, false);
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

    private void add(Voter voter, StartupOption option, boolean founding) throws IOException {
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
            if (!peers.equals(voters) || !voters.contains(id())) {
                throw new IllegalArgumentException("The keyspace map gives the group voters on " + voters
                        + ", and node " + id() + " was told to hold one of " + peers);
            }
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
            if (slots.values().stream().filter(other -> !other.onlyToGiveUp).count() == limits.voters()) {
                throw new IllegalStateException("The host was opened for " + limits.voters() + " voters");
            }
            slots.put(slot.groupId(), slot);
        }
        try {
            if (map == null || slot.openRange(founding)) {
                slot.launch(option);
            }
        } catch (IOException | RuntimeException | Error failure) {
            // First: a close of the host may wait for the next line.
            slot.notReleased = failure instanceof RatisPointNode.NotReleased;
            slot.neverStarted();
            limits.ended(slot.groupId());
            if (slot.notReleased) {
                processStop.stop("A voter failed to start and could not be released", failure);
            } else {
                slot.releaseRange(failure);
                slots.remove(slot.groupId(), slot);
            }
            throw failure;
        }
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
        List<Slot> ending;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            ending = new ArrayList<>(slots.values());
        }
        if (snapshots != null && snapshots.get() != null) {
            snapshots.get().close();
        }
        IOException failure = null;
        for (var slot : ending) {
            try {
                slot.close();
            } catch (IOException | RuntimeException failed) {
                if (failure == null) {
                    failure = new IOException("A voter did not close", failed);
                } else {
                    failure.addSuppressed(failed);
                }
            }
        }
        try (peers) {
            if (failure != null) {
                // A store may still be open, so the memory it uses stays.
                throw failure;
            }
        }
        limits.close();
    }

    /** One voter of this process and the instance it has now. Its monitor is never held across a wait for Ratis. */
    private final class Slot {
        private final Voter voter;
        private final CheckpointBackoff pause = new CheckpointBackoff(CheckpointBackoff.INITIAL, CheckpointBackoff.MAX,
                System::nanoTime);
        private State state = State.STARTING;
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
        /** An instance could not be stopped, so nobody else may take the directory while the process lives. */
        private volatile boolean notReleased;
        /** No voter: it only keeps the place while a founding is given up. */
        private final boolean onlyToGiveUp;

        Slot(Voter voter, boolean onlyToGiveUp) {
            this.voter = Objects.requireNonNull(voter, "voter");
            this.onlyToGiveUp = onlyToGiveUp;
        }

        private Path directory() {
            return range == null ? voter.directory() : range.groupDirectory();
        }

        /** Opens the range's directory. Returns whether the voter may start; otherwise its founding goes on. */
        boolean openRange(boolean founding) throws IOException {
            if (founding) {
                // Before anything is written, so that a refused new voter leaves nothing behind.
                RatisPointNode.requireRoomForNew(voter.directory(), peerPort(), tuning, limits, groupId());
            }
            RangeDirectory opened = founding
                    ? RangeDirectory.found(voter.directory(), localId, voter.group(), voter.incarnation(),
                            voter.ownership(), foundingHook)
                    : RangeDirectory.open(voter.directory(), localId, voter.group(), voter.incarnation(),
                            voter.ownership(), foundingHook);
            range = opened;
            served = new Founding.Served(opened, voter.group(), voter.allowPeerMessage());
            ranges.put(rangeKey(), served);
            if (opened.held().begun()) {
                finishStep();
                return true;
            }
            startFounding();
            return false;
        }

        /** Finishes a step to the next group that a stop cut short, before anything of the old group starts. */
        private void finishStep() throws IOException {
            if (range != null && !staysInEndedGroups && range.succeedFromBase(limits.memory())) {
                LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " goes on in the group "
                        + range.membership().number());
            }
        }

        synchronized void startFounding() {
            stopFounding = false;
            if (closed) {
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
            limits.ended(groupId());
            releaseRange();
            slots.remove(groupId(), this);
        }

        private int peerPort() {
            String address = voter.group().getPeer(localId).getAddress();
            return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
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
                        if (!closed && !stopFounding) {
                            TimeUnit.MILLISECONDS.timedWait(this, FOUNDING_INTERVAL.toMillis());
                        }
                        if (closed) {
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

        synchronized Status status() {
            return new Status(state, retirements, failedRecoveries, failure);
        }

        /** Starts an instance on the calling thread and makes it the current one. */
        RatisPointNode launch(StartupOption option) throws IOException {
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
                                range == null ? null : range.membership(), instance::ended));
                return started;
            } finally {
                if (started == null) {
                    limits.ended(groupId());
                }
                synchronized (this) {
                    node = started;
                    instance.node = started;
                    instance.launched = true;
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
                limits.ended(groupId());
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
                            () -> closed);
                    synchronized (this) {
                        // The fresh instance follows no failure.
                        pause.succeeded();
                    }
                    hook.at(groupId(), Step.FILLED);
                    var staying = new java.util.HashSet<>(step.membership().voters().keySet());
                    staying.retainAll(ending.machine().membership().voters().keySet());
                    var unaware = ending.awaitEndKnownTo(staying, System.nanoTime() + END_KNOWN_DEADLINE.toNanos(),
                            () -> closed);
                    if (!unaware.isEmpty()) {
                        LOG.log(System.Logger.Level.WARNING, "The voter of " + groupId() + " leaves its group although "
                                + unaware + " may not know that it has ended");
                    }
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
                synchronized (this) {
                    if (closed) {
                        // The close ends the instance.
                        return;
                    }
                    node = null;
                }
                retire(ending, ending.logOpen() ? (Long) System.nanoTime() : instance.logOpenAt);
                limits.ended(groupId());
                hook.at(groupId(), Step.LEFT);
                if (recover()) {
                    LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " serves in the group "
                            + range.membership().number());
                    hook.at(groupId(), Step.MOVED);
                }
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

        /**
         * Runs on a thread of its own for an instance of a later group, and deletes the directories of the older groups
         * once this group has committed an entry (ADR 0014 decision 8). Until then one voter may hold the only copy of
         * the state at the end.
         */
        private void forgetOlder(RatisPointNode serving) {
            try {
                // Of the group of this instance: the voter may go on in a later one meanwhile.
                long number = serving.machine().membership().number();
                var from = range.keepsOlderUntilBeyond(number);
                if (from.isEmpty()) {
                    return;
                }
                while (serving.machine().appliedTermIndex().getIndex() <= from.getAsLong()) {
                    synchronized (this) {
                        if (closed || node != serving) {
                            return;
                        }
                        TimeUnit.MILLISECONDS.timedWait(this, 200);
                    }
                }
                range.removeOlder(number);
                hook.at(groupId(), Step.FORGOTTEN);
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
                synchronized (this) {
                    state = State.RECOVERING;
                    notifyAll();
                    while (!closed && !pause.ready()) {
                        TimeUnit.MILLISECONDS.timedWait(this, 50);
                    }
                    if (closed) {
                        state = State.CLOSED;
                        return false;
                    }
                    pause.failed();
                }
                try {
                    finishStep();
                    launch(StartupOption.RECOVER);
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
                    while (supervisor != null || state == State.STARTING) {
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
