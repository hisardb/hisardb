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

    private static final System.Logger LOG = System.getLogger(RatisPointHost.class.getName());

    /** What a voter of this process does. */
    enum State {
        STARTING, SERVING,
        /** The old instance ends. */
        RETIRING,
        /** No instance exists; the next one starts, now or after a pause. */
        RECOVERING,
        CLOSED
    }

    /** Test seam: the steps of a retirement at which a test may stop the process. */
    enum Step {
        /** The voter is fenced and nothing of it has ended yet. */
        FENCED,
        /** The old instance has ended and released its directory. */
        RELEASED,
        /** The fresh instance serves. */
        RECOVERED
    }

    @FunctionalInterface
    interface Hook {
        void at(RaftGroupId group, Step step) throws IOException, InterruptedException;
    }

    /** A voter's directory, group and test hooks, which stay the same for every instance. */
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
    /** Null unless {@link #SNAPSHOTS_KEY} is on. Holds null until {@link #startSnapshots}. */
    private final java.util.concurrent.atomic.AtomicReference<SnapshotPeers> snapshots;
    private volatile Hook hook = (group, step) -> {};
    private volatile boolean closed;

    private RatisPointHost(RaftPeerId localId, Consumer<RaftProperties> tuning, FailStop processStop,
            Duration retireDeadline, long settledMillis, PeerServer peers, ProcessLimits limits, KeyspaceMap map,
            int scanPageLimit, boolean scanRpc, java.util.concurrent.atomic.AtomicReference<SnapshotPeers> snapshots) {
        this.snapshots = snapshots;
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
        PeerServer peers;
        try {
            peers = PeerServer.empty(localId, properties, nothing,
                    properties.getBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true),
                    snapshots == null ? null : snapshots::get);
        } catch (IOException | RuntimeException | Error failure) {
            limits.close();
            throw failure;
        }
        return new RatisPointHost(localId, tuning,
                processStop == null ? RatisPointNode.failStop(properties) : processStop, Duration.ofMillis(deadline),
                properties.getLong(SETTLED_KEY, CheckpointBackoff.MAX.toMillis()), peers, limits, map,
                RatisPointNode.scanPageLimit(properties),
                properties.getBoolean(RatisPointNode.SCAN_RPC_KEY, true), snapshots);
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

    /** Creates a new voter. */
    RatisPointNode start(Voter voter) throws IOException {
        return add(voter, StartupOption.FORMAT);
    }

    /** Recovers a voter from its directory, as a process start does. */
    RatisPointNode recover(Voter voter) throws IOException {
        return add(voter, StartupOption.RECOVER);
    }

    private RatisPointNode add(Voter voter, StartupOption option) throws IOException {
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
        var slot = new Slot(voter);
        synchronized (this) {
            if (closed) {
                throw new StorageErrors.Inactive("The host is closed");
            }
            if (slots.size() == limits.voters() && !slots.containsKey(slot.groupId())) {
                throw new IllegalStateException("The host was opened for " + limits.voters() + " voters");
            }
            if (slots.putIfAbsent(slot.groupId(), slot) != null) {
                throw new IllegalStateException("The group " + slot.groupId() + " already has a voter here");
            }
        }
        try {
            return slot.launch(option);
        } catch (IOException | RuntimeException | Error failure) {
            if (failure instanceof RatisPointNode.NotReleased) {
                processStop.stop("A voter failed to start and could not be released", failure);
            } else {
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

        Slot(Voter voter) {
            this.voter = Objects.requireNonNull(voter, "voter");
        }

        RaftGroupId groupId() {
            return voter.group().getGroupId();
        }

        private String preferredLeader() {
            return map == null ? null : map.range(groupId().getUuid()).preferredLeader();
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
                started = RatisPointNode.launchHosted(voter.directory(), localId, voter.group(), voter.incarnation(),
                        voter.ownership(), voter.beforeLogFlush(), voter.beforeWrite(), voter.allowPeerMessage(), option, tuning,
                        new RatisPointNode.Hosting(peers, instance, limits, preferredLeader()));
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
                    if (state != State.SERVING) {
                        // The host closes the voter.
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
                recover();
            } catch (TimeoutException late) {
                processStop.stop("The voter of " + groupId() + " did not end within " + retireDeadline, late);
            } catch (Throwable failed) {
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

        /** Tries until an instance serves or the host closes. Other voters serve meanwhile. */
        private void recover() throws IOException, InterruptedException {
            while (true) {
                synchronized (this) {
                    state = State.RECOVERING;
                    notifyAll();
                    while (!closed && !pause.ready()) {
                        TimeUnit.MILLISECONDS.timedWait(this, 50);
                    }
                    if (closed) {
                        state = State.CLOSED;
                        return;
                    }
                    pause.failed();
                }
                try {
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
                LOG.log(System.Logger.Level.INFO, "The voter of " + groupId() + " serves again");
                hook.at(groupId(), Step.RECOVERED);
                return;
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
        /** A time at which the log was open when the instance asked for its restart, or null. */
        private volatile Long logOpenAt;

        Instance(Slot slot) {
            this.slot = slot;
        }

        @Override
        public void stop(String reason, Throwable cause) {
            processStop.stop(reason, cause);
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
