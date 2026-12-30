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
 * other nodes and clients, and stops in order. It creates no voter: a node with an empty disk waits.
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

    private static final System.Logger LOG = System.getLogger(NodeRuntime.class.getName());

    /**
     * What a node needs to know.
     *
     * @param addresses where this node and the others listen for each other, as {@code host:port}
     */
    public record Settings(String node, Path data, KeyspaceMap map, Map<String, String> addresses, int peerPort,
            int clientPort, Limits limits) {
        public Settings {
            Objects.requireNonNull(node, "node");
            Objects.requireNonNull(data, "data");
            Objects.requireNonNull(map, "map");
            Objects.requireNonNull(limits, "limits");
            addresses = Map.copyOf(addresses);
        }
    }

    /**
     * What an operator may change. Null means the default.
     *
     * @param voters how many voters the node may have. The default is what the map gives it.
     */
    public record Limits(Integer voters, Long reserveBytes, Long headroomBytes, Long blockCacheBytes, Long memtableBytes,
            Long logCacheBytes) {}

    private final Settings settings;
    /** Voters that did not start, and why. The others serve. */
    private final Map<UUID, Throwable> failed = new ConcurrentHashMap<>();
    private volatile boolean stopping;
    private volatile RatisPointHost host;
    private volatile Server clients;
    /** Held until the process ends. */
    private DirectoryLock lock;

    public NodeRuntime(Settings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
    }

    /** Why no node with this map can have these limits, or null. It writes nothing. */
    public static String objection(KeyspaceMap map, String node, Limits limits) {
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
     * and clients are served. After a {@link #stop} it may throw or return with a part of that.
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
        var id = RaftPeerId.valueOf(settings.node());
        var opened = RatisPointHost.open(voters, id, settings.peerPort(), settings.map(),
                properties -> tune(properties, settings.limits()), null);
        host = opened;
        opened.introduce(settings.addresses());
        recover(opened, voters);
        if (stopping) {
            return;
        }
        clients = opened.serve(Clock.systemUTC(), settings.clientPort());
        if (stopping) {
            // The stop may have looked before.
            clients.shutdown();
        }
    }

    private void recover(RatisPointHost opened, Path directory) throws IOException, InterruptedException {
        var map = settings.map();
        var present = new ArrayList<RatisPointHost.Voter>();
        for (var range : map.ranges()) {
            Path voter = directory.resolve(range.groupId().toString());
            if (Files.exists(voter.resolve(RangeDirectory.RECORD)) || Files.exists(voter.resolve(RangeDirectory.DELETED))) {
                var group = RaftGroup.valueOf(RaftGroupId.valueOf(range.groupId()), range.voters().stream()
                        .map(node -> RaftPeer.newBuilder().setId(node).setAddress(settings.addresses().get(node)).build())
                        .toList());
                present.add(new RatisPointHost.Voter(voter, group, map.incarnation(), Ownership.of(map, range.groupId())));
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

    private static void tune(RaftProperties properties, Limits limits) {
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
        try {
            Files.createDirectory(directory);
        } catch (FileAlreadyExistsException before) {
            if (!Files.isDirectory(directory)) {
                throw before;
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
            exit(STOP_TOOK_TOO_LONG);
        });
        var opened = host;
        if (opened == null) {
            return;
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
        opened.closeVoters(CLOSE_AT_ONCE);
        LOG.log(System.Logger.Level.INFO, "The node " + settings.node() + " closed its voters in "
                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closing) + " ms");
        // The lock of the directory and the endpoint for the other nodes go with the process.
    }

    /** Whether the storage reported an I/O error, after which the process ends with {@link #FAIL_STOP}. */
    public static boolean isIoError(Throwable failure) {
        return StorageErrors.isIoError(failure);
    }

    /** Ends the process at once. Unlike {@link System#exit} it waits for nothing, such as a compaction of RocksDB. */
    public static void exit(int status) {
        System.out.flush();
        System.err.flush();
        ProcessExit.now(status);
    }
}
