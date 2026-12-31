package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.ReplicationLevel;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.SnapshotManagementRequest;
import org.apache.ratis.protocol.exceptions.AlreadyClosedException;
import org.apache.ratis.protocol.exceptions.LeaderNotReadyException;
import org.apache.ratis.protocol.exceptions.LeaderSteppingDownException;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.protocol.exceptions.NotReplicatedException;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.protocol.exceptions.ServerNotReadyException;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;
import org.apache.ratis.util.SizeInBytes;

/**
 * Fixed-group reference node for a trusted local test environment.
 * Recovery replays a retained log from genesis into a new point store.
 */
final class RatisPointNode implements AutoCloseable, RoundGroup {
    private static final System.Logger LOG = System.getLogger(RatisPointNode.class.getName());
    private static final long OBJECTION_NANOS = java.util.concurrent.TimeUnit.MINUTES.toNanos(1);
    private final java.util.concurrent.atomic.AtomicLong objected = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong lostDefinition = new java.util.concurrent.atomic.AtomicLong();
    private static final String LOOPBACK = "127.0.0.1";
    private static final SizeInBytes LOG_BATCH_BYTES = SizeInBytes.valueOf("4MB");
    /** A quarter of the log's queue: small entries of a single request must not fill it on a follower (M1-51). */
    private static final int LOG_BATCH_ENTRIES = 2_048;
    private static final SizeInBytes RPC_MESSAGE_BYTES = SizeInBytes.valueOf("8MB");
    private static final SizeInBytes LOG_WRITE_BUFFER_BYTES = SizeInBytes.valueOf("8MB");
    private static final SizeInBytes LOG_QUEUE_BYTES = SizeInBytes.valueOf("32MB");
    private static final int LOG_QUEUE_ELEMENTS = 8_192;
    /** Log entries that may share a sync (M1-51). The log worker also syncs once 4 MiB wait. */
    private static final int LOG_SYNC_ENTRIES = 128;
    /**
     * What Ratis lets wait on a leader. Both stay below the limits of the log's queue: a request that finds the queue
     * full waits for it with its thread and Ratis's server lock, without a time limit, and with it every later request
     * of the group (M1-39). At these limits a request is refused at once instead. The difference holds the framing of
     * the entries and Ratis's own ones. What a new leader still has in the queue from its time as a follower, at most a
     * quarter of the queue (M1-51), can use it up.
     */
    static final SizeInBytes PENDING_BYTES = SizeInBytes.valueOf("24MB");
    static final int PENDING_ELEMENTS = 4_096;
    private static final long SUBMISSION_TIMEOUT_MILLIS = 5_000;
    /**
     * Other limits follow from the two election timeouts: {@link LeaderHandover}'s limits for a sync,
     * {@link #SYNC_PROBE_LIMIT}, {@link #STATUS_DEADLINE}, the reminders of {@link FollowerInstall}, and the slow steps
     * that the patched Ratis classes log. The last cannot refer to these, so {@code RatisPointNodePropertiesTest}
     * compares them.
     */
    static final org.apache.ratis.util.TimeDuration ELECTION_TIMEOUT_MIN =
            org.apache.ratis.util.TimeDuration.valueOf(500, TimeUnit.MILLISECONDS);
    static final org.apache.ratis.util.TimeDuration ELECTION_TIMEOUT_MAX =
            org.apache.ratis.util.TimeDuration.valueOf(1_000, TimeUnit.MILLISECONDS);
    private static final String RESTORE_PREFIX = "restore-";

    private final PeerServer peers;
    private final PeerServer.Member member;
    private final RaftServer server;
    private final RaftGroupId groupId;
    private final ByteString incarnation;
    private final ClientId clientId = ClientId.randomId();
    private final RatisPointStateMachine stateMachine;
    private final VoterGenesis voterOwner;
    private final ScanRegistry scans;
    private volatile ScanPages pages;
    private volatile boolean scanRpc;
    private volatile int scanPageLimit = DEFAULT_SCAN_PAGE_LIMIT;
    private volatile long submissionTimeoutMillis = SUBMISSION_TIMEOUT_MILLIS;
    private boolean closed;

    private RatisPointNode(PeerServer peers, PeerServer.Member member, RaftGroupId groupId, ByteString incarnation,
            RatisPointStateMachine stateMachine, VoterGenesis voterOwner, ScanRegistry scans) {
        this.peers = peers;
        this.member = member;
        this.server = peers.server();
        this.groupId = groupId;
        this.incarnation = incarnation;
        this.stateMachine = stateMachine;
        this.voterOwner = voterOwner;
        this.scans = scans;
        this.pages = new ScanPages(scans, incarnation, stateMachine::scanReadFailed);
    }

    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return start(directory, localId, group, incarnation, index -> {}, (term, index, command) -> {});
    }

    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite)
            throws IOException {
        return start(directory, localId, group, incarnation, beforeLogFlush, beforeWrite, (sender, receiver) -> true);
    }

    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) throws IOException {
        return start(directory, localId, group, incarnation, beforeLogFlush, beforeWrite, allowPeerMessage,
                properties -> {});
    }

    /** {@code tuning} adjusts the Ratis properties last. Tests use it to shrink log segments. */
    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, Consumer<RaftProperties> tuning)
            throws IOException {
        return start(directory, localId, group, incarnation, beforeLogFlush, beforeWrite, allowPeerMessage, tuning,
                cut -> {});
    }

    /** {@code publisherHook} observes the checkpoint publication cut points. Tests use it to inject failures. */
    static RatisPointNode start(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, Consumer<RaftProperties> tuning,
            CheckpointPublisher.Hook publisherHook) throws IOException {
        return launch(directory, localId, group, incarnation, null, beforeLogFlush, beforeWrite, allowPeerMessage,
                StartupOption.FORMAT, tuning, publisherHook, null);
    }

    static RatisPointNode recover(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation)
            throws IOException {
        return recover(directory, localId, group, incarnation, index -> {}, (term, index, command) -> {},
                (sender, receiver) -> true);
    }

    static RatisPointNode recover(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage) throws IOException {
        return launch(directory, localId, group, incarnation, null, beforeLogFlush, beforeWrite, allowPeerMessage,
                StartupOption.RECOVER, properties -> {}, cut -> {}, null);
    }

    /** Like {@link #recover(Path, RaftPeerId, RaftGroup, ByteString)} with test hooks and Ratis tuning. */
    static RatisPointNode recover(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            RocksPointStore.BeforeWrite beforeWrite, BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage,
            Consumer<RaftProperties> tuning) throws IOException {
        return recover(directory, localId, group, incarnation, index -> {}, beforeWrite, allowPeerMessage, tuning);
    }

    /** Like the variant above, with the hook that runs on the log worker before it flushes an entry. */
    static RatisPointNode recover(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, Consumer<RaftProperties> tuning)
            throws IOException {
        return launch(directory, localId, group, incarnation, null, beforeLogFlush, beforeWrite, allowPeerMessage,
                StartupOption.RECOVER, tuning, cut -> {}, null);
    }

    /** The server that a voter joins instead of owning one, and what the voter does once it must stop (M2-00). */
    /**
     * {@code preferredLeader} and {@code membership} are null in a cluster without a keyspace map. {@code ended} hears that
     * the group has ended, maybe more than once, and must not block. {@code waitsForRoom} says whether a start waits while
     * other voters of the process may give the free space that it needs.
     */
    record Hosting(PeerServer peers, FailStop failStop, ProcessLimits limits, String preferredLeader,
            Membership membership, Consumer<Succession> ended, java.util.function.BooleanSupplier baseNotNeeded,
            CheckpointPublisher.Evidence writtenBase, boolean waitsForRoom, KeepDown keepDown) {}

    /**
     * Makes sure that the voter stays down after it met a command against its definition (ADR 0016 decision 6). In this
     * process it does so in any case, also if this throws because the mark cannot be written.
     */
    @FunctionalInterface
    interface KeepDown {
        void at(long group, long term, long index, String reason) throws IOException;
    }

    /**
     * A failure after Ratis was asked to add the division. Its files and threads may be in use, so nothing was closed:
     * only the end of the process releases them.
     */
    static final class NotReleased extends IOException {
        NotReleased(Throwable cause) {
            super("The voter failed to start and could not be released", cause);
        }
    }

    /**
     * Starts or recovers a voter on a shared server. The arguments are those of {@link #start} and {@link #recover};
     * {@code ownership} is null in a cluster without a keyspace map, as it always is for those two.
     */
    static RatisPointNode launchHosted(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, StartupOption option,
            Consumer<RaftProperties> tuning, Hosting hosting) throws IOException {
        return launch(directory, localId, group, incarnation, ownership, beforeLogFlush, beforeWrite, allowPeerMessage, option,
                tuning, cut -> {}, Objects.requireNonNull(hosting, "hosting"));
    }

    /** The groups of one range follow each other, and their voter here counts once (ADR 0014). */
    private static RaftGroupId limitsKey(RaftGroup group, Ownership ownership) {
        return ownership == null ? group.getGroupId() : RaftGroupId.valueOf(ownership.rangeId());
    }

    private static RatisPointNode launch(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, LongConsumer beforeLogFlush, RocksPointStore.BeforeWrite beforeWrite,
            BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, StartupOption option,
            Consumer<RaftProperties> tuning, CheckpointPublisher.Hook publisherHook, Hosting hosting)
            throws IOException {
        Objects.requireNonNull(directory, "directory");
        Objects.requireNonNull(tuning, "tuning");
        Objects.requireNonNull(localId, "localId");
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(incarnation, "incarnation");
        Objects.requireNonNull(beforeLogFlush, "beforeLogFlush");
        Objects.requireNonNull(beforeWrite, "beforeWrite");
        Objects.requireNonNull(allowPeerMessage, "allowPeerMessage");
        if (incarnation.size() != PointCommand.IDENTITY_BYTES || group.getPeer(localId) == null) {
            throw new IllegalArgumentException("A 16-byte incarnation and a local voter in the group are required");
        }
        int port = requireAddresses(group, localId, hosting == null ? null : hosting.peers());
        if (hosting != null) {
            hosting.peers().requireRoom(group);
        }
        boolean existing = option == StartupOption.RECOVER;
        Path log = directory.resolve("raft");
        var raftProperties = properties(log, port, tuning);
        // Before anything is written, so that a refused new voter leaves nothing behind.
        var limits = hosting == null ? ProcessLimits.single(raftProperties) : hosting.limits();
        var volumeCheck = requireVolume(directory, raftProperties, limits, limitsKey(group, ownership), !existing);
        var debtLimits = replayDebtLimits(raftProperties);
        VoterGenesis owner = existing ? VoterGenesis.open(directory, localId, group, incarnation, ownership)
                : VoterGenesis.create(directory, localId, group, incarnation, ownership);
        var identity = LocalCheckpoints.identity(group, incarnation, ownership);
        boolean recovering;
        try {
            // A first start that was cut short before its Raft directory was formatted starts again from nothing (M1-42).
            boolean unfinished = existing && FirstStart.unfinished(directory, group);
            if (unfinished) {
                FirstStart.discard(directory);
                requireVolume(directory, raftProperties, limits, limitsKey(group, ownership), true);
            }
            recovering = existing && !unfinished;
        } catch (IOException | RuntimeException | Error failure) {
            closeAfterFailure(owner, failure);
            throw failure;
        }
        PeerServer peers = null;
        boolean joining = false;
        var started = new ArrayList<Long>();
        var nodeReference = new java.util.concurrent.atomic.AtomicReference<RatisPointNode>();
        RocksPointStore store = null;
        CheckpointPublisher publisher = null;
        CheckpointTransferService transfer = null;
        LocalCheckpoints checkpoints = null;
        ScanRegistry scans = null;
        StorageSpace storage = null;
        RatisPointStateMachine built = null;
        PeerServer.Member joined = null;
        try {
            storage = storageSpace(raftProperties, directory, limits);
            storage.useVolumeCheck(volumeCheck);
            Duration sampleInterval = storageSampleInterval(raftProperties);
            Path checkpointRoot = directory.resolve("checkpoints");
            long replayThroughIndex = -1;
            RatisLogRecovery.Accepted accepted = null;
            var memory = limits.memory();
            Optional<CheckpointPublisher.Published> base = Optional.empty();
            if (recovering) {
                started.add(System.nanoTime());
                // First: what the log holds must be on the device before anything reads or counts it (M1-19).
                RatisLogRecovery.syncRetained(log, group);
                // Before a rebuild too: it checks the log and must not meet a batch that a power loss tore (M1-51).
                RatisLogRecovery.cutTornTail(log, group, LOG_BATCH_BYTES);
                removeStaleRestores(directory);
                StoreGenerations.removeLeftovers(directory);
                // As in an install.
                var rebuild = rebuildSettings(raftProperties, directory, limits.restarts().leftByImage(
                                limitsKey(group, ownership), mostToStart(raftProperties, debtLimits),
                                storageReserve(raftProperties)),
                        limits, hosting == null ? () -> false : hosting.baseNotNeeded());
                String resetToken = raftProperties.get(REBUILD_LIMIT_RESET_KEY);
                if (resetToken != null) {
                    // ADR 0011 decision 9: a new token starts a new limit window without any edit of the record.
                    RebuildRecord.applyReset(directory, resetToken, rebuild.clock().millis(), rebuild.events());
                }
                publisher = openOrRebuild(directory, log, localId, group, incarnation, ownership, publisherHook, rebuild,
                        hosting == null ? null : hosting.writtenBase());
                base = publisher.current();
                started.add(System.nanoTime());
                // Without a pointer the images may belong to a lost base. The specification allows an empty base
                // only when the full history from genesis can be replayed, and verify below demands exactly that:
                // a contiguous retained log from the first entry. A purged log must therefore never be accepted
                // here (M1-02d3b4 keeps that requirement when verify learns to start after a base).
                var loaded = PointRecoveryWitness.read(directory, incarnation);
                var witnesses = new ArrayList<>(loaded.positions());
                // The base is a durably applied position too: the retained log must hold it with the same term.
                base.ifPresent(b -> witnesses.add(new PointRecoveryWitness.Position(b.term(), b.index())));
                // A follower install records its base before publishing it, which is the only way a base may lie beyond
                // the retained log (M1-02e6a).
                accepted = RatisLogRecovery.verify(log, group, incarnation, ownership, LOG_BATCH_BYTES, witnesses,
                        base.map(b -> new PointRecoveryWitness.Position(b.term(), b.index())).orElse(null),
                        InstallRecord.read(directory), RebuildRecord.readBase(directory).orElse(null));
                replayThroughIndex = accepted.replayThroughIndex();
                RebuildRecord.retireBase(directory,
                        base.map(b -> new PointRecoveryWitness.Position(b.term(), b.index())));
                retireOldGenerations(directory, checkpointRoot, incarnation, loaded, witnesses, accepted, base);
                // ADR 0006 decision 7: the new generation needs its room, now that the old ones are gone.
                long replayed = replayedLog(log, group, base, accepted);
                if (base.isPresent() && accepted.coveredSegments().isEmpty()
                        && RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(raftProperties)
                        && storage.usable() - limits.promised()
                        < limits.restarts().toStart(storageReserve(raftProperties), replayed)
                                + storageHeadroom(raftProperties)) {
                    // It does not lead, so it keeps nothing (ADR 0003 decision 7), and the others cannot remove it.
                    // Without an install that log would be the only way for a follower to catch up.
                    KeptLog.removeBelow(currentLog(log, group), base.get().index());
                }
                var room = limits.restarts().admit(limitsKey(group, ownership), replayed,
                        mostToStart(raftProperties, debtLimits), storageReserve(raftProperties), storage::usable,
                        hosting != null && hosting.waitsForRoom(),
                        hosting == null ? () -> false : hosting.baseNotNeeded());
                storage.checkedForRestart(room.usableBytes());
                if (room.belowReserve()) {
                    LOG.log(System.Logger.Level.WARNING, "The voter of " + group.getGroupId() + " starts with "
                            + room.usableBytes() + " usable bytes, less than the reserve of the node, and does not compact"
                            + " until there are more");
                }
                // What a replay takes follows from the log only without RocksDB's own compactions (M2-08).
                memory = memory.holdingCompaction();
            } else {
                publisher = LocalCheckpoints.createPublisher(checkpointRoot, identity, publisherHook);
            }
            started.add(System.nanoTime());
            Path generation = directory.resolve(recovering
                    ? StoreGenerations.REPLAY_PREFIX + UUID.randomUUID() : StoreGenerations.GENESIS);
            if (base.isPresent()) {
                store = CheckpointRestore.restore(publisher, generation,
                        directory.resolve(RESTORE_PREFIX + UUID.randomUUID()), identity,
                        publisher.maxBytes(), beforeWrite, memory);
                if (!publisher.current().equals(base)) {
                    throw new StorageErrors.CheckFailed("The published base changed during restart");
                }
            } else {
                store = recovering ? RocksPointStore.create(generation,
                        directory.resolve(RESTORE_PREFIX + UUID.randomUUID()), incarnation, beforeWrite,
                                memory)
                        : RocksPointStore.create(generation, incarnation, beforeWrite, limits.memory());
                // The new generation is a witness for what it applies from now on: its directory entry must survive a
                // power loss. The restore path syncs it already.
                StoreGenerations.syncDirectory(directory);
            }
            if (recovering) {
                // A stop between the format and the removal of the mark leaves the mark.
                FirstStart.finished(directory);
            } else {
                FirstStart.format(directory, group, raftProperties.getLong(FIRST_TERM_KEY, 0L));
            }
            // The store may compact from now on, and that must not keep the process from ending.
            ProcessExit.skipHandlers();
            // Superseded images go only now, after the base has been verified against the log and used.
            publisher.pruneSuperseded();
            // An I/O error while pruning fences the publisher (ADR 0007), and this start then stops here.
            publisher.current();
            if (accepted != null) {
                // Only after the installed base is restored: the log below it is then redundant. Ratis counts what the
                // log holds as flushed, so the mark names its last entry first (M1-51).
                RatisLogRecovery.settle(log, group, accepted);
            }
            started.add(System.nanoTime());
            store.requireDefinitions(ownership);
            checkpoints = LocalCheckpoints.over(publisher, store, identity);
            TermIndex restoredBase = base.map(b -> TermIndex.valueOf(b.term(), b.index())).orElse(null);
            var machine = new RatisPointStateMachine(store, group, incarnation, beforeLogFlush, replayThroughIndex,
                    checkpoints, restoredBase);
            built = machine;
            machine.useOwnership(ownership, hosting == null ? null : hosting.membership());
            if (hosting != null) {
                machine.onEnd(hosting.ended());
                machine.onMismatch(hosting.keepDown());
            }
            machine.useLimits(limits);
            boolean followerInstall = raftProperties.getBoolean(FOLLOWER_INSTALL_KEY, true);
            var profile = new ClusterProfile(followerInstall,
                    raftProperties.getBoolean(CHECKPOINT_TRANSFER_KEY, true));
            var committed = store.committedProfile();
            if (committed.isPresent() && !committed.get().equals(profile)) {
                // ADR 0003 decision 8: a voter runs the switches that the cluster's first bootstrap fixed.
                throw new IOException(RatisPointStateMachine.profileMismatch(committed.get(), profile));
            }
            machine.useProfile(profile);
            machine.useFailStop(hosting == null ? failStop(raftProperties) : hosting.failStop());
            // A prune runs under the publisher monitor: failing stop from another thread adds no lock order edge.
            publisher.onStorageIoError(error -> machine.failStopLater(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED,
                    error));
            machine.useCheckpointBackoff(checkpointBackoff(raftProperties));
            machine.useCheckpointTrigger(RaftServerConfigKeys.Snapshot.autoTriggerThreshold(raftProperties));
            long submissionTimeout = submissionTimeout(raftProperties);
            scans = new ScanRegistry(System::nanoTime, ScanRegistry.MAX_PINS, scanLease(raftProperties),
                    scanTerminalHold(raftProperties), new AnswerHold(limits.heldAnswers()));
            var views = scans;
            long writtenLimit = scanWrittenLimit(raftProperties, directory);
            scans.useLimits(scanMaxAge(raftProperties), () -> limits.extendedViews().enforce(writtenLimit));
            machine.useScans(scans);
            var record = recovering ? InstallRecord.read(directory) : List.<PointRecoveryWitness.Position>of();
            for (var position : record) {
                machine.keepInstallRecordUntilBeyond(position.index(), directory);
            }
            if (followerInstall) {
                long reloadDeadline = raftProperties.getLong(INSTALL_RELOAD_DEADLINE_KEY,
                        DEFAULT_INSTALL_RELOAD_DEADLINE_MILLIS);
                if (reloadDeadline <= 0 || reloadDeadline > Duration.ofDays(1).toMillis()) {
                    throw new IllegalArgumentException("The install reload deadline must be between 1 ms and one day");
                }
                var install = new FollowerInstall(machine, publisher, group, identity, localId, directory,
                        beforeWrite, Duration.ofSeconds(60), Duration.ofMillis(reloadDeadline));
                var space = storage;
                long most = mostToStart(raftProperties, debtLimits);
                install.useRoom(limits.restarts().leftByImage(limitsKey(group, ownership), most,
                        storageReserve(raftProperties)), () -> space.hasFree(space.reserveBytes()));
                install.useLimits(limits);
                machine.useInstall(install);
            }
            if (raftProperties.getBoolean(CHECKPOINT_TRANSFER_KEY, true)) {
                transfer = new CheckpointTransferService(publisher, identity,
                        group.getPeers().stream().map(peer -> peer.getId().toString())
                                .collect(java.util.stream.Collectors.toSet()), (file, offset) -> {},
                        error -> machine.failStop(RatisPointStateMachine.TRANSFER_STORAGE_FAILED, error));
                // ADR 0011 decision 8: a rebuilding peer that needs a newer base than this one gets it captured.
                transfer.onOlderThanRequested(minimum -> {
                    if (machine.storedIndex() < minimum) {
                        return false;
                    }
                    // "Being captured" only when a capture was requested; otherwise the requester hears that this
                    // base is too old and asks again later.
                    var running = nodeReference.get();
                    return running != null && running.requestCheckpointQuietly();
                });
            }
            var member = new PeerServer.Member(group, machine, transfer, allowPeerMessage,
                    hosting == null);
            joined = member;
            if (hosting == null) {
                peers = PeerServer.forOne(localId, raftProperties, member, group);
            } else {
                joining = true;
                hosting.peers().add(member, group, log);
                peers = hosting.peers();
            }
            var server = peers.server();
            server.getDivision(group.getGroupId());
            limits.extendedViews().add(scans);
            scans.startSweeper();
            var node = new RatisPointNode(peers, member, group.getGroupId(), incarnation, machine, owner,
                    scans);
            node.raftLog = (org.apache.ratis.server.raftlog.RaftLogBase) node.division().getRaftLog();
            node.storage = storage;
            node.limits = limits;
            node.limitsKey = limitsKey(group, ownership);
            node.mostToStart = mostToStart(raftProperties, debtLimits);
            node.rebuilds = rebuildSettings(raftProperties, directory, limits.restarts().leftByImage(
                    limitsKey(group, ownership), node.mostToStart, storageReserve(raftProperties)), limits, () -> false);
            if (checkpoints != null) {
                long age = raftProperties.getLong(IMAGE_READ_AGE_KEY, ImageRead.MAX_AGE.toMillis());
                if (age <= 0 || age > Duration.ofDays(1).toMillis()) {
                    throw new IllegalArgumentException("The age of an image's read must be between 1 ms and one day");
                }
                node.imageRead = new ImageRead(checkpoints, localId + " " + group.getGroupId(), Duration.ofMillis(age),
                        System::nanoTime,
                        error -> machine.failStopLater(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED, error));
            }
            node.voterRoot = directory;
            node.publisher = publisher;
            node.keptLogSilence = publisher == null ? 0 : keptLogSilence(raftProperties);
            node.keptLogMost = debtLimits == null ? 0 : debtLimits.maxBytes();
            if (node.keptLogSilence > 0) {
                machine.useKeptLog(node::coveredLogMayGo);
            }
            nodeReference.set(node);
            if (debtLimits != null) {
                var division = server.getDivision(group.getGroupId());
                node.replayDebt = new ReplayDebt(() -> division.getRaftStorage().getStorageDir().getCurrentDir().toPath(),
                        () -> machine.publishedBase().map(TermIndex::getIndex).orElse(-1L), System::nanoTime,
                        debtLimits);
            }
            node.identity = identity;
            for (var peer : group.getPeers()) {
                if (!peer.getId().equals(localId)) {
                    node.others.put(peer.getId().toString(), peer.getAddress());
                }
            }
            node.syncProbe = new SyncProbe(directory,
                    failure -> machine.failStopLater(RatisPointStateMachine.SYNC_PROBE_FAILED, failure));
            if (transfer != null) {
                transfer.onStatus(node::voterStatus);
                if (debtLimits != null) {
                    // Without the peer service no voter could answer, and without the bound nothing is held.
                    node.handover = new LeaderHandover(localId.toString(), group.getPeers().size(),
                            node.new HandoverNode(),
                            handoverAfter(raftProperties), debtLimits.markBytes(),
                            Duration.ofMillis(ELECTION_TIMEOUT_MAX.toLong(TimeUnit.MILLISECONDS)), System::nanoTime,
                            preference(raftProperties, hosting));
                }
            }
            machine.useReportRequest(() -> java.util.concurrent.locks.LockSupport.unpark(node.reporter));
            var registry = scans;
            storage.useActions(new StorageSpace.Actions() {
                @Override
                public void requestCheckpoint() {
                    node.requestCheckpointQuietly();
                    node.requestRecapture();
                }

                @Override
                public void cancelCompaction() {
                    machine.cancelCompaction();
                }

                @Override
                public void releaseViews() {
                    registry.endAll();
                }

                @Override
                public void releaseExtendedViews() {
                    registry.endExtended();
                }

                @Override
                public void probeFailed(Throwable failure) {
                    machine.spaceProbeFailed(failure);
                }

                @Override
                public void volumeUnsafe(VolumeCheck.UnsafeVolume failure) {
                    machine.volumeUnsafe(failure);
                }
            });
            storage.start(sampleInterval, localId.toString());
            node.transferService = transfer;
            node.scanRpc = raftProperties.getBoolean(SCAN_RPC_KEY, true);
            node.scanPageLimit = scanPageLimit(raftProperties);
            node.submissionTimeoutMillis = submissionTimeout;
            // After everything that can fail: the catch below does not stop this thread.
            node.reporter.start();
            if (node.handover != null) {
                node.handover.start();
            }
            var watch = new LeaderProgressWatch(localId.toString(), node.new Progress(server.getDivision(group.getGroupId())),
                    TimeUnit.MILLISECONDS.toNanos(leaderStallLimit(raftProperties)), machine::progressStalled);
            node.progressWatch = watch;
            watch.start();
            // Last: a start that fails before this point throws, and the close of its division is not a fail stop.
            machine.startedRunning();
            if (recovering) {
                logStart(group, base, started);
            }
            return node;
        } catch (IOException | RuntimeException | Error failure) {
            if (joining) {
                // Ratis closes neither a division that it could not start nor names it any more, and another process of
                // the voter must not open the directory meanwhile.
                throw new NotReleased(failure);
            }
            var unfinished = nodeReference.get();
            if (unfinished != null) {
                unfinished.stopThreads();
            }
            // Every part, whatever the ones before it did.
            boolean closed = closeAfterFailure(storage, failure) & closeAfterFailure(scans, failure)
                    & closeAfterFailure(peers, failure) & closeAfterFailure(built, failure)
                    & closeAfterFailure(checkpoints == null ? publisher : checkpoints, failure)
                    & closeAfterFailure(store, failure);
            if (closed && endedAfterFailure(unfinished, built, joined, localId, failure)) {
                closeAfterFailure(owner, failure);
            } else {
                failure.addSuppressed(stillLocked(null));
            }
            if (recovering && failure instanceof CompletionException) {
                throw new IOException("Ratis could not recover the retained voter log", failure);
            }
            throw failure;
        }
    }

    /** Says what a restart spent its time on. */
    private static void logStart(RaftGroup group, Optional<CheckpointPublisher.Published> base, List<Long> at) {
        at.add(System.nanoTime());
        var took = new ArrayList<String>();
        for (int i = 1; i < at.size(); i++) {
            took.add(List.of("base", "log", "store", "peers").get(i - 1) + " "
                    + TimeUnit.NANOSECONDS.toMillis(at.get(i) - at.get(i - 1)) + " ms");
        }
        LOG.log(System.Logger.Level.INFO, "The voter of " + group.getGroupId() + " started with a base of "
                + base.map(published -> published.manifest().totalBytes() >> 20).orElse(0L) + " MiB. It took: "
                + String.join(", ", took));
    }

    /**
     * ADR 0006 decision 2, after the retained log was verified against every witness: makes the base the restart relies
     * on durable, records the positions that still need checking in a new witness ledger, and retires every old
     * generation, the genesis included. From here a stop leaves the ledger, which the next restart reads instead of
     * the generations. The ledger keeps every position the log matched, the highest witness, which sets the serving
     * fence, and the base; it leaves out only positions that the base covers below the retained log.
     */
    private static void retireOldGenerations(Path voterRoot, Path checkpointRoot, ByteString incarnation,
            PointRecoveryWitness.Loaded loaded, List<PointRecoveryWitness.Position> witnesses,
            RatisLogRecovery.Accepted accepted, Optional<CheckpointPublisher.Published> base) throws IOException {
        // A kill right after a publication's pointer rename can leave a switched pointer that only the page cache
        // holds (M1-04c). The ledger may name that base, so the switch must be durable first.
        StoreGenerations.syncDirectory(checkpointRoot);
        var ledger = new ArrayList<>(accepted.matched());
        witnesses.stream().max(java.util.Comparator.comparingLong(PointRecoveryWitness.Position::index))
                .ifPresent(ledger::add);
        base.ifPresent(b -> ledger.add(new PointRecoveryWitness.Position(b.term(), b.index())));
        WitnessLedger.write(voterRoot, incarnation, ledger);
        for (Path generation : loaded.generations()) {
            StoreGenerations.retire(voterRoot, generation);
        }
    }

    /**
     * Opens the checkpoint root, and first rebuilds it from a peer when its content is damaged, when an interrupted
     * rebuild left none, or when its pointer is gone while the retained log starts after the first entry, which no
     * purge allows without a published base (ADR 0011 decision 2). Every other failure is thrown as before.
     */
    private static CheckpointPublisher openOrRebuild(Path directory, Path log, RaftPeerId localId, RaftGroup group,
            ByteString incarnation, Ownership ownership, CheckpointPublisher.Hook hook, BaseRebuild.Settings settings,
            CheckpointPublisher.Evidence evidence) throws IOException {
        Path root = directory.resolve(BaseRebuild.ROOT);
        if (BaseRebuild.prepare(directory)) {
            BaseRebuild.rebuild(directory, log, group, incarnation, ownership, localId, LOG_BATCH_BYTES,
                    "An interrupted rebuild left no checkpoint root", settings);
        }
        CheckpointPublisher publisher;
        try {
            publisher = LocalCheckpoints.openPublisher(root, group, incarnation, ownership, hook, evidence);
        } catch (StorageErrors.BaseDamaged damaged) {
            BaseRebuild.rebuild(directory, log, group, incarnation, ownership, localId, LOG_BATCH_BYTES, damaged.getMessage(),
                    settings);
            publisher = LocalCheckpoints.openPublisher(root, group, incarnation, ownership, hook);
        }
        try {
            long first = RatisLogRecovery.firstRetainedIndex(log, group);
            if (publisher.current().isEmpty() && first > 0) {
                publisher.close();
                publisher = null;
                BaseRebuild.rebuild(directory, log, group, incarnation, ownership, localId, LOG_BATCH_BYTES,
                        "The checkpoint pointer is missing while the retained Raft log starts at index " + first,
                        settings);
                publisher = LocalCheckpoints.openPublisher(root, group, incarnation, ownership, hook);
            }
            BaseRebuild.finish(directory);
            return publisher;
        } catch (IOException | RuntimeException | Error failure) {
            if (publisher != null) {
                publisher.close();
            }
            throw failure;
        }
    }

    /** Test seam: a hook and an event listener for the rebuild of the voter in one directory. */
    record RebuildSeam(BaseRebuild.Hook hook, Consumer<String> events) {}

    static final java.util.Map<Path, RebuildSeam> REBUILD_SEAMS = new java.util.concurrent.ConcurrentHashMap<>();

    /** How the voter of {@code range} gets the state of a group that it joins: with the limits of a rebuild. */
    static SuccessorDirectory.Source sourceFrom(List<String> addresses, RaftPeerId localId, Path directory,
            RaftGroupId range, Consumer<RaftProperties> tuning, ProcessLimits limits,
            java.util.function.BooleanSupplier givenUp) {
        var properties = properties(directory, 0, tuning);
        long most = mostToStart(properties, replayDebtLimits(properties));
        return sourceFrom(addresses, localId, directory, tuning, limits, limits.rebuilds(), ByteString.EMPTY, null,
                givenUp, limits.restarts().leftByImage(range, most, storageReserve(properties)),
                new CheckpointFetcher.Progress());
    }

    /**
     * How a voter that was prepared copies a state before it is named (ADR 0014 decision 6). Nothing waits for it, so it
     * has a deadline of its own, which starts when it gets its turn.
     */
    static SuccessorDirectory.Source copyFrom(String address, RaftPeerId localId, ByteString preparedId, Path directory,
            Consumer<RaftProperties> tuning, ProcessLimits limits, java.util.function.BooleanSupplier givenUp,
            CheckpointFetcher.Progress progress) {
        long deadline = properties(directory, 0, tuning).getLong(COPY_DEADLINE_KEY, DEFAULT_COPY_DEADLINE_MILLIS);
        if (deadline <= 0 || deadline > Duration.ofDays(30).toMillis()) {
            throw new IllegalArgumentException("The deadline of a copy in advance must be at most 30 days");
        }
        long reserve = storageReserve(properties(directory, 0, tuning));
        return sourceFrom(List.of(address), localId, directory, tuning, limits, limits.copies(), preparedId,
                Duration.ofMillis(deadline), givenUp, free -> limits.restarts().leftByCopy(reserve), progress);
    }

    private static SuccessorDirectory.Source sourceFrom(List<String> addresses, RaftPeerId localId, Path directory,
            Consumer<RaftProperties> tuning, ProcessLimits limits, Turns turns, ByteString preparedId,
            Duration fromTurn, java.util.function.BooleanSupplier givenUp, java.util.function.LongUnaryOperator left,
            CheckpointFetcher.Progress progress) {
        var settings = rebuildSettings(properties(directory, 0, tuning), directory, left, limits, givenUp);
        return (identity, stage, maxBytes, known) -> {
            long asked = System.nanoTime();
            IOException failure = null;
            try (var turn = turns.take(() -> givenUp.getAsBoolean()
                    || fromTurn == null && System.nanoTime() - asked >= settings.deadline().toNanos())) {
                if (turn == null) {
                    throw new UnavailableException("Another voter of this process fetches a state");
                }
                long until = fromTurn == null ? asked + settings.deadline().toNanos()
                        : System.nanoTime() + fromTurn.toNanos();
                for (String address : addresses) {
                    try {
                        return CheckpointFetcher.fetch(address, identity, localId.toString(), 1, stage, maxBytes,
                                settings.idleTimeout(), Duration.ofNanos(Math.max(1, until - System.nanoTime())),
                                left, limits, givenUp, new CheckpointFetcher.Wish(preparedId, known, progress));
                    } catch (IOException failed) {
                        if (StorageErrors.isIoError(failed) || failed instanceof CheckpointFetcher.KnownDamaged) {
                            throw failed;
                        }
                        if (failure == null) {
                            failure = new UnavailableException("No voter of the group gave its state");
                        }
                        failure.addSuppressed(failed);
                    }
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("Interrupted while waiting to fetch a state");
            }
            throw failure;
        };
    }

    private static BaseRebuild.Settings rebuildSettings(RaftProperties properties, Path directory,
            java.util.function.LongUnaryOperator left, ProcessLimits limits, java.util.function.BooleanSupplier givenUp) {
        String mode = properties.get(REBUILD_KEY, "automatic");
        if (!mode.equals("automatic") && !mode.equals("never")) {
            throw new IllegalArgumentException("The rebuild mode must be automatic or never");
        }
        long idle = properties.getLong(REBUILD_IDLE_TIMEOUT_KEY, DEFAULT_REBUILD_IDLE_TIMEOUT_MILLIS);
        long deadline = properties.getLong(REBUILD_DEADLINE_KEY, DEFAULT_REBUILD_DEADLINE_MILLIS);
        if (idle <= 0 || idle > Duration.ofHours(1).toMillis() || deadline <= 0
                || deadline > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException(
                    "The rebuild idle timeout must be at most one hour and its deadline at most one day");
        }
        var seam = REBUILD_SEAMS.get(directory.toAbsolutePath().normalize());
        Consumer<String> standard = BaseRebuild.Settings.standardError();
        Consumer<String> events = seam == null ? standard : standard.andThen(seam.events());
        return new BaseRebuild.Settings(mode.equals("automatic"), Duration.ofMillis(idle), Duration.ofMillis(deadline),
                left, limits, java.time.Clock.systemUTC(), seam == null ? step -> {} : seam.hook(), events, givenUp);
    }

    /**
     * The rebuild of a damaged base from a peer at start (ADR 0011): {@code automatic} (the default) or {@code never},
     * which refuses the start as before.
     */
    static final String REBUILD_KEY = "hisardb.point.rebuild";

    /**
     * How old the read of an image may be when a group ends, in milliseconds (default 10 minutes). One that took more
     * than half of that may be twice as old as it took (ADR 0009, amendment M2B-07).
     */
    static final String IMAGE_READ_AGE_KEY = "hisardb.point.image-read.max-age-ms";

    /**
     * A token that the operator changes to start a new window of the rebuild limit (ADR 0011 decision 9), without any
     * edit of the voter directory. The same token again resets nothing.
     */
    static final String REBUILD_LIMIT_RESET_KEY = "hisardb.point.rebuild.limit-reset";

    /** How long a rebuild fetch may receive nothing before it leaves the peer, in milliseconds (default one minute). */
    static final String REBUILD_IDLE_TIMEOUT_KEY = "hisardb.point.rebuild.idle-timeout-ms";

    /** How long a rebuild may try the peers before the start is refused, in milliseconds (default 30 minutes). */
    static final String REBUILD_DEADLINE_KEY = "hisardb.point.rebuild.deadline-ms";

    /**
     * How long a copy in advance may take from one voter, in milliseconds (default one day). One that needs longer never
     * ends, because only a whole copy is kept. The idle timeout of a rebuild covers a source that hangs.
     */
    static final String COPY_DEADLINE_KEY = "hisardb.point.copy.deadline-ms";

    static final long DEFAULT_COPY_DEADLINE_MILLIS = Duration.ofDays(1).toMillis();
    static final long DEFAULT_REBUILD_IDLE_TIMEOUT_MILLIS = 60_000;
    static final long DEFAULT_REBUILD_DEADLINE_MILLIS = Duration.ofMinutes(30).toMillis();

    /**
     * The rebuild counters for metrics (ADR 0011 decision 9): rebuilds ever recorded, in the last day, and the time and
     * cause of the last one. Read from the durable history, so they survive restarts.
     */
    RebuildRecord.Counters rebuildCounters() throws IOException {
        return RebuildRecord.Counters.of(RebuildRecord.readHistory(voterRoot), System.currentTimeMillis());
    }

    /** Removes generations that an interrupted restart built under a staging name. They are never authoritative. */
    private static void removeStaleRestores(Path voterRoot) throws IOException {
        try (var candidates = Files.newDirectoryStream(voterRoot, RESTORE_PREFIX + "*")) {
            for (Path stale : candidates) {
                CheckpointStage.deleteTree(stale);
            }
        }
    }

    private CheckpointTransferService transferService;
    private volatile Path voterRoot;
    private volatile StorageSpace storage;
    private volatile ProcessLimits limits;
    private volatile RaftGroupId limitsKey;
    private volatile long mostToStart;
    private volatile BaseRebuild.Settings rebuilds;
    /** Null without checkpoints. */
    private volatile ImageRead imageRead;
    private volatile ReplayDebt replayDebt;

    /** The free-space level of this voter (ADR 0006). Package-private for tests, which may replace its probe. */
    StorageSpace storage() {
        return storage;
    }

    /**
     * Asks for a checkpoint without waiting, so that Ratis can purge the log. Called when space is low and by the replay
     * debt mark. A one-shot request is deposited only while the backoff is ready (ADR 0009 decision A5, revised).
     */
    boolean requestCheckpointQuietly() {
        return requestCheckpointQuietly(false);
    }

    private boolean requestCheckpointQuietly(boolean replacing) {
        if (stateMachine.requestCheckpoint(replacing)) {
            sendSnapshotRequest();
            return true;
        }
        return false;
    }

    private final java.util.concurrent.atomic.AtomicBoolean recaptureRequested =
            new java.util.concurrent.atomic.AtomicBoolean();

    /**
     * Below Normal, lets the report thread replace the published image if it alone holds tables (ADR 0009 decision E).
     * The capture runs there, so that the space sampler keeps sampling meanwhile.
     */
    private void requestRecapture() {
        compactionRequested.set(true);
        recaptureRequested.set(true);
        java.util.concurrent.locks.LockSupport.unpark(reporter);
    }

    /** Set with {@link #recaptureRequested}, but it outlasts a pending publication, which must end before a step. */
    private final java.util.concurrent.atomic.AtomicBoolean compactionRequested =
            new java.util.concurrent.atomic.AtomicBoolean();
    /** How long the next round waits for the image that replaces the one a round left behind. */
    private static final long NEXT_ROUND_NANOS = TimeUnit.SECONDS.toNanos(60);
    /**
     * Until when the report thread tries to start the next round, or 0. A new image may come through Ratis, which starts
     * its capture some time after it was asked and can drop a request that meets the end of an earlier one. So the
     * thread asks again while the image holds replaced tables, but only up to the second image after the round: the
     * first one may have been captured before the round ended, and RocksDB's own compactions replace tables all the time.
     */
    private volatile long nextRoundUntil;
    /** How many images were published when the last round ended. */
    private volatile long imagesAtRoundEnd;
    private final java.util.concurrent.atomic.AtomicBoolean compacting =
            new java.util.concurrent.atomic.AtomicBoolean();

    /**
     * Below Normal, starts a round of compaction steps if the published image has no space to give back (ADR 0009
     * decision F). It runs on a thread of its own, because it can take seconds while the report thread watches the
     * replay debt. The image is replaced after a round, and then the next round starts, until one finds no step to run
     * or the voter is Normal. Then only the sampler's next request looks again. Returns whether a round was started.
     */
    private boolean startCompactionStep(StorageSpace space) {
        if (compacting.get() || !stateMachine.compactionAllowed() || !compacting.compareAndSet(false, true)) {
            return false;
        }
        long until = nextRoundUntil;
        nextRoundUntil = 0;
        compactionThread = Thread.ofPlatform().daemon().name("hisardb-value-compaction").start(() -> {
            var outcome = ValueCompactor.Outcome.BUSY;
            try {
                outcome = stateMachine.compactDeletedValues(space::roomAboveReserve);
            } finally {
                boolean compacted = outcome == ValueCompactor.Outcome.COMPACTED;
                if (compacted) {
                    imagesAtRoundEnd = stateMachine.imagesPublished();
                    nextRoundUntil = System.nanoTime() + NEXT_ROUND_NANOS;
                } else if (outcome == ValueCompactor.Outcome.BUSY) {
                    // A capture came first, or an image that arrives, or RocksDB compacts by itself, perhaps only what
                    // the new image flushed. Asked again in a second: a copy in advance leaves a step only a moment
                    // between two files.
                    nextRoundUntil = until;
                    compactionRequested.set(true);
                }
                compacting.set(false);
                if (compacted) {
                    // The image still holds the tables the step replaced.
                    requestCheckpointQuietly();
                    recaptureRequested.set(true);
                    java.util.concurrent.locks.LockSupport.unpark(reporter);
                }
            }
        });
        return true;
    }

    /** How many compaction steps ran to give back deleted values. Exported as a metric. */
    long compactions() {
        return stateMachine.compactions();
    }

    /** How many compaction steps were canceled. Exported as a metric. */
    long canceledCompactions() {
        return stateMachine.canceledCompactions();
    }

    /** What the last look for a compaction step came to, if there was one. Exported as a metric. */
    Optional<ValueCompactor.Result> lastCompaction() {
        return stateMachine.lastCompaction();
    }

    /** How many captures were started to replace the image at its own position. Exported as a metric. */
    long recaptures() {
        return stateMachine.recaptures();
    }

    /** Test hook: observe the chunks that the transfer service sends. Needs the transfer switch. */
    void onTransferChunk(CheckpointTransferService.Hook hook) {
        transferService.onChunk(hook);
    }

    /** Test hook: runs at the steps of a follower install. Needs the follower install switch. */
    void onInstallStep(FollowerInstall.Hook hook) {
        stateMachine.install().orElseThrow().onStep(hook);
    }

    /** Test hook for holding a reload until the state machine enters orderly shutdown. */
    boolean orderlyCloseStarted() {
        return stateMachine.orderlyCloseStarted();
    }

    /** Test hook: observe the follower installation callbacks. */
    void observeInstall(RatisPointStateMachine.InstallObserver observer) {
        stateMachine.observeInstall(observer);
    }

    /** Test hook. */
    RaftServer.Division division() throws IOException {
        return server.getDivision(groupId);
    }

    /** The collections that this voter has applied. Others may be committed, see {@link #confirm}. */
    Definitions definitions() {
        return stateMachine.definitions();
    }

    /**
     * Commits an entry that changes nothing. If that succeeds, this voter leads and has applied all that was committed
     * before the call.
     */
    CompletableFuture<Void> confirm() {
        byte[] nobody = new byte[PointCommand.IDENTITY_BYTES];
        java.util.concurrent.ThreadLocalRandom.current().nextBytes(nobody);
        // Without a reservation the marker pins nothing.
        return propose(new PointCommand.ScanMarker(ByteString.copyFrom(nobody))).thenApply(applied -> null);
    }

    /** Test hook. */
    RatisPointStateMachine machine() {
        return stateMachine;
    }

    /** How many times Ratis has reloaded this node's state machine from an installed base. */
    long reloadsStarted() {
        return stateMachine.reloadsStarted();
    }

    /** Test hook: runs at the local checkpoint cuts (captured, hashing) of this voter. */
    void onLocalCheckpointCut(LocalCheckpoints.Hook hook) {
        stateMachine.onLocalCheckpointCut(hook);
    }

    /** How many background publications failed, cancellations excluded. */
    long failedPublications() {
        return stateMachine.failedPublications();
    }

    /** The base Ratis last took from the state machine (ADR 0009 decision A4). */
    Optional<TermIndex> reportedBase() {
        return stateMachine.reportedBase();
    }

    /** The snapshot index Ratis itself holds: the last base {@code takeSnapshot} returned, which bounds its purge. */
    long ratisSnapshotIndex() throws IOException {
        return server.getDivision(groupId).getRaftLog().getSnapshotIndex();
    }

    /**
     * Test hook: the creation gap of the snapshot requests this node sends (normally 1). A gap above the applied index
     * makes Ratis answer each request from its gap check without calling {@code takeSnapshot}.
     */
    void useSnapshotRequestGap(long gap) {
        snapshotRequestGap = gap;
    }

    private volatile long snapshotRequestGap = 1;

    /** The first index the Raft log still holds: it rises when Ratis purges. */
    long logStartIndex() throws IOException {
        return server.getDivision(groupId).getRaftLog().getStartIndex();
    }

    /** The newest base this process published or restored, including one installed from the leader. */
    Optional<TermIndex> publishedBase() {
        return stateMachine.publishedBase();
    }

    /** What the last failed step of a follower install attempt was, if installation is enabled and one failed. */
    Optional<Throwable> installFailure() {
        return stateMachine.installFailure();
    }

    /** The base the point store was restored from at start, if restart used one. */
    Optional<TermIndex> restoredFrom() {
        return stateMachine.restoredFrom();
    }

    ByteString incarnation() {
        return incarnation;
    }

    long currentTerm() throws IOException {
        return server.getDivision(groupId).getInfo().getCurrentTerm();
    }

    /** Whether the state machine is fenced and refuses to serve until a restart. */
    boolean isFenced() {
        return stateMachine.isFenced();
    }

    /** For tests that break a connection. */
    RaftServer raftServer() {
        return server;
    }

    boolean isLeader() throws IOException {
        return server.getDivision(groupId).getInfo().isLeader();
    }

    record LogProgress(long flushed, long committed, long applied) {}

    private volatile LeaderProgressWatch progressWatch;

    /** The longest times without progress while leading, in milliseconds, by kind. */
    java.util.Map<LeaderProgressWatch.Stall, Long> longestStalls() {
        return progressWatch.longestMillis();
    }

    /** This voter for its {@link LeaderProgressWatch}: atomic values, except in the two methods that may wait. */
    private final class Progress implements LeaderProgressWatch.Voter {
        private final org.apache.ratis.server.DivisionInfo info;
        private final org.apache.ratis.server.raftlog.RaftLog log;

        private Progress(RaftServer.Division division) {
            this.info = division.getInfo();
            this.log = division.getRaftLog();
        }

        @Override
        public boolean leads() {
            // A closing server ends its leadership first, but keeps the role.
            return info.isLeader() && info.getLifeCycleState().isRunning();
        }

        @Override
        public long term() {
            return info.getCurrentTerm();
        }

        @Override
        public long committed() {
            return log.getLastCommittedIndex();
        }

        @Override
        public long applied() {
            return stateMachine.getLastAppliedTermIndex().getIndex();
        }

        @Override
        public long flushed() {
            return log.getFlushIndex();
        }

        @Override
        public long appended() {
            var last = log.getLastEntryTermIndex();
            return last == null ? -1 : last.getIndex();
        }

        @Override
        public void passAdmission() {
            var debt = replayDebt;
            if (debt != null) {
                debt.awaitSampling();
            }
            stateMachine.passMonitor();
        }
    }

    /** Samples the three indexes independently without waiting for point application. */
    LogProgress logProgress() throws IOException {
        var log = server.getDivision(groupId).getRaftLog();
        return new LogProgress(log.getFlushIndex(), log.getLastCommittedIndex(),
                stateMachine.getLastAppliedTermIndex().getIndex());
    }

    /**
     * A one-line summary of this voter's Raft state for diagnostics: role, term, leader, the last log entry, the flush,
     * commit, applied, snapshot and start indexes, and on a leader each follower's last RPC age with the next and match
     * indexes Ratis keeps for it (in the order of its log appenders). Each value is read separately, not atomically.
     */
    String raftStateSummary() throws IOException {
        var division = server.getDivision(groupId);
        var info = division.getInfo();
        var log = division.getRaftLog();
        var summary = new StringBuilder()
                .append("role=").append(info.getCurrentRole())
                .append(" term=").append(info.getCurrentTerm())
                .append(" leader=").append(info.getLeaderId())
                .append(" last=").append(log.getLastEntryTermIndex())
                .append(" flushed=").append(log.getFlushIndex())
                .append(" committed=").append(log.getLastCommittedIndex())
                .append(" applied=").append(stateMachine.getLastAppliedTermIndex().getIndex())
                .append(" snapshot=").append(log.getSnapshotIndex())
                .append(" start=").append(log.getStartIndex());
        if (info.isLeader()) {
            summary.append(" followers=").append(info.getRoleInfoProto().getLeaderInfo().getFollowerInfoList().stream()
                            .map(f -> f.getId().getId().toStringUtf8() + "@" + f.getLastRpcElapsedTimeMs() + "ms")
                            .toList())
                    .append(" next=").append(java.util.Arrays.toString(info.getFollowerNextIndices()))
                    .append(" match=").append(java.util.Arrays.toString(info.getFollowerMatchIndices()));
        }
        return summary.toString();
    }

    /**
     * Publishes a checkpoint that covers the applied prefix, waits until Ratis has taken it, and returns the base this
     * process has published (ADR 0009 decisions A4 and A6). The capture runs on this thread and the publication in the
     * background; this thread waits for both, never under a lock. A capture or publication that this call started and
     * that failed fails the call, as does a fenced or closed state machine. Without an applied bootstrap the base may
     * stay empty, so callers compare the returned position with what they need.
     */
    Optional<TermIndex> takeCheckpoint(long timeoutSeconds) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        long stored = stateMachine.storedIndex();
        stateMachine.checkpointCovering(stored, deadline, false);
        stateMachine.awaitReported(deadline);
        var base = stateMachine.publishedBase();
        if (base.isPresent() && base.get().getIndex() >= stored) {
            // Durable and covering the request: an install or a fail stop that began since does not undo it.
            return base;
        }
        stateMachine.checkActive();
        return base;
    }

    /**
     * Sends Ratis a snapshot request without waiting for it, so that it calls {@code takeSnapshot} on its updater even
     * when the log is idle. The reply proves nothing: Ratis also answers from its gap check and its request timeout.
     */
    private void sendSnapshotRequest() {
        try {
            snapshotRequest();
        } catch (RuntimeException ignored) {
            // Sent again by the report thread or at a later sample.
        }
    }

    /** Sends Ratis one snapshot request and returns its reply. Package-private so that tests can watch replies. */
    CompletableFuture<RaftClientReply> snapshotRequest() {
        var request = SnapshotManagementRequest.newCreate(clientId, server.getId(), groupId, CallId.getAndIncrement(),
                TimeUnit.SECONDS.toMillis(30), snapshotRequestGap);
        return server.snapshotManagementAsync(request);
    }

    private void report() {
        try {
            reportLoop();
        } finally {
            // Only this thread notes them, so nothing notes them again.
            stateMachine.releaseLogEntries();
            stateMachine.releaseUnapplied();
            if (limits != null) {
                limits.keptLog().leave(limitsKey);
            }
        }
    }

    /**
     * ADR 0009 decision A4: while a finished publication has not reached Ratis, asks again with growing spacing. Ratis
     * skips a request while the applied index minus the reported base is below its gap, so the request is repeated
     * until the reported base catches up. It holds no lock while sending.
     */
    private void reportLoop() {
        long spacing = REPORT_SPACING_MIN_NANOS;
        while (reporting) {
            checkDebtMark();
            noteRestartNeed();
            removeCoveredLog();
            stateMachine.releaseCompaction(this::roomToCompact);
            if (stateMachine.requestCheckpointForLogEntries()) {
                sendSnapshotRequest();
            }
            // The request waits while a try of an install keeps captures off, and lapses at Normal.
            if (recaptureRequested.get() && !stateMachine.installTryRunning()) {
                recaptureRequested.set(false);
                var space = storage;
                if (space != null && space.level() != StorageSpace.Level.NORMAL) {
                    if (!stateMachine.recaptureSuperseded()) {
                        stateMachine.captureBetweenInstallTries();
                    }
                }
            }
            stateMachine.takeFinishedRecapture();
            boolean nextRound = nextRoundUntil != 0 && System.nanoTime() - nextRoundUntil < 0;
            if ((compactionRequested.get() || nextRound) && !stateMachine.publicationPending()) {
                compactionRequested.set(false);
                var space = storage;
                if (space == null || space.level() == StorageSpace.Level.NORMAL) {
                    nextRoundUntil = 0;
                } else if (!startCompactionStep(space) && nextRound
                        && stateMachine.imagesPublished() - imagesAtRoundEnd < 2
                        && stateMachine.imageHoldsReplacedTables() && !stateMachine.recaptureSuperseded()) {
                    requestCheckpointQuietly(true);
                }
            }
            if (stateMachine.reportLagging()) {
                sendSnapshotRequest();
                java.util.concurrent.locks.LockSupport.parkNanos(spacing);
                spacing = Math.min(spacing * 2, REPORT_SPACING_MAX_NANOS);
            } else {
                spacing = REPORT_SPACING_MIN_NANOS;
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(1));
            }
        }
    }

    /**
     * ADR 0009 decision C3: refreshes the debt sample on any role and, while the debt is at or above the request mark
     * and the applied prefix is ahead of the base, asks for a checkpoint. The request is deposited only while the backoff
     * is ready, so a failing publication is retried at the backoff's pace, for as long as the mark holds.
     */
    private void checkDebtMark() {
        var debt = replayDebt;
        if (debt == null) {
            return;
        }
        try {
            long estimate = debt.refresh(currentTerm());
            long base = stateMachine.publishedBase().map(TermIndex::getIndex).orElse(-1L);
            if (estimate >= debt.limits().markBytes() && !stateMachine.publicationPending()
                    && stateMachine.storedIndex() > base) {
                requestCheckpointQuietly();
            }
        } catch (IOException unavailable) {
            failStopOnSampling(unavailable);
        } catch (RuntimeException unavailable) {
            // Sampled again on the next round.
        }
    }

    /** Tells the other voters of the process what a restart of this one would replay, and what it still may take now. */
    private void noteRestartNeed() {
        var limits = this.limits;
        var log = raftLog;
        if (limits == null || log == null) {
            return;
        }
        try {
            long base = stateMachine.publishedBase().map(TermIndex::getIndex).orElse(-1L);
            limits.restarts().holdLog(limitsKey, logAfter(log, base));
            limits.restarts().running(limitsKey, unapplied(log, stateMachine.getLastAppliedTermIndex().getIndex()));
        } catch (IOException unavailable) {
            failStopOnSampling(unavailable);
        } catch (RuntimeException unavailable) {
            // Noted again on the next round.
        }
    }

    private volatile CheckpointPublisher publisher;
    private volatile long keptLogSilence;
    private volatile long keptLogMost;
    private volatile long keptLogBytes;

    /** The bytes of the log below the published base that this voter keeps for its followers. Exported as a metric. */
    long keptLogBytes() {
        return keptLogBytes;
    }

    /** What the leader knows of its followers, or nothing if this voter does not lead or Ratis changes them just now. */
    private Optional<List<KeptLog.Follower>> followers(org.apache.ratis.server.DivisionInfo info) {
        var leader = info.getRoleInfoProto().getLeaderInfo().getFollowerInfoList();
        long[] match = info.getFollowerMatchIndices();
        long[] next = info.getFollowerNextIndices();
        // The three come from the same list of Ratis, but one after the other.
        if (match == null || next == null || leader.size() != match.length || leader.size() != next.length) {
            return Optional.empty();
        }
        var followers = new java.util.ArrayList<KeptLog.Follower>();
        for (int f = 0; f < match.length; f++) {
            followers.add(new KeptLog.Follower(match[f], next[f], leader.get(f).getLastRpcElapsedTimeMs()));
        }
        return Optional.of(followers);
    }

    /** Whether no follower needs log up to {@code base}. Limits do not count here: the report thread applies them. */
    private boolean coveredLogMayGo(long base) {
        try {
            var info = division().getInfo();
            if (!info.isLeader()) {
                return true;
            }
            var followers = followers(info);
            return followers.isPresent()
                    && KeptLog.notNeeded(followers.get(), raftLog.getStartIndex(), keptLogSilence) >= base;
        } catch (IOException | RuntimeException unavailable) {
            // The report thread asks again.
            return false;
        }
    }

    /**
     * Removes the log that the base covers and no follower needs (ADR 0003 decision 7). Ratis itself removes log only
     * when it takes a checkpoint, and it takes none while nothing is written. So this also lets go when a limit is
     * passed, and when the voter does not lead any more.
     */
    private void removeCoveredLog() {
        var log = raftLog;
        var limits = this.limits;
        var space = storage;
        if (keptLogSilence == 0 || log == null || limits == null || space == null || stateMachine.isInstalling()) {
            return;
        }
        try {
            long base = stateMachine.reportedBase().map(TermIndex::getIndex).orElse(-1L);
            var info = division().getInfo();
            var directory = division().getRaftStorage().getStorageDir().getCurrentDir().toPath();
            var covered = KeptLog.covered(directory, base);
            var kept = limits.keptLog();
            kept.join(limitsKey, () -> java.util.concurrent.locks.LockSupport.unpark(reporter));
            kept.hold(limitsKey, covered.stream().mapToLong(KeptLog.Segment::bytes).sum());
            Optional<List<KeptLog.Follower>> followers = info.isLeader() ? followers(info) : Optional.of(List.of());
            if (covered.isEmpty() || followers.isEmpty()) {
                // If the followers are not known now, all of it stays for this round.
                var all = KeptLog.all(covered);
                keptLogBytes = all.bytes();
                kept.keep(limitsKey, all);
                return;
            }
            long most = publisher.imageBytes() + keptLogMost;
            // Asked now: a voter that has just let go gives room to the others.
            long room = space.usable() - space.reserveBytes() - space.headroomBytes() - limits.promised();
            var plan = KeptLog.plan(covered, base, followers.get(), log.getStartIndex(), keptLogSilence,
                    (bytes, entries) -> bytes <= most && space.level() == StorageSpace.Level.NORMAL
                            && kept.allows(limitsKey, bytes, entries, room));
            keptLogBytes = plan.bytes();
            kept.keep(limitsKey, plan);
            long start = log.getStartIndex();
            // Files of a purge that has begun stay for a moment.
            if (covered.stream().anyMatch(segment -> segment.end() >= start && segment.end() <= plan.through())) {
                log.purge(plan.through()).whenComplete((purged, failed) -> {
                    // One that removed nothing must not wake the thread again and again.
                    if (failed == null && log.getStartIndex() > start) {
                        java.util.concurrent.locks.LockSupport.unpark(reporter);
                    }
                });
            }
        } catch (IOException unavailable) {
            failStopOnSampling(unavailable);
        } catch (RuntimeException unavailable) {
            // Looked at again on the next round.
        }
    }

    /** The bytes of the log's segments with entries after {@code index}. An open segment counts with its unused end. */
    private long logAfter(org.apache.ratis.server.raftlog.RaftLogBase log, long index) throws IOException {
        var last = log.getLastEntryTermIndex();
        return last == null || last.getIndex() <= index ? 0
                : ReplayDebt.sample(division().getRaftStorage().getStorageDir().getCurrentDir().toPath(), index);
    }

    /**
     * At most the bytes of the entries after {@code applied}. A few of them may wait for the other voters for long, and
     * the whole segment that holds them would keep a voter of this node from its start.
     */
    private long unapplied(org.apache.ratis.server.raftlog.RaftLogBase log, long applied) throws IOException {
        long segments = logAfter(log, applied);
        var last = log.getLastEntryTermIndex();
        long entries = last == null ? 0 : Math.max(0, last.getIndex() - applied);
        return entries > segments / LARGEST_ENTRY_BYTES ? segments : entries * LARGEST_ENTRY_BYTES;
    }

    /** More than an entry of the log takes in its segment. */
    private static final long LARGEST_ENTRY_BYTES = PointCommand.MAX_VALUE_BYTES + (64L << 10);

    /**
     * Whether RocksDB may compact again after the replay of a start. The first compactions take up to {@code bytes}, and
     * the node must be able to start again after them. It need not be above its reserve: a store that never compacts
     * grows with every value that it replaces, so a node just below the reserve would fill up.
     */
    private boolean roomToCompact(long bytes) {
        var space = storage;
        var limits = this.limits;
        try {
            return space != null && limits != null && limits.restarts().mayCompact(limitsKey, bytes, mostToStart,
                    space.reserveBytes(), space::usable);
        } catch (RuntimeException unavailable) {
            // Asked again on the next round.
            return false;
        }
    }

    /** ADR 0007: an I/O error reading the Raft log directory is not retried. Anything else is sampled again. */
    private void failStopOnSampling(IOException failure) {
        if (StorageErrors.isIoError(failure)) {
            stateMachine.failStopLater(RatisPointStateMachine.DEBT_SAMPLE_FAILED, failure);
        }
    }

    /** The voter's last replay debt estimate in bytes (ADR 0009 decision C5's metric), or -1 when it is off. */
    long replayDebt() {
        var debt = replayDebt;
        return debt == null ? -1 : debt.estimate();
    }

    /** The handover of a leadership held at the debt bound (ADR 0009, M1-15), or null when it is off. */
    private volatile LeaderHandover handover;
    private volatile SyncProbe syncProbe;

    Optional<LeaderHandover> handover() {
        return Optional.ofNullable(handover);
    }

    /** How often this voter handed the leadership to the preferred leader of its group. */
    long preferredReturns() {
        return handover == null ? 0 : handover.returns();
    }

    /** Test seam: replaces what the sync probe of this voter measured. */
    void onSyncProbe(java.util.function.LongUnaryOperator seam) {
        syncProbe.onMeasured(seam);
    }

    /** How long a voter waits to apply what the asking leader had committed. */
    private static final long STATUS_APPLY_WAIT_NANOS = TimeUnit.SECONDS.toNanos(1);
    /**
     * A voter whose few small writes take longer than this in total counts as too slow to vote. Each of them may take
     * nearly the longest election timeout, so the total must leave room for all.
     */
    static final Duration SYNC_PROBE_LIMIT = Duration.ofMillis(
            SyncProbe.ROUNDS * ELECTION_TIMEOUT_MAX.toLong(TimeUnit.MILLISECONDS) + 500);
    /** Longer than the two together. */
    static final Duration STATUS_DEADLINE = SYNC_PROBE_LIMIT.plusNanos(STATUS_APPLY_WAIT_NANOS).plusMillis(500);
    private static final String NO_ROOM = "has no room on its disk to start again";
    /** The peer addresses of the other voters. Filled before the node is handed out. */
    private final java.util.Map<String, String> others = new java.util.concurrent.ConcurrentSkipListMap<>();
    private volatile CheckpointManifest.Identity identity;

    private io.github.hisardb.v1.VoterStatusResponse voterStatus(long committed, boolean withoutSync)
            throws IOException, InterruptedException {
        long sync = withoutSync ? SyncProbe.TOO_SLOW : syncProbe.longestNanos(SYNC_PROBE_LIMIT);
        long until = System.nanoTime() + STATUS_APPLY_WAIT_NANOS;
        long applied = stateMachine.getLastAppliedTermIndex().getIndex();
        while (applied < committed && System.nanoTime() - until < 0) {
            Thread.sleep(5);
            applied = stateMachine.getLastAppliedTermIndex().getIndex();
        }
        var space = storage;
        return io.github.hisardb.v1.VoterStatusResponse.newBuilder()
                .setServing(health().serving() && !stateMachine.installTryRunning() && !limits.leaving())
                .setReplayDebtBytes(replayDebt()).setAppliedIndex(applied)
                .setSpaceNormal(space == null || space.level() == StorageSpace.Level.NORMAL)
                .setSyncNanos(sync).setRoomForNextGroup(hasRoomForNextGroup())
                .setImageUnreadable(imageUnreadable()).build();
    }

    /**
     * Whether the voter can end its group and start in the next one. What it writes before that start is the memtable and
     * a write-ahead log, about 135 MiB with the defaults. A quarter of the headroom covers it. The reserve of the node
     * counts for the levels; here it is about one voter.
     */
    private boolean hasRoomForNextGroup() {
        var space = storage;
        try {
            return space == null || limits.restarts().couldStartAgain(limitsKey, mostToStart, space.headroomBytes() / 4,
                    space::usable);
        } catch (RuntimeException unavailable) {
            // A volume that cannot be asked has no room.
            return false;
        }
    }

    /**
     * Which of the voters on {@code nodes} cannot go on in a next group now, and why: they do not serve, have not applied
     * what is committed now, for which each has a moment, have no room, or do not know where {@code newNode} is, which would
     * leave the next group with a voter that not all others can reach. The one of this node leads, so it is up to date.
     *
     * @param newNode null if nodes do not know each other by their IDs
     */
    java.util.Map<String, String> notReady(java.util.Collection<String> nodes, String newNode)
            throws IOException, InterruptedException {
        long committed = logProgress().committed();
        var asked = new java.util.TreeMap<>(others);
        asked.keySet().retainAll(nodes);
        var reasons = new java.util.TreeMap<String, String>();
        asked.keySet().forEach(node -> reasons.put(node, "does not answer"));
        for (var voter : VoterStatusClient.ask(asked, identity, server.getId().toString(), committed, false,
                newNode == null ? List.of() : List.of(newNode), STATUS_DEADLINE)) {
            if (!voter.serving()) {
                reasons.put(voter.id(), "does not serve");
            } else if (voter.applied() < committed) {
                reasons.put(voter.id(), "is behind");
            } else if (!voter.roomForNextGroup()) {
                reasons.put(voter.id(), NO_ROOM);
            } else if (!voter.unknownNodes().isEmpty()) {
                reasons.put(voter.id(), "its configuration does not say where the node " + newNode + " is");
            } else {
                reasons.remove(voter.id());
            }
        }
        if (nodes.contains(server.getId().toString()) && !hasRoomForNextGroup()) {
            reasons.put(server.getId().toString(), NO_ROOM);
        }
        return reasons;
    }

    static final String NO_ROOM_FOR_IMAGE = "its disk has no room for another image";

    /** Whether one of the voters on {@code nodes} has applied all up to {@code committed}, for which each has a moment. */
    boolean anyHasApplied(java.util.Collection<String> nodes, long committed, Duration deadline)
            throws InterruptedException {
        if (nodes.contains(server.getId().toString())) {
            return true;
        }
        var asked = new java.util.TreeMap<>(others);
        asked.keySet().retainAll(nodes);
        return VoterStatusClient.ask(asked, identity, server.getId().toString(), committed, true, deadline).stream()
                .anyMatch(voter -> voter.serving() && voter.applied() >= committed);
    }

    /**
     * Whether the voter would start again from a whole image. A voter that is asked to repair a damaged one restarts and
     * takes another one from a peer. It does so only if the leader knows every entry to be committed that this voter has
     * applied: a peer that is left alone learns that no more, and could give no image that holds them.
     */
    ImageRead.Answer image(Replacement.ImageWish wish) throws IOException {
        var read = imageRead;
        if (read == null) {
            throw new UnavailableException("This voter publishes no images");
        }
        var answer = read.ask(wish.asSource());
        if (answer.state() == ImageRead.State.NONE) {
            // It may have to give one to another voter.
            requestCheckpointQuietly();
        }
        if (answer.state() != ImageRead.State.DAMAGED) {
            return answer;
        }
        String kept = answer.notRepaired().isEmpty() ? notRepairable() : answer.notRepaired();
        if (wish.repair() == null) {
            return kept == null ? answer : new ImageRead.Answer(answer.state(), answer.damage(), kept);
        }
        if (leads()) {
            return new ImageRead.Answer(answer.state(), answer.damage(), (kept == null ? "" : kept + ", and ")
                    + "this voter leads");
        }
        // Under the monitor, so that nothing is applied between the look and the fence.
        synchronized (stateMachine) {
            if (!isCommitted(wish.repair())) {
                return new ImageRead.Answer(answer.state(), answer.damage(), (kept == null ? "" : kept + ", and ")
                        + "the leader does not know yet that all is committed which this voter has applied", false, true,
                        NO_ROOM_FOR_IMAGE.equals(kept));
            }
            if (kept == null) {
                stateMachine.failStopDivision("A replacement needs a whole image here, and this one is damaged",
                        new StorageErrors.BaseDamaged(answer.damage()));
                return new ImageRead.Answer(ImageRead.State.REPAIRING, answer.damage(), "");
            }
        }
        // It needs an operator, and then a start. What it reads then may be damaged, so it may need a peer's image too.
        return new ImageRead.Answer(answer.state(), answer.damage(), kept, true, false, NO_ROOM_FOR_IMAGE.equals(kept));
    }

    /** Whether the leader of {@code known} knows all to be committed that this voter has applied. */
    private boolean isCommitted(Replacement.Position known) throws IOException {
        return currentTerm() == known.term() && stateMachine.appliedTermIndex().getIndex() <= known.committed();
    }

    /** Whether a read of the published image met an I/O error. */
    boolean imageUnreadable() {
        return publisher != null && publisher.isUnreadable();
    }

    /**
     * What the leader knows to be committed, or null if this voter does not lead or has not applied an entry of its own
     * term. Before that, it may not know that the last entries of the leader before it are committed.
     */
    Replacement.Position settledPosition() throws IOException {
        long term = currentTerm();
        var division = server.getDivision(groupId).getInfo();
        if (!division.isLeaderReady()) {
            return null;
        }
        long committed = logProgress().committed();
        return division.isLeaderReady() && currentTerm() == term ? new Replacement.Position(term, committed) : null;
    }

    /**
     * Why a restart could not replace the damaged image, or null. A restart that ends without an image leaves the voter
     * down, and the range too if it has only one other.
     */
    String notRepairable() throws IOException {
        if (!rebuilds.automatic()) {
            return "rebuilds are off (" + REBUILD_KEY + ")";
        }
        long recent = RebuildRecord.readHistory(voterRoot).rebuildsWithin(Duration.ofHours(1),
                rebuilds.clock().millis());
        if (recent >= BaseRebuild.MAX_PER_HOUR) {
            return "it was rebuilt " + recent + " times within an hour. Check the disk, then set a new "
                    + REBUILD_LIMIT_RESET_KEY + " token";
        }
        var space = storage;
        var base = publisher.current();
        if (space != null && base.isPresent()) {
            long free = space.usable();
            if (free - base.get().manifest().totalBytes() < rebuilds.left().applyAsLong(free)) {
                return NO_ROOM_FOR_IMAGE;
            }
        }
        return null;
    }

    /**
     * Asks {@code first} or, if that voter cannot, another one to lead instead of this one. Returns null if one does, and
     * otherwise why not.
     */
    LeaderHandover.Stays handLeadershipTo(String first) throws IOException, InterruptedException {
        return handover == null ? new LeaderHandover.Stays("this voter hands its role to nobody", false)
                : handover.handTo(first);
    }

    /**
     * Runs {@code work} while this leader admits no proposal and all of its log is committed. Returns what it returns, or
     * null without running it if that is not possible now, see {@link LeaderHandover#whileQuiet}.
     */
    <T> T whileQuiet(LeaderHandover.Work<T> work) throws IOException, InterruptedException {
        return handover == null ? null : handover.whileQuiet(work);
    }

    /** Asks the other voter that suits best to lead instead of this one. Returns null if it does, and otherwise why not. */
    String handLeadershipAway() throws IOException, InterruptedException {
        if (handover == null) {
            return "this voter hands its role to nobody";
        }
        var stays = handover.handAway();
        return stays == null ? null : stays.why();
    }

    /** What {@link LeaderHandover} needs from this node. */
    private final class HandoverNode implements LeaderHandover.Node {
        @Override
        public long heldNanos() throws IOException {
            return replayDebt.blockedNanos(currentTerm());
        }

        @Override
        public boolean leads() throws IOException {
            return isLeader();
        }

        @Override
        public long term() throws IOException {
            return currentTerm();
        }

        @Override
        public boolean imageUnreadable() {
            return RatisPointNode.this.imageUnreadable();
        }

        @Override
        public boolean scansFrom(long nanoTime) {
            return scans.hasViewFrom(nanoTime);
        }

        @Override
        public long committed() throws IOException {
            return logProgress().committed();
        }

        @Override
        public long syncNanos() throws IOException, InterruptedException {
            try {
                return syncProbe.longestNanos(SYNC_PROBE_LIMIT);
            } catch (IOException failure) {
                if (StorageErrors.isIoError(failure)) {
                    // The probe has reported it.
                    throw failure;
                }
                // A full volume, for example. This leader's vote is then not counted on; the others may still suffice.
                System.getLogger(RatisPointNode.class.getName()).log(System.Logger.Level.WARNING,
                        server.getId() + ": could not measure a sync", failure);
                return SyncProbe.TOO_SLOW;
            }
        }

        @Override
        public java.util.List<LeaderHandover.Voter> ask(long committed) throws InterruptedException {
            return VoterStatusClient.ask(others, identity, server.getId().toString(), committed, STATUS_DEADLINE);
        }

        @Override
        public void hold(boolean on) {
            replayDebt.hold(on);
        }

        @Override
        public void holdForPreferred() {
            replayDebt.holdForPreferred();
        }

        /**
         * At rest: no admitted proposal is in flight and the last entry is committed, twice in a row. Ratis appends
         * an entry of its own after a commit, which the second look catches.
         */
        @Override
        public boolean awaitQuiet(Duration limit) throws IOException, InterruptedException {
            long until = System.nanoTime() + limit.toNanos();
            long restedAt = -1;
            while (System.nanoTime() - until < 0) {
                var log = server.getDivision(groupId).getRaftLog();
                var last = log.getLastEntryTermIndex();
                long end = last == null ? -1 : last.getIndex();
                boolean rests = replayDebt.inFlight() == 0 && log.getLastCommittedIndex() == end;
                if (rests && end == restedAt) {
                    return true;
                }
                restedAt = rests ? end : -1;
                Thread.sleep(20);
            }
            return false;
        }

        @Override
        public boolean transfer(String voter, Duration timeout) throws IOException, InterruptedException {
            var request = new org.apache.ratis.protocol.TransferLeadershipRequest(clientId, server.getId(), groupId,
                    CallId.getAndIncrement(), RaftPeerId.valueOf(voter), timeout.toMillis());
            try {
                // Ratis ends the request at its timeout; the margin covers a reply that never comes.
                return server.transferLeadershipAsync(request)
                        .get(timeout.toMillis() + 1_000, TimeUnit.MILLISECONDS).isSuccess();
            } catch (java.util.concurrent.TimeoutException unanswered) {
                return false;
            } catch (java.util.concurrent.ExecutionException failed) {
                throw new IOException("Ratis could not transfer the leadership", failed.getCause());
            }
        }
    }

    private static final long REPORT_SPACING_MIN_NANOS = TimeUnit.MILLISECONDS.toNanos(20);
    private static final long REPORT_SPACING_MAX_NANOS = TimeUnit.SECONDS.toNanos(2);
    private volatile boolean reporting = true;
    private final Thread reporter = Thread.ofPlatform().daemon().name("hisardb-checkpoint-report")
            .unstarted(this::report);

    Optional<PointCommand> commandAt(long index) throws IOException {
        var entry = server.getDivision(groupId).getRaftLog().get(index);
        if (entry != null && entry.hasStateMachineLogEntry()) {
            return Optional.of(RatisPointStateMachine.decodeCommand(entry, stateMachine.ownership()));
        }
        return Optional.empty();
    }

    /**
     * The node's availability (ADR 0008 decision 3). {@code stopped} means a fail stop, which ends the process unless
     * a test replaced the fail-stop action. M3-01 exposes this through the deployment's probes.
     */
    record Health(boolean serving, boolean stopped, String reason) {
        static final Health SERVING = new Health(true, false, "");
    }

    /** Whether this node serves requests and, if not, why. */
    Health health() {
        return stateMachine.health();
    }

    /** This voter's own switches; its bootstrap proposes them as the cluster profile (ADR 0003 decision 8). */
    ClusterProfile clusterProfile() {
        return stateMachine.profile();
    }

    /** Runs the reply of a point RPC if this node may serve. It waits for no apply (M1-39). */
    void replyWhileHealthy(Runnable reply) throws IOException {
        stateMachine.replyWhileReady(reply);
    }

    /**
     * Acquires a scan view (ADR 0004 decisions 2 to 5): reserves a pin, submits a fresh marker and returns the view
     * only after a successful Ratis reply, if the marker's apply captured it in the term and on the store generation
     * that are still current. Every other outcome, including cancelling the returned future, releases the
     * reservation. A full budget fails with {@link ScanRegistry.CapacityExhausted} before anything is submitted. No
     * view is lost or kept without an owner: the caller must release one it no longer needs, and its lease ends it
     * anyway.
     */
    CompletableFuture<ScanRegistry.Captured> openScan(ScanQuery query) {
        return openScan(query, () -> {}, () -> {});
    }

    /**
     * Like {@link #openScan(ScanQuery)}; {@code settled} runs once when the marker's submission has ended, or at once
     * if nothing was submitted. A cancelled acquisition completes before that, while its marker is still proposed.
     * {@code held} runs before that if a round holds the group's answers, this one included (ADR 0013).
     */
    CompletableFuture<ScanRegistry.Captured> openScan(ScanQuery query, Runnable settled, Runnable held) {
        ByteString scanId;
        try {
            stateMachine.requireNotEnded();
            stateMachine.ensureReady();
            stateMachine.requireOwned(query);
            scanId = scans.reserve(query, leadingTerm(), stateMachine.storeGeneration());
        } catch (IOException | RuntimeException failure) {
            settled.run();
            return CompletableFuture.failedFuture(failure);
        }
        var result = new CompletableFuture<ScanRegistry.Captured>();
        // A cancelled or failed acquisition gives the reservation back, whatever state the marker reached.
        result.whenComplete((view, failure) -> {
            if (failure != null) {
                scans.release(scanId);
            }
        });
        propose(new PointCommand.ScanMarker(scanId), held).whenComplete((applied, failure) -> {
            try {
                acquired(scanId, result, failure);
            } finally {
                settled.run();
            }
        });
        return result;
    }

    private long leadingTerm() throws IOException {
        var info = server.getDivision(groupId).getInfo();
        long term = info.getCurrentTerm();
        if (!info.isLeader() || info.getCurrentTerm() != term) {
            throw new UnavailableException("The local node is not the leader");
        }
        return term;
    }

    /** The answer to the request of a round for a pin. Without a pin it says when to ask again. */
    record RoundPin(boolean pinned, AnswerHold.Standing standing) {}

    /**
     * Pins this group for a round of a snapshot over several groups and holds its answers from then on (ADR 0013
     * decisions 1 and 2). {@link #releaseRound} or {@link #cancelRound} must follow, also if this fails or its answer is
     * late; the hold ends at its limit anyway. The answer has no pin if the group holds, pauses or keeps its place for
     * another round.
     */
    @Override
    public CompletableFuture<RoundPin> pinRound(ByteString attempt, RoundOrder order) {
        try {
            stateMachine.requireNotEnded();
            stateMachine.ensureReady();
            scans.reserveRound(attempt, order, leadingTerm(), stateMachine.storeGeneration());
        } catch (IOException | RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        scans.hold().ask(order);
        return propose(new PointCommand.ScanMarker(attempt), null).handle((applied, failure) -> {
            if (failure != null) {
                scans.cancelRound(attempt);
                throw failure instanceof CompletionException wrapped ? wrapped : new CompletionException(failure);
            }
            return new RoundPin(scans.captured(attempt).isPresent(), scans.hold().standing(order));
        });
    }

    /** A round whose hold and term are proven, and how long the group still takes no other pin. */
    record RoundEnd(ScanRegistry.Captured view, long pauseNanos) {}

    /**
     * A scan of the round has all its pins: lets the answers go at once and then commits a second marker, which proves
     * that no other leader has answered since the pin. Completes with the view of the round only if the hold ran until
     * now and that marker committed in the term of the pin on the same store generation. If this fails, the pin is gone.
     * A repeated call commits nothing and has the result of the first.
     * The caller must not send this before it knows all pins of each scan that reads this group. If none of them got all
     * its pins, it sends {@link #cancelRound}, and the group keeps its place for the next attempt.
     */
    @Override
    public CompletableFuture<RoundEnd> releaseRound(ByteString attempt) {
        var release = scans.releaseRound(attempt).orElse(null);
        if (release == null) {
            return CompletableFuture.failedFuture(new ScanRestartRequired(
                    "The group does not hold for this round any more"));
        }
        if (release.first()) {
            confirmScan(release.view()).whenComplete((confirmed, failure) -> {
                if (failure != null) {
                    // Unlike a page, a round does not try its marker again.
                    scans.cancelRound(attempt);
                    release.confirmed().completeExceptionally(failure);
                } else {
                    release.confirmed().complete(confirmed);
                }
            });
        }
        return release.confirmed().thenApply(view -> new RoundEnd(view, scans.hold().pauseNanos()));
    }

    /**
     * The round gives up its attempt: a hold ends, and a marker or a request that comes later pins nothing. Also ends
     * the view of a round that nobody reads any more. Returns how long the group still takes no other pin.
     */
    @Override
    public long cancelRound(ByteString attempt) {
        scans.cancelRound(attempt);
        return scans.hold().pauseNanos();
    }

    /** Whether a round could pin now. Keeps the group's place for it, without a commit and without a hold. */
    @Override
    public AnswerHold.Standing askRound(RoundOrder order) throws IOException {
        stateMachine.requireNotEnded();
        stateMachine.ensureReady();
        leadingTerm();
        return scans.hold().ask(order);
    }

    /** The round ended or has another order now. */
    @Override
    public void giveBackRound(RoundOrder order) {
        scans.hold().giveBack(order);
    }

    @Override
    public CompletableFuture<Void> probeRound() {
        byte[] nobody = new byte[PointCommand.IDENTITY_BYTES];
        java.util.concurrent.ThreadLocalRandom.current().nextBytes(nobody);
        // Without a reservation the marker pins nothing.
        return propose(new PointCommand.ScanMarker(ByteString.copyFrom(nobody)), null).thenApply(applied -> null);
    }

    /** The client asks again until its time is over, so this would come many times a second. */
    /** Whether a minute has passed since {@code last}, which is now then. */
    private static boolean mayLog(java.util.concurrent.atomic.AtomicLong last) {
        long now = System.nanoTime();
        long before = last.get();
        return (before == 0 || now - before >= OBJECTION_NANOS) && last.compareAndSet(before, now == 0 ? 1 : now);
    }

    private void warnOfObjection(String objection) {
        if (mayLog(objected)) {
            LOG.log(System.Logger.Level.WARNING, "Group " + groupId + " gives a scan over several groups no view: " + objection
                    + ". The next minute says nothing more about it");
        }
    }

    @Override
    public java.util.List<ByteString> openViews(ByteString attempt, java.util.List<ScanRegistry.Part> parts)
            throws IOException {
        // Only a wrong restore or another version of the software can have asked for one that is refused here.
        var fit = parts.stream().filter(part -> {
            String objection = stateMachine.objectionToView(part.query());
            if (objection != null) {
                warnOfObjection(objection);
            }
            return objection == null;
        }).toList();
        var views = scans.split(attempt, fit).iterator();
        var tokens = new java.util.ArrayList<ByteString>();
        for (var part : parts) {
            var view = fit.contains(part) ? views.next() : null;
            tokens.add(view == null ? ByteString.EMPTY : pages.begin(view));
        }
        return tokens;
    }

    /** The page as clients see it. */
    ScanPages.Page shown(ScanQuery query, ScanPages.Page page) throws IOException {
        if (query.collection() == null || page.rows().isEmpty()) {
            return page;
        }
        // A group that has rows of a collection has its definition, and keeps it. A scan over several groups takes one
        // without the definition for one without rows, so it must hear if that is wrong here.
        var collection = definitions().get(query.collection());
        if (collection == null) {
            if (mayLog(lostDefinition)) {
                LOG.log(System.Logger.Level.ERROR, "Group " + groupId + " has rows of a collection that it does not know, so"
                        + " its state is damaged. The scan is refused. The next minute says nothing more about it");
            }
            throw new CollectionCatalog.Refused(io.grpc.Status.FAILED_PRECONDITION, CollectionCatalog.COLLECTION_REFUSED,
                    "Group " + groupId + " has rows of the collection and has lost its definition");
        }
        return new ScanPages.Page(WholeScan.shown(collection, query, page.rows()), page.continuation());
    }

    @Override
    public void endViews(java.util.List<ByteString> ids) {
        ids.forEach(scans::release);
    }

    @Override
    public boolean hasRoom() {
        return scans.hasRoom();
    }

    @Override
    public boolean servesRounds() {
        try {
            stateMachine.ensureReady();
            return isLeader();
        } catch (IOException | RuntimeException unavailable) {
            return false;
        }
    }

    @Override
    public String knownLeader() {
        try {
            var leader = server.getDivision(groupId).getInfo().getLeaderId();
            return leader == null ? null : leader.toString();
        } catch (IOException | RuntimeException closed) {
            return null;
        }
    }

    private void acquired(ByteString scanId, CompletableFuture<ScanRegistry.Captured> result, Throwable failure) {
        if (failure != null) {
            result.completeExceptionally(failure instanceof CompletionException c && c.getCause() != null
                    ? c.getCause() : failure);
            return;
        }
        try {
            beforeScanDelivery.run();
            var view = scans.captured(scanId).orElseThrow(() -> new ScanRestartRequired(
                    "The scan marker applied without capturing a view on this leader"));
            var info = server.getDivision(groupId).getInfo();
            if (!view.generation().equals(stateMachine.storeGeneration()) || !info.isLeader()
                    || info.getCurrentTerm() != view.term()) {
                throw new ScanRestartRequired("The term or store generation changed during the scan acquisition");
            }
            if (!result.complete(view)) {
                scans.release(scanId);
            }
        } catch (IOException | RuntimeException rejected) {
            result.completeExceptionally(rejected);
        }
    }

    private volatile Runnable beforeScanDelivery = () -> {};

    /** Test seam: runs after a scan marker's successful reply, before the view is checked and delivered. */
    void beforeScanDelivery(Runnable hook) {
        this.beforeScanDelivery = Objects.requireNonNull(hook, "hook");
    }

    /** The scan views of this process. Package-private for the page reader and tests. */
    ScanRegistry scans() {
        return scans;
    }

    /** Pages and tokens over the scan views of this process (M1-03c). The scan RPC (M1-03d) serves them. */
    ScanPages pages() {
        return pages;
    }

    /** Whether the point service serves Scan and CloseScan ({@link #SCAN_RPC_KEY}, on by default). */
    boolean scanRpcEnabled() {
        return scanRpc;
    }

    /** How many scan requests the point service serves at once, from marker to reply (M1-03e3). */
    int scanPageLimit() {
        return scanPageLimit;
    }

    /**
     * Test seam: reads the pages of later requests through {@code cursors}, to inject iterator failures or delays. The new reader has a new
     * token key, so tokens issued before no longer verify.
     */
    void useScanCursors(java.util.function.Function<org.rocksdb.RocksIterator, ScanPages.Cursor> cursors) {
        byte[] secret = new byte[ScanToken.KEY_BYTES];
        new java.security.SecureRandom().nextBytes(secret);
        pages = new ScanPages(scans, incarnation, stateMachine::scanReadFailed, secret, cursors);
    }

    /**
     * Admits a continuation of a live view (ADR 0004 decision 5): checks that this node still leads in the view's term
     * on the view's store generation, submits a fresh marker and completes only after a successful Ratis reply, if the
     * node then still leads in that term, the generation is unchanged and the view is live. Leading in the view's term
     * at submission and at the reply means the marker entry has that term. A lost view, NotLeader, another term or
     * generation release the view and fail with {@link ScanRestartRequired}. A marker that does not commit in time
     * fails with the point path's {@link UnavailableException} or timeout and keeps the view for a retry in its term
     * and lease.
     */
    CompletableFuture<ScanRegistry.Captured> confirmScan(ScanRegistry.Captured view) {
        try {
            stateMachine.ensureReady();
            requireScanTerm(view);
        } catch (IOException | RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        var result = new CompletableFuture<ScanRegistry.Captured>();
        // Not held: the page belongs to a view that was handed out before.
        propose(new PointCommand.ScanMarker(view.scanId()), null).whenComplete((applied, failure) -> {
            try {
                if (failure != null) {
                    Throwable cause = failure instanceof CompletionException c && c.getCause() != null
                            ? c.getCause() : failure;
                    if (cause instanceof UnavailableException && cause.getCause() instanceof NotLeaderException) {
                        scans.release(view.scanId());
                        throw new ScanRestartRequired("The node stopped leading during the scan continuation");
                    }
                    if (cause instanceof GroupEnded) {
                        // The end is known shortly before it has closed the views.
                        scans.release(view.scanId());
                        throw new ScanRestartRequired("The group ended during the scan continuation");
                    }
                    // A transient failure keeps the view only while the node still leads in its term.
                    requireScanTerm(view);
                    result.completeExceptionally(cause);
                    return;
                }
                beforeScanDelivery.run();
                requireScanTerm(view);
                result.complete(view);
            } catch (IOException | RuntimeException rejected) {
                result.completeExceptionally(rejected);
            }
        });
        return result;
    }

    /**
     * Checks that the view is live and that this node leads in the view's term on its store generation; otherwise
     * releases the view and throws {@link ScanRestartRequired}. The scan RPC calls it again after a page is read.
     */
    void requireScanTerm(ScanRegistry.Captured view) throws IOException {
        var info = server.getDivision(groupId).getInfo();
        if (scans.captured(view.scanId()).isEmpty()) {
            throw new ScanRestartRequired("The scan view is no longer live", scans.ended(view.scanId()).orElse(null));
        }
        if (!info.isLeader() || info.getCurrentTerm() != view.term()
                || !view.generation().equals(stateMachine.storeGeneration())) {
            scans.release(view.scanId());
            throw new ScanRestartRequired("The leadership term or store generation of the scan changed");
        }
    }

    /** The generation of the store that applies now. */
    ByteString storeGeneration() {
        return stateMachine.storeGeneration();
    }

    /** RocksDB's count of the snapshots the current store generation holds. */
    long liveSnapshots() throws IOException {
        return stateMachine.liveSnapshots();
    }

    CompletableFuture<PointResult> submit(PointCommand command) {
        if (command instanceof PointCommand.Bootstrap && stateMachine.ownership() != null
                && !stateMachine.bootstrapApplied() && leads()) {
            // A thread of its own, because it waits for the answers of the other voters.
            return CompletableFuture.runAsync(this::requireOneMap, task -> Thread.ofVirtual()
                    .name("point-bootstrap-check").start(task)).thenCompose(agreed -> propose(command));
        }
        return propose(command);
    }

    /**
     * Before a group of a mapped cluster begins, every voter must say that it has this map and this identity. A voter
     * takes no entry of another map or configuration ({@link PeerServer.Member}), so a wrong one can do no damage, but
     * the group would run with one copy less. This finds the mistake at the start and names the node.
     */
    private void requireOneMap() {
        try {
            var missing = new java.util.TreeSet<>(others.keySet());
            VoterStatusClient.ask(others, identity, server.getId().toString(), 0, STATUS_DEADLINE)
                    .forEach(voter -> missing.remove(voter.id()));
            if (!missing.isEmpty()) {
                throw new java.util.concurrent.CompletionException(new UnavailableException("The group begins only when"
                        + " every voter confirms its keyspace map and identity; no confirmation from " + missing));
            }
        } catch (InterruptedException interrupted) {
            throw new java.util.concurrent.CompletionException(interrupted);
        }
    }

    /** Whether this voter leads now. One that does not answers with the leader that it knows, without the check. */
    boolean leads() {
        try {
            return isLeader();
        } catch (IOException closed) {
            return false;
        }
    }

    /** The node whose voter leads, as far as this voter knows. */
    Optional<String> leader() {
        try {
            return Optional.ofNullable(server.getDivision(groupId).getInfo().getLeaderId()).map(Object::toString);
        } catch (IOException | RuntimeException closed) {
            return Optional.empty();
        }
    }

    /** {@link #submit} without the check of a bootstrap, apart so that tests can reach the check at the apply. */
    CompletableFuture<PointResult> propose(PointCommand command) {
        return propose(command, () -> {});
    }

    /**
     * Every answer that the state machine decides leaves through here, so this is where a round holds it back (ADR 0013
     * decision 2). {@code onHeld} runs if it waits. Only markers that show a client nothing new pass null and never
     * wait. A failure says at most that the outcome is unknown, so it does not wait either.
     */
    private CompletableFuture<PointResult> propose(PointCommand command, Runnable onHeld) {
        try {
            stateMachine.requireNotEnded();
            var space = storage;
            var debt = replayDebt;
            boolean leads = (space != null || debt != null) && leadsQuietly();
            if (space != null && leads) {
                // ADR 0006 decision 4: rejected before anything is proposed, so the attempt has no effect.
                // Not atomic with the proposal: a node that becomes the leader in between proposes unchecked.
                // Checked first, so that a leader both low on space and at its debt bound reports STORAGE_SPACE_LOW.
                space.requireAdmits(command);
            }
            stateMachine.checkAdmission(command);
            var encoded = PointCommandCodec.encode(command, stateMachine.ownership());
            boolean reserved = false;
            if (debt != null && leads) {
                // ADR 0009 decision C2: the same leader-only, before-proposing rule as the space levels. The first
                // admission of a term samples the log on this thread.
                try {
                    if (command instanceof PointCommand.Succeed) {
                        debt.admitLast(currentTerm(), encoded.size());
                    } else {
                        debt.admit(currentTerm(), command instanceof PointCommand.Put
                                || command instanceof PointCommand.Define, encoded.size());
                    }
                } catch (IOException sampling) {
                    failStopOnSampling(sampling);
                    throw sampling;
                }
                reserved = true;
            }
            var request = RaftClientRequest.newBuilder()
                    .setClientId(clientId)
                    .setServerId(server.getId())
                    .setGroupId(groupId)
                    .setCallId(CallId.getAndIncrement())
                    .setType(RaftClientRequest.writeRequestType(ReplicationLevel.MAJORITY))
                    .setMessage(new RatisPointStateMachine.LocalCommand(encoded))
                    .build();
            CompletableFuture<RaftClientReply> submitted;
            try {
                submitted = server.submitClientRequestAsync(request);
            } catch (IOException | RuntimeException notSubmitted) {
                if (reserved) {
                    debt.release(encoded.size());
                    debt.settle();
                }
                throw notSubmitted;
            }
            // Kept apart from the future with the time limit below: once that one has timed out, its function never
            // runs, and an admission that is never settled would keep the log from ever counting as at rest.
            var settled = !reserved ? submitted : submitted.whenComplete((reply, failure) -> {
                if (notProposed(reply, failure)) {
                    // Ratis refused it before appending, through the future: nothing entered the log.
                    debt.release(encoded.size());
                }
                debt.settle();
            });
            var left = new CompletableFuture<RaftClientReply>();
            settled.whenComplete((reply, failure) -> {
                Runnable leave = failure != null ? () -> left.completeExceptionally(failure) : () -> left.complete(reply);
                if (onHeld != null && failure == null && reply.isSuccess()
                        && reply.getMessage() instanceof RatisPointStateMachine.LocalResult decided) {
                    // The request stays in memory as long as its answer.
                    scans.hold().answer(decided.index(), encoded.size() + answerBytes(decided.result()), onHeld, leave);
                } else {
                    leave.run();
                }
            });
            return left
                    .handle((reply, failure) -> complete(reply, failure, command))
                    .orTimeout(submissionTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (IOException | RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static long answerBytes(PointResult result) {
        return AnswerHold.ANSWER_BYTES + (result instanceof PointResult.Found found ? found.value().size() : 0);
    }

    /** Whether Ratis refused a request before appending it to its log (ADR 0009 decision C2 releases its reservation). */
    private static boolean notProposed(RaftClientReply reply, Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof java.util.concurrent.CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause == null && reply != null) {
            cause = reply.getException();
        }
        return cause instanceof NotLeaderException || cause instanceof LeaderNotReadyException
                || cause instanceof ResourceUnavailableException;
    }

    private boolean leadsQuietly() {
        try {
            return server.getDivision(groupId).getInfo().isLeader();
        } catch (IOException | RuntimeException unknown) {
            return false;
        }
    }

    private PointResult complete(RaftClientReply reply, Throwable failure, PointCommand command) {
        try {
            if (failure != null) {
                Throwable cause = failure instanceof CompletionException completion ? completion.getCause() : failure;
                throw classify(cause);
            }
            if (!reply.isSuccess()) {
                throw classify(reply.getException());
            }
            stateMachine.checkAdmission(command);
            if (reply.getMessage() instanceof RatisPointStateMachine.LocalResult applied) {
                if (applied.result() instanceof PointResult.Ended after) {
                    throw new GroupEnded(after.succession());
                }
                return applied.result();
            }
            throw new StorageErrors.CheckFailed("Unexpected reply from the local point state machine");
        } catch (IOException e) {
            throw new CompletionException(e);
        }
    }

    private static IOException classify(Throwable cause) {
        return switch (cause) {
            case UnavailableException unavailable -> unavailable;
            case NotLeaderException _ -> new UnavailableException("The local node is not the leader", cause);
            case LeaderNotReadyException _, LeaderSteppingDownException _, ServerNotReadyException _,
                    AlreadyClosedException _, ResourceUnavailableException _, NotReplicatedException _,
                    TimeoutIOException _ -> new UnavailableException("The local node cannot commit a point request", cause);
            case null, default -> new IOException("Point consensus or application failed", cause);
        };
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            if (!released) {
                throw stillLocked(closeFailure);
            }
            return;
        }
        closed = true;
        // Ratis does not wait for its close on an interrupted thread.
        boolean interrupted = Thread.interrupted();
        try {
            closeOnce();
            released = true;
        } catch (IOException | RuntimeException | Error failed) {
            closeFailure = failed;
            throw failed;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Whether the first close freed the directory, and why not. */
    private boolean released;
    private Throwable closeFailure;

    private void closeOnce() throws IOException {
        var space = storage;
        if (space != null) {
            // First, so that no sample asks for a checkpoint or releases views while the node closes.
            space.close();
        }
        reporting = false;
        java.util.concurrent.locks.LockSupport.unpark(reporter);
        if (handover != null) {
            handover.close();
        }
        syncProbe.close();
        stateMachine.beginOrderlyClose();
        // Views end before Ratis closes the state machine, which then waits for any open iterator outside its monitor.
        scans.close();
        if (peers.hosting()) {
            leaveServer();
            return;
        }
        try {
            // The watch ends after Ratis has stopped leading: until then, a close that hangs would hold the group too.
            try (java.io.Closeable reports = this::awaitReporter; stateMachine; var watch = progressWatch; peers) {
                // Drain Ratis callbacks and close the point store.
            }
            requireEnded(System.nanoTime() + LAST_THREADS.toNanos());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw stillLocked(interrupted);
        } catch (IOException | RuntimeException | java.util.concurrent.TimeoutException failed) {
            throw stillLocked(failed);
        }
        // Only now: another process may open the directory as soon as the lock is free. Unlike on a shared server, the
        // log worker may have outlived Ratis's wait for it (LogWorkerEnd), as long as it has ended. The memory that it
        // could have damaged goes with this process, which ends with its voter. A sync error that was lost with it
        // concerns the open segment, which the next start copies and syncs before it reads it (RatisLogRecovery).
        voterOwner.close();
    }

    /** Asks the node's own threads to end. A start that failed may not have started them, or not all of them. */
    private void stopThreads() {
        reporting = false;
        if (imageRead != null) {
            imageRead.close();
        }
        java.util.concurrent.locks.LockSupport.unpark(reporter);
        if (handover != null) {
            handover.close();
        }
        if (syncProbe != null) {
            syncProbe.close();
        }
        if (progressWatch != null) {
            progressWatch.close();
        }
    }

    private static IOException stillLocked(Throwable cause) {
        return new IOException("The voter did not close completely; its directory stays locked until this process ends",
                cause);
    }

    /** How long an orderly close waits for the last threads of a division that Ratis has closed. */
    private static final Duration LAST_THREADS = Duration.ofSeconds(10);

    /** The orderly close of a voter whose server goes on. The directory stays owned unless nothing can write it. */
    private void leaveServer() throws IOException {
        try {
            // The host bounds this close, so the watch needs no nearer end.
            var logEnd = watchLogEnd(System.nanoTime() + Duration.ofDays(1).toNanos(), null);
            try (stateMachine; var watch = progressWatch) {
                peers.remove(member);
            }
            requireEnded(System.nanoTime() + LAST_THREADS.toNanos());
            requireLogEnd(logEnd);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while the voter left its server", interrupted);
        } catch (java.util.concurrent.TimeoutException running) {
            throw new IOException("The voter left its server, but its directory is still in use", running);
        }
        voterOwner.close();
    }

    /**
     * Ends this instance of a voter that failed stop, on a server that goes on (ADR 0003 decision 6, M2-00), or of one
     * whose group has ended (ADR 0014 decision 5). When it
     * returns, nothing of the instance can write to the voter's directory, and the directory is free for a new
     * instance. Otherwise it throws, or it does not return: Ratis waits for the state machine updater without a limit.
     * The caller then ends the process, which is what makes a second instance safe.
     *
     * @param logOpenAt a time at which the log was open, or null if none is known ({@link LogWorkerEnd})
     */
    void retire(long until, Long logOpenAt) throws IOException, InterruptedException,
            java.util.concurrent.TimeoutException {
        synchronized (this) {
            if (closed) {
                throw new StorageErrors.Inactive("The voter is already closed");
            }
            closed = true;
        }
        var logEnd = watchLogEnd(until, logOpenAt);
        // No new message, and no answer of this instance reaches a peer from here.
        member.gate().shut();
        progressWatch.close();
        storage.close();
        reporting = false;
        if (imageRead != null) {
            imageRead.close();
        }
        java.util.concurrent.locks.LockSupport.unpark(reporter);
        if (transferService != null) {
            transferService.retire();
        }
        stateMachine.beginRetire();
        if (handover != null) {
            handover.close();
        }
        syncProbe.close();
        scans.close();
        stateMachine.awaitRefusedReload(this::divisionCloses, until);
        peers.remove(member);
        // Ratis closed it already, unless its updater had ended before.
        stateMachine.close();
        requireEnded(until);
        requireLogEnd(logEnd);
        voterOwner.close();
    }

    /** Watches the end of the log worker from now on, before the division closes ({@link LogWorkerEnd}). */
    private java.util.concurrent.Future<Void> watchLogEnd(long until, Long logOpenAt) throws IOException {
        var end = LogWorkerEnd.of(this::logOpen, PeerServer.memberId(server.getId(), groupId).toString(), logOpenAt);
        var watch = new java.util.concurrent.FutureTask<Void>(() -> {
            end.await(until);
            return null;
        });
        Thread.ofPlatform().daemon().name("hisardb-log-end-" + groupId).start(watch);
        return watch;
    }

    private static void requireLogEnd(java.util.concurrent.Future<Void> watch) throws IOException,
            InterruptedException {
        try {
            watch.get();
        } catch (java.util.concurrent.ExecutionException failed) {
            throw new IOException("The end of the Raft log is not certain", failed.getCause());
        }
    }

    /** Whether Ratis closes this voter's division, has closed it, or does not have it any more. */
    private boolean divisionCloses() {
        try {
            return server.getDivision(groupId).getInfo().getLifeCycleState().isClosingOrClosed();
        } catch (IOException gone) {
            return true;
        }
    }

    /** Whether Ratis has not started to close the division's log. */
    boolean logOpen() {
        return raftLog.isOpened();
    }

    /**
     * Fills the directory of the next group from this voter's image at the last entry of its group, which has ended. This
     * instance goes on meanwhile. It waits for the image until {@code deadline} or until {@code givenUp}.
     */
    void succeed(RangeDirectory range, Succession step, StoreMemory memory, long deadline,
            java.util.function.BooleanSupplier closing) throws IOException, InterruptedException {
        // An instance that has failed gets no image any more. A fresh one starts from what is durable.
        java.util.function.BooleanSupplier givenUp = () -> closing.getAsBoolean() || isFenced();
        while (true) {
            try {
                stateMachine.withImageAtTheEnd(deadline, givenUp,
                        image -> range.succeed(step, image, memory));
                return;
            } catch (UnavailableException notYet) {
                if (givenUp.getAsBoolean() || System.nanoTime() - deadline >= 0) {
                    throw notYet;
                }
                TimeUnit.MILLISECONDS.sleep(20);
            }
        }
    }

    /**
     * Waits, before this voter leaves a group that has ended, until all the voters that go on know the end. A follower
     * learns only from a later message that an entry is committed, and a voter that is left alone could never learn it
     * from the old group if the one that does not go on is dead. Also a voter that does not lead waits: a new leader
     * needs its answer. Returns those of {@code nodes} that may not know it when the wait is over. What a voter knows is not
     * durable there yet.
     */
    java.util.Set<String> awaitEndKnownTo(java.util.Set<String> nodes, long deadline,
            java.util.function.BooleanSupplier givenUp) throws IOException, InterruptedException {
        long end = stateMachine.storedIndex();
        while (true) {
            var unaware = new java.util.TreeSet<>(nodes);
            division().getCommitInfos().stream().filter(info -> info.getCommitIndex() >= end)
                    .forEach(info -> unaware.remove(info.getServer().getId().toStringUtf8()));
            if (unaware.isEmpty() || givenUp.getAsBoolean() || isFenced() || System.nanoTime() - deadline >= 0) {
                return unaware;
            }
            TimeUnit.MILLISECONDS.sleep(5);
        }
    }

    /** Whether this voter knows no leader, so its group may have ended without it. */
    boolean leaderless() {
        try {
            var info = division().getInfo();
            return !info.isLeader() && info.getLeaderId() == null;
        } catch (IOException closing) {
            return false;
        }
    }

    /** Whether nothing of this instance is left that could write to the voter's directory. */
    private void requireEnded(long until) throws IOException, InterruptedException,
            java.util.concurrent.TimeoutException {
        requireEnded(server.getId(), member, stateMachine, until);
        requireThreadsEnded(until);
    }

    private void requireThreadsEnded(long until) throws InterruptedException, java.util.concurrent.TimeoutException {
        // The threads that write, or cause writes, in the voter's directory. Each one has been told to end.
        requireEnded(reporter, until);
        if (handover != null) {
            requireEnded(handover.thread(), until);
        }
        if (syncProbe != null) {
            requireEnded(syncProbe.lastThread().orElse(null), until);
        }
        // Only the report thread starts one, and it has ended.
        requireEnded(compactionThread, until);
    }

    /** The part of the proof that needs no node: the peer messages, the threads of the division, and the store. */
    private static void requireEnded(RaftPeerId localId, PeerServer.Member member, RatisPointStateMachine machine,
            long until) throws IOException, InterruptedException, java.util.concurrent.TimeoutException {
        PeerServer.awaitEnded(localId, member, until);
        var install = machine.install();
        if (install.isPresent() && !install.get().awaitEnded(until)) {
            throw new java.util.concurrent.TimeoutException("An install attempt still runs");
        }
        if (!machine.closedCompletely()) {
            throw new IOException("The point store or the publisher of the voter did not close");
        }
    }

    /** The same proof after a start on a server of its own that failed. {@code null} stands for what never existed. */
    private static boolean endedAfterFailure(RatisPointNode node, RatisPointStateMachine machine,
            PeerServer.Member member, RaftPeerId localId, Throwable failure) {
        long until = System.nanoTime() + LAST_THREADS.toNanos();
        try {
            if (member != null) {
                member.gate().shut();
                requireEnded(localId, member, machine, until);
            }
            if (node != null) {
                node.requireThreadsEnded(until);
            }
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            failure.addSuppressed(interrupted);
        } catch (IOException | java.util.concurrent.TimeoutException running) {
            failure.addSuppressed(running);
        }
        return false;
    }

    private static void requireEnded(Thread thread, long until) throws InterruptedException,
            java.util.concurrent.TimeoutException {
        if (thread != null && thread.getState() != Thread.State.NEW && !thread.join(Duration.ofNanos(Math.max(1, until - System.nanoTime())))) {
            throw new java.util.concurrent.TimeoutException("A thread of the voter still runs: " + thread.getName());
        }
    }

    private volatile Thread compactionThread;
    /** Kept, because Ratis no longer names a division that it removes. */
    private org.apache.ratis.server.raftlog.RaftLogBase raftLog;

    /**
     * Waits, for a bounded time, until the report thread ends. It may still be removing the stage of a capture, which a
     * successor on the same directory would clean up too.
     */
    private void awaitReporter() {
        try {
            if (reporter.isAlive() && Thread.currentThread() != reporter
                    && !reporter.join(java.time.Duration.ofSeconds(10))) {
                System.getLogger(RatisPointNode.class.getName()).log(System.Logger.Level.WARNING,
                        "The checkpoint report thread still runs after the close");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Switch that serves the published checkpoint to peers (ADR 0003). On by default in the reference profile (M1-08);
     * every voter must run the same value (ADR 0003 decision 8).
     */
    static final String CHECKPOINT_TRANSFER_KEY = "hisardb.point.checkpoint.transfer";

    /** The addresses of voters are the IDs of their nodes, and {@link NodePlaces} knows where these are. */
    static final String NAMED_PEERS_KEY = "hisardb.point.peer.named";

    /**
     * Internal switch, read from the Ratis properties that a test tuning sets. It lets the leader's installation
     * notification reach the follower and runs the install attempt. On by default in the reference profile (M1-08);
     * every voter must run the same value (ADR 0003 decision 8).
     */
    static final String FOLLOWER_INSTALL_KEY = "hisardb.point.follower.install";

    /**
     * What a fail stop does: {@code exit} (the default) ends the process with {@link FailStop#EXIT_STATUS};
     * {@code fence} leaves the node fenced, for tests that run several voters in one JVM.
     */
    static final String FAIL_STOP_KEY = "hisardb.point.install.fail-stop";

    /**
     * How long a leader with work may make no progress before it fails stop, in milliseconds (ADR 0007, the M1-40
     * amendment; {@link LeaderProgressWatch}).
     */
    static final String LEADER_STALL_LIMIT_KEY = "hisardb.point.leader.stall-limit-ms";

    static final long DEFAULT_LEADER_STALL_LIMIT_MILLIS = 30_000;

    /** How long an answered install may wait for Ratis to consume it before the node fails stop, in milliseconds. */
    static final String INSTALL_RELOAD_DEADLINE_KEY = "hisardb.point.install.reload-deadline-ms";

    static final long DEFAULT_INSTALL_RELOAD_DEADLINE_MILLIS = 30_000;

    /**
     * The first spacing of automatic checkpoint attempts after a failure, in milliseconds (default 1000). It doubles
     * up to five minutes, or up to itself if that is longer. Internal, for tests.
     */
    static final String CHECKPOINT_BACKOFF_KEY = "hisardb.point.checkpoint.backoff-ms";

    /**
     * Whether the point service serves Scan and CloseScan (default true since M1-03e4, once the budgets of ADR 0004
     * decision 9 are enforced). An operator can turn scans off; the service then answers them UNIMPLEMENTED.
     */
    static final String SCAN_RPC_KEY = "hisardb.point.scan.rpc";

    /** The greatest age of a scan view in milliseconds, whatever its client does (default 10 minutes). */
    static final String SCAN_MAX_AGE_KEY = "hisardb.point.scan.max-age-ms";

    /**
     * The bytes that entries may write, in all groups of the process together, while scan views stay longer than their
     * lease. 0, the default, stands for 4% of the volume.
     */
    static final String SCAN_WRITTEN_KEY = "hisardb.point.scan.written-bytes";

    /** How long a scan view stays after a sign of its client, in milliseconds (default 30 seconds). For tests. */
    static final String SCAN_LEASE_KEY = "hisardb.point.scan.lease-ms";

    /** How long a view stays after its terminal continuation page, in milliseconds (default 10 s). Internal, for tests. */
    static final String SCAN_TERMINAL_HOLD_KEY = "hisardb.point.scan.terminal-hold-ms";

    /**
     * How many scan requests the point service serves at once, from marker to reply (default 16). Each holds up to
     * 2 MiB of rows and its serialized response; a request beyond the limit is refused before anything is proposed.
     * Internal, for tests.
     */
    static final String SCAN_PAGE_LIMIT_KEY = "hisardb.point.scan.page-limit";

    static final int DEFAULT_SCAN_PAGE_LIMIT = 16;

    /** The storage reserve R in bytes (ADR 0006 decisions 4 and 9; default 1 GiB, M1-03e2). */
    static final String STORAGE_RESERVE_KEY = "hisardb.point.storage.reserve-bytes";

    /** The storage headroom H in bytes (ADR 0006 decisions 4 and 9; default 1 GiB, M1-03e2). */
    static final String STORAGE_HEADROOM_KEY = "hisardb.point.storage.headroom-bytes";

    /**
     * Whether a voter refuses an ext4 volume that can lose synced writes (ADR 0006, M2-10). Internal: on unless
     * {@link VolumeCheck#OFF_VARIABLE} is set.
     */
    static final String VOLUME_CHECK_KEY = "hisardb.point.storage.volume-check";

    /** How often the free space is sampled, in milliseconds (default 1000). Internal, for tests. */
    static final String STORAGE_SAMPLE_KEY = "hisardb.point.storage.sample-ms";

    /**
     * The term in which a new voter begins, without a vote in it (default 0). Internal: a founding that follows one that was
     * thrown away begins above every term of that one, so that no late message of its leaders counts (ADR 0014).
     */
    static final String FIRST_TERM_KEY = "hisardb.point.first-term";

    /** The spacing of checkpoints asked for because space is low, in milliseconds (default 30 s). Internal. */
    static final String STORAGE_CHECKPOINT_SPACING_KEY = "hisardb.point.storage.checkpoint-spacing-ms";

    /**
     * Whether the leader holds proposals by replay debt (ADR 0009 decision C, default true). Internal: tests whose
     * reserve is too small for the startup check turn it off. Off, the node neither admits by debt nor requests
     * checkpoints at the mark, and skips the startup check.
     */
    static final String REPLAY_DEBT_ADMISSION_KEY = "hisardb.point.replay-debt.admission";

    /** The bound {@code D_max} in bytes. Default: a fifth of the storage reserve (provisional, ADR 0009). */
    static final String REPLAY_DEBT_MAX_KEY = "hisardb.point.replay-debt.max-bytes";

    /** The read allowance {@code G} in bytes (default 16 MiB, provisional). */
    static final String REPLAY_DEBT_READ_ALLOWANCE_KEY = "hisardb.point.replay-debt.read-allowance-bytes";

    /**
     * How long a leader holds proposals at the bound, without a new base, before it hands the leadership to another
     * voter, in milliseconds (default 60 seconds). Also the least time between two attempts (ADR 0009, M1-15).
     */
    static final String LEADER_HANDOVER_AFTER_KEY = "hisardb.point.leader-handover.after-ms";

    /**
     * How long a voter leads before it hands the leadership to the preferred leader of the keyspace map, in milliseconds
     * (default 60 seconds; 0 turns it off). Also the least time between two looks (ADR 0012, M2-01f).
     */
    static final String PREFERRED_LEADER_AFTER_KEY = "hisardb.point.preferred-leader.after-ms";

    private static LeaderHandover.Preference preference(RaftProperties properties, Hosting hosting) {
        long millis = properties.getLong(PREFERRED_LEADER_AFTER_KEY,
                LeaderHandover.DEFAULT_PREFERRED_AFTER.toMillis());
        if (millis < 0 || millis > LeaderHandover.PREFERRED_MAX.toMillis()) {
            throw new IllegalArgumentException("The preferred leader time must be between 0 and one hour");
        }
        return hosting == null || hosting.preferredLeader() == null || millis == 0 ? null
                : new LeaderHandover.Preference(hosting.preferredLeader(), Duration.ofMillis(millis),
                        Duration.ofMillis(ELECTION_TIMEOUT_MIN.toLong(TimeUnit.MILLISECONDS)),
                        hosting.limits().handovers(), scanMaxAge(properties));
    }

    private static Duration handoverAfter(RaftProperties properties) {
        long millis = properties.getLong(LEADER_HANDOVER_AFTER_KEY, LeaderHandover.DEFAULT_AFTER.toMillis());
        if (millis <= 0 || millis > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The leader handover time must be between 1 ms and one day");
        }
        return Duration.ofMillis(millis);
    }

    /**
     * The limits of ADR 0009 decision C, checked against the restart reserve, or null when debt admission is off.
     * Refuses a start whose bound does not fit the reserve.
     */
    static ReplayDebt.Limits replayDebtLimits(RaftProperties properties) {
        if (!properties.getBoolean(REPLAY_DEBT_ADMISSION_KEY, true)) {
            return null;
        }
        long reserve = storageReserve(properties);
        var limits = new ReplayDebt.Limits(properties.getLong(REPLAY_DEBT_MAX_KEY, reserve / 5),
                properties.getLong(REPLAY_DEBT_READ_ALLOWANCE_KEY, ReplayDebt.DEFAULT_READ_ALLOWANCE_BYTES),
                ReplayDebt.DEFAULT_ENTRY_OVERHEAD_BYTES);
        // A sample misses what still waits in the log's queue: what is pending, and at a new term also older entries.
        long unwritten = Math.max(RaftServerConfigKeys.Write.byteLimit(properties).getSize(),
                RaftServerConfigKeys.Log.queueByteLimit(properties).getSize());
        ReplayDebt.requireFits(limits, reserve, unwritten,
                RaftServerConfigKeys.Write.elementLimit(properties),
                RaftServerConfigKeys.Log.segmentSizeMax(properties).getSize(), RocksPointStore.fixedGenerationBytes());
        return limits;
    }

    /**
     * For how long a leader keeps the log for a follower that does not answer (ADR 0003 decision 7, M2-11). 0 keeps
     * none, so each checkpoint removes what it covers.
     */
    static final String KEPT_LOG_SILENCE_KEY = "hisardb.point.kept-log.silence-ms";
    static final Duration DEFAULT_KEPT_LOG_SILENCE = Duration.ofMinutes(10);

    private static long keptLogSilence(RaftProperties properties) {
        long millis = properties.getLong(KEPT_LOG_SILENCE_KEY, DEFAULT_KEPT_LOG_SILENCE.toMillis());
        if (millis < 0 || millis > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException(KEPT_LOG_SILENCE_KEY + " must be between 0 and one day");
        }
        // Without an install Ratis itself keeps what the followers need, without a limit (but see M1-64).
        return RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(properties) ? millis : 0;
    }

    /**
     * Whether the leader rejects requests by space level (default true). Internal: tests turn it off to show that an
     * out-of-space write still fails stop and that the restart preflight still applies.
     */
    static final String STORAGE_ADMISSION_KEY = "hisardb.point.storage.admission";

    static long storageReserve(RaftProperties properties) {
        long reserve = properties.getLong(STORAGE_RESERVE_KEY, StorageSpace.DEFAULT_RESERVE_BYTES);
        if (reserve < 0) {
            throw new IllegalArgumentException("The storage reserve must be non-negative");
        }
        return reserve;
    }

    private static long storageHeadroom(RaftProperties properties) {
        long headroom = properties.getLong(STORAGE_HEADROOM_KEY, StorageSpace.DEFAULT_HEADROOM_BYTES);
        if (headroom < 0 || headroom > Long.MAX_VALUE - storageReserve(properties)) {
            throw new IllegalArgumentException("The storage headroom must be non-negative and fit with the reserve");
        }
        return headroom;
    }

    /** Refuses a new voter for which the volume of {@code directory} has no room, before anything of it exists. */
    static void requireRoomForNew(Path directory, int port, Consumer<RaftProperties> tuning, ProcessLimits limits,
            RaftGroupId group) throws IOException {
        requireVolume(directory, properties(directory, port, tuning), limits, group, true);
    }

    /**
     * Refuses {@code directory} if it is on an ext4 volume that can lose synced writes. For a voter that does not start
     * yet, but keeps something there that others count on.
     */
    static void requireSafeVolume(Path directory, int port, Consumer<RaftProperties> tuning, ProcessLimits limits)
            throws IOException {
        requireSafeVolume(directory, properties(directory, port, tuning), limits);
    }

    private static VolumeCheck requireSafeVolume(Path directory, RaftProperties properties, ProcessLimits limits)
            throws IOException {
        return VolumeCheck.require(directory, properties.getBoolean(VOLUME_CHECK_KEY, VolumeCheck.onByDefault()),
                limits.syncedVolumes());
    }

    /** The checks of a voter's volume, which holds what every voter of the process needs. */
    private static VolumeCheck requireVolume(Path directory, RaftProperties properties, ProcessLimits limits,
            RaftGroupId group, boolean creating) throws IOException {
        long reserve = storageReserve(properties);
        long headroom = storageHeadroom(properties);
        // A voter that recovers is checked once its old generations are gone. The logs do not count here: a node that has
        // to replay much must not find its volume too small.
        long least = limits.restarts().leastReserve(reserve);
        try {
            StorageSpace.requireVolume(directory, least, headroom,
                    creating ? limits.restarts().toCreate(group, reserve, headroom) : 0, creating);
        } catch (StorageSpace.VolumeTooSmall small) {
            if (!limits.keptLog().makeRoom(small.missing)) {
                throw small;
            }
            StorageSpace.requireVolume(directory, least, headroom, limits.restarts().toCreate(group, reserve, headroom),
                    true);
        }
        return requireSafeVolume(directory, properties, limits);
    }

    /**
     * The voters of a process share a volume, and a restart of the process needs the room for each of them. So the levels
     * of all of them follow from the same reserve ({@link RestartRoom}), the same headroom and the same free space.
     */
    private static StorageSpace storageSpace(RaftProperties properties, Path directory, ProcessLimits limits) {
        long reserve = storageReserve(properties);
        long headroom = storageHeadroom(properties);
        long spacing = properties.getLong(STORAGE_CHECKPOINT_SPACING_KEY,
                StorageSpace.DEFAULT_CHECKPOINT_SPACING.toMillis());
        if (spacing <= 0 || spacing > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The checkpoint spacing must be between 1 ms and one day");
        }
        var space = new StorageSpace(directory, reserve, headroom, properties.getBoolean(STORAGE_ADMISSION_KEY, true),
                Duration.ofMillis(spacing));
        space.useReserve(() -> limits.restarts().reserve(reserve));
        return space;
    }

    /**
     * What a start asks for at most. With the bound on the log a voter never needs more than the reserve (ADR 0009
     * decision C4). Tests turn the bound off and use small reserves.
     */
    private static long mostToStart(RaftProperties properties, ReplayDebt.Limits debtLimits) {
        return debtLimits == null ? storageReserve(properties) : Long.MAX_VALUE;
    }

    /** The bytes of the log that a start replays after {@code base}. */
    private static long replayedLog(Path log, RaftGroup group, Optional<CheckpointPublisher.Published> base,
            RatisLogRecovery.Accepted accepted) throws IOException {
        long after = base.map(CheckpointPublisher.Published::index).orElse(-1L);
        return accepted.logEnd() == null || accepted.logEnd().index() <= after || !accepted.coveredSegments().isEmpty() ? 0
                : ReplayDebt.sample(currentLog(log, group), after);
    }

    private static Path currentLog(Path log, RaftGroup group) {
        return log.resolve(group.getGroupId().getUuid().toString()).resolve("current");
    }

    /**
     * The bytes of the Raft logs in the directory of a voter that does not run, without the files that its base covers.
     * The start replays at most that. The base is only read here, not verified: a voter whose base is damaged takes
     * another one, which claims its own space.
     */
    static long logsIn(Path directory) throws IOException {
        if (!java.nio.file.Files.isDirectory(directory)) {
            return 0;
        }
        long base = CheckpointPublisher.pointerPosition(directory.resolve("checkpoints"))
                .map(PointRecoveryWitness.Position::index).orElse(-1L);
        long bytes = 0;
        try (var files = java.nio.file.Files.find(directory, 6, (path, attributes) -> attributes.isRegularFile()
                && path.getFileName().toString().startsWith("log_") && path.getParent().endsWith("current"))) {
            for (var file : (Iterable<Path>) files::iterator) {
                var closed = ReplayDebt.CLOSED.matcher(file.getFileName().toString());
                if (closed.matches() && Long.parseLong(closed.group(2)) <= base) {
                    continue;
                }
                bytes += java.nio.file.Files.size(file);
            }
        } catch (java.io.UncheckedIOException failed) {
            throw failed.getCause();
        }
        return bytes;
    }

    private static Duration storageSampleInterval(RaftProperties properties) {
        long millis = properties.getLong(STORAGE_SAMPLE_KEY, StorageSpace.DEFAULT_SAMPLE_INTERVAL.toMillis());
        if (millis <= 0 || millis > Duration.ofHours(1).toMillis()) {
            throw new IllegalArgumentException("The storage sample interval must be between 1 ms and one hour");
        }
        return Duration.ofMillis(millis);
    }

    /** How long a local submission waits for its Ratis reply, in milliseconds (default 5 seconds). Internal, for tests. */
    static final String SUBMISSION_TIMEOUT_KEY = "hisardb.point.submission-timeout-ms";

    private static long submissionTimeout(RaftProperties properties) {
        long millis = properties.getLong(SUBMISSION_TIMEOUT_KEY, SUBMISSION_TIMEOUT_MILLIS);
        if (millis <= 0 || millis > Duration.ofHours(1).toMillis()) {
            throw new IllegalArgumentException("The submission timeout must be between 1 ms and one hour");
        }
        return millis;
    }

    static int scanPageLimit(RaftProperties properties) {
        int limit = properties.getInt(SCAN_PAGE_LIMIT_KEY, DEFAULT_SCAN_PAGE_LIMIT);
        if (limit < 1 || limit > 1024) {
            throw new IllegalArgumentException("The scan page limit must be between 1 and 1,024");
        }
        return limit;
    }

    private static Duration scanTerminalHold(RaftProperties properties) {
        long millis = properties.getLong(SCAN_TERMINAL_HOLD_KEY, ScanRegistry.TERMINAL_HOLD.toMillis());
        if (millis < 0 || millis > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The terminal hold of a scan view must be between 0 and one day");
        }
        return Duration.ofMillis(millis);
    }

    private static Duration scanLease(RaftProperties properties) {
        long millis = properties.getLong(SCAN_LEASE_KEY, ScanRegistry.LEASE.toMillis());
        if (millis <= 0 || millis > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The scan lease must be between 1 ms and one day");
        }
        return Duration.ofMillis(millis);
    }

    private static Duration scanMaxAge(RaftProperties properties) {
        long lease = scanLease(properties).toMillis();
        long millis = properties.getLong(SCAN_MAX_AGE_KEY, Math.max(lease, ScanRegistry.MAX_AGE.toMillis()));
        if (millis < lease || millis > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException(SCAN_MAX_AGE_KEY + " must be between the scan lease and one day");
        }
        return Duration.ofMillis(millis);
    }

    static long scanWrittenLimit(RaftProperties properties, Path directory) throws IOException {
        long bytes = properties.getLong(SCAN_WRITTEN_KEY, 0L);
        if (bytes < 0) {
            throw new IllegalArgumentException(SCAN_WRITTEN_KEY + " must not be negative");
        }
        return bytes > 0 ? bytes : java.nio.file.Files.getFileStore(directory).getTotalSpace() / 100
                * ExtendedViews.DEFAULT_PERCENT;
    }

    private static CheckpointBackoff checkpointBackoff(RaftProperties properties) {
        long initial = properties.getLong(CHECKPOINT_BACKOFF_KEY, CheckpointBackoff.INITIAL.toMillis());
        if (initial <= 0 || initial > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The checkpoint backoff must be between 1 ms and one day");
        }
        var first = Duration.ofMillis(initial);
        return new CheckpointBackoff(first, first.compareTo(CheckpointBackoff.MAX) > 0 ? first : CheckpointBackoff.MAX,
                System::nanoTime);
    }

    private static long leaderStallLimit(RaftProperties properties) {
        long limit = properties.getLong(LEADER_STALL_LIMIT_KEY, DEFAULT_LEADER_STALL_LIMIT_MILLIS);
        if (limit <= 0 || limit > Duration.ofDays(1).toMillis()) {
            throw new IllegalArgumentException("The leader's stall limit must be between 1 ms and one day");
        }
        return limit;
    }

    static FailStop failStop(RaftProperties properties) {
        String value = properties.get(FAIL_STOP_KEY, "exit");
        return switch (value) {
            case "exit" -> FailStop.EXIT;
            case "fence" -> FailStop.FENCE;
            default -> throw new IllegalArgumentException("Unknown fail-stop action " + value);
        };
    }

    static final org.apache.ratis.util.TimeDuration REQUEST_TIMEOUT =
            org.apache.ratis.util.TimeDuration.valueOf(3, TimeUnit.SECONDS);

    static RaftProperties properties(Path log, int port, Consumer<RaftProperties> tuning) {
        var properties = new RaftProperties();
        RaftConfigKeys.Rpc.setType(properties, SupportedRpcType.GRPC);
        GrpcConfigKeys.Server.setHost(properties, LOOPBACK);
        GrpcConfigKeys.Server.setPort(properties, port);
        GrpcConfigKeys.setMessageSizeMax(properties, RPC_MESSAGE_BYTES);
        // M1-28: longer than the 150 to 300 ms of Ratis. With 48 voters on a node these gave a longer tail after the loss
        // of a node and leader changes without a fault (docs/research/2026-12-09-raft-timing-profile.md).
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, ELECTION_TIMEOUT_MIN);
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, ELECTION_TIMEOUT_MAX);
        RaftServerConfigKeys.Rpc.setRequestTimeout(properties, REQUEST_TIMEOUT);
        RaftServerConfigKeys.setStorageDir(properties, List.of(log.toFile()));
        RaftServerConfigKeys.Log.setUseMemory(properties, false);
        RaftServerConfigKeys.Log.setUnsafeFlushEnabled(properties, false);
        RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, false);
        RaftServerConfigKeys.Log.setForceSyncNum(properties, LOG_SYNC_ENTRIES);
        RaftServerConfigKeys.Log.setCorruptionPolicy(properties, RaftServerConfigKeys.Log.CorruptionPolicy.EXCEPTION);
        RaftServerConfigKeys.Log.setQueueByteLimit(properties, LOG_QUEUE_BYTES);
        RaftServerConfigKeys.Log.setQueueElementLimit(properties, LOG_QUEUE_ELEMENTS);
        RaftServerConfigKeys.Write.setByteLimit(properties, PENDING_BYTES);
        RaftServerConfigKeys.Write.setElementLimit(properties, PENDING_ELEMENTS);
        // Ratis keeps the reply of every write for this long, 60 s by default, on every voter and without a bound, for a
        // client that sends the same call again. No call is ever sent again here: each submission has a new call ID, and
        // the store recognizes a repeated mutation by its ID. With 0 nothing is kept (M1-65).
        RaftServerConfigKeys.RetryCache.setExpiryTime(properties, org.apache.ratis.util.TimeDuration.ZERO);
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, LOG_WRITE_BUFFER_BYTES);
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, LOG_BATCH_BYTES);
        RaftServerConfigKeys.Log.Appender.setBufferElementLimit(properties, LOG_BATCH_ENTRIES);
        RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, false);
        // Ratis purges only up to an index that takeSnapshot returned, which happens after durable publication.
        // The whole-segment granularity bounds the purge, and so do the commit indexes of known
        // peers unless the purge may pass them (below). The updater checkpoints the applied prefix once the
        // configured number of entries (Ratis default 400000) has been applied since the last base; without a
        // trigger nothing would ever purge the log. A failed automatic attempt is spaced out by CheckpointBackoff.
        // With the default gap of Ratis, 1,024 entries of 1 MiB that a checkpoint covers would stay (M2-04).
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, true);
        RaftServerConfigKeys.Snapshot.setTriggerWhenStopEnabled(properties, false);
        RaftServerConfigKeys.Snapshot.setTriggerWhenRemoveEnabled(properties, false);
        tuning.accept(properties);
        if (RaftServerConfigKeys.Log.Appender.installSnapshotEnabled(properties)) {
            // The peer interceptor admits InstallSnapshot on every voter (ADR 0003 decision 8), which is safe only while
            // Ratis refuses chunks: notification mode is not tunable.
            throw new IllegalArgumentException("Chunked snapshot installation is not supported");
        }
        if (RaftServerConfigKeys.Log.unsafeFlushEnabled(properties) || RaftServerConfigKeys.Log.asyncFlushEnabled(properties)
                || RaftServerConfigKeys.Log.forceSyncNum(properties) != LOG_SYNC_ENTRIES) {
            // The log worker syncs the writes that wait before any other task runs, so a failed sync fails stop before a
            // segment is closed, and only an open segment can hold pages whose sync failed (M1-20). Not tunable.
            throw new IllegalArgumentException("The Raft log must sync its writes before it counts them, at most "
                    + LOG_SYNC_ENTRIES + " at once");
        }
        if (properties.get(RaftServerConfigKeys.Log.PURGE_UPTO_SNAPSHOT_INDEX_KEY) == null) {
            // Purging past a follower is safe only when the follower can install a checkpoint instead (ADR 0003
            // decision 7, M1-02e7). Without install a lagging follower would stall for good, so the purge stays
            // bounded by the commit indexes of known peers. A tuning may still set the key, for tests only.
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, purgePastFollowers(properties));
        }
        requireLoopbackBinding(properties, port);
        return properties;
    }

    /**
     * ADR 0003 decision 9: the peer rule covers what Ratis will bind after the tuning, not only the peer addresses. One
     * gRPC server at the voter's port, on 127.0.0.1 unless the nodes prove who they are, no separate admin or client server (Ratis opens one only for a
     * positive port other than the server port) and no data stream.
     */
    static void requireLoopbackBinding(RaftProperties properties, int port) {
        int serverPort = GrpcConfigKeys.Server.port(properties, ignored -> {});
        boolean loopback = RaftConfigKeys.Rpc.type(properties, ignored -> {}) == SupportedRpcType.GRPC
                && (proven(properties) || LOOPBACK.equals(GrpcConfigKeys.Server.host(properties, ignored -> {})))
                && serverPort == port
                && sharedPort(GrpcConfigKeys.Admin.port(properties), serverPort)
                && sharedPort(GrpcConfigKeys.Client.port(properties), serverPort)
                && RaftConfigKeys.DataStream.type(properties, ignored -> {})
                        == org.apache.ratis.datastream.SupportedDataStreamType.DISABLED;
        if (!loopback) {
            throw new IllegalArgumentException("Peer communication outside loopback requires mutual TLS and the"
                    + " IDs of nodes as addresses; without them the Raft server must bind one gRPC server to 127.0.0.1 at the peer port");
        }
    }

    private static boolean proven(RaftProperties properties) {
        return properties.getBoolean(NAMED_PEERS_KEY, false) && NodePlaces.PROCESS.tls() != null;
    }

    private static boolean sharedPort(int port, int serverPort) {
        return port <= 0 || port == serverPort;
    }

    /** Whether this node both installs checkpoints as a follower and serves them as a leader. */
    static boolean purgePastFollowers(RaftProperties properties) {
        return properties.getBoolean(FOLLOWER_INSTALL_KEY, true)
                && properties.getBoolean(CHECKPOINT_TRANSFER_KEY, true);
    }

    /** The port of this voter. Either all addresses are the IDs of the nodes, or all are places on this host. */
    private static int requireAddresses(RaftGroup group, RaftPeerId localId, PeerServer server) {
        boolean named = server != null && server.namesPeers();
        var ports = new HashSet<Integer>();
        for (RaftPeer peer : group.getPeers()) {
            if (named && !NodePlaces.PROCESS.knows(peer.getId().toString())) {
                LOG.log(System.Logger.Level.ERROR, "The configuration of " + localId + " does not say where the node "
                        + peer.getId() + " is, which has a voter of " + group.getGroupId() + ". They cannot reach each other");
            }
            boolean fits = named ? NodePlaces.address(peer.getId().toString()).equals(peer.getAddress())
                    : ports.add(loopbackPort(peer));
            if (peer.getStartupRole() != RaftPeerRole.FOLLOWER || !fits) {
                throw new IllegalArgumentException(named
                        ? "The address of the voter on " + peer.getId() + " must be the ID of its node, not " + peer.getAddress()
                        : "Every voter must have a distinct local peer port");
            }
        }
        if (named) {
            return server.port();
        }
        int port = loopbackPort(group.getPeer(localId));
        if (server != null && server.port() != port) {
            throw new IllegalArgumentException("The voter's peer port is not the port of its server");
        }
        return port;
    }

    /**
     * Why no voter of this build can start in a group with a voter at {@code address}, or null. With {@code named} the
     * nodes know each other by their IDs.
     */
    static String unusable(String address, boolean named) {
        String node = NodePlaces.nodeOf(address);
        if (named) {
            return node == null ? "The address is not the ID of a node"
                    : NodePlaces.PROCESS.knows(node) ? null : "The configuration does not say where the node is";
        }
        try {
            loopbackPort(RaftPeer.newBuilder().setId("any").setAddress(address).build());
            return null;
        } catch (IllegalArgumentException refused) {
            return refused.getMessage();
        }
    }

    private static int loopbackPort(RaftPeer peer) {
        String address = peer.getAddress();
        if (address == null || !address.matches("127\\.0\\.0\\.1:[0-9]{1,5}")
                || peer.getAdminAddress() != null || peer.getClientAddress() != null
                || peer.getDataStreamAddress() != null) {
            // ADR 0003 (maintainer decision, December 9, 2026): peer traffic outside loopback requires mutual TLS, and a
            // certificate is for the ID of a node. With a host as the address nobody could prove anything.
            throw new IllegalArgumentException("Peer communication outside loopback requires mutual TLS and the"
                    + " IDs of nodes as addresses; without them every peer needs a numeric loopback address only (127.0.0.1:port)");
        }
        int port = Integer.parseInt(address.substring(LOOPBACK.length() + 1));
        if (port == 0 || port > 65_535) {
            throw new IllegalArgumentException("Invalid loopback peer port");
        }
        return port;
    }

    /** Returns whether it closed without an error. */
    private static boolean closeAfterFailure(AutoCloseable resource, Throwable failure) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
                return false;
            }
        }
        return true;
    }

    /** The scan must start again: its view is gone or was never captured (reason SCAN_RESTART_REQUIRED). */
    static final class ScanRestartRequired extends IOException implements StorageErrors.Classified {
        private final ScanRegistry.End end;

        ScanRestartRequired(String message) {
            this(message, null);
        }

        ScanRestartRequired(String message, ScanRegistry.End end) {
            super(end == null ? message : message + ": " + end);
            this.end = end;
        }

        /** The limit that ended the view, or null if it was another reason or none is known. */
        ScanRegistry.End end() {
            return end;
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }
    }

    /** The leader refuses everything for a moment while it hands over to the preferred leader. Nothing was proposed. */
    static final class LeadershipMovingException extends IOException implements StorageErrors.Classified {
        LeadershipMovingException() {
            super("The leadership moves to the preferred leader; nothing was proposed");
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }
    }

    /** The range goes on in another Raft group (ADR 0014 decision 2). The request had no effect (reason GROUP_ENDED). */
    static final class GroupEnded extends IOException implements StorageErrors.Classified {
        private final transient Succession succession;

        GroupEnded(Succession succession) {
            super("The group " + succession.ended() + " of the range " + succession.rangeId()
                    + " has ended, and the request had no effect. The range goes on in the group "
                    + succession.successor());
            this.succession = succession;
        }

        Succession succession() {
            return succession;
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }
    }

    static final class UnavailableException extends IOException implements StorageErrors.Classified {
        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }

        UnavailableException(String message) {
            super(message);
        }

        UnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * A test filter of inbound peer messages that can also refuse AppendEntries alone, so that a voter still answers
     * vote requests while it receives no log entries. A plain {@link BiPredicate} applies to every peer message.
     */
    interface PeerMessageFilter extends BiPredicate<RaftPeerId, RaftPeerId> {
        boolean allowAppend(RaftPeerId sender, RaftPeerId receiver);
    }
}
