package io.github.hisardb.point;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.function.BiPredicate;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.RaftProtos.StartLeaderElectionRequestProto;
import org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.GroupManagementRequest;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage.StartupOption;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.util.LifeCycle;

/**
 * The Raft server of a process with its peer endpoint, and the voters it holds. Either it is built around one voter,
 * which owns it ({@link #forOne}), or it starts empty and voters come and go ({@link #empty}, M2-00). Every peer message
 * passes the {@link PeerGate} of the voter it names.
 */
final class PeerServer implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(PeerServer.class.getName());

    /** One instance of a voter. A voter that restarts in the same process gets a new member. */
    static final class Member {
        private final RaftGroupId groupId;
        private final java.util.Set<org.apache.ratis.proto.RaftProtos.RaftPeerProto> voters;
        private final RatisPointStateMachine machine;
        private final CheckpointTransferService transfer;
        private final BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage;
        private final PeerGate gate;
        /** Whether a refusal was logged: a leader sends the same entries again and again. */
        private volatile boolean refused;
        /** The division of the voter, once Ratis has built it. */
        private volatile RaftServer.Division division;
        /** The division may exist, but asking for it was interrupted: its end cannot be proven. */
        private volatile boolean unknown;

        Member(RaftGroup group, RatisPointStateMachine machine, CheckpointTransferService transfer,
                BiPredicate<RaftPeerId, RaftPeerId> allowPeerMessage, boolean open) {
            this.groupId = group.getGroupId();
            this.voters = group.getPeers().stream().map(org.apache.ratis.protocol.RaftPeer::getRaftPeerProto)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            this.machine = Objects.requireNonNull(machine, "machine");
            this.transfer = transfer;
            this.allowPeerMessage = Objects.requireNonNull(allowPeerMessage, "allowPeerMessage");
            this.gate = new PeerGate(open);
        }

        PeerGate gate() {
            return gate;
        }

        /**
         * Whether every command in {@code append} is one for this voter, and every configuration the one of the fixed
         * voters. Raft messages name only the group, so a leader with another map, without one, with another address of a
         * voter or of an older build would otherwise have this voter store and acknowledge what it can never apply: the
         * write would count as replicated, and the voters that got it would stop for good. The first leader of a group
         * writes its configuration before anything is proposed.
         */
        private boolean takes(AppendEntriesRequestProto append) {
            for (var entry : append.getEntriesList()) {
                if (!takes(entry)) {
                    if (!refused) {
                        refused = true;
                        LOG.log(System.Logger.Level.ERROR, "Group " + groupId + ": refused entry " + entry.getIndex()
                                + " of term " + entry.getTerm() + " from "
                                + append.getServerRequest().getRequestorId().toStringUtf8() + ". That node has "
                                + (entry.hasConfigurationEntry() ? "other voters or addresses for this group."
                                        : "another keyspace map, none, or an incompatible build."));
                    }
                    return false;
                }
            }
            return true;
        }

        private boolean takes(org.apache.ratis.proto.RaftProtos.LogEntryProto entry) {
            if (entry.hasConfigurationEntry()) {
                return RatisLogRecovery.matchesFixedVoters(entry.getConfigurationEntry(), voters);
            }
            if (!entry.hasStateMachineLogEntry()) {
                return true;
            }
            var data = entry.getStateMachineLogEntry().getLogData();
            var head = data.substring(0, Math.min(data.size(), PointCommandCodec.HEAD_BYTES));
            return PointCommandCodec.isFor(com.google.protobuf.ByteString.copyFrom(head.asReadOnlyByteBuffer()),
                    machine.ownership());
        }
    }

    private final RaftPeerId localId;
    private final RaftProperties properties;
    private final ConcurrentMap<RaftGroupId, Member> members = new ConcurrentHashMap<>();
    private final ClientId clientId = ClientId.randomId();
    private final boolean hosting;
    /** How the nodes prove who they are, or null if all are on this host. */
    private final PeerTls tls;
    private final PeerIdentity identity;
    /** The connections of the others, or null if nobody proves anything. */
    private final PeerInbound inbound;
    /** The rounds of snapshots over several groups, or null if this endpoint does not offer them. */
    private java.util.function.Supplier<SnapshotPeers> snapshots;
    /** The ranges whose founding this endpoint answers for, or null in a cluster without a keyspace map. */
    private java.util.function.Function<com.google.protobuf.ByteString, Founding.Served> founding;
    /** Where the ranges are now. Null together with {@link #founding}. */
    private java.util.function.Supplier<RangePlaces> places;
    /** What this node knows of the collections. Null together with {@link #founding}. */
    private java.util.function.Supplier<KnownCollection> collections;
    /** The founding of the whole cluster. Null together with {@link #founding}. */
    private java.util.function.Supplier<ClusterFounding> cluster;
    /** What the node and its voters do. Null together with {@link #founding}. */
    private java.util.function.Supplier<NodeStatus> status;
    private RaftServer server;
    private PeerReturn returning;
    private final PeerEventLoops loops;

    private PeerServer(RaftPeerId localId, RaftProperties properties, boolean hosting) {
        this.localId = localId;
        this.properties = properties;
        this.hosting = hosting;
        this.tls = namesPeers() ? NodePlaces.PROCESS.tls() : null;
        this.loops = new PeerEventLoops(ConnectionLimit.ofPeers(), tls != null);
        this.identity = new PeerIdentity(localId, namesPeers(), tls != null);
        this.inbound = tls == null ? null : new PeerInbound(tls);
    }

    /** Builds and starts a server around one voter. The server ends with it. */
    static PeerServer forOne(RaftPeerId localId, RaftProperties properties, Member member, RaftGroup group)
            throws IOException {
        var peers = new PeerServer(localId, properties, false);
        peers.members.put(group.getGroupId(), member);
        peers.start(group, member.transfer != null, member.allowPeerMessage);
        return peers;
    }

    /**
     * Builds and starts a server without a voter. Ratis starts every group directory it finds in its storage directory
     * while it is built, unverified. {@code nothing} must therefore not exist; each {@link #add} names the real one.
     * A message for a group without a voter is refused: it could otherwise reach a division that is just being added
     * without being counted by its gate.
     */
    static PeerServer empty(RaftPeerId localId, RaftProperties properties, Path nothing, boolean transfer)
            throws IOException {
        return empty(localId, properties, nothing, transfer, null, null, null, null, null, null);
    }

    /**
     * With {@code snapshots} the endpoint also offers the rounds of snapshots over several groups, and with
     * {@code founding} it tells the first voters of a range what this node holds of it, and with {@code places} every node
     * where the ranges are now, and with {@code collections} which collections it knows.
     */
    static PeerServer empty(RaftPeerId localId, RaftProperties properties, Path nothing, boolean transfer,
            java.util.function.Supplier<SnapshotPeers> snapshots,
            java.util.function.Function<com.google.protobuf.ByteString, Founding.Served> founding,
            java.util.function.Supplier<RangePlaces> places,
            java.util.function.Supplier<KnownCollection> collections,
            java.util.function.Supplier<ClusterFounding> cluster,
            java.util.function.Supplier<NodeStatus> status) throws IOException {
        if (java.nio.file.Files.exists(nothing, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("The empty Raft storage directory must not exist: " + nothing);
        }
        RaftServerConfigKeys.setStorageDir(properties, List.of(nothing.toFile()));
        var peers = new PeerServer(localId, properties, true);
        peers.snapshots = snapshots;
        peers.founding = founding;
        peers.places = places;
        peers.collections = collections;
        peers.cluster = cluster;
        peers.status = status;
        peers.start(null, transfer, (sender, receiver) -> false);
        return peers;
    }

    private void start(RaftGroup group, boolean transfer, BiPredicate<RaftPeerId, RaftPeerId> unknownGroup) throws IOException {
        var parameters = new Parameters();
        final org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext accepting;
        if (tls == null) {
            accepting = null;
        } else {
            GrpcConfigKeys.TLS.setConf(parameters, tls.ofRatis());
            try {
                accepting = tls.accepting();
            } catch (javax.net.ssl.SSLException unusable) {
                // It says nothing about the disk.
                throw new StorageErrors.CheckFailed("The peer endpoint cannot use TLS: " + unusable);
            }
        }
        GrpcConfigKeys.Server.setServicesCustomizer(parameters, (builder, services) -> {
            if (accepting != null) {
                // Ratis would also take TLS 1.2 and give session tickets.
                builder.sslContext(accepting);
                builder.addTransportFilter(inbound);
                // Otherwise the connection of a node that lost its power counts for hours as one that needs its CA.
                builder.keepAliveTime(1, java.util.concurrent.TimeUnit.MINUTES)
                        .keepAliveTimeout(20, java.util.concurrent.TimeUnit.SECONDS);
            }
            var guarded = loops.use(builder).intercept(new PeerProtocolOnly(transfer, snapshots != null, unknownGroup));
            if (snapshots != null) {
                guarded.addService(PeerIdentity.requireSenders(SnapshotPeers.definition(snapshots)));
            }
            if (founding != null) {
                guarded.addService(PeerIdentity.requireSenders(Founding.definition(localId, founding)));
                guarded.addService(PeerIdentity.requireSenders(NewestGroup.definition(localId, founding)));
                guarded.addService(PeerIdentity.requireSenders(Replacement.definition(localId, founding)));
                guarded.addService(PeerIdentity.requireSenders(RangePlaces.definition(places)));
                guarded.addService(PeerIdentity.requireSenders(KnownCollection.definition(collections)));
                guarded.addService(PeerIdentity.requireSenders(ClusterFounding.definition(cluster)));
                guarded.addService(PeerIdentity.requireSenders(NodeStatus.definition(status)));
            }
            if (transfer) {
                guarded.addService(PeerIdentity.requireSenders(CheckpointTransferService.definition(this::transferOf)));
            }
            // Added last, so it comes first.
            return guarded.intercept(identity);
        });
        var builder = RaftServer.newBuilder()
                .setServerId(localId)
                .setStateMachineRegistry(id -> {
                    var member = members.get(id);
                    return member == null ? null : member.machine;
                })
                // Ratis never formats a directory: FirstStart has done it, in an order that a power loss cannot undo.
                .setOption(StartupOption.RECOVER)
                .setProperties(properties)
                .setParameters(parameters);
        if (group != null) {
            builder.setGroup(group);
        }
        try {
            server = builder.build();
        } catch (IOException | RuntimeException | Error failure) {
            loops.close();
            throw failure;
        }
        try {
            for (var member : members.values()) {
                try {
                    member.division = server.getDivision(member.groupId);
                } catch (InterruptedIOException interrupted) {
                    member.unknown = true;
                } catch (IOException notBuilt) {
                    // The start below meets the same failure and throws it. It has to run also then, because Ratis ends
                    // the threads of a server only if it was started.
                    LOG.log(System.Logger.Level.DEBUG, "Group " + member.groupId + " has no division", notBuilt);
                }
            }
            server.start();
            for (var member : members.values()) {
                if (member.division == null) {
                    member.division = server.getDivision(member.groupId);
                }
            }
        } catch (IOException | RuntimeException | Error failure) {
            try (loops) {
                server.close();
            } catch (IOException | RuntimeException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
        returning = new PeerReturn(server.getServerRpc(), () -> peersToReach(false), () -> peersToReach(true));
        returning.start();
    }

    /** The peers of the voters here that know no leader, and the followers of those that lead, or the peers of all. */
    private Set<RaftPeerId> peersToReach(boolean all) {
        var peers = new HashSet<RaftPeerId>();
        for (var member : members.values()) {
            var division = member.division;
            if (division == null || member.gate.isShut() || !division.getInfo().isAlive()) {
                continue;
            }
            if (all || division.getInfo().isLeader() || division.getInfo().getLeaderId() == null) {
                member.voters.forEach(voter -> peers.add(RaftPeerId.valueOf(voter.getId())));
            }
        }
        peers.remove(localId);
        return peers;
    }

    private CheckpointTransferService transferOf(com.google.protobuf.ByteString groupId) {
        var member = memberOf(groupId.toByteArray());
        return member == null ? null : member.transfer;
    }

    private Member memberOf(byte[] groupId) {
        if (groupId.length != 16) {
            return null;
        }
        return members.get(RaftGroupId.valueOf(org.apache.ratis.thirdparty.com.google.protobuf.ByteString
                .copyFrom(groupId)));
    }

    /** The voter of a range in the newest group that runs here, or null. */
    private Member ofRange(byte[] rangeId) {
        Member newest = null;
        for (var member : members.values()) {
            var ownership = member.machine.ownership();
            if (ownership != null && java.util.Arrays.equals(HostRpcService.bytes(ownership.rangeId()).toByteArray(), rangeId)
                    && (newest == null || member.machine.membership().number() > newest.machine.membership().number())) {
                newest = member;
            }
        }
        return newest;
    }

    /** The connections of the others, or null if nobody proves anything. */
    ConnectionLimit connections() {
        return loops.limit();
    }

    PeerInbound inbound() {
        return inbound;
    }

    /** Replaces the connection of Ratis to the node. */
    void renew(String node) {
        returning.renew(RaftPeerId.valueOf(node));
    }

    RaftServer server() {
        return server;
    }

    /** Whether this server outlives its voters. */
    boolean hosting() {
        return hosting;
    }

    static RaftGroupMemberId memberId(RaftPeerId localId, RaftGroupId groupId) {
        return RaftGroupMemberId.valueOf(localId, groupId);
    }

    int port() {
        return GrpcConfigKeys.Server.port(properties, ignored -> {});
    }

    /** Whether the addresses of voters are the IDs of their nodes. */
    boolean namesPeers() {
        return properties.getBoolean(RatisPointNode.NAMED_PEERS_KEY, false);
    }

    /** Refuses a voter that this server cannot hold, before anything of it exists. */
    void requireRoom(RaftGroup group) {
        var before = members.get(group.getGroupId());
        if (before != null && !before.gate.isShut()) {
            throw new IllegalStateException("The group " + group.getGroupId() + " already has a voter here");
        }
        String name = memberId(localId, group.getGroupId()).toString();
        for (var other : members.keySet()) {
            // Ratis names the threads of a division after the end of its group's UUID (DivisionThreads).
            if (!other.equals(group.getGroupId()) && memberId(localId, other).toString().equals(name)) {
                throw new IllegalArgumentException("Two groups of one server need different names: " + name);
            }
        }
    }

    /**
     * Adds a voter whose log is in {@code log}, and lets peer messages reach it once it runs. After any failure the
     * division may exist in part, and Ratis no longer names it: only the end of the process removes it.
     */
    synchronized void add(Member member, RaftGroup group, Path log) throws IOException {
        members.put(group.getGroupId(), member);
        try {
            // Ratis reads the storage directory when it creates the division, on its one group management thread, and
            // this method adds one division at a time.
            RaftServerConfigKeys.setStorageDir(properties, List.of(log.toFile()));
            require(server.groupManagementAsync(GroupManagementRequest.newAdd(clientId, server.getId(),
                    CallId.getAndIncrement(), group, false)).get());
            member.division = server.getDivision(group.getGroupId());
            var root = member.division.getRaftStorage().getStorageDir().getRoot().toPath();
            var expected = log.resolve(group.getGroupId().getUuid().toString());
            if (!root.toAbsolutePath().equals(expected.toAbsolutePath())) {
                throw new StorageErrors.CheckFailed("Ratis opened " + root + " instead of " + expected);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while Ratis added the division", interrupted);
        } catch (ExecutionException failed) {
            throw new IOException("Ratis could not add the division", failed.getCause());
        } catch (IOException | RuntimeException failure) {
            throw new IOException("The division could not be added", failure);
        }
        member.gate.open();
    }

    /**
     * Removes a voter's division, keeps its directory, and returns once Ratis has closed it. That can take for good:
     * the caller bounds it.
     */
    void remove(Member member) throws IOException, InterruptedException {
        member.gate.shut();
        try {
            require(server.groupManagementAsync(GroupManagementRequest.newRemove(clientId, server.getId(),
                    CallId.getAndIncrement(), member.groupId, false, false)).get());
        } catch (ExecutionException failed) {
            throw new IOException("Ratis could not remove the division", failed.getCause());
        }
    }

    private static void require(RaftClientReply reply) throws IOException {
        if (!reply.isSuccess()) {
            throw new IOException("Ratis refused a group change", reply.getException());
        }
    }

    /**
     * Waits until Ratis has closed the division of a voter and no handler and no Ratis thread of it is left. Only then
     * can a new instance own the directory: Ratis stops waiting for its log worker after three seconds, and for an
     * election thread not at all. The close itself runs on a thread that does not carry the name of the division. It
     * cuts and closes the last log file after the log worker has ended, and the close of the server does not wait for it
     * when it is interrupted or when the server closes already.
     */
    static void awaitEnded(RaftPeerId localId, Member member, long until) throws InterruptedException,
            java.util.concurrent.TimeoutException {
        if (!member.gate.awaitEmpty(until)) {
            throw new java.util.concurrent.TimeoutException("A peer message is still handled by the old division");
        }
        // Without a division Ratis failed to build it: its log was never opened.
        var division = member.division;
        if (division == null && member.unknown) {
            throw new java.util.concurrent.TimeoutException("The division of the voter is not known");
        }
        while (division != null && division.getInfo().getLifeCycleState() != LifeCycle.State.CLOSED) {
            if (System.nanoTime() - until >= 0) {
                throw new java.util.concurrent.TimeoutException("Ratis has not closed the division: "
                        + division.getInfo().getLifeCycleState());
            }
            Thread.sleep(5);
        }
        DivisionThreads.awaitNone(memberId(localId, member.groupId).toString(), until);
    }

    @Override
    public void close() throws IOException {
        returning.close();
        try (loops) {
            server.close();
        } finally {
            // A message that came in before may still be handled; no other one follows.
            members.values().forEach(member -> member.gate.shut());
        }
    }

    /** Admits the peer protocol, the checkpoint service and the rounds of snapshots only, through the gate of the voter a message names. */
    private final class PeerProtocolOnly implements ServerInterceptor {
        private static final Set<String> METHODS = Set.of(
                RaftServerProtocolServiceGrpc.getRequestVoteMethod().getFullMethodName(),
                RaftServerProtocolServiceGrpc.getStartLeaderElectionMethod().getFullMethodName(),
                RaftServerProtocolServiceGrpc.getAppendEntriesMethod().getFullMethodName(),
                // Also without install: the profile runs Ratis in notification mode, where a chunk request is answered
                // with a configuration mismatch, and a notification to a voter without install fails stop (ADR 0003
                // decision 8) instead of stalling it unseen.
                RaftServerProtocolServiceGrpc.getInstallSnapshotMethod().getFullMethodName());

        private final Set<String> methods;
        private final BiPredicate<RaftPeerId, RaftPeerId> unknownGroup;

        private PeerProtocolOnly(boolean checkpointTransfer, boolean snapshots, BiPredicate<RaftPeerId, RaftPeerId> unknownGroup) {
            this.unknownGroup = unknownGroup;
            var all = new HashSet<>(METHODS);
            if (checkpointTransfer) {
                all.add(CheckpointTransferService.FETCH);
                all.add(CheckpointTransferService.STATUS);
            }
            if (snapshots) {
                all.add(SnapshotPeers.ROUNDS);
                all.add(SnapshotPeers.ACQUIRE);
            }
            this.methods = Set.copyOf(all);
        }

        @Override
        public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> original,
                Metadata headers, ServerCallHandler<Req, Resp> next) {
            String method = original.getMethodDescriptor().getFullMethodName();
            if (founding != null && (method.equals(Founding.ASK) || method.equals(NewestGroup.ASK)
                    || method.equals(Replacement.IDENTIFY) || method.equals(Replacement.END_GROUP)
                    || method.equals(Replacement.CHECK_IMAGE)
                    || method.equals(RangePlaces.EXCHANGE) || method.equals(KnownCollection.FIND)
                    || method.equals(ClusterFounding.STEP)
                    || method.equals(NodeStatus.ASK))) {
                // They need no voter that runs. Each service checks who asks for what.
                return next.startCall(original, headers);
            }
            if (!methods.contains(method)) {
                original.close(Status.UNIMPLEMENTED.withDescription("Only voting and log replication are enabled"),
                        new Metadata());
                return new ServerCall.Listener<>() {};
            }
            // They name the range. Everything else names the Raft group, which another one follows (ADR 0014 decision 1).
            boolean rounds = method.equals(SnapshotPeers.ROUNDS) || method.equals(SnapshotPeers.ACQUIRE);
            var call = new PeerGate.GuardedCall<>(original);
            return new SimpleForwardingServerCallListener<Req>(next.startCall(call, headers)) {
                private boolean rejected;
                private PeerGate gate;

                @Override
                public void onMessage(Req message) {
                    if (rejected) {
                        return;
                    }
                    var header = headerOf(message);
                    if (header == null || header.sender().isEmpty()) {
                        reject(Status.INVALID_ARGUMENT.withDescription("Missing Raft sender"));
                        return;
                    }
                    var member = rounds ? ofRange(header.groupId()) : memberOf(header.groupId());
                    if (!allowed(member, message, RaftPeerId.valueOf(header.sender()))) {
                        reject(Status.UNAVAILABLE.withDescription("Raft peer path is unavailable"));
                        return;
                    }
                    if (member != null && message instanceof AppendEntriesRequestProto append
                            && !member.takes(append)) {
                        reject(Status.FAILED_PRECONDITION.withDescription(
                                "The entries belong to another keyspace map or format"));
                        return;
                    }
                    var named = member == null ? null : member.gate;
                    if (gate != null && gate != named) {
                        // The stream reached an earlier instance of the voter: the sender starts a new one.
                        reject(Status.UNAVAILABLE.withDescription("The Raft division restarted"));
                        return;
                    }
                    gate = named;
                    through(() -> super.onMessage(message));
                }

                @Override
                public void onHalfClose() {
                    // gRPC runs the handler of a call with one request here.
                    if (!rejected) {
                        through(super::onHalfClose);
                    }
                }

                @Override
                public void onCancel() {
                    ended();
                    super.onCancel();
                }

                @Override
                public void onComplete() {
                    ended();
                    super.onComplete();
                }

                private void through(Runnable handler) {
                    if (gate == null) {
                        // Only a server around one voter gets here: Ratis and the checkpoint service refuse the group.
                        handler.run();
                    } else if (gate.enter(call)) {
                        try {
                            handler.run();
                        } finally {
                            gate.leave();
                        }
                    } else {
                        reject(Status.UNAVAILABLE.withDescription("The Raft division is restarting"));
                    }
                }

                private void ended() {
                    if (gate != null) {
                        gate.forget(call);
                    }
                }

                private void reject(Status status) {
                    rejected = true;
                    call.close(status, new Metadata());
                }
            };
        }

        private boolean allowed(Member member, Object message, RaftPeerId sender) {
            var allow = member == null ? unknownGroup : member.allowPeerMessage;
            if (message instanceof AppendEntriesRequestProto
                    && allow instanceof RatisPointNode.PeerMessageFilter filter) {
                return filter.allowAppend(sender, localId);
            }
            return allow.test(sender, localId);
        }

        private record Header(String sender, byte[] groupId) {}

        private static Header headerOf(Object message) {
            if (message instanceof byte[] raw) {
                try {
                    // Every request between nodes holds its sender and its group in the same fields.
                    var request = io.github.hisardb.v1.CheckpointFetchRequest.parseFrom(raw);
                    return new Header(request.getRequesterId(), request.getGroupId().toByteArray());
                } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                    return null;
                }
            }
            var request = requestHeader(message);
            return request == null ? null : new Header(request.getRequestorId().toStringUtf8(),
                    request.getRaftGroupId().getId().toByteArray());
        }

        private static RaftRpcRequestProto requestHeader(Object message) {
            // The listener sees each message, including appends on a previously opened stream.
            return switch (message) {
                case RequestVoteRequestProto vote -> vote.getServerRequest();
                case StartLeaderElectionRequestProto election -> election.getServerRequest();
                case AppendEntriesRequestProto append -> append.getServerRequest();
                case InstallSnapshotRequestProto install -> install.getServerRequest();
                case null, default -> null;
            };
        }
    }
}
