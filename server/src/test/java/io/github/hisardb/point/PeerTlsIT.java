package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import io.github.hisardb.tls.TestCertificates;
import io.github.hisardb.v1.CheckImageRequest;
import io.github.hisardb.v1.CheckpointFetchRequest;
import io.github.hisardb.v1.ClusterFoundingRequest;
import io.github.hisardb.v1.EndGroupRequest;
import io.github.hisardb.v1.FoundingRequest;
import io.github.hisardb.v1.IdentifyRequest;
import io.github.hisardb.v1.KnownCollectionRequest;
import io.github.hisardb.v1.NewestGroupRequest;
import io.github.hisardb.v1.NodeStatusRequest;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import io.github.hisardb.v1.SnapshotRoundRequest;
import io.github.hisardb.v1.VoterStatusRequest;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.RaftGroupIdProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.RaftProtos.StartLeaderElectionRequestProto;
import org.apache.ratis.proto.RaftProtos.TermIndexProto;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** M3-04b: what a stranger, and a node that names another one, can do at the peer endpoint of a cluster that serves. */
@Timeout(300)
class PeerTlsIT {
    /** Higher than any that the cluster reaches, so that a voter that listened would step down. */
    private static final long TERM = 1_000;

    @TempDir
    Path directory;

    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException failed) {
                throw new UncheckedIOException(failed);
            }
        }
    };

    /** What each method gets, with {@code sender} as who sends it. */
    private static Map<String, byte[]> messages(HostCluster cluster, String sender, String target) {
        var group = ByteString.copyFrom(cluster.groupId(0).toByteString().asReadOnlyByteBuffer());
        var raft = RaftRpcRequestProto.newBuilder().setRequestorId(raft(sender)).setReplyId(raft(target))
                .setRaftGroupId(RaftGroupIdProto.newBuilder().setId(cluster.groupId(0).toByteString())).build();
        var messages = new HashMap<String, byte[]>();
        String ratis = org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc.SERVICE_NAME + "/";
        messages.put(ratis + "requestVote", RequestVoteRequestProto.newBuilder().setServerRequest(raft)
                .setCandidateTerm(TERM).setCandidateLastEntry(TermIndexProto.newBuilder().setTerm(TERM).setIndex(TERM))
                .build().toByteArray());
        messages.put(ratis + "startLeaderElection", StartLeaderElectionRequestProto.newBuilder().setServerRequest(raft)
                .setLeaderLastEntry(TermIndexProto.newBuilder().setTerm(TERM).setIndex(TERM)).build().toByteArray());
        messages.put(ratis + "appendEntries", AppendEntriesRequestProto.newBuilder().setServerRequest(raft)
                .setLeaderTerm(TERM).build().toByteArray());
        messages.put(ratis + "installSnapshot", InstallSnapshotRequestProto.newBuilder().setServerRequest(raft)
                .setLeaderTerm(TERM).build().toByteArray());
        var own = new HashMap<String, MessageLite>();
        own.put(CheckpointTransferService.FETCH, CheckpointFetchRequest.newBuilder().setGroupId(group)
                .setRequesterId(sender).build());
        own.put(CheckpointTransferService.STATUS, VoterStatusRequest.newBuilder().setGroupId(group)
                .setRequesterId(sender).build());
        own.put(SnapshotPeers.ROUNDS, SnapshotRoundRequest.newBuilder().setGroupId(group).setRequesterId(sender).build());
        own.put(SnapshotPeers.ACQUIRE, SnapshotAcquireRequest.newBuilder().setRequesterId(sender).build());
        own.put(Founding.ASK, FoundingRequest.newBuilder().setRequesterId(sender).build());
        own.put(NewestGroup.ASK, NewestGroupRequest.newBuilder().setRequesterId(sender).build());
        own.put(Replacement.IDENTIFY, IdentifyRequest.newBuilder().setRequesterId(sender).build());
        own.put(Replacement.END_GROUP, EndGroupRequest.newBuilder().setGroupId(group).setRequesterId(sender).build());
        own.put(Replacement.CHECK_IMAGE, CheckImageRequest.newBuilder().setGroupId(group).setRequesterId(sender).build());
        own.put(RangePlaces.EXCHANGE, io.github.hisardb.v1.RangePlaces.newBuilder().setNodeId(sender)
                .setIncarnation(cluster.incarnation).setMapDigest(cluster.mapOf(0).digest()).build());
        own.put(KnownCollection.FIND, KnownCollectionRequest.newBuilder().setRequesterId(sender)
                .setIncarnation(cluster.incarnation).setMapDigest(cluster.mapOf(0).digest()).build());
        own.put(ClusterFounding.STEP, ClusterFoundingRequest.newBuilder().setRequesterId(sender).build());
        own.put(NodeStatus.ASK, NodeStatusRequest.newBuilder().setRequesterId(sender).build());
        own.forEach((method, message) -> messages.put(method, message.toByteArray()));
        return messages;
    }

    private static org.apache.ratis.thirdparty.com.google.protobuf.ByteString raft(String text) {
        return org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFromUtf8(text);
    }

    /** Sends one message and says how the call ended. An answer counts as OK. */
    private static Status.Code call(ManagedChannel channel, String method, byte[] message, String target) throws Exception {
        var ended = new CompletableFuture<Status.Code>();
        var call = channel.newCall(MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.BIDI_STREAMING).setFullMethodName(method).setRequestMarshaller(BYTES)
                .setResponseMarshaller(BYTES).build(), CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS));
        var headers = new Metadata();
        headers.put(Metadata.Key.of(NodePlaces.NODE_HEADER, Metadata.ASCII_STRING_MARSHALLER), target);
        call.start(new ClientCall.Listener<>() {
            @Override
            public void onMessage(byte[] answer) {
                ended.complete(Status.Code.OK);
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                ended.complete(status.getCode());
            }
        }, headers);
        call.request(1);
        call.sendMessage(message);
        call.halfClose();
        try {
            return ended.get(20, TimeUnit.SECONDS);
        } finally {
            call.cancel("The test has its answer", null);
        }
    }

    /** Sends entries of an old term in the own name and then in another one, also while the first are being answered. */
    private static Status.Code changeSender(ManagedChannel channel, Map<String, byte[]> own, Map<String, byte[]> other,
            long pauseMillis) throws Exception {
        return sendTwo(channel, own, other, () -> Thread.sleep(pauseMillis));
    }

    @FunctionalInterface
    private interface Step {
        void run() throws Exception;
    }

    private static Status.Code sendTwo(ManagedChannel channel, Map<String, byte[]> own, Map<String, byte[]> other,
            Step between) throws Exception {
        String append = org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc.SERVICE_NAME + "/appendEntries";
        var ended = new CompletableFuture<Status.Code>();
        var call = channel.newCall(MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.BIDI_STREAMING).setFullMethodName(append).setRequestMarshaller(BYTES)
                .setResponseMarshaller(BYTES).build(), CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS));
        call.start(new ClientCall.Listener<>() {
            @Override
            public void onClose(Status status, Metadata trailers) {
                ended.complete(status.getCode());
            }
        }, new Metadata());
        call.request(10);
        for (var from : List.of(own, other)) {
            call.sendMessage(AppendEntriesRequestProto.parseFrom(from.get(append)).toBuilder().setLeaderTerm(0).build()
                    .toByteArray());
            between.run();
        }
        return ended.get(20, TimeUnit.SECONDS);
    }

    /** Whoever calls believes every server here, so that only the node can refuse. */
    private static ManagedChannel channel(int port, TestCertificates.Issued shows) throws Exception {
        var context = GrpcSslContexts.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE);
        if (shows != null) {
            var chain = new ArrayList<>(List.of(shows.certificate()));
            chain.addAll(shows.path());
            context.keyManager(shows.keys().getPrivate(), chain);
        }
        return NettyChannelBuilder.forAddress("127.0.0.1", port).sslContext(context.build()).overrideAuthority("point-0")
                .disableRetry().build();
    }

    private static void trust(TestCertificates.Issued... authorities) throws Exception {
        java.nio.file.Files.writeString(HostCluster.tlsFiles().resolve("ca.crt"), TestCertificates.pem(java.util.Arrays
                .stream(authorities).map(TestCertificates.Issued::certificate)
                .toArray(java.security.cert.X509Certificate[]::new)));
        assertTrue(HostCluster.tls().readAgain(), HostCluster.tls().problem());
    }

    /** M3-04c: on connections that are open, and also in the middle of a stream. */
    @Test
    void nobodyIsHeardAnyMoreWhoseCaIsGone() throws Exception {
        var issuer = HostCluster.issuer();
        var leaving = TestCertificates.ca();
        trust(issuer, leaving);
        try (var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
        }, "1")) {
            cluster.startAll();
            var addresses = new HashMap<String, String>();
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                addresses.put(cluster.id(host).toString(), cluster.peer(host).getAddress());
            }
            for (var host : cluster.running()) {
                host.startSnapshots(addresses);
            }
            cluster.put(0, "0-a", "before", 1);
            var messages = messages(cluster, "point-1", "point-0");
            var gone = channel(HostCluster.port(cluster.place(0)), leaving.issue("point-1").make());
            var stays = channel(HostCluster.port(cluster.place(0)), issuer.issue("point-1").make());
            try {
                for (var channel : List.of(gone, stays)) {
                    assertEquals(Status.Code.OK,
                            call(channel, RangePlaces.EXCHANGE, messages.get(RangePlaces.EXCHANGE), "point-0"));
                }
                // Its stream is open when the CA leaves, and its next message is refused.
                var steps = new java.util.concurrent.atomic.AtomicInteger();
                assertEquals(Status.Code.UNAVAILABLE, sendTwo(gone, messages, messages, () -> {
                    if (steps.getAndIncrement() == 0) {
                        Thread.sleep(500);
                        trust(issuer);
                    }
                }));
                for (var message : messages.entrySet()) {
                    assertEquals(Status.Code.UNAVAILABLE, call(gone, message.getKey(), message.getValue(), "point-0"),
                            message.getKey());
                }
                assertEquals(Status.Code.OK,
                        call(stays, RangePlaces.EXCHANGE, messages.get(RangePlaces.EXCHANGE), "point-0"));
            } finally {
                gone.shutdownNow();
                stays.shutdownNow();
            }
            assertTrue(cluster.node(0, 0).division().getInfo().getCurrentTerm() < TERM, "nobody listened to the term");
            cluster.put(0, "0-a", "after", 2);
            assertEquals(List.of(), cluster.processStops);
        } finally {
            java.nio.file.Files.writeString(HostCluster.tlsFiles().resolve("ca.crt"),
                    TestCertificates.pem(issuer.certificate()));
            HostCluster.tls().readAgain();
        }
    }

    @Test
    void onlyANodeIsHeardAndOnlyInItsOwnName() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
        }, "1")) {
            cluster.startAll();
            var addresses = new HashMap<String, String>();
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                addresses.put(cluster.id(host).toString(), cluster.peer(host).getAddress());
            }
            for (var host : cluster.running()) {
                host.startSnapshots(addresses);
            }
            cluster.put(0, "0-a", "before", 1);
            cluster.awaitQuiet();
            long term = cluster.node(0, 0).division().getInfo().getCurrentTerm();
            int port = HostCluster.port(cluster.place(0));
            var issuer = HostCluster.issuer();
            var messages = messages(cluster, "point-1", "point-0");
            assertEquals(PeerIdentity.methods(), messages.keySet(), "every method of the endpoint is tried");

            var strangers = new LinkedHashMap<String, TestCertificates.Issued>();
            strangers.put("no certificate", null);
            strangers.put("another CA", TestCertificates.ca().issue("point-1").make());
            strangers.put("ended", issuer.issue("point-1").valid(Instant.now().minusSeconds(7_200),
                    Instant.now().minusSeconds(60)).make());
            strangers.put("only for clients", issuer.issue("point-1").usages(TestCertificates.CLIENTS).make());
            strangers.put("no usage", issuer.issue("point-1").usages((String[]) null).make());
            strangers.put("signed by a node", issuer.issue("point-2").make().issue("point-1").make());
            for (var stranger : strangers.entrySet()) {
                var channel = channel(port, stranger.getValue());
                try {
                    for (var message : messages.entrySet()) {
                        assertEquals(Status.Code.UNAVAILABLE, call(channel, message.getKey(), message.getValue(), "point-0"),
                                stranger.getKey() + ", " + message.getKey());
                    }
                } finally {
                    channel.shutdownNow();
                }
            }
            var plain = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().disableRetry().build();
            var other = channel(port, issuer.issue("point-2", "a-new-node").make());
            var any = channel(port, issuer.issue("*").make());
            var right = channel(port, issuer.issue("point-1").make());
            try {
                for (var message : messages.entrySet()) {
                    assertEquals(Status.Code.UNAVAILABLE, call(plain, message.getKey(), message.getValue(), "point-0"),
                            "without TLS, " + message.getKey());
                    assertEquals(Status.Code.PERMISSION_DENIED,
                            call(other, message.getKey(), message.getValue(), "point-0"), message.getKey());
                    assertEquals(Status.Code.PERMISSION_DENIED,
                            call(any, message.getKey(), message.getValue(), "point-0"), "a wildcard, " + message.getKey());
                }
                for (var message : messages(cluster, "", "point-0").entrySet()) {
                    assertEquals(Status.Code.INVALID_ARGUMENT,
                            call(right, message.getKey(), message.getValue(), "point-0"), "no sender, " + message.getKey());
                }
                // The same connection is heard in its own name.
                assertEquals(Status.Code.OK, call(right, RangePlaces.EXCHANGE,
                        messages.get(RangePlaces.EXCHANGE), "point-0"));
                for (int round = 0; round < 20; round++) {
                    assertEquals(Status.Code.PERMISSION_DENIED, changeSender(right, messages,
                            messages(cluster, "point-2", "point-0"), round % 2 * 50), "a later message, round " + round);
                }
            } finally {
                for (var channel : List.of(plain, other, any, right)) {
                    channel.shutdownNow();
                }
            }
            assertTrue(cluster.node(0, 0).division().getInfo().getCurrentTerm() < TERM && term < TERM, "nobody listened to the term");
            cluster.put(0, "0-a", "after", 2);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** M3-14: a node tells the definition of a collection only to a node of its cluster with the same map. */
    @Test
    void aCollectionIsToldOnlyToItsOwnCluster() throws Exception {
        try (var cluster = HostCluster.forCollections(directory, 2, properties -> {})) {
            cluster.startAll();
            var definition = io.github.hisardb.placement.CollectionDefinition.hashed(1, DefinitionsTest.identity(1), "c", 2);
            cluster.commit(0, new PointCommand.Define(definition));
            cluster.awaitQuiet();
            String asks = cluster.id(1).toString();
            String told = cluster.id(0).toString();
            var channel = channel(HostCluster.port(cluster.place(0)), HostCluster.issuer().issue(asks).make());
            try {
                var right = KnownCollectionRequest.newBuilder().setRequesterId(asks).setIncarnation(cluster.incarnation)
                        .setMapDigest(cluster.mapOf(0).digest()).setCollection(definition.identity());
                assertEquals(Status.Code.OK, call(channel, KnownCollection.FIND, right.build().toByteArray(), told));
                for (var wrong : List.of(right.clone().setIncarnation(PointFaultCluster.newIncarnation()),
                        right.clone().clearIncarnation(), right.clone().clearMapDigest(),
                        right.clone().setMapDigest(ByteString.copyFrom(new byte[32])))) {
                    assertEquals(Status.Code.FAILED_PRECONDITION,
                            call(channel, KnownCollection.FIND, wrong.build().toByteArray(), told), wrong::toString);
                }
            } finally {
                channel.shutdownNow();
            }
        }
    }
}
