import java.io.File;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.grpc.GrpcUtil;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.grpc.RaftServerProtocolServiceGrpc;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Grpc;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.NameResolver;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.util.AdvancedTlsX509KeyManager;
import org.apache.ratis.thirdparty.io.grpc.util.AdvancedTlsX509TrustManager;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext;
import org.apache.ratis.util.LifeCycle;

/**
 * M3-07: what mutual TLS of Ratis 3.2.1 does between three voters whose addresses are names. It asks whether they elect a
 * leader, who is refused, what the server learns about the sender, and whether keys and trusted CAs can be exchanged
 * while the voters run. {@code scripts/research/tls_peer_probe.sh} makes the certificates and starts it.
 */
public final class TlsPeerProbe {
    private static final List<String> NODES = List.of("node-a", "node-b", "node-c");
    private static final RaftGroupId GROUP = RaftGroupId.valueOf(UUID.randomUUID());

    /** What a server saw of one message: who sent it as the message says, and the certificate of the connection. */
    private record Seen(String at, String method, String sender, String names, String serial, String issuer,
            String protocol, Object remote) {}

    private static final ConcurrentLinkedQueue<Seen> SEEN = new ConcurrentLinkedQueue<>();
    private static Path certificates;

    /** The keys and the trust of one party, which can change while it runs. */
    private static final class Party {
        final AdvancedTlsX509KeyManager key = new AdvancedTlsX509KeyManager();
        final AdvancedTlsX509TrustManager trust = AdvancedTlsX509TrustManager.newBuilder().build();

        Party(String identity, String trusted) throws Exception {
            identity(identity);
            trust(trusted);
        }

        void identity(String name) throws Exception {
            key.updateIdentityCredentials(file(name + ".crt"), file(name + ".key"));
        }

        void trust(String name) throws Exception {
            trust.updateTrustCredentials(file(name + ".crt"));
        }

        GrpcTlsConfig config() {
            return new GrpcTlsConfig(key, trust, true);
        }
    }

    /** Where each node is on the network, as the configuration file of a node would say. */
    private static final Map<String, String> PLACES = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * With {@code -Dprobe.by-id=true} the address of a voter, which Ratis writes to its log, holds only the ID of its
     * node. This finds the place of the node, and the certificate must be for the ID.
     */
    private static final class ById extends org.apache.ratis.thirdparty.io.grpc.NameResolverProvider {
        static final String SCHEME = "hisardb";

        @Override
        protected boolean isAvailable() {
            return true;
        }

        @Override
        protected int priority() {
            return 5;
        }

        @Override
        public String getDefaultScheme() {
            return SCHEME;
        }

        @Override
        public NameResolver newNameResolver(java.net.URI target, NameResolver.Args arguments) {
            if (!SCHEME.equals(target.getScheme())) {
                return null;
            }
            String node = target.getPath().substring(1);
            var found = new org.apache.ratis.thirdparty.io.grpc.internal.DnsNameResolverProvider()
                    .newNameResolver(java.net.URI.create("dns:///" + PLACES.get(node)), arguments);
            return new NameResolver() {
                @Override
                public String getServiceAuthority() {
                    return node;
                }

                @Override
                public void start(Listener2 listener) {
                    found.start(listener);
                }

                @Override
                public void refresh() {
                    found.refresh();
                }

                @Override
                public void shutdown() {
                    found.shutdown();
                }
            };
        }
    }

    private static File file(String name) {
        return certificates.resolve(name).toFile();
    }

    private static final class Watch implements ServerInterceptor {
        private final String node;

        Watch(String node) {
            this.node = node;
        }

        @Override
        public <Q, A> ServerCall.Listener<Q> interceptCall(ServerCall<Q, A> call, Metadata headers,
                ServerCallHandler<Q, A> next) {
            var session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            return new SimpleForwardingServerCallListener<Q>(next.startCall(call, headers)) {
                @Override
                public void onMessage(Q message) {
                    try {
                        var from = message instanceof RequestVoteRequestProto vote ? vote.getServerRequest()
                                : message instanceof AppendEntriesRequestProto append ? append.getServerRequest() : null;
                        var peer = (X509Certificate) session.getPeerCertificates()[0];
                        SEEN.add(new Seen(node, call.getMethodDescriptor().getBareMethodName(),
                                from == null ? "?" : from.getRequestorId().toStringUtf8(),
                                String.valueOf(peer.getSubjectAlternativeNames()), peer.getSerialNumber().toString(16),
                                peer.getIssuerX500Principal().getName(), session.getProtocol(),
                                call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR)));
                    } catch (Exception failure) {
                        SEEN.add(new Seen(node, "?", "?", failure.toString(), "?", "?", "?", null));
                    }
                    super.onMessage(message);
                }
            };
        }
    }

    public static void main(String[] arguments) {
        try {
            run(arguments);
            Runtime.getRuntime().halt(0);
        } catch (Throwable failure) {
            // The threads of a started server would keep the process.
            failure.printStackTrace();
            Runtime.getRuntime().halt(1);
        }
    }

    private static void run(String[] arguments) throws Exception {
        certificates = Path.of(arguments[0]);
        Path data = Files.createTempDirectory(Path.of(arguments[0]).getParent(), "data");
        var peers = new ArrayList<RaftPeer>();
        for (String node : NODES) {
            try (var free = new ServerSocket(0)) {
                boolean byId = Boolean.getBoolean("probe.by-id");
                PLACES.put(node, node + ".peers:" + free.getLocalPort());
                peers.add(RaftPeer.newBuilder().setId(node).setAddress(byId ? ById.SCHEME + ":///" + node
                        : PLACES.get(node)).build());
            }
        }
        org.apache.ratis.thirdparty.io.grpc.NameResolverRegistry.getDefaultRegistry().register(new ById());
        var group = RaftGroup.valueOf(GROUP, peers);
        Map<String, Party> parties = new TreeMap<>();
        Map<String, RaftServer> servers = new TreeMap<>();
        for (var peer : peers) {
            String node = peer.getId().toString();
            var party = new Party(node + "-1", "ca-1");
            parties.put(node, party);
            var properties = new RaftProperties();
            GrpcConfigKeys.Server.setHost(properties, "127.0.0.1");
            GrpcConfigKeys.Server.setPort(properties, port(peer));
            RaftServerConfigKeys.setStorageDir(properties, List.of(data.resolve(node).toFile()));
            // The patched log needs the mark that HisarDB writes at a first start. The log plays no part here.
            RaftServerConfigKeys.Log.setUseMemory(properties, true);
            var parameters = new Parameters();
            GrpcConfigKeys.TLS.setConf(parameters, party.config());
            GrpcConfigKeys.Server.setServicesCustomizer(parameters,
                    (builder, services) -> (Boolean.getBoolean("probe.tls13-only")
                            ? builder.sslContext(onlyTls13(party)) : builder).intercept(new Watch(node)));
            servers.put(node, RaftServer.newBuilder().setServerId(peer.getId()).setGroup(group)
                    .setStateMachine(new BaseStateMachine()).setOption(RaftStorage.StartupOption.FORMAT)
                    .setProperties(properties).setParameters(parameters).build());
        }
        for (var server : servers.values()) {
            server.start();
        }
        String leader = leader(servers);
        long term = term(servers, leader);
        say("1 election over TLS", "leader " + leader + " is ready in term " + term);
        TimeUnit.SECONDS.sleep(1);
        SEEN.stream().map(seen -> seen.sender + " with " + seen.names + " " + seen.protocol).distinct()
                .sorted().forEach(line -> say("2 what a server sees", line));

        var target = peers.getFirst();
        String own = target.getAddress();
        say("3 node-b's certificate", call(new Party("node-b-1", "ca-1"), own, "node-b"));
        say("3 node-b's certificate, says node-c", call(new Party("node-b-1", "ca-1"), own, "node-c"));
        say("3 certificate of another CA", call(new Party("node-b-2", "ca-1"), own, "node-b"));
        say("3 expired certificate", call(new Party("node-b-old", "ca-1"), own, "node-b"));
        say("3 certificate for servers only", call(new Party("node-b-server", "ca-1"), own, "node-b"));
        say("3 no certificate", call(context(builder -> builder.trustManager(file("ca-1.crt"))), own, "node-b"));
        say("3 plaintext", call((SslContext) null, own, "node-b"));
        // The same machine under a name that is not in its certificate, as after a wrong DNS answer.
        say("3 server under another name", call(new Party("node-b-1", "ca-1"), "node-c.peers:" + port(target), "node-b"));

        // Someone who connected before, and keeps its context and with it its TLS sessions. It trusts both CAs, so that
        // only the server can refuse it.
        var before = GrpcUtil.buildSslContextForClient(new Party("node-b-1", "ca-both").config());
        // As before, but it speaks only TLS 1.2, where the client keeps the session and names it.
        var old = new Party("node-b-1", "ca-both");
        var before12 = context(builder -> builder.keyManager(old.key).trustManager(old.trust).protocols("TLSv1.2"));
        say("4 before the exchange, TLS 1.2", call(before12, own, "node-b"));
        say("4 before the exchange", call(before, own, "node-b"));
        say("4 again, the session may be resumed", call(before, own, "node-b"));
        var open = channel(before, own);
        say("4 a connection that stays open", call(open, "node-b"));

        for (String node : NODES) {
            parties.get(node).trust("ca-both");
        }
        for (String node : NODES) {
            parties.get(node).identity(node + "-2");
        }
        var both = new Party("node-b-2", "ca-2");
        say("5 new keys, both CAs trusted: the server shows the new one", call(both, own, "node-b"));
        for (String node : NODES) {
            parties.get(node).trust("ca-2");
        }
        say("6 only the new CA trusted: new connection of the new key", call(both, own, "node-b"));
        // Trusts both, so that only the server can refuse it.
        say("6 new connection of the old key", call(new Party("node-b-1", "ca-both"), own, "node-b"));
        say("6 old key with the TLS sessions from before", call(before, own, "node-b"));
        say("6 the same with TLS 1.2", call(before12, own, "node-b"));
        say("6 TLS 1.2 without an earlier session", call(context(builder -> builder.keyManager(old.key)
                .trustManager(old.trust).protocols("TLSv1.2")), own, "node-b"));
        say("6 the connection that stayed open", call(open, "node-b"));
        open.shutdownNow();

        TimeUnit.SECONDS.sleep(3);
        String now = leader(servers);
        say("7 the voters", "leader " + now + " in term " + term(servers, now) + ", before " + leader + " in term " + term);
        SEEN.clear();
        TimeUnit.SECONDS.sleep(2);
        SEEN.stream().map(seen -> seen.at + " still hears " + seen.sender + " with a certificate of " + seen.issuer + " from " + seen.remote).distinct()
                .sorted().forEach(line -> say("7 connections between the voters", line));

        // A voter that connects anew, as after a restart or a broken connection.
        String follower = NODES.stream().filter(node -> !node.equals(now)).findFirst().orElseThrow();
        for (var server : servers.values()) {
            for (var peer : peers) {
                if (!server.getId().equals(peer.getId())) {
                    server.getServerRpc().handleException(peer.getId(), new java.io.IOException("probe"), true);
                }
            }
        }
        TimeUnit.SECONDS.sleep(4);
        SEEN.clear();
        TimeUnit.SECONDS.sleep(2);
        SEEN.stream().map(seen -> seen.at + " hears " + seen.sender + " with a certificate of " + seen.issuer + " from " + seen.remote).distinct()
                .sorted().forEach(line -> say("8 after new connections", line));
        String last = leader(servers);
        say("8 the voters", "leader " + last + " in term " + term(servers, last) + "; follower asked " + follower);
        for (var server : servers.values()) {
            server.close();
        }
    }

    private static void say(String what, String result) {
        System.out.println("PROBE " + what + ": " + result);
    }

    private static int port(RaftPeer peer) {
        String place = PLACES.get(peer.getId().toString());
        return Integer.parseInt(place.substring(place.indexOf(':') + 1));
    }

    private static String leader(Map<String, RaftServer> servers) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < until) {
            for (var server : servers.entrySet()) {
                var info = server.getValue().getDivision(GROUP).getInfo();
                if (info.getLifeCycleState() == LifeCycle.State.RUNNING && info.isLeaderReady()) {
                    return server.getKey();
                }
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
        throw new IllegalStateException("No leader");
    }

    private static long term(Map<String, RaftServer> servers, String node) throws Exception {
        return servers.get(node).getDivision(GROUP).getInfo().getCurrentTerm();
    }

    /** The context that Ratis builds for its server, for TLS 1.3 only. */
    private static SslContext onlyTls13(Party party) {
        try {
            return org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts.configure(
                    org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder.forServer(party.key)
                            .trustManager(party.trust)
                            .clientAuth(org.apache.ratis.thirdparty.io.netty.handler.ssl.ClientAuth.REQUIRE),
                    org.apache.ratis.thirdparty.io.netty.handler.ssl.SslProvider.OPENSSL).protocols("TLSv1.3").build();
        } catch (javax.net.ssl.SSLException failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static SslContext context(
            Consumer<org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder> with) throws Exception {
        var builder = org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts.forClient();
        with.accept(builder);
        return builder.build();
    }

    private static String call(Party party, String address, String sender) throws Exception {
        return call(GrpcUtil.buildSslContextForClient(party.config()), address, sender);
    }

    private static ManagedChannel channel(SslContext context, String address) {
        var builder = NettyChannelBuilder.forTarget(address).proxyDetector(uri -> null).disableRetry();
        return (context == null ? builder.usePlaintext() : builder.useTransportSecurity().sslContext(context)).build();
    }

    private static String call(SslContext context, String address, String sender) throws Exception {
        var channel = channel(context, address);
        try {
            return call(channel, sender);
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** A request for a vote in a group that does not exist: any answer of Ratis shows that the connection was accepted. */
    private static String call(ManagedChannel channel, String sender) {
        var request = RequestVoteRequestProto.newBuilder().setServerRequest(RaftRpcRequestProto.newBuilder()
                .setRequestorId(ByteString.copyFromUtf8(sender)).setReplyId(ByteString.copyFromUtf8("node-a"))
                .setRaftGroupId(org.apache.ratis.proto.RaftProtos.RaftGroupIdProto.newBuilder()
                        .setId(RaftGroupId.valueOf(UUID.randomUUID()).toByteString()))).setCandidateTerm(1).build();
        try {
            RaftServerProtocolServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                    .requestVote(request);
            return "ACCEPTED";
        } catch (StatusRuntimeException failure) {
            var status = failure.getStatus();
            boolean refused = status.getCode() == Status.Code.UNAVAILABLE
                    || status.getCode() == Status.Code.DEADLINE_EXCEEDED;
            Throwable cause = status.getCause();
            while (cause != null && cause.getCause() != null) {
                cause = cause.getCause();
            }
            return (refused ? "REFUSED " : "ACCEPTED, then ") + status.getCode() + " "
                    + String.valueOf(status.getDescription()).split("\n")[0]
                    + (cause == null ? "" : " / " + String.valueOf(cause).split("\n")[0]);
        }
    }
}
