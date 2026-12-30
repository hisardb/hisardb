import java.io.FileInputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import org.apache.ratis.thirdparty.io.grpc.Grpc;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.util.AdvancedTlsX509KeyManager;
import org.apache.ratis.thirdparty.io.grpc.util.AdvancedTlsX509TrustManager;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.TimeDuration;

/**
 * M3-07: what the exchange of certificates does to three voters of Ratis 3.2.1 that go on running. The independent review
 * of ADR 0015 found these cases with a program of its own, on which this one is based.
 *
 * <ul>
 *   <li>{@code early}: the voters connect anew with certificates of a CA that nobody trusts yet.
 *   <li>{@code refuse}: the voters refuse the old CA on open connections before the senders have connected anew. The
 *       status of the refusal comes from {@code -Dprobe.refusal}.
 *   <li>{@code end}: all certificates end, then the leader stops.
 * </ul>
 *
 * {@code scripts/research/tls_peer_probe.sh} makes the certificates and starts it.
 */
public final class TlsRenewalProbe {
    private static final List<String> NODES = List.of("node-a", "node-b", "node-c");
    private static final RaftGroupId GROUP = RaftGroupId.valueOf(UUID.randomUUID());
    private static final Status REFUSAL = Status.Code.valueOf(System.getProperty("probe.refusal", "UNAVAILABLE")).toStatus()
            .withDescription("The CA is not trusted any more");
    private static final Map<String, Party> PARTIES = new TreeMap<>();
    private static final Map<String, RaftServer> SERVERS = new TreeMap<>();
    private static final List<RaftPeer> PEERS = new ArrayList<>();
    /** The issuer that a node accepts on open connections. */
    private static final Map<String, String> ACCEPTED = new ConcurrentHashMap<>();
    private static Path certificates;

    private static final class Party {
        final AdvancedTlsX509KeyManager key = new AdvancedTlsX509KeyManager();
        final AdvancedTlsX509TrustManager trust = AdvancedTlsX509TrustManager.newBuilder().build();

        Party() throws Exception {}

        void identity(String name) throws Exception {
            key.updateIdentityCredentials(certificates.resolve(name + ".crt").toFile(),
                    certificates.resolve(name + ".key").toFile());
        }

        void trust(String name) throws Exception {
            trust.updateTrustCredentials(certificates.resolve(name + ".crt").toFile());
        }
    }

    /** Refuses a sender whose certificate has another issuer, at each message. */
    private record Guard(String node) implements ServerInterceptor {
        @Override
        public <Q, A> ServerCall.Listener<Q> interceptCall(ServerCall<Q, A> call, Metadata headers,
                ServerCallHandler<Q, A> next) {
            var session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            return new SimpleForwardingServerCallListener<Q>(next.startCall(call, headers)) {
                private boolean refused;

                @Override
                public void onMessage(Q message) {
                    try {
                        var peer = (X509Certificate) session.getPeerCertificates()[0];
                        if (!refused && !peer.getIssuerX500Principal().getName().equals(ACCEPTED.get(node))) {
                            refused = true;
                            call.close(REFUSAL, new Metadata());
                        }
                    } catch (IOException noCertificate) {
                        throw new IllegalStateException(noCertificate);
                    }
                    if (!refused) {
                        super.onMessage(message);
                    }
                }

                @Override
                public void onHalfClose() {
                    if (!refused) {
                        super.onHalfClose();
                    }
                }
            };
        }
    }

    public static void main(String[] arguments) {
        try {
            run(arguments[0], Path.of(arguments[1]));
            Runtime.getRuntime().halt(0);
        } catch (Throwable failure) {
            failure.printStackTrace();
            Runtime.getRuntime().halt(1);
        }
    }

    private static void run(String mode, Path directory) throws Exception {
        certificates = directory;
        start(mode.equals("end") ? "-short" : "-1");
        String leader = awaitLeader(20);
        TimeUnit.SECONDS.sleep(2);
        // Except for "refuse", only the leader has connections, as after the 30 minutes in which gRPC closes one that
        // nobody uses. For "refuse" every voter has one to each other, as after some elections.
        for (String node : NODES) {
            if (!node.equals(leader) && !mode.equals("refuse")) {
                connectAnew(node);
            }
        }
        if (mode.equals("refuse")) {
            askAsPeerReturn();
        }
        TimeUnit.SECONDS.sleep(2);
        say("started, " + leader + " leads");
        switch (mode) {
            case "early" -> {
                identities("-2");
                watch("all have a certificate of the new CA, nobody trusts it, nobody has connected anew", 5);
                NODES.forEach(TlsRenewalProbe::connectAnew);
                watch("all have connected anew", 20);
                trust("ca-both");
                NODES.forEach(node -> ACCEPTED.put(node, "CN=probe-ca-2"));
                for (int round = 0; round < 5; round++) {
                    askAsPeerReturn();
                    TimeUnit.SECONDS.sleep(1);
                }
                watch("all trust both CAs, after five rounds of the questions of PeerReturn", 15);
            }
            case "refuse" -> {
                trust("ca-both");
                identities("-2");
                watch("all have new certificates and trust both CAs, nobody has connected anew", 3);
                trust("ca-2");
                NODES.forEach(node -> ACCEPTED.put(node, "CN=probe-ca-2"));
                watch("only the new CA is trusted; open connections of the old one get " + REFUSAL.getCode(), 15);
                for (int round = 0; round < 5; round++) {
                    askAsPeerReturn();
                    TimeUnit.SECONDS.sleep(1);
                }
                watch("after five rounds of the questions of PeerReturn", 10);
            }
            case "end" -> {
                try (var file = new FileInputStream(certificates.resolve("node-a-short.crt").toFile())) {
                    var end = ((X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(file))
                            .getNotAfter().toInstant();
                    while (java.time.Instant.now().isBefore(end.plusSeconds(3))) {
                        TimeUnit.MILLISECONDS.sleep(200);
                    }
                }
                watch("all certificates have ended", 5);
                SERVERS.remove(leader).close();
                watch("the leader has stopped, two voters run", 20);
                identities("-1");
                SERVERS.keySet().forEach(TlsRenewalProbe::connectAnew);
                watch("the two have new certificates and connected anew", 15);
            }
            default -> throw new IllegalArgumentException(mode);
        }
    }

    private static void start(String identity) throws Exception {
        Path data = Files.createTempDirectory(certificates.getParent(), "data");
        for (String node : NODES) {
            try (var free = new ServerSocket(0)) {
                PEERS.add(RaftPeer.newBuilder().setId(node).setAddress(node + ".peers:" + free.getLocalPort()).build());
            }
        }
        for (var peer : PEERS) {
            String node = peer.getId().toString();
            var party = new Party();
            party.identity(node + identity);
            party.trust("ca-1");
            PARTIES.put(node, party);
            ACCEPTED.put(node, "CN=probe-ca-1");
            var properties = new RaftProperties();
            GrpcConfigKeys.Server.setHost(properties, "127.0.0.1");
            GrpcConfigKeys.Server.setPort(properties,
                    Integer.parseInt(peer.getAddress().substring(peer.getAddress().indexOf(':') + 1)));
            RaftServerConfigKeys.setStorageDir(properties, List.of(data.resolve(node).toFile()));
            // The patched log needs the mark that HisarDB writes at a first start. The log plays no part here.
            RaftServerConfigKeys.Log.setUseMemory(properties, true);
            RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(500, TimeUnit.MILLISECONDS));
            RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(1000, TimeUnit.MILLISECONDS));
            var parameters = new Parameters();
            GrpcConfigKeys.TLS.setConf(parameters, new GrpcTlsConfig(party.key, party.trust, true));
            GrpcConfigKeys.Server.setServicesCustomizer(parameters,
                    (builder, services) -> builder.intercept(new Guard(node)));
            SERVERS.put(node, RaftServer.newBuilder().setServerId(peer.getId()).setGroup(RaftGroup.valueOf(GROUP, PEERS))
                    .setStateMachine(new BaseStateMachine()).setOption(RaftStorage.StartupOption.FORMAT)
                    .setProperties(properties).setParameters(parameters).build());
        }
        for (var server : SERVERS.values()) {
            server.start();
        }
    }

    private static void identities(String suffix) throws Exception {
        for (String node : NODES) {
            PARTIES.get(node).identity(node + suffix);
        }
    }

    private static void trust(String name) throws Exception {
        for (var party : PARTIES.values()) {
            party.trust(name);
        }
    }

    /** Closes the connections of a node to the others. Ratis opens the next one when it needs it. */
    private static void connectAnew(String node) {
        for (var peer : PEERS) {
            if (!peer.getId().toString().equals(node)) {
                SERVERS.get(node).getServerRpc().handleException(peer.getId(), new IOException("new certificate"), true);
            }
        }
    }

    /** The rule of HisarDB's PeerReturn: a peer that cannot be reached gets a new connection, any other answer is one. */
    private static void askAsPeerReturn() {
        for (var server : SERVERS.values()) {
            for (var peer : PEERS) {
                if (peer.getId().equals(server.getId())) {
                    continue;
                }
                try {
                    server.getServerRpc().requestVote(RequestVoteRequestProto.newBuilder().setServerRequest(
                            RaftRpcRequestProto.newBuilder().setReplyId(peer.getId().toByteString())).build());
                } catch (IOException | RuntimeException failure) {
                    var code = Status.fromThrowable(failure).getCode();
                    if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                        server.getServerRpc().handleException(peer.getId(), new IOException(failure), true);
                    }
                }
            }
        }
    }

    private static String leader() throws IOException {
        for (var server : SERVERS.entrySet()) {
            var info = server.getValue().getDivision(GROUP).getInfo();
            if (info.getLifeCycleState() == LifeCycle.State.RUNNING && info.isLeaderReady()) {
                return server.getKey();
            }
        }
        return null;
    }

    private static String awaitLeader(int seconds) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < until) {
            String leader = leader();
            if (leader != null) {
                return leader;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
        throw new IllegalStateException("No leader");
    }

    private static void watch(String what, int seconds) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        int looks = 0;
        int with = 0;
        String last = null;
        while (System.nanoTime() < until) {
            last = leader();
            looks++;
            with += last == null ? 0 : 1;
            TimeUnit.MILLISECONDS.sleep(100);
        }
        say(what + ": a ready leader in " + with + " of " + looks + " looks over " + seconds + " s, at the end "
                + (last == null ? "none" : last));
    }

    private static void say(String what) {
        System.out.println("PROBE " + what);
    }
}
