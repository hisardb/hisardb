package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.tls.InvalidTls;
import io.github.hisardb.tls.TestCertificates;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** M3-04d: which clients a node believes, and with which files it serves them. The other side is in NodeChannelsTest. */
class ClientTlsTest {
    private static final String ANY_USAGE = "2.5.29.37.0";

    @TempDir
    Path directory;

    private final List<AutoCloseable> opened = new ArrayList<>();
    /** Of the clients, and of the nodes towards clients. */
    private TestCertificates.Issued clients;
    private TestCertificates.Issued nodes;

    @BeforeEach
    void begin() throws Exception {
        clients = TestCertificates.ca();
        nodes = TestCertificates.ca();
        trust("ca", clients);
        nodes.issue("a").usages(TestCertificates.SERVERS).make().write(directory, "a");
    }

    @AfterEach
    void end() throws Exception {
        for (var one : opened) {
            one.close();
        }
    }

    private void trust(String file, TestCertificates.Issued... authorities) throws Exception {
        Files.writeString(directory.resolve(file + ".crt"), TestCertificates.pem(Arrays.stream(authorities)
                .map(TestCertificates.Issued::certificate).toArray(X509Certificate[]::new)));
    }

    private ClientTls read(String name, PeerTls peers) throws InvalidTls {
        return ClientTls.read("a", directory.resolve(name + ".crt"), directory.resolve(name + ".key"),
                directory.resolve("ca.crt"), peers);
    }

    private void refused(String why, String name, PeerTls peers) {
        var refused = assertThrows(InvalidTls.class, () -> read(name, peers));
        assertTrue(refused.getMessage().contains(why), refused.getMessage());
    }

    private void refused(String why, TestCertificates.Request request) throws Exception {
        request.make().write(directory, "wrong");
        refused(why, "wrong", null);
    }

    private TestCertificates.Request node() {
        return nodes.issue("a").usages(TestCertificates.SERVERS);
    }

    @Test
    void takesOnlyFilesWithWhichAClientBelievesTheNode() throws Exception {
        assertNotNull(read("a", null));
        for (String key : List.of("EC secp384r1", "RSA 2048")) {
            node().key(key).make().write(directory, "other");
            assertNotNull(read("other", null), key);
        }
        nodes.issue().asCa().make().issue("a").usages(TestCertificates.SERVERS).make().write(directory, "chain");
        assertNotNull(read("chain", null));

        refused("servers, and not for clients", nodes.issue("a"));
        refused("servers, and not for clients", node().usages(TestCertificates.CLIENTS));
        refused("servers, and not for clients", node().usages((String[]) null));
        refused("servers, and not for clients", node().usages(ANY_USAGE));
        refused("servers, and not for clients", node().usages(TestCertificates.SERVERS, ANY_USAGE));
        refused("may sign others", node().asCa());
        refused("and not for the node a", nodes.issue("b").usages(TestCertificates.SERVERS));
        refused("and not for the node a", nodes.issue("*").usages(TestCertificates.SERVERS));
        refused("would refuse", node().valid(Instant.now().minusSeconds(7_200), Instant.now().minusSeconds(60)));
        refused("would refuse", node().valid(Instant.now().plusSeconds(60), Instant.now().plusSeconds(7_200)));
        refused("at least 2048 bits", node().key("RSA 1024"));
        refused("P-256 or P-384", node().key("Ed25519"));
        refused("P-256 or P-384", node().key("EC secp521r1"));
        refused("is not signed by the next one", nodes.issue("b").usages(TestCertificates.SERVERS).make().issue("a")
                .usages(TestCertificates.SERVERS));
        Files.copy(directory.resolve("a.crt"), directory.resolve("mixed.crt"));
        Files.copy(directory.resolve("chain.key"), directory.resolve("mixed.key"));
        refused("does not belong to the certificate", "mixed", null);

        for (String key : List.of("Ed25519", "EC secp521r1", "RSA 1024")) {
            trust("ca", TestCertificates.ca(key, Instant.now().plusSeconds(3_600)));
            assertThrows(InvalidTls.class, () -> read("a", null), key);
        }
        trust("ca", TestCertificates.ca("EC secp256r1", Instant.now().minusSeconds(60)));
        refused("No CA in the file is valid now", "a", null);
    }

    /** Otherwise a client could make itself a node of the cluster. */
    @Test
    void keepsTheCasOfClientsApartFromThoseOfTheNodes() throws Exception {
        var peerCa = TestCertificates.ca();
        peerCa.issue("a").make().write(directory, "peer");
        trust("peer-ca", peerCa);
        var peers = PeerTls.read("a", directory.resolve("peer.crt"), directory.resolve("peer.key"),
                directory.resolve("peer-ca.crt"));
        assertNotNull(read("a", peers));

        trust("ca", clients, peerCa);
        refused("not separate", "a", peers);
        // One of the clients is under that of the nodes, also through one that nobody named, or from tomorrow on.
        trust("ca", peerCa.issue().asCa().make());
        refused("not separate", "a", peers);
        trust("ca", peerCa.issue().asCa().valid(Instant.now().plusSeconds(3_600), Instant.now().plusSeconds(7_200)).make(),
                clients);
        refused("not separate", "a", peers);

        // The other way round, and when the files of the nodes change later.
        trust("ca", clients);
        assertNotNull(read("a", peers));
        var before = peers.loaded();
        var under = clients.issue().asCa().make();
        under.issue("a").make().write(directory, "peer");
        trust("peer-ca", under);
        assertFalse(peers.readAgain());
        assertTrue(peers.problem().contains("not separate"), peers.problem());
        // The CA of the clients stands between the node and the CA of the nodes.
        var between = peerCa.issue().asCa().make();
        trust("ca", between);
        between.issue("a").make().write(directory, "peer");
        trust("peer-ca", peerCa);
        var both = PeerTls.read("a", directory.resolve("peer.crt"), directory.resolve("peer.key"),
                directory.resolve("peer-ca.crt"));
        refused("not separate", "a", both);
        assertEquals(before, peers.loaded());
    }

    /** Each of both looks at what the other one has in use, so one has to come after the other. */
    @Test
    void keepsThemApartAlsoIfBothFilesChangeAtOnce() throws Exception {
        var peerCa = TestCertificates.ca();
        peerCa.issue("a").make().write(directory, "peer");
        trust("peer-ca", peerCa);
        var shared = TestCertificates.ca();
        for (int round = 0; round < 20; round++) {
            trust("ca", clients);
            trust("peer-ca", peerCa);
            var peers = PeerTls.read("a", directory.resolve("peer.crt"), directory.resolve("peer.key"),
                    directory.resolve("peer-ca.crt"));
            var tls = read("a", peers);
            trust("ca", clients, shared);
            trust("peer-ca", peerCa, shared);
            var begin = new java.util.concurrent.CyclicBarrier(2);
            var other = CompletableFuture.supplyAsync(() -> {
                try {
                    begin.await();
                } catch (InterruptedException | java.util.concurrent.BrokenBarrierException impossible) {
                    throw new IllegalStateException(impossible);
                }
                return peers.readAgain();
            });
            begin.await();
            boolean ofClients = tls.files().readAgain();
            assertTrue(ofClients ^ other.get(30, TimeUnit.SECONDS), "one of them is refused");
            assertTrue((ofClients ? peers.problem() : tls.files().problem()).contains("not separate"));
        }
    }

    /** Only the caller shows how the CA of the clients leads to the one of the nodes. */
    @Test
    void believesNoNodeThatACaOfTheClientsHasSigned() throws Exception {
        var peerCa = TestCertificates.ca();
        var unknown = peerCa.issue().asCa().make();
        var ofClients = unknown.issue().asCa().make();
        peerCa.issue("a").make().write(directory, "peer");
        trust("peer-ca", peerCa);
        trust("ca", ofClients);
        var peers = PeerTls.read("a", directory.resolve("peer.crt"), directory.resolve("peer.key"),
                directory.resolve("peer-ca.crt"));
        var caller = ofClients.issue("b").make();
        var chain = java.util.stream.Stream.concat(java.util.stream.Stream.of(caller.certificate()), caller.path().stream())
                .toArray(X509Certificate[]::new);
        var trust = peers.ofRatis().getTrustManager().getTrustManager();
        var manager = (javax.net.ssl.X509ExtendedTrustManager) trust;
        manager.checkClientTrusted(chain, "EC");
        // It cannot be seen in the files.
        assertNotNull(read("a", peers));
        var refused = assertThrows(java.security.cert.CertificateException.class,
                () -> manager.checkClientTrusted(chain, "EC"));
        assertTrue(refused.getMessage().contains("CA of the clients"), refused.getMessage());
        var good = peerCa.issue("b").make();
        manager.checkClientTrusted(new X509Certificate[] {good.certificate()}, "EC");
    }

    /** Silent connections take places only until somebody else needs them. */
    @Test
    void whoeverHasACertificateGetsInWhileOthersFillThePort() throws Exception {
        node().make().write(directory, "node");
        trust("ca", clients);
        var limit = new ConnectionLimit("clients", 32);
        var heard = new AtomicInteger();
        int port = serve(new ClientIdentity(read("node", null)), heard, limit);
        var stays = client(port, me().make());
        assertEquals(Status.Code.OK, ask(stays).getCode());
        var over = new java.util.concurrent.atomic.AtomicBoolean();
        var silent = new java.util.concurrent.ConcurrentLinkedQueue<java.net.Socket>();
        var flood = Thread.ofPlatform().start(() -> {
            while (!over.get()) {
                try {
                    silent.add(new java.net.Socket(InetAddress.getLoopbackAddress(), port));
                    Thread.sleep(2);
                } catch (IOException | InterruptedException refused) {
                    // The next one.
                }
            }
        });
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (limit.refused() < 100) {
                assertTrue(System.nanoTime() < until, "the port gets full");
                Thread.sleep(5);
            }
            for (int i = 0; i < 20; i++) {
                var comes = client(port, me().make());
                // On a slow machine one may still have to leave before it has shown its certificate.
                var answer = ask(comes);
                for (int again = 0; !answer.isOk() && again < 5; again++) {
                    answer = ask(comes);
                }
                assertEquals(Status.Code.OK, answer.getCode(), answer::toString);
                comes.shutdownNow();
                assertEquals(Status.Code.OK, ask(stays).getCode());
                assertEquals(io.grpc.ConnectivityState.READY, stays.getState(false));
            }
            assertTrue(limit.open() <= limit.most());
        } finally {
            over.set(true);
            flood.join();
            for (var each : silent) {
                each.close();
            }
        }
    }

    /** An endpoint like the one of a node. It counts the requests that get to the service. */
    private int serve(ClientIdentity identity, AtomicInteger heard) throws IOException {
        return serve(identity, heard, null);
    }

    private int serve(ClientIdentity identity, AtomicInteger heard, ConnectionLimit limit) throws IOException {
        Server server = PointRpcService.start(new PointServiceGrpc.PointServiceImplBase() {
            @Override
            public void get(GetRequest request, StreamObserver<GetResponse> answer) {
                heard.incrementAndGet();
                answer.onNext(GetResponse.getDefaultInstance());
                answer.onCompleted();
            }
        }, new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), identity, limit);
        opened.add(server::shutdownNow);
        return server.getPort();
    }

    /** What gRPC makes of a certificate, without any of the rules of HisarDB, as in another language. */
    private ManagedChannel client(int port, TestCertificates.Issued shows) throws Exception {
        var context = GrpcSslContexts.forClient().trustManager(nodes.certificate());
        if (shows != null) {
            var chain = new ArrayList<>(List.of(shows.certificate()));
            chain.addAll(shows.path());
            context.keyManager(shows.keys().getPrivate(), chain);
        }
        return client(port, context);
    }

    private ManagedChannel client(int port, SslContextBuilder context) throws Exception {
        var channel = NettyChannelBuilder.forAddress("127.0.0.1", port).overrideAuthority("a").sslContext(context.build())
                .disableRetry().build();
        opened.add(channel::shutdownNow);
        return channel;
    }

    private static Status ask(ManagedChannel channel) {
        try {
            PointServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS)
                    .get(GetRequest.newBuilder().setKey(ByteString.copyFromUtf8("k")).build());
            return Status.OK;
        } catch (StatusRuntimeException refused) {
            return refused.getStatus();
        }
    }

    private TestCertificates.Request me() {
        return clients.issue("me").usages(TestCertificates.CLIENTS);
    }

    @Test
    void hearsOnlyClients() throws Exception {
        var heard = new AtomicInteger();
        int port = serve(new ClientIdentity(read("a", null)), heard);
        assertEquals(Status.Code.OK, ask(client(port, me().make())).getCode());
        assertEquals(Status.Code.OK, ask(client(port, me().key("RSA 2048").make())).getCode());
        // It needs no name, and there may be a CA between.
        assertEquals(Status.Code.OK, ask(client(port, clients.issue().asCa().make().issue().usages(TestCertificates.CLIENTS)
                .make())).getCode());
        var others = new LinkedHashMap<String, TestCertificates.Issued>();
        others.put("nothing", null);
        others.put("for servers", me().usages(TestCertificates.SERVERS).make());
        others.put("for both", clients.issue("me").make());
        others.put("no usage", me().usages((String[]) null).make());
        others.put("any usage", me().usages(ANY_USAGE).make());
        others.put("any usage besides clients", me().usages(TestCertificates.CLIENTS, ANY_USAGE).make());
        others.put("may sign others", me().asCa().make());
        others.put("signed by a client", me().make().issue("me").usages(TestCertificates.CLIENTS).make());
        others.put("the CA of the nodes", node().usages(TestCertificates.CLIENTS).make());
        others.put("the certificate of the node", node().make());
        others.put("ended", me().valid(Instant.now().minusSeconds(7_200), Instant.now().minusSeconds(60)).make());
        others.put("a short key", me().key("RSA 1024").make());
        for (var other : others.entrySet()) {
            assertEquals(Status.Code.UNAVAILABLE, ask(client(port, other.getValue())).getCode(), other.getKey());
        }
        var plain = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
        opened.add(plain::shutdownNow);
        assertEquals(Status.Code.UNAVAILABLE, ask(plain).getCode());
        assertEquals(3, heard.get());
        assertThrows(IllegalArgumentException.class, () -> PointRpcService.start(
                new PointServiceGrpc.PointServiceImplBase() {}, new InetSocketAddress("0.0.0.0", 0), null, null));
    }

    /** Gives each new connection the certificate that counts now, as a client in another language may do it. */
    private static final class Changing extends X509ExtendedKeyManager {
        private final AtomicReference<TestCertificates.Issued> now;

        Changing(AtomicReference<TestCertificates.Issued> now) {
            this.now = now;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            return new X509Certificate[] {now.get().certificate()};
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            return now.get().keys().getPrivate();
        }

        @Override
        public String chooseEngineClientAlias(String[] types, Principal[] issuers, SSLEngine engine) {
            return "me";
        }

        @Override
        public String chooseClientAlias(String[] types, Principal[] issuers, Socket socket) {
            return "me";
        }

        @Override
        public String[] getClientAliases(String type, Principal[] issuers) {
            return new String[] {"me"};
        }

        @Override
        public String[] getServerAliases(String type, Principal[] issuers) {
            return null;
        }

        @Override
        public String chooseServerAlias(String type, Principal[] issuers, Socket socket) {
            return null;
        }
    }

    @Test
    void refusesAnOpenConnectionOnceItsCaIsGoneAndEndsIt() throws Exception {
        var next = TestCertificates.ca();
        trust("ca", clients, next);
        var tls = read("a", null);
        var identity = new ClientIdentity(tls);
        var heard = new AtomicInteger();
        int port = serve(identity, heard);
        var shows = new AtomicReference<>(me().make());
        var channel = client(port, GrpcSslContexts.forClient().trustManager(nodes.certificate())
                .keyManager(new Changing(shows)));
        assertEquals(Status.Code.OK, ask(channel).getCode());
        assertEquals(List.of(List.of("1 connection of a client"), List.of()), needs(identity));

        // A new certificate changes nothing for the open connection, and neither does one of the node.
        shows.set(next.issue("me").usages(TestCertificates.CLIENTS).make());
        node().make().write(directory, "a");
        assertTrue(tls.files().readAgain());
        assertEquals(Status.Code.OK, ask(channel).getCode());
        assertEquals(List.of(List.of("1 connection of a client"), List.of()), needs(identity));

        // This call has begun, and its message has not come.
        var ended = new CompletableFuture<Status>();
        var begun = channel.newCall(PointServiceGrpc.getGetMethod(), CallOptions.DEFAULT);
        begun.start(new ClientCall.Listener<>() {
            @Override
            public void onClose(Status status, Metadata trailers) {
                ended.complete(status);
            }
        }, new Metadata());
        begun.request(1);
        assertEquals(Status.Code.OK, ask(channel).getCode());
        assertEquals(3, heard.get());
        trust("ca", next);
        assertTrue(tls.files().readAgain());
        begun.sendMessage(GetRequest.getDefaultInstance());
        begun.halfClose();
        assertEquals(Status.Code.UNAVAILABLE, ended.get(10, TimeUnit.SECONDS).getCode());
        assertEquals(3, heard.get());

        // The node has ended the connection by itself, without another call, and the same channel goes on.
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!needs(identity).equals(List.of(List.of())) || channel.getState(false) == io.grpc.ConnectivityState.READY) {
            assertTrue(System.nanoTime() < until, "the connection ends");
            Thread.sleep(5);
        }
        assertEquals(Status.Code.OK, ask(channel).getCode());
        assertEquals(4, heard.get());
        assertEquals(List.of(List.of("1 connection of a client")), needs(identity));
        // Whoever still has only the old one stays out.
        var other = client(port, me().make());
        for (int i = 0; i < 3; i++) {
            assertEquals(Status.Code.UNAVAILABLE, ask(other).getCode());
        }
        assertEquals(4, heard.get());
        channel.shutdownNow();
        until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!needs(identity).equals(List.of(List.of()))) {
            assertTrue(System.nanoTime() < until, "ended connections are forgotten");
            Thread.sleep(20);
        }
    }

    private static List<List<String>> needs(ClientIdentity identity) {
        return identity.authorities().stream().map(Inbound.Authority::neededBy).toList();
    }

    /** A session that is resumed is not checked again. PeerTlsTest shows that this kind of client resumes one if it can. */
    @Test
    void givesNoSessionTicketsAndTakesNoOlderTls() throws Exception {
        int port = serve(new ClientIdentity(read("a", null)), new AtomicInteger());
        var looked = new AtomicInteger();
        var context = SSLContext.getInstance("TLS");
        context.init(new javax.net.ssl.KeyManager[] {new Changing(new AtomicReference<>(me().make()))},
                new javax.net.ssl.TrustManager[] {new X509TrustManager() {
                    @Override
                    public void checkClientTrusted(X509Certificate[] chain, String type) {}

                    @Override
                    public void checkServerTrusted(X509Certificate[] chain, String type) {
                        looked.incrementAndGet();
                    }

                    @Override
                    public X509Certificate[] getAcceptedIssuers() {
                        return new X509Certificate[0];
                    }
                }}, null);
        for (int i = 0; i < 2; i++) {
            connect(context, port, "TLSv1.3");
        }
        assertEquals(2, looked.get());
        assertThrows(IOException.class, () -> connect(context, port, "TLSv1.2"));
    }

    private static void connect(SSLContext context, int port, String protocol) throws IOException {
        try (var socket = (SSLSocket) context.getSocketFactory().createSocket("127.0.0.1", port)) {
            socket.setEnabledProtocols(new String[] {protocol});
            var parameters = socket.getSSLParameters();
            parameters.setApplicationProtocols(new String[] {"h2"});
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            socket.setSoTimeout(1_000);
            var in = socket.getInputStream();
            int came = 0;
            try {
                while (in.read() >= 0) {
                    came++;
                }
            } catch (SocketTimeoutException quiet) {
                // All has come.
            }
            assertTrue(came > 0, "the node accepts the connection");
        }
    }
}
