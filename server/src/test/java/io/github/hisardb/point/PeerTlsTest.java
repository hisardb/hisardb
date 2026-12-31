package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.tls.TestCertificates;
import io.github.hisardb.v1.NodeStatusRequest;
import io.grpc.Status;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.X509TrustManager;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.ClientAuth;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** M3-04b: which certificates a node believes, as the one who calls and as the one who is called. */
class PeerTlsTest {
    @TempDir
    Path directory;

    private final List<Server> servers = new ArrayList<>();
    private TestCertificates.Issued ca;

    @BeforeEach
    void begin() throws Exception {
        ca = TestCertificates.ca();
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ca.certificate()));
    }

    @AfterEach
    void end() {
        servers.forEach(Server::shutdownNow);
        NodePlaces.PROCESS.configure(node -> List.of());
    }

    private PeerTls read(String node, String certificate, String key) throws io.github.hisardb.tls.InvalidTls {
        return PeerTls.read(node, directory.resolve(certificate), directory.resolve(key), directory.resolve("ca.crt"));
    }

    private void refused(String why, String node, String certificate, String key) {
        var refused = assertThrows(io.github.hisardb.tls.InvalidTls.class, () -> read(node, certificate, key));
        assertTrue(refused.getMessage().contains(why), refused.getMessage());
    }

    @Test
    void takesOnlyFilesThatTheOthersWouldAccept() throws Exception {
        var now = Instant.now();
        ca.issue("a", "b").make().write(directory, "good");
        assertNotNull(read("a", "good.crt", "good.key"));
        assertNotNull(read("b", "good.crt", "good.key"));
        refused("and not for the node c", "c", "good.crt", "good.key");
        refused("cannot be in a certificate", "A", "good.crt", "good.key");
        ca.issue("10", "a10").make().write(directory, "digits");
        refused("not digits alone", "10", "digits.crt", "digits.key");
        assertNotNull(read("a10", "digits.crt", "digits.key"));
        refused("cannot be read", "a", "absent.crt", "good.key");
        refused("has no certificate", "a", "good.key", "good.key");
        refused("PKCS #8", "a", "good.crt", "good.crt");

        ca.issue("a").make().write(directory, "other");
        refused("does not belong to the certificate", "a", "good.crt", "other.key");
        ca.issue("*").make().write(directory, "any");
        refused("and not for the node a", "a", "any.crt", "any.key");
        ca.issue("a").valid(now.minusSeconds(7_200), now.minusSeconds(3_600)).make().write(directory, "ended");
        refused("would refuse", "a", "ended.crt", "ended.key");
        ca.issue("a").valid(now.plusSeconds(3_600), now.plusSeconds(7_200)).make().write(directory, "early");
        refused("would refuse", "a", "early.crt", "early.key");
        ca.issue("a").usages(TestCertificates.SERVERS).make().write(directory, "server");
        refused("would refuse", "a", "server.crt", "server.key");
        ca.issue("a").usages(TestCertificates.CLIENTS).make().write(directory, "client");
        refused("would refuse", "a", "client.crt", "client.key");
        ca.issue("a").usages((String[]) null).make().write(directory, "silent");
        refused("for servers and for clients", "a", "silent.crt", "silent.key");
        ca.issue("a").asCa().make().write(directory, "authority");
        refused("would refuse", "a", "authority.crt", "authority.key");
        TestCertificates.ca().issue("a").make().write(directory, "stranger");
        refused("would refuse", "a", "stranger.crt", "stranger.key");

        // Between the node and its CA there may be others, and only a CA may sign.
        ca.issue().asCa().make().issue("a").make().write(directory, "chain");
        assertNotNull(read("a", "chain.crt", "chain.key"));
        ca.issue("b").make().issue("a").make().write(directory, "signed-by-node");
        refused("would refuse", "a", "signed-by-node.crt", "signed-by-node.key");
        // Whatever is in the file of the CAs would be believed as it is.
        Files.writeString(directory.resolve("ca.crt"), Files.readString(directory.resolve("good.crt")));
        refused("is no CA", "a", "good.crt", "good.key");
    }

    /** An endpoint that shows any certificate, and counts the requests that came through. */
    private InetSocketAddress server(TestCertificates.Issued shows, AtomicInteger heard) throws Exception {
        var builder = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        if (shows != null) {
            var chain = new ArrayList<>(List.of(shows.certificate()));
            chain.addAll(shows.path());
            builder.sslContext(GrpcSslContexts.configure(SslContextBuilder.forServer(shows.keys().getPrivate(), chain)
                    .trustManager(InsecureTrustManagerFactory.INSTANCE).clientAuth(ClientAuth.OPTIONAL)).build());
        }
        return start(builder, "a", false, heard);
    }

    /** The one of a node. */
    private static NettyServerBuilder endpoint(PeerTls tls) throws IOException {
        return NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .sslContext(tls.accepting()).addTransportFilter(new PeerInbound(tls));
    }

    private static final org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.Marshaller<byte[]> MARSHALLER =
            new org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.Marshaller<byte[]>() {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException failed) {
                throw new java.io.UncheckedIOException(failed);
            }
        }
    };
    private static final org.apache.ratis.thirdparty.io.grpc.MethodDescriptor<byte[], byte[]> METHOD =
            org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                    .setType(org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(NodeStatus.ASK).setRequestMarshaller(MARSHALLER).setResponseMarshaller(MARSHALLER)
                    .build();

    private InetSocketAddress start(NettyServerBuilder builder, String id, boolean proven, AtomicInteger heard)
            throws IOException {
        var server = builder.addService(ServerServiceDefinition.builder(NodeStatus.ASK.substring(0,
                NodeStatus.ASK.indexOf('/'))).addMethod(METHOD, ServerCalls.asyncUnaryCall((question, answer) -> {
                    heard.incrementAndGet();
                    answer.onNext(new byte[0]);
                    answer.onCompleted();
                })).build()).intercept(new PeerIdentity(RaftPeerId.valueOf(id), true, proven)).build().start();
        servers.add(server);
        return InetSocketAddress.createUnresolved("127.0.0.1", server.getPort());
    }

    private static final io.grpc.MethodDescriptor.Marshaller<byte[]> BYTES = new io.grpc.MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException failed) {
                throw new java.io.UncheckedIOException(failed);
            }
        }
    };
    private static final io.grpc.MethodDescriptor<byte[], byte[]> ASK = io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(NodeStatus.ASK).setRequestMarshaller(BYTES)
            .setResponseMarshaller(BYTES).build();

    /** Asks the node "a" as a node of this process would, in the name of {@code sender}. */
    private static String ask(PeerTls tls, InetSocketAddress place, String sender) throws InterruptedException {
        NodePlaces.PROCESS.configure(Map.of("a", List.of(place))::get, tls);
        try (var channels = new PeerChannels(Duration.ofSeconds(5))) {
            channels.ask(NodePlaces.address("a"), ASK, NodeStatusRequest.newBuilder().setRequesterId(sender).build()
                    .toByteArray()).get();
            return "OK";
        } catch (ExecutionException failed) {
            return Status.fromThrowable(failed.getCause()).getCode().toString();
        }
    }

    @Test
    void sendsNothingToWhoeverIsNotTheNode() throws Exception {
        ca.issue("b").make().write(directory, "b");
        var caller = read("b", "b.crt", "b.key");
        var heard = new AtomicInteger();
        assertEquals("OK", ask(caller, server(ca.issue("a").make(), heard), "b"));
        assertEquals(1, heard.get());
        assertEquals("OK", ask(caller, server(ca.issue("c", "a").make(), heard), "b"));
        assertEquals(2, heard.get());
        var others = new java.util.LinkedHashMap<String, TestCertificates.Issued>();
        others.put("another node", ca.issue("b").make());
        others.put("a wildcard", ca.issue("*").make());
        others.put("another CA", TestCertificates.ca().issue("a").make());
        others.put("ended", ca.issue("a").valid(Instant.now().minusSeconds(7_200), Instant.now().minusSeconds(60)).make());
        others.put("only for clients", ca.issue("a").usages(TestCertificates.CLIENTS).make());
        others.put("only for servers", ca.issue("a").usages(TestCertificates.SERVERS).make());
        others.put("no usage", ca.issue("a").usages((String[]) null).make());
        others.put("signed by a node", ca.issue("b").make().issue("a").make());
        others.put("no TLS", null);
        for (var other : others.entrySet()) {
            assertEquals("UNAVAILABLE", ask(caller, server(other.getValue(), heard), "b"), other.getKey());
        }
        assertEquals(2, heard.get());
    }

    /** What the endpoint of a node accepts from callers is in PeerTlsIT, for all of its methods. */
    @Test
    void theSenderIsTheOneOfTheCertificate() throws Exception {
        ca.issue("a").make().write(directory, "a");
        ca.issue("b", "c").make().write(directory, "bc");
        var heard = new AtomicInteger();
        var place = start(endpoint(read("a", "a.crt", "a.key")), "a", true, heard);
        var caller = read("b", "bc.crt", "bc.key");
        assertEquals("OK", ask(caller, place, "b"));
        assertEquals("OK", ask(caller, place, "c"));
        assertEquals("PERMISSION_DENIED", ask(caller, place, "a"));
        assertEquals("INVALID_ARGUMENT", ask(caller, place, ""));
        assertEquals("UNAVAILABLE", ask(null, place, "b"), "without TLS");
        assertEquals(2, heard.get());
    }

    /** What the files may hold, connections work with, also those of the gRPC of Ratis at the endpoint. */
    @Test
    void takesOnlyKeysWithWhichConnectionsWork() throws Exception {
        for (String authority : List.of("EC secp256r1", "EC secp384r1", "RSA 2048")) {
            ca = TestCertificates.ca(authority, Instant.now().plusSeconds(3_600));
            Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ca.certificate()));
            for (String key : List.of("EC secp256r1", "EC secp384r1", "RSA 2048", "RSA 4096")) {
                ca.issue("a").key(key).make().write(directory, "a");
                ca.issue("b").key(key).make().write(directory, "b");
                var heard = new AtomicInteger();
                var place = start(endpoint(read("a", "a.crt", "a.key")), "a", true, heard);
                assertEquals("OK", ask(read("b", "b.crt", "b.key"), place, "b"), key + " of a CA with " + authority);
                assertEquals(1, heard.get());
            }
        }
        for (String key : List.of("EC secp521r1", "Ed25519")) {
            ca.issue("a").key(key).make().write(directory, "other");
            refused("No connection works", "a", "other.crt", "other.key");
        }
        ca.issue("a").key("RSA 1024").make().write(directory, "weak");
        refused("at least 2048 bits", "a", "weak.crt", "weak.key");
        // Nor may a CA have such a key, also one between.
        ca.issue().asCa().key("RSA 1024").make().issue("a").make().write(directory, "weak");
        refused("at least 2048 bits", "a", "weak.crt", "weak.key");
        ca.issue("a").make().write(directory, "a");
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ca.certificate(),
                TestCertificates.ca("RSA 1024", Instant.now().plusSeconds(3_600)).certificate()));
        refused("at least 2048 bits", "a", "a.crt", "a.key");
        // The JDK accepts it, and connections do not.
        ca = TestCertificates.ca("Ed25519", Instant.now().plusSeconds(3_600));
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ca.certificate()));
        ca.issue("a").make().write(directory, "a");
        refused("No connection works", "a", "a.crt", "a.key");
    }

    /** Each of two CAs is believed for as long as it says itself. */
    @Test
    void believesNoCaThatHasEnded() throws Exception {
        var now = Instant.now();
        var ends = TestCertificates.ca("EC secp256r1", now.plusSeconds(8));
        ends.issue("a").make().write(directory, "a");
        ca.issue("b").make().write(directory, "b");
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ends.certificate(), ca.certificate()));
        var heard = new AtomicInteger();
        var a = start(endpoint(read("a", "a.crt", "a.key")), "a", true, heard);
        var b = read("b", "b.crt", "b.key");
        assertEquals("OK", ask(b, a, "b"));
        Thread.sleep(Math.max(0, Duration.between(Instant.now(), now.plusSeconds(10)).toMillis()));
        assertEquals("UNAVAILABLE", ask(b, a, "b"));
        assertEquals(1, heard.get());
        refused("would refuse", "a", "a.crt", "a.key");
        assertNotNull(read("b", "b.crt", "b.key"));
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ends.certificate()));
        refused("No CA in the file is valid now", "a", "a.crt", "a.key");
    }

    /** M3-04c: what a node has stays in use until all of what is new can be used. */
    @Test
    void loadsNewFilesOnlyIfTheyCanBeUsed() throws Exception {
        ca.issue("a").make().write(directory, "a");
        var tls = read("a", "a.crt", "a.key");
        var first = tls.loaded();
        assertFalse(tls.readAgain());
        var next = TestCertificates.ca();
        var files = new java.util.LinkedHashMap<String, TestCertificates.Issued>();
        files.put("would refuse", next.issue("a").make());
        files.put("and not for the node a", ca.issue("b").make());
        files.put("No connection works", ca.issue("a").key("Ed25519").make());
        for (var file : files.entrySet()) {
            file.getValue().write(directory, "a");
            assertFalse(tls.readAgain(), file.getKey());
            assertTrue(tls.problem().contains(file.getKey()), tls.problem());
            assertSame(first, tls.loaded());
        }
        // The certificate comes before its key.
        var renewed = ca.issue("a").make();
        Files.writeString(directory.resolve("a.crt"), TestCertificates.pem(renewed.certificate()));
        assertFalse(tls.readAgain());
        assertTrue(tls.problem().contains("does not belong to the certificate")
                || tls.problem().contains("is not one for the certificate"), tls.problem());
        Files.delete(directory.resolve("a.key"));
        assertFalse(tls.readAgain());
        assertTrue(tls.problem().contains("cannot be read"), tls.problem());
        renewed.write(directory, "a");
        assertTrue(tls.readAgain());
        assertNull(tls.problem());
        assertEquals(renewed.certificate(), tls.loaded().chain[0]);
        // Both live for 30 days, and the CA may have been made in the second before.
        assertEquals(java.util.Collections.min(List.of(ca.certificate().getNotAfter().toInstant(),
                renewed.certificate().getNotAfter().toInstant())), tls.loaded().ends);
        assertFalse(tls.readAgain());
        // The CA of the certificate must not leave the file before the certificate is another one.
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(next.certificate()));
        assertFalse(tls.readAgain());
        assertTrue(tls.problem().contains("would refuse"), tls.problem());
        var until = Instant.now().plusSeconds(3_600).truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
        var ends = TestCertificates.ca("EC secp256r1", until);
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ends.certificate()));
        ends.issue("a").make().write(directory, "a");
        assertTrue(tls.readAgain());
        assertEquals(until, tls.loaded().ends, "the CA ends before the certificate");
    }

    private void trust(TestCertificates.Issued... authorities) throws Exception {
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(java.util.Arrays.stream(authorities)
                .map(TestCertificates.Issued::certificate).toArray(X509Certificate[]::new)));
    }

    private static Status ask(PeerConnection connection) {
        try {
            io.grpc.stub.ClientCalls.blockingUnaryCall(connection, ASK,
                    io.grpc.CallOptions.DEFAULT.withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS),
                    NodeStatus.question("b"));
            return Status.OK;
        } catch (io.grpc.StatusRuntimeException failed) {
            return failed.getStatus();
        }
    }

    /** M3-04c: the exchange of a CA as each side sees it, over a connection that stays open. */
    @Test
    void refusesAnOpenConnectionOnceItsCaIsGone() throws Exception {
        var next = TestCertificates.ca();
        trust(ca, next);
        ca.issue("a").make().write(directory, "a");
        ca.issue("b").make().write(directory, "b");
        var a = read("a", "a.crt", "a.key");
        var b = read("b", "b.crt", "b.key");
        var heard = new AtomicInteger();
        var inbound = new PeerInbound(a);
        var place = start(NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .sslContext(a.accepting()).addTransportFilter(inbound), "a", true, heard);
        NodePlaces.PROCESS.configure(Map.of("a", List.of(place))::get, b);
        var connection = PeerConnection.open(NodePlaces.address("a"));
        try {
            assertEquals(Status.Code.OK, ask(connection).getCode());
            assertEquals(java.util.Set.of(), NodePlaces.PROCESS.takeRenewed());
            assertEquals(List.of("its certificate", "a connection from b"), inbound.authorities().get(0).neededBy());
            assertEquals(List.of(), inbound.authorities().get(1).neededBy());

            // The node has a new certificate, and says so on the connection that has seen the old one.
            next.issue("a").make().write(directory, "a");
            assertTrue(a.readAgain());
            assertEquals(Status.Code.OK, ask(connection).getCode());
            assertEquals(java.util.Set.of("a"), NodePlaces.PROCESS.takeRenewed());
            assertEquals(List.of("a connection from b"), inbound.authorities().get(0).neededBy());
            assertEquals(List.of("its certificate"), inbound.authorities().get(1).neededBy());

            // A new connection, but still the old certificate of the caller.
            PeerConnection.renew("a").forEach(io.grpc.ManagedChannel::shutdown);
            assertEquals(Status.Code.OK, ask(connection).getCode());
            assertEquals(java.util.Set.of(), NodePlaces.PROCESS.takeRenewed());
            awaitNeeds(inbound, 0, List.of("a connection from b"));
            awaitNeeds(inbound, 1, List.of("its certificate", "a connection from b"));

            trust(next);
            assertTrue(a.readAgain());
            assertEquals(4, heard.get() + 1);
            var refused = ask(connection);
            assertEquals(Status.Code.UNAVAILABLE, refused.getCode());
            assertTrue(refused.getDescription().contains("does not trust the CA"), refused.toString());
            assertTrue(connection.isBroken(), "whoever has the connection opens another one");
            assertEquals(3, heard.get());
            assertEquals(place, NodePlaces.PROCESS.current("a"));
            PeerConnection.renew("a").forEach(io.grpc.ManagedChannel::shutdown);
            assertEquals(Status.Code.UNAVAILABLE, ask(connection).getCode(), "the old certificate");

            next.issue("b").make().write(directory, "b");
            assertTrue(b.readAgain());
            PeerConnection.renew("a").forEach(io.grpc.ManagedChannel::shutdown);
            assertFalse(connection.isBroken());
            assertEquals(Status.Code.OK, ask(connection).getCode());
            awaitNeeds(inbound, 0, List.of("its certificate", "a connection from b"));
        } finally {
            connection.shutdownNow();
        }
        assertTrue(connection.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        awaitNeeds(inbound, 0, List.of("its certificate"));
    }

    /** A connection that was closed is gone a moment later. */
    private static void awaitNeeds(PeerInbound inbound, int authority, List<String> by) throws InterruptedException {
        for (int i = 0; i < 500 && !inbound.authorities().get(authority).neededBy().equals(by); i++) {
            Thread.sleep(10);
        }
        assertEquals(by, inbound.authorities().get(authority).neededBy());
    }

    /** M3-04c: what the handshake takes, the check of open connections has to take too. */
    @Test
    void aLongPathToTheCaIsAPath() throws Exception {
        var signs = ca;
        for (int i = 0; i < 8; i++) {
            signs = signs.issue().asCa().make();
        }
        signs.issue("a").make().write(directory, "a");
        signs.issue("b").make().write(directory, "b");
        var a = read("a", "a.crt", "a.key");
        var heard = new AtomicInteger();
        assertEquals("OK", ask(read("b", "b.crt", "b.key"), start(endpoint(a), "a", true, heard), "b"));
        assertEquals(List.of("its certificate"), new PeerInbound(a).authorities().getFirst().neededBy());
    }

    /** M3-04c: the other node still shows a certificate of a CA that has left the file of this one. */
    @Test
    void aConnectionToANodeWhoseCaIsGoneIsReportedAndReplacedLater() throws Exception {
        var next = TestCertificates.ca();
        trust(ca, next);
        ca.issue("a").make().write(directory, "a");
        next.issue("b").make().write(directory, "b");
        var a = read("a", "a.crt", "a.key");
        var b = read("b", "b.crt", "b.key");
        var heard = new AtomicInteger();
        NodePlaces.PROCESS.configure(Map.of("a", List.of(start(endpoint(a), "a", true, heard)))::get, b);
        var connection = PeerConnection.open(NodePlaces.address("a"));
        var replaced = new java.util.concurrent.CopyOnWriteArrayList<String>();
        try (var renewal = new PeerRenewal(b, "b", replaced::add)) {
            assertEquals(Status.Code.OK, ask(connection).getCode());
            var before = connection.current();
            trust(next);
            renewal.look();
            assertEquals(java.util.Set.of("a"), renewal.waiting().keySet());
            assertFalse(connection.hasLeft(before));
            assertEquals(Status.Code.OK, ask(connection).getCode(), "the old connection is kept");
            trust(ca, next);
            next.issue("a").make().write(directory, "a");
            assertTrue(a.readAgain());
            trust(next);
            renewal.look();
            assertEquals(Map.of(), renewal.waiting());
            assertEquals(List.of("a"), replaced);
            assertTrue(connection.hasLeft(before));
            assertEquals(Status.Code.OK, ask(connection).getCode());
        } finally {
            connection.shutdownNow();
        }
    }

    /** M3-04c: all connections would otherwise end at the same moment. */
    @Test
    void anOpenConnectionOutlivesItsCertificates() throws Exception {
        var until = Instant.now().plusSeconds(8);
        var ends = TestCertificates.ca("EC secp256r1", until);
        trust(ends);
        ends.issue("a").valid(Instant.now().minusSeconds(60), until).make().write(directory, "a");
        ends.issue("b").valid(Instant.now().minusSeconds(60), until).make().write(directory, "b");
        var a = read("a", "a.crt", "a.key");
        var heard = new AtomicInteger();
        var place = start(endpoint(a), "a", true, heard);
        NodePlaces.PROCESS.configure(Map.of("a", List.of(place))::get, read("b", "b.crt", "b.key"));
        var connection = PeerConnection.open(NodePlaces.address("a"));
        try {
            assertEquals(Status.Code.OK, ask(connection).getCode());
            // Another CA next to it, so that the node looks at the connection again.
            trust(ends, ca);
            assertTrue(a.readAgain());
            Thread.sleep(Math.max(0, Duration.between(Instant.now(), until.plusSeconds(2)).toMillis()));
            assertEquals(Status.Code.OK, ask(connection).getCode());
            assertEquals(2, heard.get());
            PeerConnection.renew("a").forEach(io.grpc.ManagedChannel::shutdown);
            assertEquals(Status.Code.UNAVAILABLE, ask(connection).getCode());
            assertEquals(2, heard.get());
        } finally {
            connection.shutdownNow();
        }
    }

    /**
     * M3-04d: whoever has the stolen key of a node and sits at its place can give tickets, as this server does. After its CA is
     * gone, a session that is resumed would let it go on unseen.
     */
    @Test
    void resumesNoSessionWithAnotherNode() throws Exception {
        var next = TestCertificates.ca();
        trust(ca, next);
        next.issue("b").make().write(directory, "b");
        var b = read("b", "b.crt", "b.key");
        var heard = new AtomicInteger();
        var place = server(ca.issue("a").make(), heard);
        assertEquals("OK", ask(b, place, "b"));
        var ratis = org.apache.ratis.grpc.GrpcUtil.buildSslContextForClient(b.ofRatis());
        assertEquals(org.apache.ratis.thirdparty.io.grpc.Status.Code.OK, askAsRatis(ratis, place));
        assertEquals(2, heard.get());
        trust(next);
        assertTrue(b.readAgain());
        assertEquals("UNAVAILABLE", ask(b, place, "b"));
        assertEquals(org.apache.ratis.thirdparty.io.grpc.Status.Code.UNAVAILABLE, askAsRatis(ratis, place));
        assertEquals(2, heard.get());
    }

    private static org.apache.ratis.thirdparty.io.grpc.Status.Code askAsRatis(SslContext context, InetSocketAddress place)
            throws InterruptedException {
        var channel = org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder.forAddress("127.0.0.1", place.getPort())
                .overrideAuthority("a").sslContext(context).build();
        try {
            var headers = new org.apache.ratis.thirdparty.io.grpc.Metadata();
            headers.put(PeerIdentity.NODE, "a");
            org.apache.ratis.thirdparty.io.grpc.stub.ClientCalls.blockingUnaryCall(
                    org.apache.ratis.thirdparty.io.grpc.ClientInterceptors.intercept(channel, org.apache.ratis.thirdparty.io
                            .grpc.stub.MetadataUtils.newAttachHeadersInterceptor(headers)), METHOD, org.apache.ratis.thirdparty
                            .io.grpc.CallOptions.DEFAULT.withDeadlineAfter(10, java.util.concurrent.TimeUnit.SECONDS),
                    NodeStatusRequest.newBuilder().setRequesterId("b").build().toByteArray());
            return org.apache.ratis.thirdparty.io.grpc.Status.Code.OK;
        } catch (org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException refused) {
            return refused.getStatus().getCode();
        } finally {
            channel.shutdownNow().awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    /** A session that is resumed is not checked again. */
    @Test
    void givesNoSessionTicketsAndTakesNoOlderTls() throws Exception {
        ca.issue("a").make().write(directory, "a");
        var client = ca.issue("b").make();
        var own = read("a", "a.crt", "a.key");
        var mine = ca.issue("a").make();
        // As Ratis would build it, but without its own trust: it shows that this client keeps a ticket if it gets one.
        var usual = GrpcSslContexts.configure(SslContextBuilder.forServer(mine.keys().getPrivate(), mine.certificate())
                .trustManager(ca.certificate()).clientAuth(ClientAuth.REQUIRE)).build();
        assertEquals(1, fullHandshakes(usual, client, "TLSv1.3"));
        assertEquals(2, fullHandshakes(own.accepting(), client, "TLSv1.3"));
        assertEquals(1, fullHandshakes(usual, client, "TLSv1.2"));
        assertThrows(IOException.class, () -> fullHandshakes(own.accepting(), client, "TLSv1.2"));
    }

    /** In how many of two connections the client looked at the certificate, which it does not when it resumes a session. */
    private int fullHandshakes(SslContext accepting, TestCertificates.Issued client, String protocol) throws Exception {
        var place = start(NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .sslContext(accepting), "a", true, new AtomicInteger());
        var store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);
        store.setKeyEntry("own", client.keys().getPrivate(), new char[0],
                new java.security.cert.Certificate[] {client.certificate()});
        var keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(store, new char[0]);
        var looked = new AtomicInteger();
        var trust = new X509TrustManager() {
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
        };
        var context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), new javax.net.ssl.TrustManager[] {trust}, null);
        for (int i = 0; i < 2; i++) {
            connect(context, place, protocol);
        }
        return looked.get();
    }

    private static void connect(SSLContext context, InetSocketAddress place, String protocol) throws IOException {
        try (var socket = (SSLSocket) context.getSocketFactory().createSocket("127.0.0.1", place.getPort())) {
            socket.setEnabledProtocols(new String[] {protocol});
            var parameters = socket.getSSLParameters();
            parameters.setApplicationProtocols(new String[] {"h2"});
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            // The tickets come after the handshake, before or with the first frame of the server.
            socket.setSoTimeout(1_000);
            var in = socket.getInputStream();
            try {
                while (in.read() >= 0) {
                    // Settings of HTTP/2.
                }
            } catch (SocketTimeoutException quiet) {
                // All has come.
            }
            assertEquals(protocol, socket.getSession().getProtocol());
        }
    }
}
