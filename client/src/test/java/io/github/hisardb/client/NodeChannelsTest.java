package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.tls.TestCertificates;
import io.github.hisardb.tls.InvalidTls;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.grpc.Channel;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.grpc.stub.StreamObserver;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** M3-04d: which nodes a client believes. The servers here follow no rule, as an impostor would not. */
class NodeChannelsTest {
    private static final String ANY_USAGE = "2.5.29.37.0";

    @TempDir
    Path directory;

    private final List<Server> servers = new ArrayList<>();
    private final List<NodeChannels> opened = new ArrayList<>();
    /** The one of the nodes and of the clients. The separation of both is not what protects here. */
    private TestCertificates.Issued ca;

    @BeforeEach
    void begin() throws Exception {
        ca = TestCertificates.ca();
        trust(ca);
        client("me").make().write(directory, "client");
    }

    @AfterEach
    void end() {
        opened.forEach(NodeChannels::close);
        servers.forEach(Server::shutdownNow);
    }

    private void trust(TestCertificates.Issued... authorities) throws Exception {
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(Arrays.stream(authorities)
                .map(TestCertificates.Issued::certificate).toArray(X509Certificate[]::new)));
    }

    private TestCertificates.Request client(String name) {
        return ca.issue(name).usages(TestCertificates.CLIENTS);
    }

    private static TestCertificates.Request node(TestCertificates.Issued by, String name) {
        return by.issue(name).usages(TestCertificates.SERVERS);
    }

    private NodeTls files(String name) throws java.security.GeneralSecurityException {
        return NodeTls.read(directory.resolve(name + ".crt"), directory.resolve(name + ".key"), directory.resolve("ca.crt"));
    }

    private int server(TestCertificates.Issued shows, String protocol, AtomicInteger heard, CountDownLatch answers)
            throws Exception {
        var builder = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        if (shows != null) {
            var chain = new ArrayList<>(List.of(shows.certificate()));
            chain.addAll(shows.path());
            builder.sslContext(GrpcSslContexts.configure(SslContextBuilder.forServer(shows.keys().getPrivate(), chain)
                    .trustManager(InsecureTrustManagerFactory.INSTANCE).clientAuth(ClientAuth.OPTIONAL)).protocols(protocol)
                    .build());
        }
        var server = builder.addService(new PointServiceGrpc.PointServiceImplBase() {
            @Override
            public void get(GetRequest request, StreamObserver<GetResponse> answer) {
                heard.incrementAndGet();
                try {
                    answers.await();
                } catch (InterruptedException over) {
                    return;
                }
                answer.onNext(GetResponse.getDefaultInstance());
                answer.onCompleted();
            }
        }).build().start();
        servers.add(server);
        return server.getPort();
    }

    private int server(TestCertificates.Issued shows, AtomicInteger heard) throws Exception {
        return server(shows, "TLSv1.3", heard, new CountDownLatch(0));
    }

    private NodeChannels channels(int port, NodeTls tls) {
        var channels = new NodeChannels(Map.of("a", "127.0.0.1:" + port), tls);
        opened.add(channels);
        return channels;
    }

    private static String ask(Channel channel) {
        try {
            PointServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS)
                    .get(GetRequest.getDefaultInstance());
            return "OK";
        } catch (StatusRuntimeException refused) {
            return refused.getStatus().getCode().toString();
        }
    }

    private String ask(int port) throws java.security.GeneralSecurityException {
        return ask(channels(port, files("client")).to("a").orElseThrow());
    }

    /** A client as gRPC makes it from the file of the CAs alone. */
    private String askWithoutRules(int port) throws Exception {
        var channel = NettyChannelBuilder.forAddress("127.0.0.1", port).overrideAuthority("a").sslContext(GrpcSslContexts
                .forClient().trustManager(directory.resolve("ca.crt").toFile()).build()).build();
        try {
            return ask(channel);
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void sendsNothingToWhoeverIsNotTheNode() throws Exception {
        var heard = new AtomicInteger();
        assertEquals("OK", ask(server(node(ca, "a").make(), heard)));
        assertEquals("OK", ask(server(ca.issue("b", "a").usages(TestCertificates.SERVERS).make(), heard)));
        var between = ca.issue().asCa().make();
        var others = new LinkedHashMap<String, TestCertificates.Issued>();
        others.put("the certificate of a client", client("a").make());
        others.put("for servers and for clients", ca.issue("a").make());
        others.put("no usage", ca.issue("a").usages((String[]) null).make());
        others.put("any usage", ca.issue("a").usages(ANY_USAGE).make());
        others.put("any usage besides servers", ca.issue("a").usages(TestCertificates.SERVERS, ANY_USAGE).make());
        others.put("may sign others", node(ca, "a").asCa().make());
        others.put("signed by a client", node(client("me").make(), "a").make());
        others.put("signed by a client that may sign others", node(client("me").asCa().make(), "a").make());
        others.put("signed by a CA that is not in the file", node(between, "a").make());
        others.put("another node", node(ca, "b").make());
        others.put("a wildcard", node(ca, "*").make());
        others.put("another CA", node(TestCertificates.ca(), "a").make());
        others.put("ended", node(ca, "a").valid(Instant.now().minusSeconds(7_200), Instant.now().minusSeconds(60)).make());
        others.put("a short key", node(ca, "a").key("RSA 1024").make());
        others.put("no TLS", null);
        for (var other : others.entrySet()) {
            assertEquals("UNAVAILABLE", ask(server(other.getValue(), heard)), other.getKey());
        }
        assertEquals("UNAVAILABLE", ask(server(node(ca, "a").make(), "TLSv1.2", heard, new CountDownLatch(0))));
        assertEquals(2, heard.get());

        // Without the rules a client falls for these, so the certificates are otherwise in order.
        for (String fallsFor : List.of("no usage", "any usage", "for servers and for clients", "signed by a client that may sign"
                + " others")) {
            assertEquals("OK", askWithoutRules(server(others.get(fallsFor), heard)), fallsFor);
        }
        assertEquals("UNAVAILABLE", askWithoutRules(server(others.get("the certificate of a client"), heard)));

        // The file may hold the CA that has signed the node, without the one above it.
        trust(between);
        assertEquals("OK", ask(server(others.get("signed by a CA that is not in the file"), heard)));
        assertEquals("UNAVAILABLE", ask(server(node(ca, "a").make(), heard)));
    }

    @Test
    void takesOnlyFilesOfAClient() throws Exception {
        assertNotNull(files("client"));
        client("me").asCa().make().issue("me").usages(TestCertificates.CLIENTS).make().write(directory, "chain");
        assertNotNull(files("chain"));
        node(ca, "a").make().write(directory, "node");
        refused("clients, and not for servers", "node");
        ca.issue("a").make().write(directory, "both");
        refused("clients, and not for servers", "both");
        ca.issue("a").usages((String[]) null).make().write(directory, "silent");
        refused("clients, and not for servers", "silent");
        client("a").asCa().make().write(directory, "authority");
        refused("may sign others", "authority");
        client("a").valid(Instant.now().minusSeconds(7_200), Instant.now().minusSeconds(60)).make().write(directory, "ended");
        refused("would refuse", "ended");
        client("a").key("EC secp521r1").make().write(directory, "odd");
        refused("P-256 or P-384", "odd");
        Files.writeString(directory.resolve("mixed.crt"), Files.readString(directory.resolve("client.crt"))
                + Files.readString(directory.resolve("chain.crt")));
        Files.copy(directory.resolve("client.key"), directory.resolve("mixed.key"));
        refused("not signed by the next one", "mixed");
        trust(TestCertificates.ca("Ed25519", Instant.now().plusSeconds(3_600)));
        refused("P-256 or P-384", "client");
    }

    private void refused(String why, String name) {
        var refused = assertThrows(InvalidTls.class, () -> files(name));
        assertTrue(refused.getMessage().contains(why), refused.getMessage());
    }

    @Test
    void knowsOnlyTheNodesOfItsConfiguration() throws Exception {
        var tls = files("client");
        assertTrue(channels(1, tls).to("b").isEmpty());
        for (String place : List.of("a", "a:", "a:0", "a:65536", ":1")) {
            assertThrows(IllegalArgumentException.class, () -> new NodeChannels(Map.of("a", place), tls), place);
        }
        assertThrows(IllegalArgumentException.class, () -> new NodeChannels(Map.of("Not.a.label", "a:1"), tls));
        // Never in the clear to another host, also not by its name.
        for (String place : List.of("a.example:1", "localhost:1", "0.0.0.0:1")) {
            var refused = assertThrows(IllegalArgumentException.class, () -> new NodeChannels(Map.of("a", place), null));
            assertTrue(refused.getMessage().contains("needs TLS"), refused.getMessage());
        }
        var heard = new AtomicInteger();
        assertEquals("OK", ask(channels(server(null, heard), null).to("a").orElseThrow()));
    }

    /** A node with a stolen certificate of an old CA is not heard any more, and calls that have begun go on. */
    @Test
    void leavesItsConnectionsWhenACaIsGone() throws Exception {
        var next = TestCertificates.ca();
        trust(ca, next);
        var heard = new AtomicInteger();
        var answers = new CountDownLatch(1);
        var channels = channels(server(node(ca, "a").make(), "TLSv1.3", heard, answers), files("client"));
        var channel = channels.to("a").orElseThrow();
        var begun = PointServiceGrpc.newFutureStub(channel).get(GetRequest.getDefaultInstance());
        while (heard.get() == 0) {
            Thread.sleep(5);
        }
        client("me").make().write(directory, "client");
        channels.look();
        assertTrue(channels.problem().isEmpty());
        // Another certificate of this client changes nothing for what is open.
        var also = PointServiceGrpc.newFutureStub(channel).get(GetRequest.getDefaultInstance());
        while (heard.get() == 1) {
            Thread.sleep(5);
        }
        Files.writeString(directory.resolve("ca.crt"), "nothing");
        channels.look();
        assertTrue(channels.problem().orElseThrow().contains("has no certificate"), channels.problem()::orElseThrow);

        trust(next);
        channels.look();
        assertTrue(channels.problem().isEmpty());
        assertEquals("UNAVAILABLE", ask(channel));
        assertEquals(2, heard.get());
        assertFalse(begun.isDone());
        answers.countDown();
        assertNotNull(begun.get(10, TimeUnit.SECONDS));
        assertNotNull(also.get(10, TimeUnit.SECONDS));
    }
}
