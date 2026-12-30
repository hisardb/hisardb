package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Nodes that are found by their IDs (ADR 0015 decision 1). */
@Timeout(60)
class NodePlacesTest {
    private static final InetSocketAddress FIRST = InetSocketAddress.createUnresolved("one", 1);
    private static final InetSocketAddress SECOND = InetSocketAddress.createUnresolved("two", 2);
    private static final InetSocketAddress THIRD = InetSocketAddress.createUnresolved("three", 3);

    private final List<Server> servers = new ArrayList<>();

    @AfterEach
    void end() {
        servers.forEach(Server::shutdownNow);
        NodePlaces.PROCESS.configure(node -> List.of());
    }

    @Test
    void eachFailureTriesTheNextPlaceAndTheOneThatAnsweredIsKept() {
        var now = new java.util.concurrent.atomic.AtomicLong(Long.MAX_VALUE - 5);
        var places = new NodePlaces(now::get);
        assertNull(places.current("a"));
        assertFalse(places.knows("a"));
        places.configure(Map.of("a", List.of(FIRST, SECOND, THIRD))::get);
        assertTrue(places.knows("a"));
        assertFalse(places.knows("b"));
        assertEquals(FIRST, places.current("a"));
        places.failed("a", FIRST);
        // Another connection that failed at the same place does not skip one.
        places.failed("a", FIRST);
        assertEquals(SECOND, places.current("a"));
        places.failed("a", SECOND);
        assertEquals(THIRD, places.current("a"));
        places.failed("a", THIRD);
        assertEquals(FIRST, places.current("a"));

        places.answered("a", SECOND);
        assertEquals(SECOND, places.current("a"), "also an answer over an older connection counts");
        for (int i = 0; i < 3; i++) {
            places.failed("a", SECOND);
            assertEquals(SECOND, places.current("a"), "the node may only restart, and several connections notice");
        }
        now.addAndGet(NodePlaces.PATIENCE.toNanos());
        places.answered("a", SECOND);
        places.failed("a", SECOND);
        assertEquals(SECOND, places.current("a"), "an answer came between");
        now.addAndGet(NodePlaces.PATIENCE.toNanos());
        places.failed("a", SECOND);
        assertEquals(THIRD, places.current("a"));
        places.failed("a", THIRD);
        assertEquals(FIRST, places.current("a"), "a place that never worked gets no second try");
    }

    @Test
    void anotherNodeAtThePlaceIsAFailure() {
        var places = new NodePlaces(System::nanoTime);
        places.configure(Map.of("a", List.of(FIRST, SECOND))::get);
        places.wrong("a", FIRST, "b");
        assertEquals(SECOND, places.current("a"));
        places.failed("c", FIRST);
        places.answered("c", FIRST);
        places.ratisFailed("a", "b");
        places.ratisAnswered("a");
        assertEquals(SECOND, places.current("a"), "Ratis has no connection yet");
    }

    @Test
    void anAddressNamesTheNode() {
        assertEquals("hisardb:///node-a", NodePlaces.address("node-a"));
        assertEquals("node-a", NodePlaces.nodeOf("hisardb:///node-a"));
        assertNull(NodePlaces.nodeOf("127.0.0.1:7400"));
        assertNull(NodePlaces.nodeOf((String) null));
    }

    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            return bytes(stream);
        }
    };
    private static final MethodDescriptor<byte[], byte[]> ASK = MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName(NodeStatus.ASK).setRequestMarshaller(BYTES)
            .setResponseMarshaller(BYTES).build();

    private static byte[] bytes(InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }

    /** The endpoint of a node, which answers with its ID. */
    private InetSocketAddress node(String id) throws IOException {
        var marshaller = new org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                return bytes(stream);
            }
        };
        var method = org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(org.apache.ratis.thirdparty.io.grpc.MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(NodeStatus.ASK).setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        var server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .addService(ServerServiceDefinition.builder(NodeStatus.ASK.substring(0, NodeStatus.ASK.indexOf('/'))).addMethod(method,
                        ServerCalls.asyncUnaryCall((question, answer) -> {
                            answer.onNext(id.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                            answer.onCompleted();
                        })).build())
                .intercept(new PeerIdentity(RaftPeerId.valueOf(id), true, false)).build().start();
        servers.add(server);
        return at(server.getPort());
    }

    private static InetSocketAddress at(int port) {
        return InetSocketAddress.createUnresolved("127.0.0.1", port);
    }

    private static String ask(PeerChannels channels, String address) throws InterruptedException {
        try {
            return new String(channels.ask(address, ASK, io.github.hisardb.v1.NodeStatusRequest.newBuilder()
                    .setRequesterId("somebody").build().toByteArray()).get(), java.nio.charset.StandardCharsets.US_ASCII);
        } catch (ExecutionException failed) {
            return Status.fromThrowable(failed.getCause()).getCode().toString();
        }
    }

    @Test
    void theSecondPlaceIsUsedIfTheFirstDoesNotLeadToTheNode() throws Exception {
        var right = node("a");
        var other = node("b");
        final InetSocketAddress closed;
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closed = at(socket.getLocalPort());
        }
        // Whoever took a place that the node has left: a gRPC server without the service, and a web server.
        var foreign = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)).build().start();
        servers.add(foreign);
        var web = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        web.start();
        // Its system accepts connections, and nobody reads from them.
        try (var silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            var firsts = Map.of(closed, "UNAVAILABLE", at(silent.getLocalPort()), "DEADLINE_EXCEEDED", other, "UNAVAILABLE",
                    InetSocketAddress.createUnresolved("no-such-host.invalid", 1), "UNAVAILABLE",
                    at(foreign.getPort()), "UNIMPLEMENTED", at(web.getAddress().getPort()), "INTERNAL");
            for (var first : firsts.entrySet()) {
                NodePlaces.PROCESS.configure(Map.of("a", List.of(first.getKey(), right))::get);
                try (var channels = new PeerChannels(Duration.ofSeconds(2))) {
                    assertEquals(first.getValue(), ask(channels, "hisardb:///a"), "the first place, " + first);
                    assertEquals("a", ask(channels, "hisardb:///a"), "after " + first);
                }
                // It is kept for other connections too.
                try (var channels = new PeerChannels(Duration.ofSeconds(2))) {
                    assertEquals("a", ask(channels, "hisardb:///a"));
                }
            }
        } finally {
            web.stop(0);
        }
    }

    @Test
    void aRequestThatNamesNobodyIsRefusedWhereNodesAreNamed() throws Exception {
        var node = node("a");
        try (var channels = new PeerChannels(Duration.ofSeconds(2))) {
            assertEquals("INVALID_ARGUMENT", ask(channels, "127.0.0.1:" + node.getPort()));
            assertEquals("UNAVAILABLE", ask(channels, "hisardb:///nowhere"), "the configuration does not name it");
        }
    }

    @Test
    void aStepTakesOnlyTheIdOfTheNodeItself() {
        var id = com.google.protobuf.ByteString.copyFrom(new byte[VoterId.BYTES]);
        assertEquals("hisardb:///node-a", new Succession.Voter("node-a", id, "hisardb:///node-a").address());
        for (String wrong : new String[] {"hisardb:///node-b", "hisardb://node-a", "hisardb:///", "hisardb:///node-a:1", "x:///node-a"}) {
            assertThrows(IllegalArgumentException.class, () -> new Succession.Voter("node-a", id, wrong), wrong);
        }
    }
}
