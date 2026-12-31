package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.netty.channel.Channel;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelHandlerContext;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelInboundHandlerAdapter;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelOutboundHandlerAdapter;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelPromise;
import org.apache.ratis.thirdparty.io.netty.channel.ServerChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The end of a peer endpoint (M1-59). */
@Timeout(60)
class PeerEventLoopsTest {
    private static final InetSocketAddress ANY = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

    /**
     * No connection of this one ever closes through its handlers, as if the message with which gRPC asks for it was
     * lost.
     */
    private static final class Deaf extends PeerEventLoops {
        private final CountDownLatch asked = new CountDownLatch(1);

        @Override
        ServerChannel newChannel() {
            var listening = super.newChannel();
            listening.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext context, Object accepted) {
                    ((Channel) accepted).pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
                        @Override
                        public void close(ChannelHandlerContext ignored, ChannelPromise never) {
                            asked.countDown();
                        }
                    });
                    context.fireChannelRead(accepted);
                }
            });
            return listening;
        }
    }

    @Test
    void aConnectionThatDoesNotCloseDoesNotKeepTheServer() throws Exception {
        var loops = new Deaf();
        try (loops) {
            Server server = loops.use(NettyServerBuilder.forAddress(ANY)).build().start();
            try (var peer = connect(server)) {
                server.shutdownNow();
                assertTrue(loops.asked.await(10, TimeUnit.SECONDS), "gRPC asks the connection to close");
                assertFalse(server.awaitTermination(200, TimeUnit.MILLISECONDS), "the connection stays");
                assertTrue(server.awaitTermination(20, TimeUnit.SECONDS), "it ends with its event loop");
                peer.getInputStream().readAllBytes();
            }
        }
        awaitEnd(loops);
    }

    @Test
    void takesOnlySoManyConnections() throws Exception {
        var limit = new ConnectionLimit("other nodes", 2);
        try (var loops = new PeerEventLoops(limit, false)) {
            Server server = loops.use(NettyServerBuilder.forAddress(ANY)).build().start();
            try {
                assertTakesTwo(limit, server.getPort());
            } finally {
                server.shutdownNow().awaitTermination();
            }
            assertEquals(0, limit.open());
        }
    }

    @Test
    void soDoesTheEndpointForClients() throws Exception {
        var limit = new ConnectionLimit("clients", 2);
        var server = ClientEventLoops.start(io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(ANY), limit,
                false);
        try {
            assertTakesTwo(limit, server.getPort());
        } finally {
            assertTrue(server.shutdownNow().awaitTermination(20, TimeUnit.SECONDS));
        }
        assertEquals(0, limit.open());
    }

    /**
     * As when a client resets its connection at once: Netty closes it, but its close future never completes. Netty itself
     * refuses this option, so it does not depend on the system.
     */
    @Test
    void aConnectionThatCannotBeSetUpGivesItsPlaceBack() throws Exception {
        var limit = new ConnectionLimit("clients", 2);
        var server = ClientEventLoops.start(io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(ANY)
                .withChildOption(io.grpc.netty.shaded.io.netty.channel.ChannelOption.CONNECT_TIMEOUT_MILLIS, -1), limit, false);
        try {
            for (int i = 0; i < 5; i++) {
                assertTrue(refused(server.getPort()));
            }
            awaitOpen(limit, 0);
            assertEquals(0, limit.refused());
        } finally {
            server.shutdownNow().awaitTermination();
        }
    }

    @Test
    void connectionsThatAreResetAtOnceGiveTheirPlacesBack() throws Exception {
        var ofClients = new ConnectionLimit("clients", 50);
        var ofNodes = new ConnectionLimit("other nodes", 50);
        var clients = ClientEventLoops.start(io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(ANY), ofClients,
                false);
        try (var loops = new PeerEventLoops(ofNodes, false)) {
            Server nodes = loops.use(NettyServerBuilder.forAddress(ANY)).build().start();
            try {
                for (int i = 0; i < 2_000; i++) {
                    for (int port : new int[] {clients.getPort(), nodes.getPort()}) {
                        try (var socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
                            socket.setSoLinger(true, 0);
                        } catch (java.net.SocketException reset) {
                            // It was refused.
                        }
                    }
                }
                awaitOpen(ofClients, 0);
                awaitOpen(ofNodes, 0);
                assertFalse(refused(clients.getPort()));
                assertFalse(refused(nodes.getPort()));
            } finally {
                nodes.shutdownNow().awaitTermination();
            }
        } finally {
            clients.shutdownNow().awaitTermination();
        }
    }

    /** One that had to leave counts until it is closed, and then once. */
    @Test
    void theOldestWithoutACertificateLeavesForANewOne() {
        var limit = new ConnectionLimit("clients", 8);
        var proven = new java.util.HashSet<Integer>();
        var closed = new java.util.ArrayList<Integer>();
        var places = new java.util.ArrayList<ConnectionLimit.Place>();
        for (int i = 0; i < 7; i++) {
            places.add(limit.take(caller(i, proven, closed)));
        }
        proven.add(0);
        proven.add(2);
        assertEquals(java.util.List.of(), closed);
        places.add(limit.take(caller(7, proven, closed)));
        assertEquals(java.util.List.of(1), closed);
        assertEquals(8, limit.open());
        // The first one that had to leave is not closed yet.
        org.junit.jupiter.api.Assertions.assertNull(limit.take(caller(8, proven, closed)));
        assertEquals(java.util.List.of(1, 3), closed);
        for (int each : closed) {
            places.get(each).ended();
            places.get(each).ended();
        }
        assertEquals(6, limit.open());
        places.add(limit.take(caller(9, proven, closed)));
        assertEquals(java.util.List.of(1, 3), closed);
        proven.addAll(java.util.List.of(4, 5, 6, 7, 9));
        places.add(limit.take(caller(10, proven, closed)));
        proven.add(10);
        // Nobody who has proven it has to leave.
        org.junit.jupiter.api.Assertions.assertNull(limit.take(caller(11, proven, closed)));
        assertEquals(java.util.List.of(1, 3), closed);
        assertEquals(8, limit.open());
    }

    /** As programs that start together while many others are connected. */
    @Test
    void thoseWhoComeTogetherDoNotPushEachOtherOut() {
        var limit = new ConnectionLimit("clients", 32);
        var proven = new java.util.HashSet<Integer>();
        var closed = new java.util.ArrayList<Integer>();
        for (int i = 0; i < 32; i++) {
            org.junit.jupiter.api.Assertions.assertNotNull(limit.take(caller(i, proven, closed)));
            if (i < 28) {
                proven.add(i);
            }
        }
        assertEquals(java.util.List.of(), closed);
        assertEquals(0, limit.refused());
        // Now there is no place left, and somebody has to go.
        org.junit.jupiter.api.Assertions.assertNull(limit.take(caller(32, proven, closed)));
        assertEquals(java.util.List.of(28), closed);
    }

    /** Before the last places are gone, so that one is free for whoever comes next. */
    @Test
    void thoseWithoutACertificateLeaveTheLastPlacesFree() {
        var limit = new ConnectionLimit("clients", 32);
        var closed = new java.util.ArrayList<Integer>();
        var places = new java.util.ArrayList<ConnectionLimit.Place>();
        for (int i = 0; i < 100; i++) {
            places.add(limit.take(caller(i, java.util.Set.of(), closed)));
            org.junit.jupiter.api.Assertions.assertNotNull(places.getLast());
            if (closed.size() > 0) {
                places.get(closed.getLast()).ended();
            }
            assertTrue(limit.open() <= 28, () -> limit.open() + " are open");
        }
        assertEquals(java.util.stream.IntStream.range(0, 72).boxed().toList(), closed);
    }

    private static ConnectionLimit.Caller caller(int number, java.util.Set<Integer> proven, java.util.List<Integer> closed) {
        return new ConnectionLimit.Caller() {
            @Override
            public boolean isProven() {
                return proven.contains(number);
            }

            @Override
            public void close() {
                closed.add(number);
            }
        };
    }

    private static void awaitOpen(ConnectionLimit limit, int expected) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (limit.open() != expected) {
            assertTrue(System.nanoTime() < until, () -> "still counted: " + limit.open());
            Thread.sleep(5);
        }
    }

    private static void assertTakesTwo(ConnectionLimit limit, int port) throws Exception {
        try (var first = new Socket(InetAddress.getLoopbackAddress(), port)) {
            try (var second = new Socket(InetAddress.getLoopbackAddress(), port)) {
                assertEquals(9, first.getInputStream().readNBytes(9).length);
                assertEquals(9, second.getInputStream().readNBytes(9).length);
                for (int i = 1; i <= 3; i++) {
                    assertTrue(refused(port), "one more");
                    assertEquals(i, limit.refused());
                    assertEquals(2, limit.open());
                }
            }
            awaitOpen(limit, 1);
            assertFalse(refused(port), "there is room again");
            assertEquals(3, limit.refused());
        }
    }

    /** Whether the server closes a new connection without a word. */
    private static boolean refused(int port) throws Exception {
        try (var socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
            socket.setSoTimeout(20_000);
            return socket.getInputStream().read() < 0;
        } catch (java.net.SocketException reset) {
            return true;
        }
    }

    @Test
    void theLoopsOfAServerThatEndsByItselfEnd() throws Exception {
        var loops = new PeerEventLoops();
        try (loops) {
            Server server = loops.use(NettyServerBuilder.forAddress(ANY)).build().start();
            try (var peer = connect(server)) {
                assertTrue(server.shutdownNow().awaitTermination(20, TimeUnit.SECONDS));
                peer.getInputStream().readAllBytes();
            }
        }
        awaitEnd(loops);
    }

    /** As when Ratis closes its server on a thread of its own, and the owner's close returns before that one is done. */
    @Test
    void aServerEndsAlsoAfterItsOwnerHasClosedTheLoops() throws Exception {
        var loops = new PeerEventLoops();
        Server server = loops.use(NettyServerBuilder.forAddress(ANY)).build().start();
        try (var peer = connect(server)) {
            loops.close();
            Thread.sleep(500);
            assertTrue(server.shutdownNow().awaitTermination(20, TimeUnit.SECONDS));
            peer.getInputStream().readAllBytes();
        }
        awaitEnd(loops);
    }

    @Test
    void theLoopsOfAServerThatCannotListenEnd() throws Exception {
        var loops = new PeerEventLoops();
        try (var taken = new java.net.ServerSocket(0, 1, InetAddress.getLoopbackAddress()); loops) {
            var builder = NettyServerBuilder.forAddress(
                    new InetSocketAddress(InetAddress.getLoopbackAddress(), taken.getLocalPort()));
            assertThrows(java.io.IOException.class, loops.use(builder).build()::start);
        }
        awaitEnd(loops);
    }

    @Test
    void loopsWithoutAServerEnd() throws Exception {
        var loops = new PeerEventLoops();
        loops.close();
        awaitEnd(loops);
    }

    /** Returns once the server has accepted the connection and sent its first frame. */
    private static Socket connect(Server server) throws Exception {
        var peer = new Socket(InetAddress.getLoopbackAddress(), server.getPort());
        peer.setSoTimeout(20_000);
        assertEquals(9, peer.getInputStream().readNBytes(9).length, "the server's settings");
        return peer;
    }

    private static void awaitEnd(PeerEventLoops loops) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!loops.ended()) {
            assertTrue(System.nanoTime() < until, "the event loops stay");
            Thread.sleep(20);
        }
    }
}
