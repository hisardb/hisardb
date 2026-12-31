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
        try (var loops = new PeerEventLoops(limit)) {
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
        var server = ClientEventLoops.start(io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(ANY), limit);
        try {
            assertTakesTwo(limit, server.getPort());
        } finally {
            assertTrue(server.shutdownNow().awaitTermination(20, TimeUnit.SECONDS));
        }
        assertEquals(0, limit.open());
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
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (limit.open() != 1) {
                assertTrue(System.nanoTime() < until, "the end of a connection is counted");
                Thread.sleep(5);
            }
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
