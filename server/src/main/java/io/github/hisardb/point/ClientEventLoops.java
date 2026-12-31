package io.github.hisardb.point;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.netty.shaded.io.netty.channel.ChannelHandlerContext;
import io.grpc.netty.shaded.io.netty.channel.ChannelInboundHandlerAdapter;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.ServerChannel;
import io.grpc.netty.shaded.io.netty.channel.epoll.Epoll;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollServerSocketChannel;
import io.grpc.netty.shaded.io.netty.channel.nio.NioEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioServerSocketChannel;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslHandler;
import io.grpc.netty.shaded.io.netty.util.concurrent.DefaultThreadFactory;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * The event loops of the client endpoint of a node. gRPC lets a server count its connections only together with loops of
 * its own. {@link PeerEventLoops} has the same for the gRPC of Ratis.
 */
final class ClientEventLoops {
    private static final long QUIET_MILLIS = 100;
    private static final long TIMEOUT_MILLIS = 10_000;

    private ClientEventLoops() {}

    /**
     * Starts the server on loops that end after it.
     *
     * @param tls whether clients have to show a certificate
     */
    static Server start(NettyServerBuilder builder, ConnectionLimit limit, boolean tls) throws IOException {
        boolean epoll = Epoll.isAvailable();
        var accepting = group(epoll, 1, "hisardb-client-accept");
        // Zero is Netty's default number, which gRPC uses too.
        var connections = group(epoll, 0, "hisardb-client-io");
        Runnable end = () -> connections.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .addListener(ended -> accepting.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
        final Server server;
        try {
            server = builder.bossEventLoopGroup(accepting).workerEventLoopGroup(connections)
                    .channelFactory(() -> limited(epoll ? new EpollServerSocketChannel() : new NioServerSocketChannel(),
                            limit, tls))
                    .build().start();
        } catch (IOException | RuntimeException failed) {
            end.run();
            throw failed;
        }
        Thread.ofVirtual().name("hisardb-client-loops").start(() -> {
            try {
                server.awaitTermination();
            } catch (InterruptedException nobody) {
                // Nobody interrupts it.
            }
            end.run();
        });
        return server;
    }

    private static EventLoopGroup group(boolean epoll, int threads, String name) {
        var factory = new DefaultThreadFactory(name, true);
        return epoll ? new EpollEventLoopGroup(threads, factory) : new NioEventLoopGroup(threads, factory);
    }

    private static ServerChannel limited(ServerChannel listening, ConnectionLimit limit, boolean tls) {
        // In front of the handler that gives an accepted connection to its loop.
        listening.pipeline().addFirst(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext context, Object accepted) {
                var connection = (Channel) accepted;
                var place = limit.take(new ConnectionLimit.Caller() {
                    @Override
                    public boolean isProven() {
                        if (!tls) {
                            return true;
                        }
                        var handler = connection.pipeline().get(SslHandler.class);
                        return handler != null && handler.handshakeFuture().isSuccess();
                    }

                    @Override
                    public void close() {
                        // Without a last word, for which nobody may listen.
                        connection.eventLoop().execute(() -> {
                            if (!isProven()) {
                                connection.unsafe().close(connection.voidPromise());
                            }
                        });
                    }
                });
                if (place == null) {
                    connection.unsafe().closeForcibly();
                    return;
                }
                connection.closeFuture().addListener(closed -> place.ended());
                context.fireChannelRead(accepted);
                if (!connection.isOpen()) {
                    // Netty closes one that it cannot set up, such as one that was reset at once, and tells nobody.
                    place.ended();
                }
            }
        });
        return listening;
    }
}
