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

    /** Starts the server on loops that end after it. */
    static Server start(NettyServerBuilder builder, ConnectionLimit limit) throws IOException {
        boolean epoll = Epoll.isAvailable();
        var accepting = group(epoll, 1, "hisardb-client-accept");
        // Zero is Netty's default number, which gRPC uses too.
        var connections = group(epoll, 0, "hisardb-client-io");
        Runnable end = () -> connections.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .addListener(ended -> accepting.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
        final Server server;
        try {
            server = builder.bossEventLoopGroup(accepting).workerEventLoopGroup(connections)
                    .channelFactory(() -> limited(epoll ? new EpollServerSocketChannel() : new NioServerSocketChannel(), limit))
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

    private static ServerChannel limited(ServerChannel listening, ConnectionLimit limit) {
        // In front of the handler that gives an accepted connection to its loop.
        listening.pipeline().addFirst(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext context, Object accepted) {
                var connection = (Channel) accepted;
                if (limit.take()) {
                    connection.closeFuture().addListener(closed -> limit.ended());
                    context.fireChannelRead(accepted);
                } else {
                    connection.unsafe().closeForcibly();
                }
            }
        });
        return listening;
    }
}
