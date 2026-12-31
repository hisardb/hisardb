package io.github.hisardb.point;

import java.util.concurrent.TimeUnit;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.netty.channel.Channel;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelHandlerContext;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelInboundHandlerAdapter;
import org.apache.ratis.thirdparty.io.netty.channel.EventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.ServerChannel;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.Epoll;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.channel.nio.NioEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslHandler;
import org.apache.ratis.thirdparty.io.netty.util.concurrent.DefaultThreadFactory;

/**
 * The event loops of one peer endpoint, so that the endpoint always ends (M1-59).
 *
 * <p>{@code Server.shutdownNow()} of gRPC asks each connection to close with a message to the connection's handler. A
 * connection that is being accepted at that moment may not have its handler yet. The message is then lost, the
 * connection stays open for as long as the peer wants it, and the server never terminates. Ratis waits for that without
 * a limit. The end of an event loop closes its connections whatever handlers they have.
 *
 * <p>They also count the connections and take only so many ({@link ConnectionLimit}).
 */
class PeerEventLoops implements AutoCloseable {
    /** How long the connections have to end as gRPC wants it. A normal shutdown takes milliseconds. */
    private static final long GRACE_MILLIS = 1_000;
    /**
     * Longer than zero, because an event loop that ends without a quiet period can still register a connection that was
     * accepted before, and leaves it open.
     */
    private static final long QUIET_MILLIS = 100;
    private static final long TIMEOUT_MILLIS = 10_000;

    private final boolean epoll = Epoll.isAvailable();
    private final EventLoopGroup accepting = group(1, "hisardb-peer-accept");
    /**
     * Zero is Netty's default number, which gRPC uses too. A loop starts its thread with its first connection, and one
     * that never had any starts it for a moment to end.
     */
    private final EventLoopGroup connections = group(0, "hisardb-peer-io");
    private final ConnectionLimit limit;
    private final boolean tls;
    private volatile ServerChannel listening;

    PeerEventLoops() {
        this(ConnectionLimit.ofPeers(), false);
    }

    /** @param tls whether other nodes have to show a certificate */
    PeerEventLoops(ConnectionLimit limit, boolean tls) {
        this.limit = limit;
        this.tls = tls;
    }

    ConnectionLimit limit() {
        return limit;
    }

    private EventLoopGroup group(int threads, String name) {
        var factory = new DefaultThreadFactory(name, true);
        return epoll ? new EpollEventLoopGroup(threads, factory) : new NioEventLoopGroup(threads, factory);
    }

    /** Lets the server of {@code builder} run on these event loops. */
    NettyServerBuilder use(NettyServerBuilder builder) {
        return builder.bossEventLoopGroup(accepting).workerEventLoopGroup(connections).channelFactory(() -> {
            var channel = newChannel();
            // In front of the handler that gives an accepted connection to its loop.
            channel.pipeline().addFirst(new ChannelInboundHandlerAdapter() {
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
            // From here on no connection comes any more: the thread that runs this has also accepted them.
            channel.closeFuture().addListener(closed ->
                    accepting.schedule(this::end, GRACE_MILLIS, TimeUnit.MILLISECONDS));
            listening = channel;
            return channel;
        });
    }

    /** The channel that listens. */
    ServerChannel newChannel() {
        return epoll ? new EpollServerSocketChannel() : new NioServerSocketChannel();
    }

    /** gRPC finishes the shutdown of the server on the accepting loop, so that one ends last. */
    private void end() {
        connections.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS).addListener(ended ->
                accepting.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS));
    }

    /**
     * Ends the loops of a server that never came to listen. Otherwise they end by themselves after the listening socket
     * has closed. They must not end before: Ratis can close its server on a thread of its own, and then the call that
     * precedes this one returns early, but gRPC cannot shut a server down without its accepting loop.
     */
    @Override
    public void close() {
        if (listening == null) {
            end();
        }
    }

    boolean ended() {
        return accepting.isTerminated() && connections.isTerminated();
    }
}
