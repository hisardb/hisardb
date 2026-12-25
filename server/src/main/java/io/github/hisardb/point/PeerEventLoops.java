package io.github.hisardb.point;

import java.util.concurrent.TimeUnit;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.netty.channel.EventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.ServerChannel;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.Epoll;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.channel.nio.NioEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.util.concurrent.DefaultThreadFactory;

/**
 * The event loops of one peer endpoint, so that the endpoint always ends (M1-59).
 *
 * <p>{@code Server.shutdownNow()} of gRPC asks each connection to close with a message to the connection's handler. A
 * connection that is being accepted at that moment may not have its handler yet. The message is then lost, the
 * connection stays open for as long as the peer wants it, and the server never terminates. Ratis waits for that without
 * a limit. The end of an event loop closes its connections whatever handlers they have.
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
    /** Zero is Netty's default number, which gRPC uses too. A loop starts its thread with its first connection. */
    private final EventLoopGroup connections = group(0, "hisardb-peer-io");

    private EventLoopGroup group(int threads, String name) {
        var factory = new DefaultThreadFactory(name, true);
        return epoll ? new EpollEventLoopGroup(threads, factory) : new NioEventLoopGroup(threads, factory);
    }

    /** Lets the server of {@code builder} run on these event loops. */
    NettyServerBuilder use(NettyServerBuilder builder) {
        return builder.bossEventLoopGroup(accepting).workerEventLoopGroup(connections).channelFactory(() -> {
            var listening = newChannel();
            // From here on no connection comes any more: the thread that runs this has also accepted them.
            listening.closeFuture().addListener(closed ->
                    accepting.schedule(this::endConnections, GRACE_MILLIS, TimeUnit.MILLISECONDS));
            return listening;
        });
    }

    /** The channel that listens. */
    ServerChannel newChannel() {
        return epoll ? new EpollServerSocketChannel() : new NioServerSocketChannel();
    }

    private void endConnections() {
        connections.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    }

    /** After the server has ended, or was never started. Does not wait for the threads, which hold nothing then. */
    @Override
    public void close() {
        endConnections();
        accepting.shutdownGracefully(QUIET_MILLIS, TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    }
}
