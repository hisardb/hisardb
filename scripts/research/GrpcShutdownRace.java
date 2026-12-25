import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.netty.channel.Channel;
import org.apache.ratis.thirdparty.io.netty.channel.ChannelFuture;
import org.apache.ratis.thirdparty.io.netty.channel.nio.NioEventLoopGroup;
import org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioServerSocketChannel;
import org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioSocketChannel;

/**
 * Whether Server.shutdownNow() of grpc-java ends a server that is accepting a connection (M1-59). It forces the order:
 * the connection is held between its registration with the server and the addition of its handler, and the callback of
 * the listening socket comes after shutdownNow() has stored its status. Without HisarDB and without Ratis.
 *
 * <pre>
 *   J=~/.m2/repository/org/apache/ratis/ratis-thirdparty-misc/1.0.10/ratis-thirdparty-misc-1.0.10.jar
 *   java -cp $J scripts/research/GrpcShutdownRace.java
 * </pre>
 *
 * Expected: "terminated within 5 s: false", and "true" once the client has closed its end.
 */
public final class GrpcShutdownRace {
    private static final CountDownLatch HELD = new CountDownLatch(1);
    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    private static final class Accepted extends NioSocketChannel {
        Accepted(Channel parent, java.nio.channels.SocketChannel socket) {
            super(parent, socket);
        }

        /** NettyServerTransport.start() asks for this just before it adds the handler. */
        @Override
        public ChannelFuture closeFuture() {
            if (RELEASE.getCount() > 0 && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                    frame.getClassName().endsWith("NettyServerTransport") && frame.getMethodName().equals("start")))) {
                HELD.countDown();
                try {
                    RELEASE.await();
                } catch (InterruptedException stopped) {
                    throw new IllegalStateException(stopped);
                }
            }
            return super.closeFuture();
        }
    }

    private static final class Listening extends NioServerSocketChannel {
        @Override
        protected int doReadMessages(List<Object> accepted) throws Exception {
            var socket = javaChannel().accept();
            if (socket == null) {
                return 0;
            }
            accepted.add(new Accepted(this, socket));
            return 1;
        }
    }

    public static void main(String[] arguments) throws Exception {
        var boss = new NioEventLoopGroup(1);
        var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0)).bossEventLoopGroup(boss)
                .workerEventLoopGroup(new NioEventLoopGroup(1)).channelFactory(Listening::new).build().start();
        var client = new Socket("127.0.0.1", server.getPort());
        HELD.await();
        // The event loop of the listening socket is late, and an interrupted caller does not wait for it. Without an
        // interrupt the same order is a race: the caller wakes up before the callback runs.
        boss.execute(() -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        });
        Thread.sleep(50);
        Thread.currentThread().interrupt();
        server.shutdownNow();
        Thread.interrupted();
        Thread.sleep(800);
        RELEASE.countDown();
        System.out.println("terminated within 5 s: " + server.awaitTermination(5, TimeUnit.SECONDS));
        client.close();
        System.out.println("terminated after the client closed: " + server.awaitTermination(5, TimeUnit.SECONDS));
        System.exit(0);
    }
}
