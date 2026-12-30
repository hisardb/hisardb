package io.github.hisardb.point;

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ConnectivityState;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.NameResolver;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * A connection of HisarDB to the peer endpoint of another node. All of them are made here; Ratis has its own. Every request
 * names the node that it is meant for, and another one refuses it. What comes back tells {@link NodePlaces} whether the
 * node is where the configuration says.
 */
final class PeerConnection extends ManagedChannel {
    static final NameResolver.Args.Key<PeerConnection> ITSELF = NameResolver.Args.Key.create("hisardb-connection");
    private static final Metadata.Key<String> NODE =
            Metadata.Key.of(NodePlaces.NODE_HEADER, Metadata.ASCII_STRING_MARSHALLER);

    /** Null if the address is a host and a port. */
    private final String node;
    private final ManagedChannel channel;
    private volatile InetSocketAddress place;
    private volatile boolean broken;

    private PeerConnection(String address, Duration idle) {
        this.node = NodePlaces.nodeOf(address);
        var tls = node == null ? null : NodePlaces.PROCESS.tls();
        var builder = NettyChannelBuilder.forTarget(address);
        if (tls == null) {
            builder.usePlaintext();
        } else {
            builder.sslContext(tls.connecting());
        }
        if (node != null) {
            builder.setNameResolverArg(ITSELF, this);
        }
        if (idle != null) {
            builder.idleTimeout(idle.toMillis(), TimeUnit.MILLISECONDS);
        }
        this.channel = builder.build();
    }

    /** @throws IllegalArgumentException if gRPC cannot use the address */
    static PeerConnection open(String address) {
        return new PeerConnection(address, null);
    }

    /** Closes its connection only after {@code idle} without a call. */
    static PeerConnection open(String address, Duration idle) {
        return new PeerConnection(address, idle);
    }

    /** Called while the channel is built, and again whenever it leaves its idle state. */
    void uses(InetSocketAddress chosen) {
        place = chosen;
    }

    /** Whether a call did not reach the node, so that the next connection may use another place. */
    boolean isBroken() {
        return node != null && broken;
    }

    /** Ends the connection because the node is silent on it. */
    void giveUp() {
        fail(place);
        channel.shutdownNow();
    }

    /** Counts once for each connection. */
    private synchronized void fail(InetSocketAddress used) {
        if (!broken && node != null && used != null) {
            NodePlaces.PROCESS.failed(node, used);
        }
        broken = true;
    }

    @Override
    public <Req, Resp> ClientCall<Req, Resp> newCall(MethodDescriptor<Req, Resp> method, CallOptions options) {
        return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
            private volatile boolean canceled;

            @Override
            public void cancel(String message, Throwable cause) {
                canceled = true;
                super.cancel(message, cause);
            }

            @Override
            public void start(Listener<Resp> listener, Metadata headers) {
                if (node != null) {
                    headers.put(NODE, node);
                }
                // The channel may leave its idle state meanwhile and then use another place.
                var used = place;
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    private boolean heard;

                    @Override
                    public void onHeaders(Metadata headers) {
                        hear(headers);
                        super.onHeaders(headers);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        // Nobody said which node this is. If this side did not end the call, that comes from the connection
                        // or from a server that is no peer endpoint. Whoever ends a call because the node is silent also
                        // calls giveUp. It counts before the caller learns of it, whose next connection then uses the next
                        // place.
                        if (!heard && !hear(trailers) && !status.isOk() && !canceled && !channel.isShutdown()) {
                            fail(used);
                        }
                        super.onClose(status, trailers);
                    }

                    private boolean hear(Metadata answer) {
                        String who = answer == null ? null : answer.get(NODE);
                        if (who == null) {
                            return false;
                        }
                        heard = true;
                        if (node != null && used != null) {
                            if (who.equals(node)) {
                                NodePlaces.PROCESS.answered(node, used);
                            } else {
                                broken = true;
                                NodePlaces.PROCESS.wrong(node, used, who);
                            }
                        }
                        return true;
                    }
                }, headers);
            }
        };
    }

    @Override
    public String authority() {
        return channel.authority();
    }

    @Override
    public ManagedChannel shutdown() {
        channel.shutdown();
        return this;
    }

    @Override
    public ManagedChannel shutdownNow() {
        channel.shutdownNow();
        return this;
    }

    @Override
    public boolean isShutdown() {
        return channel.isShutdown();
    }

    @Override
    public boolean isTerminated() {
        return channel.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return channel.awaitTermination(timeout, unit);
    }

    @Override
    public ConnectivityState getState(boolean requestConnection) {
        return channel.getState(requestConnection);
    }

    @Override
    public void notifyWhenStateChanged(ConnectivityState source, Runnable callback) {
        channel.notifyWhenStateChanged(source, callback);
    }

    @Override
    public void resetConnectBackoff() {
        channel.resetConnectBackoff();
    }

    @Override
    public void enterIdle() {
        channel.enterIdle();
    }
}
