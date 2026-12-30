package io.github.hisardb.point;

import io.grpc.Attributes;
import io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerTransportFilter;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

/**
 * Whether a client may still be heard on the connection that it has (ADR 0015 decision 3). Once its CA has left the file
 * of this node, it is refused at its next message, and the connection ends. A client in any language then connects anew,
 * and with a new certificate it goes on.
 */
final class ClientIdentity extends ServerTransportFilter implements ServerInterceptor {
    /** The value of a session that holds its {@link SSLEngine}. */
    static final String ENGINE = "hisardb-engine";
    private static final Attributes.Key<Caller> CALLER = Attributes.Key.create("hisardb-client-connection");
    /** For the refusal to get to the client before the connection ends. */
    private static final long LAST_WORD_MILLIS = 200;
    private static final System.Logger LOG = System.getLogger(ClientIdentity.class.getName());

    private record Caller(Inbound.Connection connection, SSLEngine engine, AtomicBoolean ends) {}

    private final ClientTls tls;
    private final Inbound inbound;

    ClientIdentity(ClientTls tls) {
        this.tls = tls;
        this.inbound = new Inbound(tls.files());
    }

    /** Lets the endpoint take only clients that prove themselves. */
    void guard(NettyServerBuilder endpoint) throws SSLException {
        endpoint.sslContext(tls.accepting()).addTransportFilter(this).intercept(this)
                // Otherwise a client that lost its power counts for hours as one that needs its CA.
                .keepAliveTime(1, TimeUnit.MINUTES).keepAliveTimeout(20, TimeUnit.SECONDS);
    }

    @Override
    public Attributes transportReady(Attributes attributes) {
        var session = attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
        var engine = session == null ? null : (SSLEngine) session.getValue(ENGINE);
        return attributes.toBuilder().set(CALLER, new Caller(inbound.opened(session), engine, new AtomicBoolean())).build();
    }

    @Override
    public void transportTerminated(Attributes attributes) {
        var caller = attributes == null ? null : attributes.get(CALLER);
        if (caller != null) {
            inbound.ended(caller.connection());
        }
    }

    @Override
    public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call, Metadata headers,
            ServerCallHandler<Req, Resp> next) {
        var caller = call.getAttributes().get(CALLER);
        if (caller == null || !caller.connection().isTrusted()) {
            return refuse(call, caller);
        }
        return new SimpleForwardingServerCallListener<>(next.startCall(call, headers)) {
            private boolean refused;

            @Override
            public void onMessage(Req message) {
                // All methods of the endpoint take one request, and they are called only after it.
                if (!refused && !caller.connection().isTrusted()) {
                    refused = true;
                    refuse(call, caller);
                }
                if (!refused) {
                    super.onMessage(message);
                }
            }

            @Override
            public void onHalfClose() {
                if (!refused) {
                    super.onHalfClose();
                }
            }
        };
    }

    private static <Req> ServerCall.Listener<Req> refuse(ServerCall<Req, ?> call, Caller caller) {
        call.close(Status.UNAVAILABLE.withDescription("This node does not trust the CA of this connection any more"),
                new Metadata());
        if (caller != null && caller.engine() != null && caller.ends().compareAndSet(false, true)) {
            LOG.log(System.Logger.Level.INFO, "A client is refused, and its connection ends: its CA is not in the file any"
                    + " more");
            CompletableFuture.delayedExecutor(LAST_WORD_MILLIS, TimeUnit.MILLISECONDS).execute(
                    caller.engine()::closeOutbound);
        }
        return new ServerCall.Listener<>() {};
    }

    /** The CAs in the file, and how many open connections need each of them. A client that has none now is not known. */
    List<Inbound.Authority> authorities() {
        var loaded = tls.files().loaded();
        var found = new ArrayList<Inbound.Authority>();
        for (var authority : loaded.authorities) {
            long callers = inbound.open().stream().filter(connection -> connection.callerNeeds(loaded, authority)).count();
            found.add(new Inbound.Authority(authority, callers == 0 ? List.of()
                    : List.of(callers == 1 ? "1 connection of a client" : callers + " connections of clients")));
        }
        return found;
    }
}
