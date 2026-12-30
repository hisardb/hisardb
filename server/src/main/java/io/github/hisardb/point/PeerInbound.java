package io.github.hisardb.point;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import org.apache.ratis.thirdparty.io.grpc.Attributes;
import org.apache.ratis.thirdparty.io.grpc.Grpc;
import org.apache.ratis.thirdparty.io.grpc.ServerTransportFilter;

/**
 * The connections that other nodes have to this one. Each connection between two nodes is here on one of them, so all
 * nodes together know which CAs are still in use (ADR 0015 decision 3).
 */
final class PeerInbound extends ServerTransportFilter {
    static final Attributes.Key<Inbound.Connection> CONNECTION = Attributes.Key.create("hisardb-peer-connection");

    private final PeerTls tls;
    private final Inbound inbound;

    PeerInbound(PeerTls tls) {
        this.tls = tls;
        this.inbound = new Inbound(tls.files());
    }

    @Override
    public Attributes transportReady(Attributes attributes) {
        return attributes.toBuilder().set(CONNECTION, inbound.opened(attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION)))
                .build();
    }

    @Override
    public void transportTerminated(Attributes attributes) {
        var connection = attributes == null ? null : attributes.get(CONNECTION);
        if (connection != null) {
            inbound.ended(connection);
        }
    }

    /** The CAs in the file of this node, and what of it and of its connections still needs each of them. */
    List<Inbound.Authority> authorities() {
        var loaded = tls.loaded();
        var found = new ArrayList<Inbound.Authority>();
        for (var authority : loaded.authorities) {
            var by = new ArrayList<String>();
            if (Inbound.needs(loaded.chain, loaded, authority, Instant.now())) {
                by.add("its certificate");
            }
            var callers = new TreeSet<String>();
            for (var connection : inbound.open()) {
                if (connection.callerNeeds(loaded, authority) || connection.ownNeeds(loaded, authority)) {
                    callers.add(String.join("/", connection.names));
                }
            }
            callers.forEach(caller -> by.add("a connection from " + caller));
            found.add(new Inbound.Authority(authority, by));
        }
        return found;
    }
}
