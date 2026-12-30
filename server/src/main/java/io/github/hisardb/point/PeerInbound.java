package io.github.hisardb.point;

import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import org.apache.ratis.thirdparty.io.grpc.Attributes;
import org.apache.ratis.thirdparty.io.grpc.Grpc;
import org.apache.ratis.thirdparty.io.grpc.ServerTransportFilter;

/**
 * The connections that other nodes have to this one, and what both sides proved when they were opened (ADR 0015
 * decision 3). TLS looks at certificates only then. Each connection between two nodes is here on one of them, so all
 * nodes together know which CAs are still in use.
 */
final class PeerInbound extends ServerTransportFilter {
    static final Attributes.Key<Connection> CONNECTION = Attributes.Key.create("hisardb-peer-connection");
    private static final Certificate[] NONE = {};

    private final PeerTls tls;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();

    PeerInbound(PeerTls tls) {
        this.tls = tls;
    }

    /** One connection. */
    static final class Connection {
        /** The nodes that the caller has proven to be. */
        final Set<String> names;
        private final PeerTls tls;
        private final X509Certificate[] caller;
        /** What this node showed. It may have another certificate by now. */
        private final X509Certificate[] own;
        private final Instant opened = Instant.now();
        private volatile Checked last;

        private record Checked(PeerTls.Loaded loaded, boolean trusted) {}

        private Connection(PeerTls tls, SSLSession session) {
            this.tls = tls;
            this.names = PeerTls.names(session);
            this.caller = caller(session);
            this.own = chain(session == null ? null : session.getLocalCertificates());
        }

        /**
         * Whether the CA file still has a CA for the caller. A certificate or a CA that has ended meanwhile does not count:
         * all connections would break at the same moment.
         */
        boolean isTrusted() {
            var loaded = tls.loaded();
            var checked = last;
            if (checked == null || checked.loaded() != loaded) {
                checked = new Checked(loaded, PeerTls.path(caller, loaded.authorities, opened) != null);
                last = checked;
            }
            return checked.trusted();
        }

        /** Whether this node has another certificate now than the one that the caller has seen. */
        boolean isOutdated() {
            return own.length > 0 && !own[0].equals(tls.loaded().chain[0]);
        }

        private boolean needs(PeerTls.Loaded loaded, X509Certificate authority) {
            return isTrusted() && PeerInbound.needs(caller, loaded, authority, opened)
                    || PeerInbound.needs(own, loaded, authority, opened);
        }

        private static X509Certificate[] caller(SSLSession session) {
            try {
                return chain(session == null ? null : session.getPeerCertificates());
            } catch (SSLPeerUnverifiedException unproven) {
                return chain(NONE);
            }
        }

        private static X509Certificate[] chain(Certificate[] certificates) {
            var chain = new ArrayList<X509Certificate>();
            for (var one : certificates == null ? NONE : certificates) {
                if (one instanceof X509Certificate certificate) {
                    chain.add(certificate);
                }
            }
            return chain.toArray(X509Certificate[]::new);
        }
    }

    @Override
    public Attributes transportReady(Attributes attributes) {
        var connection = new Connection(tls, attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION));
        open.add(connection);
        return attributes.toBuilder().set(CONNECTION, connection).build();
    }

    @Override
    public void transportTerminated(Attributes attributes) {
        var connection = attributes == null ? null : attributes.get(CONNECTION);
        if (connection != null) {
            open.remove(connection);
        }
    }

    /** Whether the certificate has a path to a CA in the file, and none without this one. */
    private static boolean needs(X509Certificate[] chain, PeerTls.Loaded loaded, X509Certificate authority, Instant at) {
        var others = loaded.authorities.stream().filter(other -> !other.equals(authority)).toList();
        return PeerTls.path(chain, List.of(authority), at) != null && PeerTls.path(chain, others, at) == null;
    }

    /** @param neededBy what would fail without this CA. Empty if it can leave the file of this node */
    record Authority(String name, String sha256, Instant ends, List<String> neededBy) {}

    /** The CAs in the file of this node, and who still needs each of them. */
    List<Authority> authorities() {
        var loaded = tls.loaded();
        var found = new ArrayList<Authority>();
        for (var authority : loaded.authorities) {
            var by = new ArrayList<String>();
            if (needs(loaded.chain, loaded, authority, Instant.now())) {
                by.add("its certificate");
            }
            var callers = new TreeSet<String>();
            for (var connection : open) {
                if (connection.needs(loaded, authority)) {
                    callers.add(String.join("/", connection.names));
                }
            }
            callers.forEach(caller -> by.add("a connection from " + caller));
            found.add(new Authority(authority.getSubjectX500Principal().getName(), sha256(authority),
                    authority.getNotAfter().toInstant(), List.copyOf(by)));
        }
        return found;
    }

    private static String sha256(X509Certificate certificate) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
        } catch (GeneralSecurityException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
