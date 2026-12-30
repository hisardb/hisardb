package io.github.hisardb.point;

import io.github.hisardb.tls.Certificates;
import io.github.hisardb.tls.TlsFiles;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;

/**
 * The open connections of callers at one endpoint, and what both sides proved when they were opened (ADR 0015
 * decision 3). TLS looks at certificates only then.
 */
final class Inbound {
    private static final Certificate[] NONE = {};

    private final TlsFiles files;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();

    Inbound(TlsFiles files) {
        this.files = files;
    }

    /** One connection. */
    static final class Connection {
        /** The nodes that the caller has proven to be. */
        final Set<String> names;
        private final TlsFiles files;
        private final X509Certificate[] caller;
        /** What this node showed. It may have another certificate by now. */
        private final X509Certificate[] own;
        private final Instant opened = Instant.now();
        private volatile Checked last;

        private record Checked(TlsFiles.Loaded loaded, boolean trusted) {}

        private Connection(TlsFiles files, SSLSession session) {
            this.files = files;
            this.names = Certificates.names(session);
            this.caller = caller(session);
            this.own = chain(session == null ? null : session.getLocalCertificates());
        }

        /**
         * Whether the CA file still has a CA for the caller. A certificate or a CA that has ended meanwhile does not count:
         * all connections would break at the same moment.
         */
        boolean isTrusted() {
            var loaded = files.loaded();
            var checked = last;
            if (checked == null || checked.loaded() != loaded) {
                checked = new Checked(loaded, Certificates.path(caller, loaded.authorities, opened) != null);
                last = checked;
            }
            return checked.trusted();
        }

        /** Whether this node has another certificate now than the one that the caller has seen. */
        boolean isOutdated() {
            return own.length > 0 && !own[0].equals(files.loaded().chain[0]);
        }

        /** Whether the caller would be refused without this CA. */
        boolean callerNeeds(TlsFiles.Loaded loaded, X509Certificate authority) {
            return isTrusted() && needs(caller, loaded, authority, opened);
        }

        /** Whether what this node showed has no path to a CA of the file without this one. */
        boolean ownNeeds(TlsFiles.Loaded loaded, X509Certificate authority) {
            return needs(own, loaded, authority, opened);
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

    Connection opened(SSLSession session) {
        var connection = new Connection(files, session);
        open.add(connection);
        return connection;
    }

    void ended(Connection connection) {
        open.remove(connection);
    }

    /** Those that are open now. */
    Set<Connection> open() {
        return open;
    }

    /** Whether the certificate has a path to a CA in the file, and none without this one. */
    static boolean needs(X509Certificate[] chain, TlsFiles.Loaded loaded, X509Certificate authority, Instant at) {
        var others = loaded.authorities.stream().filter(other -> !other.equals(authority)).toList();
        return Certificates.path(chain, List.of(authority), at) != null && Certificates.path(chain, others, at) == null;
    }

    /** @param neededBy what would fail without this CA. Empty if nothing that is known here would */
    record Authority(String name, String sha256, Instant ends, List<String> neededBy) {
        Authority(X509Certificate authority, List<String> neededBy) {
            this(authority.getSubjectX500Principal().getName(), digest(authority), authority.getNotAfter().toInstant(),
                    List.copyOf(neededBy));
        }

        private static String digest(X509Certificate certificate) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
            } catch (GeneralSecurityException impossible) {
                throw new IllegalStateException(impossible);
            }
        }
    }
}
