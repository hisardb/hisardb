package io.github.hisardb.point;

import io.github.hisardb.tls.Certificates;
import io.github.hisardb.tls.Handshake;
import io.github.hisardb.tls.InvalidTls;
import io.github.hisardb.tls.TlsFiles;
import java.net.Socket;
import java.nio.file.Path;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.X509ExtendedTrustManager;
import org.apache.ratis.grpc.GrpcTlsConfig;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.ClientAuth;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.DelegatingSslContext;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.ReferenceCountedOpenSslEngine;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslProvider;
import org.apache.ratis.thirdparty.io.netty.internal.tcnative.SSL;

/**
 * How a node proves to the others who it is, and which others it believes (ADR 0015 decision 2). A certificate is for the
 * ID of a node, which is a DNS name in it, and for servers and clients. The ID is compared exactly.
 *
 * <p>Whoever holds a certificate for several IDs can pass as each of these nodes.
 */
public final class PeerTls {
    /** For the whole process, and read once, when Ratis uses TLS for the first time. */
    private static final String SESSIONS =
            "org.apache.ratis.thirdparty.io.netty.handler.ssl.openssl.sessionCacheClient";

    static {
        System.setProperty(SESSIONS, "false");
    }

    private final TlsFiles files;
    private final Trust trust;
    /** The files for the clients of this node, or null. Their CAs have to stay separate. */
    private final AtomicReference<TlsFiles> clients;
    private final io.grpc.netty.shaded.io.netty.handler.ssl.SslContext connecting;

    private PeerTls(TlsFiles files, AtomicReference<TlsFiles> clients) throws SSLException {
        this.files = files;
        this.clients = clients;
        this.trust = new Trust(files, clients);
        this.connecting = io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient().keyManager(files.keys())
                .trustManager(trust).protocols("TLSv1.3").build();
        ((io.grpc.netty.shaded.io.netty.handler.ssl.OpenSslSessionContext) connecting.sessionContext())
                .setSessionCacheEnabled(false);
        requireNoSessions();
    }

    /**
     * A resumed session is not checked again, also not by the side that connects. Whoever has the stolen key of a node can
     * give tickets, and would go on after its CA is gone. Ratis builds the context for its connections itself.
     */
    private void requireNoSessions() throws SSLException {
        var ofRatis = org.apache.ratis.grpc.GrpcUtil.buildSslContextForClient(ofRatis());
        if (!(ofRatis.sessionContext() instanceof org.apache.ratis.thirdparty.io.netty.handler.ssl.OpenSslSessionContext kept)
                || kept.isSessionCacheEnabled()) {
            throw new SSLException("The connections of Ratis would resume sessions. Something in this process used its TLS"
                    + " before, or set " + SESSIONS);
        }
    }

    /**
     * Reads PEM files and checks that the other nodes, with the same CAs, would accept this one now.
     *
     * @param certificate the one of the node, followed by those between it and its CA
     * @param key in PKCS #8, not encrypted
     * @param ca the CAs of the nodes, of which one is enough
     * @throws InvalidTls if {@code node} cannot take part with them
     */
    public static PeerTls read(String node, Path certificate, Path key, Path ca) throws InvalidTls {
        var clients = new AtomicReference<TlsFiles>();
        var files = TlsFiles.read(node, certificate, key, ca, fresh -> new PeerTls(fresh, clients).check(node));
        try {
            return new PeerTls(files, clients);
        } catch (SSLException unusable) {
            throw new InvalidTls("TLS cannot use the certificate " + certificate + ": " + unusable);
        }
    }

    private void check(String node) throws InvalidTls {
        var loaded = files.loaded();
        try {
            trust.checkServerTrusted(loaded.chain, "UNKNOWN");
            trust.checkClientTrusted(loaded.chain, loaded.chain[0].getPublicKey().getAlgorithm());
        } catch (CertificateException refused) {
            throw new InvalidTls("Other nodes with the CA file " + files.ca() + " would refuse the certificate "
                    + files.certificate() + ": " + refused.getMessage());
        }
        if (Certificates.path(loaded.chain, loaded.authorities, Instant.now()) == null) {
            throw new InvalidTls("The certificate " + files.certificate() + " has no path to a CA in the file " + files.ca());
        }
        var ofClients = clients.get();
        if (ofClients != null) {
            requireApart(loaded, ofClients.loaded());
        }
        try {
            requireConnection(node);
        } catch (SSLException | RuntimeException refused) {
            Throwable reason = refused;
            while (reason.getCause() != null) {
                reason = reason.getCause();
            }
            throw new InvalidTls("No connection works with the certificate " + files.certificate() + " and the CA file "
                    + files.ca() + ". The keys of both should be EC with P-256 or P-384, or RSA: " + reason.getMessage());
        }
    }

    /** From now on, files of nodes whose CAs are not separate from those in {@code files} are refused. */
    void keepApartFrom(TlsFiles files) {
        clients.set(files);
    }

    static void requireApart(TlsFiles.Loaded nodes, TlsFiles.Loaded clients) throws InvalidTls {
        try {
            Certificates.requireApart(nodes, clients);
        } catch (CertificateException mixed) {
            throw new InvalidTls(mixed.getMessage());
        }
    }

    TlsFiles files() {
        return files;
    }

    /** As {@link TlsFiles#readAgain}. */
    boolean readAgain() {
        return files.readAgain();
    }

    String problem() {
        return files.problem();
    }

    TlsFiles.Loaded loaded() {
        return files.loaded();
    }

    /** Connects this node with itself in memory. */
    private void requireConnection(String node) throws SSLException {
        SSLEngine server = accepting().newEngine(
                org.apache.ratis.thirdparty.io.netty.buffer.UnpooledByteBufAllocator.DEFAULT);
        SSLEngine client = null;
        try {
            client = connecting.newEngine(io.grpc.netty.shaded.io.netty.buffer.UnpooledByteBufAllocator.DEFAULT, node, 1);
            client.setUseClientMode(true);
            Handshake.require(client, server, true);
        } finally {
            org.apache.ratis.thirdparty.io.netty.util.ReferenceCountUtil.release(server);
            io.grpc.netty.shaded.io.netty.util.ReferenceCountUtil.release(client);
        }
    }

    /** What Ratis needs for its connections to other nodes. */
    GrpcTlsConfig ofRatis() {
        return new GrpcTlsConfig(files.keys(), trust, true);
    }

    /** For the connections that HisarDB opens itself. */
    io.grpc.netty.shaded.io.netty.handler.ssl.SslContext connecting() {
        return connecting;
    }

    /**
     * For the peer endpoint. A resumed session is not checked again, so that an old key would get in after its CA was
     * removed. So there are no tickets, and no TLS 1.2, which can resume without them.
     */
    SslContext accepting() throws SSLException {
        var context = GrpcSslContexts.configure(SslContextBuilder.forServer(files.keys()).trustManager(trust)
                .clientAuth(ClientAuth.REQUIRE), SslProvider.OPENSSL).protocols("TLSv1.3").build();
        return new DelegatingSslContext(context) {
            @Override
            protected void initEngine(SSLEngine engine) {
                // Netty has only a property of the whole process for this, which counts only before its classes are used.
                long ssl = ((ReferenceCountedOpenSslEngine) engine).sslPointer();
                if (ssl == 0) {
                    throw new IllegalStateException("The connection has ended");
                }
                SSL.setOptions(ssl, SSL.SSL_OP_NO_TICKET);
            }
        };
    }

    /** Believes nodes only. */
    private static final class Trust extends X509ExtendedTrustManager {
        private final TlsFiles files;
        private final AtomicReference<TlsFiles> clients;

        Trust(TlsFiles files, AtomicReference<TlsFiles> clients) {
            this.files = files;
            this.clients = clients;
        }

        /**
         * A CA of the clients can be under one of the nodes through others that are in no file. Then only the caller shows
         * them, and with them the CA of the clients.
         */
        private void requireNoClientCa(X509Certificate[] chain) throws CertificateException {
            var ofClients = clients.get();
            if (ofClients == null) {
                return;
            }
            for (var authority : ofClients.loaded().authorities) {
                for (var each : chain) {
                    if (each.getPublicKey().equals(authority.getPublicKey())) {
                        throw new CertificateException("A CA of the clients has signed for this node: "
                                + authority.getSubjectX500Principal());
                    }
                }
            }
        }

        /** What the JDK does not ask for. It accepts a certificate that states no usage for every one. */
        private void requireNode(X509Certificate[] chain) throws CertificateException {
            var certificate = chain[0];
            var usages = certificate.getExtendedKeyUsage();
            if (usages == null || !usages.contains(Certificates.FOR_SERVERS) || !usages.contains(Certificates.FOR_CLIENTS)) {
                throw new CertificateException("The certificate must state that it is for servers and for clients");
            }
            if (certificate.getBasicConstraints() >= 0) {
                throw new CertificateException("The certificate is one of a CA");
            }
            for (var each : chain) {
                Certificates.requireSize(each);
            }
            requireNoClientCa(chain);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            files.loaded().chains().checkClientTrusted(chain, type, engine);
            requireNode(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            files.loaded().chains().checkServerTrusted(chain, type, engine);
            requireNode(chain);
            Certificates.requireName(chain[0], engine.getPeerHost());
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
            files.loaded().chains().checkClientTrusted(chain, type);
            requireNode(chain);
        }

        /** Only for the certificate of this node: nothing says who was called. */
        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
            files.loaded().chains().checkServerTrusted(chain, type);
            requireNode(chain);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, Socket socket) throws CertificateException {
            throw new CertificateException("Connections of nodes have no socket here");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, Socket socket) throws CertificateException {
            throw new CertificateException("Connections of nodes have no socket here");
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            // The server would send them to those that connect, but only as they were at the start.
            return new X509Certificate[0];
        }
    }
}
