package io.github.hisardb.client;

import io.github.hisardb.tls.Certificates;
import io.github.hisardb.tls.InvalidTls;
import io.github.hisardb.tls.TlsFiles;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSslSessionContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import java.net.Socket;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.X509ExtendedTrustManager;

/**
 * How a client proves to the nodes who it is, and which nodes it believes (ADR 0015 decision 4). It believes a node only
 * if all of this holds, so that nobody passes as a node with a certificate that was made for a client:
 *
 * <ul>
 * <li>the certificate is for exactly the ID of the node that was called, and a wildcard counts for nothing;
 * <li>it states that it is for servers and does not state that it is for clients or for anything;
 * <li>it cannot sign others, and a CA in the file of this client has signed it. CAs that the other side sends do not count.
 * </ul>
 */
public final class NodeTls {
    private final TlsFiles files;
    private final SslContext context;

    private NodeTls(TlsFiles files) throws SSLException {
        this.files = files;
        this.context = GrpcSslContexts.forClient().keyManager(files.keys()).trustManager(new Trust(files))
                .protocols("TLSv1.3").build();
        // A resumed session is not checked again. A server with a stolen key would go on after its CA is gone.
        if (!(context.sessionContext() instanceof OpenSslSessionContext sessions)) {
            throw new SSLException("OpenSSL is needed, and gRPC has none for this platform");
        }
        sessions.setSessionCacheEnabled(false);
    }

    /**
     * Reads PEM files. An open {@link HisarDbClient} reads them again when they change.
     *
     * @param certificate the one of the client, only for clients, followed by those between it and its CA
     * @param key in PKCS #8, not encrypted
     * @param nodeCas the CAs that sign the certificates of the nodes themselves, also one that has a CA above it
     * @throws GeneralSecurityException if the nodes would refuse the client whatever CA they trust, or it could believe no node
     */
    public static NodeTls read(Path certificate, Path key, Path nodeCas) throws GeneralSecurityException {
        var files = TlsFiles.read(null, certificate, key, nodeCas, NodeTls::check);
        try {
            return new NodeTls(files);
        } catch (SSLException unusable) {
            throw new InvalidTls("TLS cannot use the certificate " + certificate + ": " + unusable);
        }
    }

    private static void check(TlsFiles files) throws InvalidTls {
        var loaded = files.loaded();
        try {
            Certificates.requireOnly(loaded.chain[0], Certificates.FOR_CLIENTS);
            Certificates.requireChain(loaded.chain);
        } catch (CertificateException refused) {
            throw new InvalidTls("A node would refuse the certificate " + files.certificate() + ": " + refused.getMessage());
        }
        try {
            for (var authority : loaded.authorities) {
                Certificates.requireKey(authority);
            }
            loaded.chains();
        } catch (CertificateException unusable) {
            throw new InvalidTls("The CA file " + files.ca() + ": " + unusable.getMessage());
        }
    }

    TlsFiles files() {
        return files;
    }

    SslContext context() {
        return context;
    }

    /** Believes nodes only. */
    private static final class Trust extends X509ExtendedTrustManager {
        private final TlsFiles files;

        Trust(TlsFiles files) {
            this.files = files;
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            var node = chain[0];
            // Without the rest of the chain, so that only a CA in the file can have signed it.
            files.loaded().chains().checkServerTrusted(new X509Certificate[] {node}, type, engine);
            Certificates.requireOnly(node, Certificates.FOR_SERVERS);
            Certificates.requireSize(node);
            Certificates.requireName(node, engine.getPeerHost());
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            throw new CertificateException("Only nodes are called");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
            throw new CertificateException("Nothing says which node was called");
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
            throw new CertificateException("Only nodes are called");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, Socket socket) throws CertificateException {
            throw new CertificateException("Nothing says which node was called");
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, Socket socket) throws CertificateException {
            throw new CertificateException("Only nodes are called");
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}
