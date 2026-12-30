package io.github.hisardb.point;

import io.github.hisardb.tls.Certificates;
import io.github.hisardb.tls.Handshake;
import io.github.hisardb.tls.InvalidTls;
import io.github.hisardb.tls.TlsFiles;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.buffer.UnpooledByteBufAllocator;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.DelegatingSslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.ReferenceCountedOpenSslEngine;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslProvider;
import io.grpc.netty.shaded.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.grpc.netty.shaded.io.netty.internal.tcnative.SSL;
import io.grpc.netty.shaded.io.netty.util.ReferenceCountUtil;
import java.net.Socket;
import java.nio.file.Path;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.X509ExtendedTrustManager;

/**
 * How a node proves to clients who it is, and which clients it believes (ADR 0015 decision 4). No certificate is good for
 * both sides, so that nobody can pass as a node with one that was made for a client.
 */
public final class ClientTls {
    private final TlsFiles files;

    private ClientTls(TlsFiles files) {
        this.files = files;
    }

    /**
     * Reads PEM files and checks them.
     *
     * @param certificate the one of the node, only for servers, followed by those between it and its CA. Clients know that CA
     * @param key in PKCS #8, not encrypted
     * @param ca the CAs of the clients, of which one is enough
     * @param peers what the node uses towards other nodes, or null. The CAs of both have to stay separate from now on
     * @throws InvalidTls if a client that follows the rules would refuse the node, or the node could believe a wrong one
     */
    public static ClientTls read(String node, Path certificate, Path key, Path ca, PeerTls peers) throws InvalidTls {
        var files = TlsFiles.read(node, certificate, key, ca, fresh -> new ClientTls(fresh).check(peers));
        if (peers != null) {
            peers.keepApartFrom(files);
        }
        return new ClientTls(files);
    }

    private void check(PeerTls peers) throws InvalidTls {
        var loaded = files.loaded();
        try {
            Certificates.requireOnly(loaded.chain[0], Certificates.FOR_SERVERS);
            Certificates.requireChain(loaded.chain);
        } catch (CertificateException refused) {
            throw new InvalidTls("Clients would refuse the certificate " + files.certificate() + ": " + refused.getMessage());
        }
        try {
            for (var authority : loaded.authorities) {
                Certificates.requireKey(authority);
            }
            loaded.chains();
        } catch (CertificateException unusable) {
            throw new InvalidTls("The CA file " + files.ca() + ": " + unusable.getMessage());
        }
        if (peers != null) {
            PeerTls.requireApart(peers.loaded(), loaded);
        }
        try {
            requireConnection();
        } catch (SSLException | RuntimeException refused) {
            Throwable reason = refused;
            while (reason.getCause() != null) {
                reason = reason.getCause();
            }
            throw new InvalidTls("No client can connect to a node with the certificate " + files.certificate() + ": "
                    + reason.getMessage());
        }
    }

    /** Connects a client in memory that shows nothing. It is refused, but only after it has taken what the node shows. */
    private void requireConnection() throws SSLException {
        SSLEngine server = accepting().newEngine(UnpooledByteBufAllocator.DEFAULT);
        SSLEngine client = null;
        try {
            client = GrpcSslContexts.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE).protocols("TLSv1.3")
                    .build().newEngine(UnpooledByteBufAllocator.DEFAULT, "node", 1);
            Handshake.require(client, server, false);
        } finally {
            ReferenceCountUtil.release(server);
            ReferenceCountUtil.release(client);
        }
    }

    TlsFiles files() {
        return files;
    }

    /** For the client endpoint. As at the peer endpoint, a session cannot be resumed: {@link PeerTls#accepting}. */
    SslContext accepting() throws SSLException {
        var context = GrpcSslContexts.configure(SslContextBuilder.forServer(files.keys()).trustManager(new Trust(files))
                .clientAuth(ClientAuth.REQUIRE), SslProvider.OPENSSL).protocols("TLSv1.3").build();
        return new DelegatingSslContext(context) {
            @Override
            protected void initEngine(SSLEngine engine) {
                long ssl = ((ReferenceCountedOpenSslEngine) engine).sslPointer();
                if (ssl == 0) {
                    throw new IllegalStateException("The connection has ended");
                }
                SSL.setOptions(ssl, SSL.SSL_OP_NO_TICKET);
            }
        };
    }

    /** Believes clients only. */
    private static final class Trust extends X509ExtendedTrustManager {
        private final TlsFiles files;

        Trust(TlsFiles files) {
            this.files = files;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            files.loaded().chains().checkClientTrusted(chain, type, engine);
            Certificates.requireOnly(chain[0], Certificates.FOR_CLIENTS);
            for (var each : chain) {
                Certificates.requireSize(each);
            }
            // Netty forgets what the session held before the handshake.
            engine.getSession().putValue(ClientIdentity.ENGINE, engine);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            throw new CertificateException("Only clients connect here");
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
            throw new CertificateException("Nothing says which connection it is");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
            throw new CertificateException("Only clients connect here");
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, Socket socket) throws CertificateException {
            throw new CertificateException("Connections of clients have no socket here");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, Socket socket) throws CertificateException {
            throw new CertificateException("Only clients connect here");
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            // The server would send them to those that connect, but only as they were at the start.
            return new X509Certificate[0];
        }
    }
}
