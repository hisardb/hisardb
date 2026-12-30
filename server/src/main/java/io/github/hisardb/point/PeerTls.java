package io.github.hisardb.point;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateFactory;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedKeyManager;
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
    private static final int MAX_FILE_BYTES = 1 << 20;
    /**
     * A label of DNS, so that it can stand in a certificate and TLS can ask for it. The JDK takes digits alone for an IPv4
     * address and would look for that in the certificate.
     */
    private static final Pattern NAME = Pattern.compile("(?![0-9]+$)[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?");
    private static final Pattern KEY = Pattern.compile(
            "-----BEGIN PRIVATE KEY-----\\s+([A-Za-z0-9+/=\\s]+)-----END PRIVATE KEY-----");
    private static final String FOR_SERVERS = "1.3.6.1.5.5.7.3.1";
    private static final String FOR_CLIENTS = "1.3.6.1.5.5.7.3.2";
    private static final int DNS_NAME = 2;
    private static final int MIN_RSA_BITS = 2_048;
    /** More than two certificate files at their limit need. */
    private static final int MAX_HANDSHAKE_BYTES = 4 * MAX_FILE_BYTES;
    private static final int MAX_HANDSHAKE_STEPS = 1_000;

    /** The files do not let a node take part. That says nothing about the disk with the data. */
    public static final class InvalidTls extends GeneralSecurityException {
        InvalidTls(String message) {
            super(message);
        }
    }

    private final Own own;
    private final Trust trust;
    private final io.grpc.netty.shaded.io.netty.handler.ssl.SslContext connecting;

    private PeerTls(Own own, Trust trust) throws SSLException {
        this.own = own;
        this.trust = trust;
        this.connecting = io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient().keyManager(own)
                .trustManager(trust).protocols("TLSv1.3").build();
    }

    /** Whether a node with this ID can have a certificate. */
    public static boolean canName(String node) {
        return NAME.matcher(node).matches();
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
        if (!canName(node)) {
            throw new InvalidTls("The node ID '" + node + "' cannot be in a certificate. It needs lower-case letters, digits"
                    + " and hyphens, at most 63, and not digits alone");
        }
        var chain = certificates(certificate, "The certificate").toArray(X509Certificate[]::new);
        var authorities = certificates(ca, "The CA file");
        for (var authority : authorities) {
            if (authority.getBasicConstraints() < 0) {
                throw new InvalidTls("The CA file " + ca + " has a certificate that is no CA: "
                        + authority.getSubjectX500Principal());
            }
            try {
                requireSize(authority);
            } catch (CertificateException weak) {
                throw new InvalidTls("The CA file " + ca + ": " + weak.getMessage());
            }
        }
        try {
            var trust = new Trust(authorities);
            if (!names(chain[0]).contains(node)) {
                throw new InvalidTls("The certificate " + certificate + " is for " + names(chain[0]) + " and not for the node "
                        + node);
            }
            var secret = key(key, chain[0]);
            try {
                trust.checkServerTrusted(chain, "UNKNOWN");
                trust.checkClientTrusted(chain, chain[0].getPublicKey().getAlgorithm());
            } catch (CertificateException refused) {
                throw new InvalidTls("Other nodes with the CA file " + ca + " would refuse the certificate " + certificate
                        + ": " + refused.getMessage());
            }
            var tls = new PeerTls(new Own(chain, secret), trust);
            try {
                tls.requireConnection(node);
            } catch (SSLException | RuntimeException refused) {
                Throwable reason = refused;
                while (reason.getCause() != null) {
                    reason = reason.getCause();
                }
                throw new InvalidTls("No connection works with the certificate " + certificate + " and the CA file " + ca
                        + ". The keys of both should be EC with P-256 or P-384, or RSA: " + reason.getMessage());
            }
            return tls;
        } catch (InvalidTls refused) {
            throw refused;
        } catch (GeneralSecurityException | SSLException unusable) {
            throw new InvalidTls("TLS cannot use the certificate " + certificate + " and the CA file " + ca + ": " + unusable);
        }
    }

    /**
     * Connects this node with itself in memory. The connections have rules of their own for keys and signatures, so that the
     * JDK can accept files with which each connection would fail, such as those of a CA with Ed25519.
     */
    private void requireConnection(String node) throws SSLException {
        SSLEngine server = accepting().newEngine(
                org.apache.ratis.thirdparty.io.netty.buffer.UnpooledByteBufAllocator.DEFAULT);
        SSLEngine client = null;
        try {
            client = connecting.newEngine(io.grpc.netty.shaded.io.netty.buffer.UnpooledByteBufAllocator.DEFAULT, node, 1);
            client.setUseClientMode(true);
            client.beginHandshake();
            server.beginHandshake();
            var toServer = ByteBuffer.allocate(MAX_HANDSHAKE_BYTES).flip();
            var toClient = ByteBuffer.allocate(MAX_HANDSHAKE_BYTES).flip();
            for (int step = 0; step < MAX_HANDSHAKE_STEPS; step++) {
                if (isDone(client) && isDone(server) && !toServer.hasRemaining() && !toClient.hasRemaining()) {
                    return;
                }
                advance(client, toClient, toServer);
                advance(server, toServer, toClient);
            }
            throw new SSLException("The handshake does not end");
        } finally {
            org.apache.ratis.thirdparty.io.netty.util.ReferenceCountUtil.release(server);
            io.grpc.netty.shaded.io.netty.util.ReferenceCountUtil.release(client);
        }
    }

    private static void requireSize(X509Certificate certificate) throws CertificateException {
        if (certificate.getPublicKey() instanceof RSAPublicKey rsa && rsa.getModulus().bitLength() < MIN_RSA_BITS) {
            throw new CertificateException("The RSA key of " + certificate.getSubjectX500Principal() + " must have at least "
                    + MIN_RSA_BITS + " bits");
        }
    }

    private static boolean isDone(SSLEngine engine) {
        return engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING;
    }

    /** Takes what has come, and adds what this side has to say. Both buffers are ready to be read. */
    private static void advance(SSLEngine engine, ByteBuffer in, ByteBuffer out) throws SSLException {
        for (Runnable task; (task = engine.getDelegatedTask()) != null; ) {
            task.run();
        }
        // Also with nothing new: after a task the engine goes on with what it had taken before.
        if (in.hasRemaining() || engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_UNWRAP) {
            engine.unwrap(in, ByteBuffer.allocate(MAX_HANDSHAKE_BYTES));
        }
        out.compact();
        try {
            if (engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                engine.wrap(ByteBuffer.allocate(0), out);
            }
        } finally {
            out.flip();
        }
    }

    private static String text(Path file, String what) throws InvalidTls {
        try (var in = Files.newInputStream(file)) {
            byte[] bytes = in.readNBytes(MAX_FILE_BYTES + 1);
            if (bytes.length > MAX_FILE_BYTES) {
                throw new InvalidTls(what + " " + file + " has more than " + MAX_FILE_BYTES + " bytes");
            }
            return new String(bytes, StandardCharsets.ISO_8859_1);
        } catch (IOException unreadable) {
            throw new InvalidTls(what + " " + file + " cannot be read: " + unreadable);
        }
    }

    private static List<X509Certificate> certificates(Path file, String what) throws InvalidTls {
        String text = text(file, what);
        try {
            var found = new ArrayList<X509Certificate>();
            for (Certificate one : CertificateFactory.getInstance("X.509").generateCertificates(
                    new ByteArrayInputStream(text.getBytes(StandardCharsets.ISO_8859_1)))) {
                found.add((X509Certificate) one);
            }
            if (found.isEmpty()) {
                throw new InvalidTls(what + " " + file + " has no certificate");
            }
            return found;
        } catch (CertificateException malformed) {
            throw new InvalidTls(what + " " + file + " has no certificate in PEM that can be read: " + malformed.getMessage());
        }
    }

    /** No message holds anything of the key. */
    private static PrivateKey key(Path file, X509Certificate certificate) throws InvalidTls {
        var found = KEY.matcher(text(file, "The key"));
        if (!found.find()) {
            throw new InvalidTls("The key " + file + " has no 'BEGIN PRIVATE KEY'. It must be in PKCS #8 and not encrypted");
        }
        String algorithm = certificate.getPublicKey().getAlgorithm();
        final PrivateKey key;
        try {
            key = KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(
                    Base64.getMimeDecoder().decode(found.group(1))));
        } catch (GeneralSecurityException | IllegalArgumentException malformed) {
            throw new InvalidTls("The key " + file + " is not one for the certificate, which needs " + algorithm);
        }
        try {
            byte[] sample = "hisardb".getBytes(StandardCharsets.UTF_8);
            var signature = Signature.getInstance(switch (algorithm) {
                case "RSA" -> "SHA256withRSA";
                case "EC" -> "SHA256withECDSA";
                default -> algorithm;
            });
            signature.initSign(key);
            signature.update(sample);
            byte[] signed = signature.sign();
            signature.initVerify(certificate.getPublicKey());
            signature.update(sample);
            if (signature.verify(signed)) {
                return key;
            }
        } catch (GeneralSecurityException unusable) {
            throw new InvalidTls("The key " + file + " cannot be used: " + unusable.getMessage());
        }
        throw new InvalidTls("The key " + file + " does not belong to the certificate");
    }

    /** The nodes that a certificate is for. */
    static Set<String> names(X509Certificate certificate) throws CertificateParsingException {
        var names = new TreeSet<String>();
        var all = certificate.getSubjectAlternativeNames();
        if (all != null) {
            for (var name : all) {
                if (name.getFirst().equals(DNS_NAME) && name.get(1) instanceof String text) {
                    names.add(text);
                }
            }
        }
        return names;
    }

    /** The nodes that the other side of a connection has proven to be. Empty if it has proven nothing. */
    static Set<String> names(SSLSession session) {
        try {
            return session != null && session.getPeerCertificates()[0] instanceof X509Certificate certificate
                    ? names(certificate) : Set.of();
        } catch (SSLPeerUnverifiedException | CertificateParsingException unproven) {
            return Set.of();
        }
    }

    /** What Ratis needs for its connections to other nodes. */
    GrpcTlsConfig ofRatis() {
        return new GrpcTlsConfig(own, trust, true);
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
        var context = GrpcSslContexts.configure(SslContextBuilder.forServer(own).trustManager(trust)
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

    /** The key of this node. */
    private static final class Own extends X509ExtendedKeyManager {
        private static final String ALIAS = "node";
        private final X509Certificate[] chain;
        private final PrivateKey key;

        Own(X509Certificate[] chain, PrivateKey key) {
            this.chain = chain;
            this.key = key;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            return ALIAS.equals(alias) ? chain.clone() : null;
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            return ALIAS.equals(alias) ? key : null;
        }

        private String alias(String... types) {
            String algorithm = key.getAlgorithm();
            return types == null || Arrays.stream(types).anyMatch(type -> type.startsWith(algorithm)) ? ALIAS : null;
        }

        @Override
        public String[] getClientAliases(String type, Principal[] issuers) {
            return new String[] {ALIAS};
        }

        @Override
        public String[] getServerAliases(String type, Principal[] issuers) {
            return new String[] {ALIAS};
        }

        @Override
        public String chooseClientAlias(String[] types, Principal[] issuers, Socket socket) {
            return alias(types);
        }

        @Override
        public String chooseServerAlias(String type, Principal[] issuers, Socket socket) {
            return alias(type);
        }

        @Override
        public String chooseEngineClientAlias(String[] types, Principal[] issuers, SSLEngine engine) {
            return alias(types);
        }

        @Override
        public String chooseEngineServerAlias(String type, Principal[] issuers, SSLEngine engine) {
            return alias(type);
        }
    }

    /** Believes nodes only. */
    private static final class Trust extends X509ExtendedTrustManager {
        /** The JDK does not look at the dates of a CA that it is given. So it gets only those that are valid now. */
        private record Chains(List<X509Certificate> authorities, X509ExtendedTrustManager checks) {}

        private final List<X509Certificate> authorities;
        private volatile Chains last;

        Trust(List<X509Certificate> authorities) {
            this.authorities = List.copyOf(authorities);
        }

        private X509ExtendedTrustManager chains() throws CertificateException {
            var valid = authorities.stream().filter(Trust::isValidNow).toList();
            if (valid.isEmpty()) {
                throw new CertificateException("No CA in the file is valid now");
            }
            var chains = last;
            if (chains == null || !chains.authorities().equals(valid)) {
                try {
                    chains = new Chains(valid, checks(valid));
                } catch (GeneralSecurityException unusable) {
                    throw new CertificateException("The CAs cannot be used: " + unusable.getMessage(), unusable);
                }
                last = chains;
            }
            return chains.checks();
        }

        private static boolean isValidNow(X509Certificate authority) {
            try {
                authority.checkValidity();
                return true;
            } catch (CertificateExpiredException | CertificateNotYetValidException other) {
                return false;
            }
        }

        private static X509ExtendedTrustManager checks(List<X509Certificate> authorities) throws GeneralSecurityException {
            var store = KeyStore.getInstance(KeyStore.getDefaultType());
            try {
                store.load(null, null);
            } catch (IOException impossible) {
                throw new GeneralSecurityException(impossible);
            }
            for (int i = 0; i < authorities.size(); i++) {
                store.setCertificateEntry("ca-" + i, authorities.get(i));
            }
            var factory = TrustManagerFactory.getInstance("PKIX");
            factory.init(store);
            return (X509ExtendedTrustManager) factory.getTrustManagers()[0];
        }

        /** What the JDK does not ask for. It accepts a certificate that states no usage for every one. */
        private static void requireNode(X509Certificate[] chain) throws CertificateException {
            var certificate = chain[0];
            var usages = certificate.getExtendedKeyUsage();
            if (usages == null || !usages.contains(FOR_SERVERS) || !usages.contains(FOR_CLIENTS)) {
                throw new CertificateException("The certificate must state that it is for servers and for clients");
            }
            if (certificate.getBasicConstraints() >= 0) {
                throw new CertificateException("The certificate is one of a CA");
            }
            for (var each : chain) {
                requireSize(each);
            }
        }

        /** gRPC has the names compared too, but accepts a wildcard. */
        private static void requireName(X509Certificate certificate, String node) throws CertificateException {
            if (node == null || !names(certificate).contains(node)) {
                throw new CertificateException("The certificate is for " + names(certificate) + " and not for the node " + node);
            }
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            chains().checkClientTrusted(chain, type, engine);
            requireNode(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            chains().checkServerTrusted(chain, type, engine);
            requireNode(chain);
            requireName(chain[0], engine.getPeerHost());
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
            chains().checkClientTrusted(chain, type);
            requireNode(chain);
        }

        /** Only for the certificate of this node: nothing says who was called. */
        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
            chains().checkServerTrusted(chain, type);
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
            return authorities.toArray(X509Certificate[]::new);
        }
    }
}
