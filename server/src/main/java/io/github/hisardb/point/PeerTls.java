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
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.CertPathBuilder;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateFactory;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.CertificateParsingException;
import java.security.cert.CollectionCertStoreParameters;
import java.security.cert.PKIXBuilderParameters;
import java.security.cert.PKIXCertPathBuilderResult;
import java.security.cert.TrustAnchor;
import java.security.cert.X509CertSelector;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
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
 *
 * <p>The files can change while the node runs (decision 3). Ratis makes its TLS settings once, so they ask here at every
 * new connection for what counts now.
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

    /** What the files said when they were last usable. */
    static final class Loaded {
        /** Counts from 1. */
        final long version;
        final X509Certificate[] chain;
        final List<X509Certificate> authorities;
        /** From when on nobody believes this node any more. */
        final Instant ends;
        private final PrivateKey key;
        private final byte[] digest;
        private volatile Chains last;

        /** The JDK does not look at the dates of a CA that it is given. So it gets only those that are valid now. */
        private record Chains(List<X509Certificate> authorities, X509ExtendedTrustManager checks) {}

        private Loaded(long version, X509Certificate[] chain, PrivateKey key, List<X509Certificate> authorities,
                byte[] digest) {
            this.version = version;
            this.chain = chain;
            this.key = key;
            this.authorities = List.copyOf(authorities);
            this.digest = digest;
            this.ends = end(chain, authorities);
        }

        private String alias() {
            return "node-" + version;
        }

        private X509ExtendedTrustManager chains() throws CertificateException {
            var valid = authorities.stream().filter(Loaded::isValidNow).toList();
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

        /** The latest of the ends of all paths to a CA in the file. */
        private static Instant end(X509Certificate[] chain, List<X509Certificate> authorities) {
            Date latest = null;
            for (var authority : authorities) {
                var path = path(chain, List.of(authority), Instant.now());
                if (path == null) {
                    continue;
                }
                var end = authority.getNotAfter();
                for (var one : path.getCertPath().getCertificates()) {
                    var other = ((X509Certificate) one).getNotAfter();
                    end = other.before(end) ? other : end;
                }
                latest = latest == null || end.after(latest) ? end : latest;
            }
            return (latest == null ? chain[0].getNotAfter() : latest).toInstant();
        }
    }

    /** What new connections use. */
    private static final class Held {
        volatile Loaded now;
        /** A handshake may have begun with it. */
        volatile Loaded before;

        Held(Loaded now) {
            this.now = now;
        }
    }

    private final String node;
    private final Path certificate;
    private final Path key;
    private final Path ca;
    private final Held held;
    private final Own own;
    private final Trust trust;
    private final io.grpc.netty.shaded.io.netty.handler.ssl.SslContext connecting;
    /** Why the files as they are now were not loaded, or null. */
    private volatile String problem;

    private PeerTls(String node, Path certificate, Path key, Path ca, Loaded loaded) throws SSLException {
        this.node = node;
        this.certificate = certificate;
        this.key = key;
        this.ca = ca;
        this.held = new Held(loaded);
        this.own = new Own(held);
        this.trust = new Trust(held);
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
        return load(node, certificate, key, ca, null);
    }

    /**
     * Reads the files again. Returns whether they have changed and are used from now on by every new connection. If they
     * cannot be used, nothing changes and {@link #problem} says why.
     */
    synchronized boolean readAgain() {
        try {
            var now = held.now;
            var fresh = load(node, certificate, key, ca, now);
            problem = null;
            if (fresh == null) {
                return false;
            }
            held.before = now;
            held.now = fresh.held.now;
            return true;
        } catch (InvalidTls unusable) {
            problem = unusable.getMessage();
            return false;
        }
    }

    String problem() {
        return problem;
    }

    Loaded loaded() {
        return held.now;
    }

    /** Returns null if the files are those of {@code before}. */
    private static PeerTls load(String node, Path certificate, Path key, Path ca, Loaded before) throws InvalidTls {
        if (!canName(node)) {
            throw new InvalidTls("The node ID '" + node + "' cannot be in a certificate. It needs lower-case letters, digits"
                    + " and hyphens, at most 63, and not digits alone");
        }
        // Each file is read once, so that what is checked is what is used.
        String certificateText = text(certificate, "The certificate");
        String keyText = text(key, "The key");
        String caText = text(ca, "The CA file");
        byte[] digest = digest(certificateText, keyText, caText);
        if (before != null && MessageDigest.isEqual(digest, before.digest)) {
            return null;
        }
        var chain = certificates(certificate, certificateText, "The certificate").toArray(X509Certificate[]::new);
        var authorities = certificates(ca, caText, "The CA file");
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
            if (!names(chain[0]).contains(node)) {
                throw new InvalidTls("The certificate " + certificate + " is for " + names(chain[0]) + " and not for the node "
                        + node);
            }
            var secret = key(key, keyText, chain[0]);
            var tls = new PeerTls(node, certificate, key, ca,
                    new Loaded(before == null ? 1 : before.version + 1, chain, secret, authorities, digest));
            try {
                tls.trust.checkServerTrusted(chain, "UNKNOWN");
                tls.trust.checkClientTrusted(chain, chain[0].getPublicKey().getAlgorithm());
            } catch (CertificateException refused) {
                throw new InvalidTls("Other nodes with the CA file " + ca + " would refuse the certificate " + certificate
                        + ": " + refused.getMessage());
            }
            if (path(chain, authorities, Instant.now()) == null) {
                throw new InvalidTls("The certificate " + certificate + " has no path to a CA in the file " + ca);
            }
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

    private static byte[] digest(String... texts) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (String text : texts) {
                digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(text.length()).flip());
                digest.update(text.getBytes(StandardCharsets.ISO_8859_1));
            }
            return digest.digest();
        } catch (GeneralSecurityException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /**
     * The path from a certificate to one of the authorities, or null. It has to be valid at {@code at}, but for the dates of
     * the authority.
     */
    static PKIXCertPathBuilderResult path(X509Certificate[] chain, Collection<X509Certificate> authorities, Instant at) {
        if (chain.length == 0 || authorities.isEmpty()) {
            return null;
        }
        try {
            var wanted = new X509CertSelector();
            wanted.setCertificate(chain[0]);
            var parameters = new PKIXBuilderParameters(authorities.stream().map(authority -> new TrustAnchor(authority, null))
                    .collect(Collectors.toSet()), wanted);
            parameters.setRevocationEnabled(false);
            // TLS has no limit either.
            parameters.setMaxPathLength(-1);
            parameters.setDate(Date.from(at));
            parameters.addCertStore(CertStore.getInstance("Collection",
                    new CollectionCertStoreParameters(Arrays.asList(chain))));
            return (PKIXCertPathBuilderResult) CertPathBuilder.getInstance("PKIX").build(parameters);
        } catch (CertPathBuilderException none) {
            return null;
        } catch (GeneralSecurityException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static List<X509Certificate> certificates(Path file, String text, String what) throws InvalidTls {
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
    private static PrivateKey key(Path file, String text, X509Certificate certificate) throws InvalidTls {
        var found = KEY.matcher(text);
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
        private final Held held;

        Own(Held held) {
            this.held = held;
        }

        /** The certificate and the key are asked for one after the other, and must belong together. */
        private Loaded of(String alias) {
            var now = held.now;
            var before = held.before;
            return now.alias().equals(alias) ? now : before != null && before.alias().equals(alias) ? before : null;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            var loaded = of(alias);
            return loaded == null ? null : loaded.chain.clone();
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            var loaded = of(alias);
            return loaded == null ? null : loaded.key;
        }

        private String alias(String... types) {
            var now = held.now;
            String algorithm = now.key.getAlgorithm();
            return types == null || Arrays.stream(types).anyMatch(type -> type.startsWith(algorithm)) ? now.alias() : null;
        }

        @Override
        public String[] getClientAliases(String type, Principal[] issuers) {
            return new String[] {held.now.alias()};
        }

        @Override
        public String[] getServerAliases(String type, Principal[] issuers) {
            return new String[] {held.now.alias()};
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
        private final Held held;

        Trust(Held held) {
            this.held = held;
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
            held.now.chains().checkClientTrusted(chain, type, engine);
            requireNode(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type, SSLEngine engine) throws CertificateException {
            held.now.chains().checkServerTrusted(chain, type, engine);
            requireNode(chain);
            requireName(chain[0], engine.getPeerHost());
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
            held.now.chains().checkClientTrusted(chain, type);
            requireNode(chain);
        }

        /** Only for the certificate of this node: nothing says who was called. */
        @Override
        public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
            held.now.chains().checkServerTrusted(chain, type);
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
