package io.github.hisardb.tls;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateFactory;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.regex.Pattern;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;

/**
 * A certificate, its key and a file of CAs, which can change while the process runs (ADR 0015 decision 3). gRPC makes its
 * TLS settings once, so these ask {@link #keys} and {@link #loaded} at every new connection for what counts now.
 */
public final class TlsFiles {
    static final int MAX_FILE_BYTES = 1 << 20;
    private static final Pattern KEY = Pattern.compile(
            "-----BEGIN PRIVATE KEY-----\\s+([A-Za-z0-9+/=\\s]+)-----END PRIVATE KEY-----");

    /** Decides whether files can be used. It gets them as if they were in use already. */
    @FunctionalInterface
    public interface Check {
        void accept(TlsFiles fresh) throws GeneralSecurityException, SSLException;
    }

    /** What the files said when they were last usable. */
    public static final class Loaded {
        /** Counts from 1. */
        final long version;
        /** The own certificate, followed by those between it and its CA. Not to be changed. */
        public final X509Certificate[] chain;
        public final List<X509Certificate> authorities;
        /**
         * From when on nobody believes the certificate any more. If its CA is not in the file, that one may end before.
         */
        public final Instant ends;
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
            return "hisardb-" + version;
        }

        /** What the JDK checks: signatures, dates and usages up to one of the CAs that are valid now. */
        public X509ExtendedTrustManager chains() throws CertificateException {
            var valid = authorities.stream().filter(Loaded::isValidNow).toList();
            if (valid.isEmpty()) {
                throw new CertificateException("No CA in the file is valid now");
            }
            var chains = last;
            if (chains == null || !chains.authorities().equals(valid)) {
                try {
                    chains = new Chains(valid, Certificates.checks(valid));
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

        /** The latest of the ends of all paths to a CA in the file, or the first end in the chain if there is none. */
        private static Instant end(X509Certificate[] chain, List<X509Certificate> authorities) {
            Date latest = null;
            for (var authority : authorities) {
                var path = Certificates.path(chain, List.of(authority), Instant.now());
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
            return (latest == null ? Arrays.stream(chain).map(X509Certificate::getNotAfter).min(Date::compareTo).orElseThrow()
                    : latest).toInstant();
        }
    }

    private final String node;
    private final Path certificate;
    private final Path key;
    private final Path ca;
    private final Check check;
    private final Keys keys = new Keys();
    private volatile Loaded now;
    /** A handshake may have begun with it. */
    private volatile Loaded before;
    private volatile String problem;

    private TlsFiles(String node, Path certificate, Path key, Path ca, Check check, Loaded now) {
        this.node = node;
        this.certificate = certificate;
        this.key = key;
        this.ca = ca;
        this.check = check;
        this.now = now;
    }

    /**
     * Reads PEM files.
     *
     * @param node the ID that has to be in the certificate, or null if it is not the one of a node
     * @param certificate followed by those between it and its CA
     * @param key in PKCS #8, not encrypted
     * @param ca the CAs of the other side, of which one is enough
     * @throws InvalidTls if they cannot be used, or {@code check} throws
     */
    public static TlsFiles read(String node, Path certificate, Path key, Path ca, Check check) throws InvalidTls {
        return new TlsFiles(node, certificate, key, ca, check, load(node, certificate, key, ca, check, null));
    }

    /**
     * Reads the files again. Returns whether they have changed and are used from now on by every new connection. If they
     * cannot be used, nothing changes and {@link #problem} says why.
     */
    public boolean readAgain() {
        // One lock for all: the files of nodes and of clients are checked against each other, and both can change at once.
        synchronized (TlsFiles.class) {
            try {
                var current = now;
                var fresh = load(node, certificate, key, ca, check, current);
                problem = null;
                if (fresh == null) {
                    return false;
                }
                before = current;
                now = fresh;
                return true;
            } catch (InvalidTls unusable) {
                problem = unusable.getMessage();
                return false;
            }
        }
    }

    /** Why the files as they are now were not loaded, or null. */
    public String problem() {
        return problem;
    }

    /** What new connections use. */
    public Loaded loaded() {
        return now;
    }

    /** Gives TLS the certificate and the key that count when it asks. */
    public X509ExtendedKeyManager keys() {
        return keys;
    }

    /** Returns null if the files are those of {@code before}. */
    private static Loaded load(String node, Path certificate, Path key, Path ca, Check check, Loaded before)
            throws InvalidTls {
        if (node != null && !Certificates.canName(node)) {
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
                Certificates.requireSize(authority);
            } catch (CertificateException weak) {
                throw new InvalidTls("The CA file " + ca + ": " + weak.getMessage());
            }
        }
        try {
            if (node != null && !Certificates.names(chain[0]).contains(node)) {
                throw new InvalidTls("The certificate " + certificate + " is for " + Certificates.names(chain[0])
                        + " and not for the node " + node);
            }
            var fresh = new Loaded(before == null ? 1 : before.version + 1, chain, key(key, keyText, chain[0]), authorities,
                    digest);
            check.accept(new TlsFiles(node, certificate, key, ca, check, fresh));
            return fresh;
        } catch (InvalidTls refused) {
            throw refused;
        } catch (GeneralSecurityException | SSLException unusable) {
            throw new InvalidTls("TLS cannot use the certificate " + certificate + " and the CA file " + ca + ": " + unusable);
        }
    }

    /** For messages. */
    public Path certificate() {
        return certificate;
    }

    /** For messages. */
    public Path ca() {
        return ca;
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

    /** Hands out what is in use, and what was before for handshakes that have begun with it. */
    private final class Keys extends X509ExtendedKeyManager {
        /** The certificate and the key are asked for one after the other, and must belong together. */
        private Loaded of(String alias) {
            var current = now;
            var last = before;
            return current.alias().equals(alias) ? current : last != null && last.alias().equals(alias) ? last : null;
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
            var current = now;
            String algorithm = current.key.getAlgorithm();
            return types == null || Arrays.stream(types).anyMatch(type -> type.startsWith(algorithm)) ? current.alias()
                    : null;
        }

        @Override
        public String[] getClientAliases(String type, Principal[] issuers) {
            return new String[] {now.alias()};
        }

        @Override
        public String[] getServerAliases(String type, Principal[] issuers) {
            return new String[] {now.alias()};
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
}
