package io.github.hisardb.tls;

import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertPathBuilder;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertStore;
import java.security.cert.CertificateException;
import java.security.cert.CertificateParsingException;
import java.security.cert.CollectionCertStoreParameters;
import java.security.cert.PKIXBuilderParameters;
import java.security.cert.PKIXCertPathBuilderResult;
import java.security.cert.TrustAnchor;
import java.security.cert.X509CertSelector;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;

/** What certificates say, and the rules of HisarDB that the JDK does not check by itself (ADR 0015 decisions 2 to 4). */
public final class Certificates {
    /** The usages of a certificate, as object identifiers. */
    public static final String FOR_SERVERS = "1.3.6.1.5.5.7.3.1";
    public static final String FOR_CLIENTS = "1.3.6.1.5.5.7.3.2";
    private static final String FOR_ANYTHING = "2.5.29.37.0";
    /**
     * A label of DNS, so that it can stand in a certificate and TLS can ask for it. The JDK takes digits alone for an IPv4
     * address and would look for that in the certificate.
     */
    private static final Pattern NAME = Pattern.compile("(?![0-9]+$)[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?");
    private static final int DNS_NAME = 2;
    private static final int SIGNS_CERTIFICATES = 5;
    private static final int MIN_RSA_BITS = 2_048;
    private static final Set<Integer> EC_BITS = Set.of(256, 384);

    private Certificates() {}

    /** Whether a node with this ID can have a certificate. */
    public static boolean canName(String node) {
        return NAME.matcher(node).matches();
    }

    /** The nodes that a certificate is for. */
    public static Set<String> names(X509Certificate certificate) throws CertificateParsingException {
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
    public static Set<String> names(SSLSession session) {
        try {
            return session != null && session.getPeerCertificates()[0] instanceof X509Certificate certificate
                    ? names(certificate) : Set.of();
        } catch (SSLPeerUnverifiedException | CertificateParsingException unproven) {
            return Set.of();
        }
    }

    /** Compares the names exactly. A wildcard counts for nothing, although gRPC and the JDK accept one. */
    public static void requireName(X509Certificate certificate, String node) throws CertificateException {
        if (node == null || !names(certificate).contains(node)) {
            throw new CertificateException("The certificate is for " + names(certificate) + " and not for the node " + node);
        }
    }

    public static void requireSize(X509Certificate certificate) throws CertificateException {
        if (certificate.getPublicKey() instanceof RSAPublicKey rsa && rsa.getModulus().bitLength() < MIN_RSA_BITS) {
            throw new CertificateException("The RSA key of " + certificate.getSubjectX500Principal() + " must have at least "
                    + MIN_RSA_BITS + " bits");
        }
    }

    /** Connections work only with these keys, although the JDK accepts more. */
    public static void requireKey(X509Certificate certificate) throws CertificateException {
        requireSize(certificate);
        var key = certificate.getPublicKey();
        if (!(key instanceof RSAPublicKey) && !(key instanceof ECPublicKey ec
                && EC_BITS.contains(ec.getParams().getCurve().getField().getFieldSize()))) {
            throw new CertificateException("The key of " + certificate.getSubjectX500Principal() + " must be EC with P-256 or"
                    + " P-384, or RSA");
        }
    }

    /**
     * No certificate is good for both sides at the endpoint for clients (decision 4). The JDK accepts one that states no
     * usage for every one.
     */
    public static void requireOnly(X509Certificate certificate, String usage) throws CertificateException {
        String other = usage.equals(FOR_SERVERS) ? FOR_CLIENTS : FOR_SERVERS;
        var usages = certificate.getExtendedKeyUsage();
        if (usages == null || !usages.contains(usage) || usages.contains(other) || usages.contains(FOR_ANYTHING)) {
            throw new CertificateException("The certificate must state that it is for " + (usage.equals(FOR_SERVERS)
                    ? "servers, and not for clients" : "clients, and not for servers"));
        }
        boolean[] key = certificate.getKeyUsage();
        if (certificate.getBasicConstraints() >= 0 || key != null && key[SIGNS_CERTIFICATES]) {
            throw new CertificateException("The certificate may sign others");
        }
    }

    /** Each certificate has to be valid now and signed by the one after it. The CA of the last one is not known here. */
    public static void requireChain(X509Certificate... chain) throws CertificateException {
        for (int i = 0; i < chain.length; i++) {
            requireKey(chain[i]);
            chain[i].checkValidity();
            if (i > 0 && (chain[i].getBasicConstraints() < 0 || !isSignedBy(chain[i - 1], chain[i]))) {
                throw new CertificateException(chain[i - 1].getSubjectX500Principal() + " is not signed by the next one in the"
                        + " file, " + chain[i].getSubjectX500Principal());
            }
        }
    }

    /**
     * A CA of the nodes must not lead to one of the clients, nor the other way round, or one side could make certificates
     * for the other. Dates do not count, because one that is not valid yet would count later.
     */
    public static void requireApart(TlsFiles.Loaded nodes, TlsFiles.Loaded clients) throws CertificateException {
        var ofNodes = new ArrayList<>(nodes.authorities);
        ofNodes.addAll(Arrays.asList(nodes.chain).subList(1, nodes.chain.length));
        var ofClients = clients.authorities;
        var all = new ArrayList<>(ofNodes);
        all.addAll(ofClients);
        for (var node : ofNodes) {
            for (var client : ofClients) {
                if (node.getPublicKey().equals(client.getPublicKey()) || leadsTo(node, client, all)
                        || leadsTo(client, node, all)) {
                    throw new CertificateException("The CA of the clients " + client.getSubjectX500Principal()
                            + " is not separate from the CA of the nodes " + node.getSubjectX500Principal()
                            + ". One of them is the other or signs for it");
                }
            }
        }
    }

    private static boolean leadsTo(X509Certificate from, X509Certificate to, List<X509Certificate> all) {
        var reached = new ArrayList<>(List.of(from));
        for (int i = 0; i < reached.size(); i++) {
            for (var next : all) {
                if (!reached.contains(next) && isSignedBy(reached.get(i), next)) {
                    reached.add(next);
                }
            }
        }
        return reached.contains(to);
    }

    private static boolean isSignedBy(X509Certificate certificate, X509Certificate by) {
        try {
            certificate.verify(by.getPublicKey());
            return true;
        } catch (GeneralSecurityException other) {
            return false;
        }
    }

    /**
     * The path from a certificate to one of the authorities, or null. It has to be valid at {@code at}, but for the dates of
     * the authority.
     */
    public static PKIXCertPathBuilderResult path(X509Certificate[] chain, Collection<X509Certificate> authorities,
            Instant at) {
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

    static X509ExtendedTrustManager checks(List<X509Certificate> authorities) throws GeneralSecurityException {
        var store = KeyStore.getInstance(KeyStore.getDefaultType());
        try {
            store.load(null, null);
        } catch (java.io.IOException impossible) {
            throw new GeneralSecurityException(impossible);
        }
        for (int i = 0; i < authorities.size(); i++) {
            store.setCertificateEntry("ca-" + i, authorities.get(i));
        }
        var factory = TrustManagerFactory.getInstance("PKIX");
        factory.init(store);
        return (X509ExtendedTrustManager) factory.getTrustManagers()[0];
    }
}
