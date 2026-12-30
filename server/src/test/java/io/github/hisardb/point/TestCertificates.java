package io.github.hisardb.point;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;

/** Makes certificates for tests, also wrong ones. The JDK can make none without a separate program. */
public final class TestCertificates {
    public static final String SERVERS = "1.3.6.1.5.5.7.3.1";
    public static final String CLIENTS = "1.3.6.1.5.5.7.3.2";
    private static final String ECDSA_SHA256 = "1.2.840.10045.4.3.2";
    private static final String RSA_SHA256 = "1.2.840.113549.1.1.11";
    private static final String ED25519 = "1.3.101.112";
    private static final String P256 = "EC secp256r1";
    private static final SecureRandom RANDOM = new SecureRandom();

    private TestCertificates() {}

    /** A certificate with its key, and those between it and its CA. */
    public record Issued(X509Certificate certificate, KeyPair keys, List<X509Certificate> path) {
        /** A certificate for {@code names} that this one signs. */
        public Request issue(String... names) {
            return new Request(this, List.of(names), List.of(SERVERS, CLIENTS), false, Instant.now().minusSeconds(3_600),
                    Instant.now().plus(Duration.ofDays(30)), P256);
        }

        /** Writes {@code <name>.crt} and {@code <name>.key}. */
        public Issued write(Path directory, String name) throws Exception {
            var chain = new ArrayList<>(List.of(certificate));
            chain.addAll(path);
            Files.writeString(directory.resolve(name + ".crt"), pem(chain.toArray(X509Certificate[]::new)));
            Files.writeString(directory.resolve(name + ".key"), pem("PRIVATE KEY", keys.getPrivate().getEncoded()));
            return this;
        }
    }

    /** What a certificate will say. {@code usages} may be null, and then it says nothing about them. */
    public record Request(Issued issuer, List<String> names, List<String> usages, boolean ca, Instant from, Instant until,
            String key) {
        public Request usages(String... usages) {
            return new Request(issuer, names, usages == null ? null : List.of(usages), ca, from, until,
                    key);
        }

        public Request asCa() {
            return new Request(issuer, names, usages, true, from, until, key);
        }

        public Request valid(Instant from, Instant until) {
            return new Request(issuer, names, usages, ca, from, until, key);
        }

        /** With a key such as {@code EC secp256r1}, {@code RSA 2048} or {@code Ed25519}. */
        public Request key(String key) {
            return new Request(issuer, names, usages, ca, from, until, key);
        }

        public Issued make() throws Exception {
            var keys = keys(key);
            var path = new ArrayList<X509Certificate>();
            // The one that signs itself is the CA, which the others have.
            if (!issuer.certificate().getIssuerX500Principal().equals(issuer.certificate().getSubjectX500Principal())) {
                path.add(issuer.certificate());
                path.addAll(issuer.path());
            }
            return new Issued(sign(issuer.certificate().getSubjectX500Principal().getEncoded(), issuer.keys(),
                    name("hisardb test " + Long.toHexString(RANDOM.nextLong())), keys, this), keys, List.copyOf(path));
        }
    }

    /** A CA that signs itself. */
    public static Issued ca() throws Exception {
        return ca(P256, Instant.now().plus(Duration.ofDays(30)));
    }

    public static Issued ca(String key, Instant until) throws Exception {
        var keys = keys(key);
        byte[] name = name("hisardb test CA " + Long.toHexString(RANDOM.nextLong()));
        return new Issued(sign(name, keys, name, keys, new Request(null, List.of(), null, true,
                Instant.now().minus(Duration.ofDays(400)), until, key)), keys, List.of());
    }

    public static String pem(X509Certificate... certificates) throws Exception {
        var text = new StringBuilder();
        for (var certificate : certificates) {
            text.append(pem("CERTIFICATE", certificate.getEncoded()));
        }
        return text.toString();
    }

    private static String pem(String type, byte[] der) {
        return "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der)
                + "\n-----END " + type + "-----\n";
    }

    private static KeyPair keys(String key) throws Exception {
        String[] kind = key.split(" ");
        var generator = KeyPairGenerator.getInstance(kind[0]);
        switch (kind[0]) {
            case "EC" -> generator.initialize(new ECGenParameterSpec(kind[1]));
            case "RSA" -> generator.initialize(Integer.parseInt(kind[1]));
            default -> { }
        }
        return generator.generateKeyPair();
    }

    private static X509Certificate sign(byte[] issuer, KeyPair issuerKeys, byte[] subject, KeyPair keys, Request says)
            throws Exception {
        var extensions = new ByteArrayOutputStream();
        extensions.write(extension("2.5.29.19", true, sequence(says.ca() ? der(0x01, new byte[] {(byte) 0xff})
                : new byte[0])));
        // A CA signs certificates, everything else signs handshakes.
        extensions.write(extension("2.5.29.15", true, says.ca() ? der(0x03, new byte[] {2, 0x04})
                : der(0x03, new byte[] {7, (byte) 0x80})));
        if (says.usages() != null) {
            extensions.write(extension("2.5.29.37", false, sequence(says.usages().stream().map(TestCertificates::oid)
                    .toArray(byte[][]::new))));
        }
        if (!says.names().isEmpty()) {
            extensions.write(extension("2.5.29.17", false, sequence(says.names().stream()
                    .map(name -> der(0x82, name.getBytes(StandardCharsets.US_ASCII))).toArray(byte[][]::new))));
        }
        String by = issuerKeys.getPrivate().getAlgorithm();
        byte[] algorithm = switch (by) {
            case "EC" -> sequence(oid(ECDSA_SHA256));
            case "RSA" -> sequence(oid(RSA_SHA256), der(0x05));
            default -> sequence(oid(ED25519));
        };
        byte[] body = sequence(der(0xa0, der(0x02, new byte[] {2})), der(0x02, new BigInteger(63, RANDOM).toByteArray()),
                algorithm, issuer, sequence(time(says.from()), time(says.until())), subject, keys.getPublic().getEncoded(),
                der(0xa3, sequence(extensions.toByteArray())));
        var signature = Signature.getInstance(by.equals("EC") ? "SHA256withECDSA" : by.equals("RSA") ? "SHA256withRSA"
                : "Ed25519");
        signature.initSign(issuerKeys.getPrivate());
        signature.update(body);
        byte[] signed = signature.sign();
        byte[] bits = new byte[signed.length + 1];
        System.arraycopy(signed, 0, bits, 1, signed.length);
        return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(
                sequence(body, algorithm, der(0x03, bits))));
    }

    private static byte[] extension(String oid, boolean critical, byte[] value) {
        return sequence(oid(oid), critical ? der(0x01, new byte[] {(byte) 0xff}) : new byte[0], der(0x04, value));
    }

    private static byte[] time(Instant time) {
        return der(0x18, DateTimeFormatter.ofPattern("yyyyMMddHHmmss'Z'").withZone(ZoneOffset.UTC).format(time)
                .getBytes(StandardCharsets.US_ASCII));
    }

    private static byte[] name(String common) {
        return sequence(der(0x31, sequence(oid("2.5.4.3"), der(0x0c, common.getBytes(StandardCharsets.UTF_8)))));
    }

    private static byte[] sequence(byte[]... parts) {
        return der(0x30, parts);
    }

    private static byte[] oid(String text) {
        long[] parts = Arrays.stream(text.split("\\.")).mapToLong(Long::parseLong).toArray();
        var out = new ByteArrayOutputStream();
        out.write((int) (parts[0] * 40 + parts[1]));
        for (int i = 2; i < parts.length; i++) {
            for (int shift = 28; shift > 0; shift -= 7) {
                if (parts[i] >> shift != 0) {
                    out.write((int) (parts[i] >> shift & 0x7f | 0x80));
                }
            }
            out.write((int) (parts[i] & 0x7f));
        }
        return der(0x06, out.toByteArray());
    }

    private static byte[] der(int tag, byte[]... parts) {
        int length = Arrays.stream(parts).mapToInt(part -> part.length).sum();
        var out = new ByteArrayOutputStream();
        out.write(tag);
        if (length < 0x80) {
            out.write(length);
        } else {
            byte[] digits = BigInteger.valueOf(length).toByteArray();
            int skip = digits[0] == 0 ? 1 : 0;
            out.write(0x80 | digits.length - skip);
            out.write(digits, skip, digits.length - skip);
        }
        for (byte[] part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }
}
