package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * A continuation token (ADR 0004 decision 6). Big-endian layout of version 1: the version byte, the 16-byte scan ID,
 * the four-byte length and bytes of the exclusive last key (at most 1024 bytes), then a 32-byte HMAC-SHA256. The MAC
 * covers a domain prefix, the version, the cluster incarnation, the store generation, the scan ID and the last key,
 * under a key that only the issuing process holds. An empty last key stands before the first row: the parts of a scan
 * over several groups begin with such a token. Bounds and limits stay in that process's scan record.
 */
record ScanToken(int version, ByteString scanId, ByteString lastKey, ByteString mac) {
    static final int VERSION = 1;
    static final int MAC_BYTES = 32;
    static final int KEY_BYTES = 32;
    static final int MAX_BYTES = 1 + PointCommand.IDENTITY_BYTES + Integer.BYTES + PointCommand.MAX_STORED_KEY_BYTES
            + MAC_BYTES;
    private static final byte[] DOMAIN = "hisardb-scan-token-v1\0".getBytes(StandardCharsets.US_ASCII);

    /** Why a presented token cannot continue a scan. */
    enum Rejection {
        /** Not a token in any form this binary knows: the caller must not retry it. */
        MALFORMED,
        /** Possibly a token of another binary or process: the caller must start a new scan. */
        UNKNOWN_VERSION
    }

    static final class Invalid extends Exception {
        private final Rejection rejection;

        Invalid(Rejection rejection, String message) {
            super(message);
            this.rejection = rejection;
        }

        Rejection rejection() {
            return rejection;
        }
    }

    ScanToken {
        if (scanId == null || scanId.size() != PointCommand.IDENTITY_BYTES || lastKey == null
                || lastKey.size() > PointCommand.MAX_STORED_KEY_BYTES || mac == null || mac.size() != MAC_BYTES) {
            throw new IllegalArgumentException("Invalid scan token fields");
        }
    }

    /** Issues a token for the row after {@code lastKey} of a view. */
    static ByteString issue(byte[] secret, ByteString incarnation, ByteString generation, ByteString scanId,
            ByteString lastKey) {
        var unsigned = new ScanToken(VERSION, scanId, lastKey, ByteString.copyFrom(new byte[MAC_BYTES]));
        var token = new ScanToken(VERSION, scanId, lastKey, unsigned.expectedMac(secret, incarnation, generation));
        return token.encode();
    }

    ByteString encode() {
        var bytes = new ByteArrayOutputStream(1 + scanId.size() + Integer.BYTES + lastKey.size() + MAC_BYTES);
        try (var output = new DataOutputStream(bytes)) {
            output.writeByte(version);
            scanId.writeTo(output);
            output.writeInt(lastKey.size());
            lastKey.writeTo(output);
            mac.writeTo(output);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return ByteString.copyFrom(bytes.toByteArray());
    }

    /** Parses a token's structure. It says nothing about who issued it: {@link #verify} does. */
    static ScanToken decode(ByteString bytes) throws Invalid {
        if (bytes == null || bytes.isEmpty()) {
            throw new Invalid(Rejection.MALFORMED, "Empty scan token");
        }
        int version = Byte.toUnsignedInt(bytes.byteAt(0));
        if (version != VERSION) {
            throw new Invalid(Rejection.UNKNOWN_VERSION, "Unknown scan token version " + version);
        }
        if (bytes.size() > MAX_BYTES) {
            throw new Invalid(Rejection.MALFORMED, "Scan token too long");
        }
        try (var input = new DataInputStream(bytes.newInput())) {
            input.readUnsignedByte();
            byte[] scanId = new byte[PointCommand.IDENTITY_BYTES];
            input.readFully(scanId);
            int length = input.readInt();
            if (length < 0 || length > PointCommand.MAX_STORED_KEY_BYTES || length + MAC_BYTES != input.available()) {
                throw new Invalid(Rejection.MALFORMED, "Invalid scan token layout");
            }
            byte[] lastKey = new byte[length];
            input.readFully(lastKey);
            byte[] mac = new byte[MAC_BYTES];
            input.readFully(mac);
            return new ScanToken(version, ByteString.copyFrom(scanId), ByteString.copyFrom(lastKey),
                    ByteString.copyFrom(mac));
        } catch (IOException truncated) {
            throw new Invalid(Rejection.MALFORMED, "Truncated scan token");
        }
    }

    /** Whether this process issued the token for this incarnation and generation, compared in constant time. */
    boolean verify(byte[] secret, ByteString incarnation, ByteString generation) {
        return MessageDigest.isEqual(mac.toByteArray(), expectedMac(secret, incarnation, generation).toByteArray());
    }

    private ByteString expectedMac(byte[] secret, ByteString incarnation, ByteString generation) {
        if (secret == null || secret.length != KEY_BYTES || incarnation == null
                || incarnation.size() != PointCommand.IDENTITY_BYTES || generation == null
                || generation.size() != PointCommand.IDENTITY_BYTES) {
            throw new IllegalArgumentException("Invalid scan token key, incarnation or generation");
        }
        try {
            var hmac = Mac.getInstance("HmacSHA256");
            hmac.init(new SecretKeySpec(secret, "HmacSHA256"));
            hmac.update(DOMAIN);
            hmac.update((byte) version);
            hmac.update(incarnation.toByteArray());
            hmac.update(generation.toByteArray());
            hmac.update(scanId.toByteArray());
            hmac.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(lastKey.size()).array());
            hmac.update(lastKey.toByteArray());
            return ByteString.copyFrom(hmac.doFinal());
        } catch (GeneralSecurityException unavailable) {
            throw new IllegalStateException("HmacSHA256 is required", unavailable);
        }
    }
}
