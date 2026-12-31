package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** Immutable input to the point state machine. */
sealed interface PointCommand {
    /** What an application gives as a key. */
    int MAX_KEY_BYTES = CollectionDefinition.MAX_KEY_BYTES;
    /** A key as it is stored, with the group and the collection in front (ADR 0016). */
    int MAX_STORED_KEY_BYTES = CollectionDefinition.MAX_STORED_KEY_BYTES;
    int MAX_VALUE_BYTES = 1_048_576;
    int MAX_MESSAGE_BYTES = 2 * 1_048_576;
    int IDENTITY_BYTES = 16;
    long MAX_TIMESTAMP_MILLIS = (1L << 48) - 1;

    /** The first committed bootstrap also fixes the cluster profile (ADR 0003 decision 8). */
    record Bootstrap(ByteString incarnation, long sampleMillis, ClusterProfile profile) implements PointCommand {
        public Bootstrap {
            validateIncarnation(incarnation);
            validateSample(sampleMillis);
            java.util.Objects.requireNonNull(profile, "profile");
        }

        /** A bootstrap for the reference profile. */
        Bootstrap(ByteString incarnation, long sampleMillis) {
            this(incarnation, sampleMillis, ClusterProfile.REFERENCE);
        }
    }

    record Get(ByteString key) implements PointCommand {
        public Get {
            validateKey(key);
        }
    }

    /**
     * A committed scan admission (ADR 0004). It changes no user data. Only the process that reserved the scan ID
     * captures a view when it applies the marker; every other replica only advances its applied position.
     */
    record ScanMarker(ByteString scanId) implements PointCommand {
        public ScanMarker {
            if (scanId == null || scanId.size() != IDENTITY_BYTES) {
                throw new IllegalArgumentException("Scan ID must contain 16 bytes");
            }
        }
    }

    /** The last entry of its group, if {@link Membership#refusal} has nothing against it (ADR 0014 decision 2). */
    record Succeed(Succession succession) implements PointCommand {
        public Succeed {
            java.util.Objects.requireNonNull(succession, "succession");
        }
    }

    /**
     * Gives the group the definition of a collection (ADR 0016 decision 4). It changes nothing if the group has it.
     *
     * @param deletions a digest of the deletions that the copy had applied from which the definition was taken. There are
     *     none yet, so it is always {@link #NO_DELETIONS}
     */
    record Define(CollectionDefinition definition, ByteString deletions) implements PointCommand {
        static final ByteString NO_DELETIONS = ByteString.copyFrom(new byte[32]);

        public Define {
            java.util.Objects.requireNonNull(definition, "definition");
            if (!NO_DELETIONS.equals(deletions)) {
                throw new IllegalArgumentException("The definition comes from a copy that knows deletions of collections,"
                        + " and this version does not");
            }
        }

        Define(CollectionDefinition definition) {
            this(definition, NO_DELETIONS);
        }
    }

    sealed interface Mutation extends PointCommand {
        ByteString key();

        ByteString incarnation();

        ByteString mutationId();

        long sampleMillis();

        default long timestampMillis() {
            long timestamp = 0;
            for (int offset = 0; offset < 6; offset++) {
                timestamp = (timestamp << Byte.SIZE) | Byte.toUnsignedInt(mutationId().byteAt(offset));
            }
            return timestamp;
        }

        default ByteString fingerprint() {
            MessageDigest digest;
            try {
                digest = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException unavailable) {
                throw new IllegalStateException("SHA-256 is required", unavailable);
            }
            digest.update("hisardb-mutation-v1".getBytes(StandardCharsets.US_ASCII));
            digest.update((byte) 0);
            byte operationTag = switch (this) {
                case Put ignored -> 1;
                case Delete ignored -> 2;
            };
            digest.update(operationTag);
            appendFingerprintField(digest, key());
            if (this instanceof Put put) {
                appendFingerprintField(digest, put.value());
            }
            return ByteString.copyFrom(digest.digest());
        }
    }

    record Put(ByteString key, ByteString value, ByteString incarnation, ByteString mutationId,
               long sampleMillis) implements Mutation {
        public Put {
            validateMutation(key, incarnation, mutationId, sampleMillis);
            if (value == null || value.size() > MAX_VALUE_BYTES) {
                throw new IllegalArgumentException("Put requires a value of at most 1,048,576 bytes");
            }
        }
    }

    record Delete(ByteString key, ByteString incarnation, ByteString mutationId,
                  long sampleMillis) implements Mutation {
        public Delete {
            validateMutation(key, incarnation, mutationId, sampleMillis);
        }
    }

    private static void validateKey(ByteString key) {
        if (key == null || key.isEmpty() || key.size() > MAX_STORED_KEY_BYTES) {
            throw new IllegalArgumentException("A stored key must contain 1 to 1,034 bytes");
        }
    }

    private static void validateMutation(ByteString key, ByteString incarnation, ByteString mutationId,
                                         long sampleMillis) {
        validateKey(key);
        validateIncarnation(incarnation);
        if (mutationId == null || mutationId.size() != IDENTITY_BYTES
                || (mutationId.byteAt(6) & 0xf0) != 0x70 || (mutationId.byteAt(8) & 0xc0) != 0x80) {
            throw new IllegalArgumentException("Mutation ID must be a binary UUIDv7");
        }
        validateSample(sampleMillis);
    }

    private static void validateIncarnation(ByteString incarnation) {
        if (incarnation == null || incarnation.size() != IDENTITY_BYTES) {
            throw new IllegalArgumentException("Cluster incarnation must contain 16 bytes");
        }
    }

    private static void validateSample(long sampleMillis) {
        if (sampleMillis < 0 || sampleMillis > MAX_TIMESTAMP_MILLIS) {
            throw new IllegalArgumentException("Clock sample must be an unsigned 48-bit millisecond timestamp");
        }
    }

    private static void appendFingerprintField(MessageDigest digest, ByteString bytes) {
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.size()).array());
        bytes.asReadOnlyByteBufferList().forEach(digest::update);
    }
}
