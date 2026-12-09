package io.github.sefamertkaya.hisardb.point;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** The fixed-group checkpoint identity recorded alongside applied state. */
final class CheckpointBinding {
    private static final long CONFIGURATION_INDEX = CheckpointManifest.FIXED_CONFIGURATION_INDEX;
    static final byte[] KEY = "checkpoint-binding".getBytes(StandardCharsets.US_ASCII);
    private static final int VERSION = 1;
    static final int ENCODED_BYTES = Integer.BYTES + 2 * PointCommand.IDENTITY_BYTES
            + CheckpointManifest.DIGEST_BYTES + Long.BYTES;

    private CheckpointBinding() {}

    static byte[] encode(CheckpointManifest.Identity identity) {
        return ByteBuffer.allocate(ENCODED_BYTES).putInt(VERSION)
                .put(identity.groupId().toByteArray()).put(identity.incarnation().toByteArray())
                .put(identity.voterDigest().toByteArray()).putLong(CONFIGURATION_INDEX).array();
    }

    static void requireMatches(byte[] value, int length, CheckpointManifest.Identity expected, long appliedIndex)
            throws IOException {
        if (length == org.rocksdb.RocksDB.NOT_FOUND) {
            throw new StorageErrors.CheckFailed("Missing embedded checkpoint binding");
        }
        if (length != ENCODED_BYTES || appliedIndex < CONFIGURATION_INDEX
                || !Arrays.equals(value, encode(expected))) {
            throw new StorageErrors.CheckFailed(
                    "Embedded checkpoint binding disagrees with the expected checkpoint identity");
        }
    }
}
