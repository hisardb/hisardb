package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.security.SecureRandom;

/** The 128 random bits that tell a voter from an earlier one of the same node (ADR 0014 decision 3). */
final class VoterId {
    static final int BYTES = 16;
    private static final SecureRandom RANDOM = new SecureRandom();

    private VoterId() {}

    static ByteString draw() {
        byte[] drawn = new byte[BYTES];
        RANDOM.nextBytes(drawn);
        return ByteString.copyFrom(drawn);
    }
}
