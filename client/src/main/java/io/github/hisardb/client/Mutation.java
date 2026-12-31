package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import java.nio.ByteBuffer;
import java.security.SecureRandom;

/**
 * One write with an identity of its own. However often it is sent, it happens once at most, also from two threads. The nodes
 * know the identity for 60 seconds after the write was made. Later they refuse it, and then nobody can tell whether it
 * happened before.
 */
public final class Mutation {
    private static final SecureRandom RANDOM = new SecureRandom();

    final MessageLite request;
    final int group;
    final ByteString collection;
    /** Over all times that it is sent. */
    final Doubt doubt = new Doubt();

    Mutation(MessageLite request, int group, ByteString collection) {
        this.request = request;
        this.group = group;
        this.collection = collection;
    }

    /** A UUID of version 7. */
    static ByteString identity() {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(System.currentTimeMillis() << 16 | 0x7000 | RANDOM.nextInt(0x1000))
                .putLong(Long.MIN_VALUE | RANDOM.nextLong() >>> 2).array());
    }
}
