package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import java.util.Objects;

/**
 * The key of a row. Its parts have 1,024 bytes together at most.
 *
 * @param partition only in a hashed collection, otherwise null. It has at least one byte
 * @param key the whole key in an ordered collection, which has at least one byte, or the sort key, which may be empty
 */
public record Key(ByteString partition, ByteString key) {
    public Key {
        Objects.requireNonNull(key, "key");
    }

    /** One of an ordered collection. */
    public static Key of(ByteString key) {
        return new Key(null, key);
    }

    /** One of a hashed collection. */
    public static Key of(ByteString partition, ByteString sort) {
        return new Key(Objects.requireNonNull(partition, "partition"), sort);
    }
}
