package io.github.hisardb.client;

import java.util.Objects;

/** One key with its value, from a scan. */
public record Row(Key key, Bytes value) {
    public Row {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
    }
}
