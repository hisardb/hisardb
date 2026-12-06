package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.util.Objects;

/** Result captured while applying one committed point command. */
sealed interface PointResult {
    enum Ack implements PointResult {
        OK
    }

    record Found(ByteString value) implements PointResult {
        public Found {
            Objects.requireNonNull(value, "value");
        }
    }

    enum Missing implements PointResult {
        KEY
    }

    enum Rejected implements PointResult {
        MUTATION_EXPIRED,
        MUTATION_TIMESTAMP_AHEAD,
        MUTATION_ID_CONFLICT,
        MUTATION_INCARNATION_MISMATCH,
        RETRY_CAPACITY_EXHAUSTED
    }
}
