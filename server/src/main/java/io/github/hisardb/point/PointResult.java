package io.github.hisardb.point;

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

    /** Why a {@link PointCommand.Define} changed nothing. The group goes on. */
    enum NotDefined implements PointResult {
        /** The group knows another collection under this number. */
        OTHER_COLLECTION,
        /** {@link Definitions#MAX} */
        TOO_MANY,
        /** {@link Definitions#MAX_BYTES} */
        TOO_LARGE
    }

    /** Why a {@link Succession} changed nothing (ADR 0014 decision 2). The group goes on. */
    enum NotEnded implements PointResult {
        /** It is one of another range. */
        OTHER_RANGE,
        /** It ends another group. */
        OTHER_GROUP,
        /** The successor's number is not the next one. */
        OTHER_NUMBER,
        /** The successor's ID is the one of this group or of the range. */
        USED_GROUP_ID,
        /** Two of its voters are on one node. */
        SHARED_NODE,
        /** Not exactly two of its voters are voters of this group, each with its own ID. */
        NOT_ONE_REPLACED,
        /** The preferred leader is not one of its voters. */
        PREFERRED_LEADER_ELSEWHERE
    }

    /** The entry lies after the last one of its group and had no effect (ADR 0014 decision 2). */
    record Ended(Succession succession) implements PointResult {
        public Ended {
            Objects.requireNonNull(succession, "succession");
        }
    }
}
