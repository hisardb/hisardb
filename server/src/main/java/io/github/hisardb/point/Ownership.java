package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.UUID;

/**
 * What a group owns in a cluster with a keyspace map (ADR 0012): the map's epoch and digest, the group and its range.
 * It is part of the voter's genesis and of the checkpoint identity, and every command names the first three. A voter of
 * a cluster without a map (M1) has none; its files and its log are as before.
 *
 * @param upper null for the last range
 */
record Ownership(long epoch, ByteString mapDigest, UUID groupId, ByteString lower, ByteString upper) {
    /** Epoch, map digest and group ID, as every command carries them. */
    static final int STAMP_BYTES = Long.BYTES + KeyspaceMap.DIGEST_BYTES + 2 * Long.BYTES;

    Ownership {
        Objects.requireNonNull(groupId, "groupId");
        Objects.requireNonNull(lower, "lower");
        if (epoch < 1 || mapDigest == null || mapDigest.size() != KeyspaceMap.DIGEST_BYTES) {
            throw new IllegalArgumentException("Invalid ownership");
        }
    }

    /** A request for keys that this group does not hold. Nothing was proposed. */
    static final class NotOwned extends IOException {
        NotOwned(String message) {
            super(message);
        }
    }

    /** What {@code map} gives to the group. */
    static Ownership of(KeyspaceMap map, UUID groupId) {
        var range = map.ranges().stream().filter(candidate -> candidate.groupId().equals(groupId)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("The keyspace map has no group " + groupId));
        return new Ownership(map.epoch(), map.digest(), groupId, range.lower(), range.upper());
    }

    ByteString stamp() {
        return ByteString.copyFrom(ByteBuffer.allocate(STAMP_BYTES).putLong(epoch).put(mapDigest.toByteArray())
                .putLong(groupId.getMostSignificantBits()).putLong(groupId.getLeastSignificantBits()).flip());
    }

    /** The canonical form for the voter's genesis and the checkpoint identity. The length -1 stands for no end. */
    byte[] encode() {
        int end = upper == null ? 0 : upper.size();
        var out = ByteBuffer.allocate(STAMP_BYTES + 2 * Integer.BYTES + lower.size() + end)
                .put(stamp().toByteArray()).putInt(lower.size()).put(lower.toByteArray());
        return (upper == null ? out.putInt(-1) : out.putInt(end).put(upper.toByteArray())).array();
    }

    boolean holds(ByteString key) {
        return ScanQuery.ORDER.compare(lower, key) <= 0 && (upper == null || ScanQuery.ORDER.compare(key, upper) < 0);
    }

    /** Whether the command's key, if it has one, lies in the range. */
    boolean holds(PointCommand command) {
        return switch (command) {
            case PointCommand.Get get -> holds(get.key());
            case PointCommand.Mutation mutation -> holds(mutation.key());
            case PointCommand.Bootstrap _, PointCommand.ScanMarker _ -> true;
        };
    }

    /** Whether every key of the interval lies in the range. A scan of more would leave out keys without a word. */
    boolean holds(ScanQuery query) {
        if (query.empty()) {
            return true;
        }
        boolean starts = lower.isEmpty()
                || query.lower() != null && ScanQuery.ORDER.compare(lower, query.lower()) <= 0;
        boolean ends = upper == null
                || query.upper() != null && ScanQuery.ORDER.compare(query.upper(), upper) <= 0;
        return starts && ends;
    }

    NotOwned refusal(String what) {
        return new NotOwned(what + " outside the range of group " + groupId + " in map epoch " + epoch);
    }
}
