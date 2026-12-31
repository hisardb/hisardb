package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.KeyspaceMap;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.UUID;

/**
 * What a group owns in a cluster with a keyspace map (ADR 0012): the map's epoch and digest, and a range. The range keeps
 * its ID for ever, while the Raft groups that hold it follow each other ({@link Membership}).
 * It is part of the voter's genesis and of the checkpoint identity, and every command names the first three. A voter of
 * a cluster without a map (M1) has none; its files and its log are as before.
 *
 * @param upper null for the last range
 * @param group the number of the group in a map for collections (ADR 0016), or {@link #NO_NUMBER}. The digest says which
 *     kind of map it is, so the number is in none of the encoded forms
 */
record Ownership(long epoch, ByteString mapDigest, UUID rangeId, ByteString lower, ByteString upper, int group) {
    static final int NO_NUMBER = -1;
    /** Epoch, map digest and range ID, as every command carries them. */
    static final int STAMP_BYTES = Long.BYTES + KeyspaceMap.DIGEST_BYTES + 2 * Long.BYTES;

    Ownership {
        Objects.requireNonNull(rangeId, "rangeId");
        Objects.requireNonNull(lower, "lower");
        if (epoch < 1 || mapDigest == null || mapDigest.size() != KeyspaceMap.DIGEST_BYTES) {
            throw new IllegalArgumentException("Invalid ownership");
        }
    }

    Ownership(long epoch, ByteString mapDigest, UUID rangeId, ByteString lower, ByteString upper) {
        this(epoch, mapDigest, rangeId, lower, upper, NO_NUMBER);
    }

    /** Whether the keys belong to collections, each with the number of this group in front. */
    boolean numbered() {
        return group != NO_NUMBER;
    }

    /** A request for keys that this group does not hold. Nothing was proposed. */
    static final class NotOwned extends IOException {
        NotOwned(String message) {
            super(message);
        }
    }

    /** What {@code map} gives to the range. */
    static Ownership of(KeyspaceMap map, UUID rangeId) {
        var range = map.range(rangeId);
        return new Ownership(map.epoch(), map.digest(), rangeId, range.lower(), range.upper(),
                map.numbered() ? map.number(rangeId) : NO_NUMBER);
    }

    ByteString stamp() {
        return ByteString.copyFrom(ByteBuffer.allocate(STAMP_BYTES).putLong(epoch).put(mapDigest.toByteArray())
                .putLong(rangeId.getMostSignificantBits()).putLong(rangeId.getLeastSignificantBits()).flip());
    }

    /** The canonical form for the voter's genesis and the checkpoint identity. The length -1 stands for no end. */
    byte[] encode() {
        int end = upper == null ? 0 : upper.size();
        var out = ByteBuffer.allocate(STAMP_BYTES + 2 * Integer.BYTES + lower.size() + end)
                .put(stamp().toByteArray()).putInt(lower.size()).put(lower.toByteArray());
        return (upper == null ? out.putInt(-1) : out.putInt(end).put(upper.toByteArray())).array();
    }

    boolean holds(ByteString key) {
        if (numbered()) {
            // The first range has no lower end and the last one no upper end, so the interval would let too much in.
            return key.size() > CollectionDefinition.PREFIX_BYTES && CollectionDefinition.group(key) == group;
        }
        return ScanQuery.ORDER.compare(lower, key) <= 0 && (upper == null || ScanQuery.ORDER.compare(key, upper) < 0);
    }

    /** Whether the command's key, if it has one, lies in the range. */
    boolean holds(PointCommand command) {
        return switch (command) {
            case PointCommand.Get get -> holds(get.key());
            case PointCommand.Mutation mutation -> holds(mutation.key());
            case PointCommand.Bootstrap _, PointCommand.ScanMarker _, PointCommand.Succeed _ -> true;
            case PointCommand.Define _ -> numbered();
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
        return new NotOwned(what + " outside the range of group " + rangeId + " in map epoch " + epoch);
    }
}
