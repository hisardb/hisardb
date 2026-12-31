package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.ScanRow;
import io.github.hisardb.v1.ScanStart;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * A scan as a client asks for it, before it is split over the groups (ADR 0013, ADR 0016 decision 5).
 *
 * @param collection null if the map is not one for collections. The bounds are then stored keys
 * @param partition of a hashed collection, or null for all of it
 * @param lower included, or null
 * @param upper excluded, or null
 */
record WholeScan(CollectionDefinition collection, ByteString partition, ByteString lower, ByteString upper, int limit) {
    WholeScan {
        // The rules for the limit and the bounds.
        new ScanQuery(lower, upper, limit);
        if (collection != null) {
            collection.requireScan(partition, lower, upper);
        }
    }

    static WholeScan of(ScanQuery stored) {
        return new WholeScan(null, null, stored.lower(), stored.upper(), stored.limit());
    }

    /** @throws IllegalArgumentException if the collection has no such scan */
    static WholeScan of(CollectionDefinition collection, ScanStart start) {
        var bounds = ScanQuery.of(start);
        return new WholeScan(collection, start.hasPartition() ? start.getPartition() : null, bounds.lower(), bounds.upper(),
                bounds.limit());
    }

    /** From another node. */
    static WholeScan of(SnapshotAcquireRequest request) {
        return new WholeScan(request.hasCollection() ? CollectionDefinition.decode(request.getCollection()) : null,
                request.hasPartition() ? request.getPartition() : null, request.hasLower() ? request.getLower() : null,
                request.hasUpper() ? request.getUpper() : null, request.getLimit());
    }

    void addTo(SnapshotAcquireRequest.Builder request) {
        request.setLimit(limit);
        if (collection != null) {
            request.setCollection(collection.encode());
        }
        if (partition != null) {
            request.setPartition(partition);
        }
        if (lower != null) {
            request.setLower(lower);
        }
        if (upper != null) {
            request.setUpper(upper);
        }
    }

    /** Whether there cannot be a key in it. */
    boolean empty() {
        return lower != null && lower.equals(upper);
    }

    /** What it reads of each group, in the order of its rows. For one that is not empty. */
    Map<UUID, ScanQuery> parts(KeyspaceMap map) {
        if (collection == null) {
            return SnapshotPeers.parts(map, new ScanQuery(lower, upper, limit));
        }
        var parts = new LinkedHashMap<UUID, ScanQuery>();
        collection.intervals(partition, lower, upper).forEach(interval -> parts.put(
                map.ranges().get(CollectionDefinition.group(interval.lower())).groupId(),
                new ScanQuery(interval.lower(), interval.upper(), limit, collection.identity())));
        return parts;
    }

    /** The bounds of one of the {@link #parts} as clients see them. */
    ScanQuery shownBounds(ScanQuery part) {
        if (collection == null) {
            return part;
        }
        if (collection.strategy() == Strategy.HASHED) {
            return new ScanQuery(null, null, limit);
        }
        var from = CollectionDefinition.key(part.lower());
        boolean ends = part.upper().equals(CollectionDefinition.end(CollectionDefinition.group(part.lower()),
                collection.number()));
        return new ScanQuery(from.isEmpty() ? null : from, ends ? null : CollectionDefinition.key(part.upper()), limit);
    }

    /** The rows as clients see them, without what the nodes put before a key. */
    static List<ScanRow> shown(CollectionDefinition collection, ScanQuery query, List<ScanRow> rows) {
        if (collection.strategy() == Strategy.ORDERED) {
            return rows.stream().map(row -> row.toBuilder().setKey(CollectionDefinition.key(row.getKey())).build()).toList();
        }
        // The client knows the partition if it asked for one.
        boolean all = !CollectionDefinition.isInPartition(query.lower());
        return rows.stream().map(row -> {
            var shown = row.toBuilder().setKey(CollectionDefinition.sort(row.getKey()));
            return (all ? shown.setPartition(CollectionDefinition.partition(row.getKey())) : shown).build();
        }).toList();
    }
}
