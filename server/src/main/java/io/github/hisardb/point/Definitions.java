package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;

/**
 * The collections that a group knows at one position of its log (ADR 0016 decision 4). Immutable. They are part of the
 * state of the group, so every voter has the same ones at the same position.
 */
final class Definitions {
    /**
     * Collections of a cluster. A group knows a part of them. Both limits decide what a committed command does, so they
     * are part of the replicated state. All voters of a group must have the same ones: with another limit in another
     * version the voters of a rolling upgrade would come to different states. A change needs a committed step (ADR 0016).
     */
    static final int MAX = 1_000;
    static final long MAX_BYTES = 4L << 20;
    static final Definitions NONE = new Definitions(Collections.emptyNavigableMap(), Map.of(), 0);

    private final NavigableMap<Integer, CollectionDefinition> byNumber;
    /** If a wrong restore brought one identity under two numbers, one of them. */
    private final Map<ByteString, CollectionDefinition> byIdentity;
    private final long bytes;

    private Definitions(NavigableMap<Integer, CollectionDefinition> byNumber,
            Map<ByteString, CollectionDefinition> byIdentity, long bytes) {
        this.byNumber = Collections.unmodifiableNavigableMap(byNumber);
        this.byIdentity = byIdentity;
        this.bytes = bytes;
    }

    /**
     * A committed read or write that does not fit the definitions at its place in the log (ADR 0016 decision 6). The
     * leader checked the same before it proposed it, so either the software is wrong or this voter's state is damaged.
     * It is the only failure of an apply that stops the voter and not the process.
     */
    static final class Mismatch extends StorageErrors.CheckFailed {
        Mismatch(String message) {
            super(message);
        }
    }

    Collection<CollectionDefinition> all() {
        return byNumber.values();
    }

    /** The collection with this number, or null. */
    CollectionDefinition get(int number) {
        return byNumber.get(number);
    }

    /** The collection with this identity, or null. */
    CollectionDefinition get(ByteString identity) {
        return byIdentity.get(identity);
    }

    /** The highest number that is taken, or 0. */
    int highest() {
        return byNumber.isEmpty() ? 0 : byNumber.lastKey();
    }

    /** Why the group cannot take the definition, or null if it can or has it already. */
    PointResult.NotDefined refusal(CollectionDefinition definition) {
        var known = byNumber.get(definition.number());
        if (known != null) {
            return known.equals(definition) ? null : PointResult.NotDefined.OTHER_COLLECTION;
        }
        if (byNumber.size() >= MAX) {
            return PointResult.NotDefined.TOO_MANY;
        }
        return bytes + definition.encode().size() > MAX_BYTES ? PointResult.NotDefined.TOO_LARGE : null;
    }

    /** With one that {@link #refusal} has nothing against. Returns this if it is here already. */
    Definitions with(CollectionDefinition definition) {
        if (byNumber.containsKey(definition.number())) {
            return this;
        }
        var more = new TreeMap<>(byNumber);
        more.put(definition.number(), definition);
        var identities = new HashMap<>(byIdentity);
        identities.put(definition.identity(), definition);
        return new Definitions(more, identities, bytes + definition.encode().size());
    }

    /** Why the stored key belongs to no collection here, or null. */
    String objection(ByteString key) {
        int number = CollectionDefinition.number(key);
        var definition = byNumber.get(number);
        return definition == null ? "This group does not know the collection with the number " + number
                : definition.holds(key) ? null : "A key does not belong to this group by the definition of the " + definition;
    }

    /** Why the interval is not one of a single collection in {@code group}, or null. */
    String objection(ScanQuery query, int group) {
        if (query.lower() == null || query.upper() == null
                || query.lower().size() < CollectionDefinition.PREFIX_BYTES) {
            return "A scan has to stay in one collection";
        }
        int number = CollectionDefinition.number(query.lower());
        var definition = byNumber.get(number);
        if (definition == null) {
            return "This group does not know the collection with the number " + number;
        }
        var interval = definition.interval(group);
        return interval != null && ScanQuery.ORDER.compare(interval.lower(), query.lower()) <= 0
                && ScanQuery.ORDER.compare(query.upper(), interval.upper()) <= 0 ? null
                : "A scan leaves the part of this group of the " + definition;
    }

    /**
     * Why a scan over several groups must not read the interval in {@code group}, or null. A group that does not know the
     * collection yet has no keys of it: a write needs the definition before it in the log. So there is nothing to object.
     */
    String objectionToView(ScanQuery query, int group) {
        if (query.collection() == null || query.lower() == null || query.upper() == null
                || query.lower().size() < CollectionDefinition.PREFIX_BYTES) {
            return "A scan has to stay in one collection";
        }
        int number = CollectionDefinition.number(query.lower());
        var definition = byNumber.get(number);
        if (definition == null && byIdentity.get(query.collection()) == null) {
            // Nothing but the end of the number itself comes after its keys.
            return ScanQuery.ORDER.compare(query.upper(), CollectionDefinition.end(group, number)) <= 0 ? null
                    : "A scan leaves the collection with the number " + number;
        }
        return definition == null || !definition.identity().equals(query.collection())
                ? "This group knows another collection under the number " + number : objection(query, group);
    }

    static byte[] key(int number) {
        return ByteBuffer.allocate(RocksPointStore.DEFINITION_PREFIX.length + Integer.BYTES)
                .put(RocksPointStore.DEFINITION_PREFIX).putInt(number).array();
    }

    static Definitions read(RocksDB db, ColumnFamilyHandle metadata) throws RocksDBException, IOException {
        byte[] prefix = RocksPointStore.DEFINITION_PREFIX;
        var found = NONE;
        try (var iterator = db.newIterator(metadata)) {
            for (iterator.seek(prefix); iterator.isValid(); iterator.next()) {
                byte[] key = iterator.key();
                if (!startsWith(key, prefix)) {
                    break;
                }
                final CollectionDefinition definition;
                try {
                    definition = CollectionDefinition.decode(ByteString.copyFrom(iterator.value()));
                } catch (IllegalArgumentException invalid) {
                    throw new StorageErrors.CheckFailed("Invalid definition of a collection in the point store", invalid);
                }
                if (!Arrays.equals(key, key(definition.number())) || found.refusal(definition) != null) {
                    throw new StorageErrors.CheckFailed("The point store has the definition of the " + definition
                            + " in the wrong place or beyond the limits");
                }
                found = found.with(definition);
            }
            iterator.status();
        }
        return found;
    }

    /**
     * Requires that every collection with rows is known, and that its first and its last row lie in the part of
     * {@code group} (ADR 0016 decision 6). A few searches for each collection. A hash that does not fit its partition is
     * not found.
     */
    void requireCover(RocksDB db, ColumnFamilyHandle values, int group) throws IOException {
        try (var rows = db.newIterator(values)) {
            rows.seekToFirst();
            while (rows.isValid()) {
                var first = ByteString.copyFrom(rows.key());
                requireRow(first, group);
                var next = ByteBuffer.allocate(CollectionDefinition.PREFIX_BYTES).putShort((short) group)
                        .putInt(CollectionDefinition.number(first) + 1).array();
                // The last row before the next collection, and then the first one after it.
                rows.seekForPrev(next);
                requireValid(rows);
                if (Arrays.equals(rows.key(), next)) {
                    // A row without a key cannot be, and the search above would hide the last one before it.
                    throw new StorageErrors.CheckFailed("The point store has a row without a key");
                }
                requireRow(ByteString.copyFrom(rows.key()), group);
                rows.next();
            }
            rows.status();
        } catch (RocksDBException failed) {
            throw new IOException("Could not look for the collections in the point store", failed);
        }
    }

    private static void requireValid(RocksIterator rows) throws RocksDBException, IOException {
        if (!rows.isValid()) {
            rows.status();
            throw new StorageErrors.CheckFailed("A row of the point store was gone at the second look");
        }
    }

    private void requireRow(ByteString key, int group) throws IOException {
        String objection = key.size() <= CollectionDefinition.PREFIX_BYTES || CollectionDefinition.group(key) != group
                ? "A row does not belong to this group" : objection(key);
        if (objection != null) {
            throw new StorageErrors.CheckFailed("The state of the group does not fit its collections. " + objection);
        }
    }

    private static boolean startsWith(byte[] key, byte[] prefix) {
        return key.length >= prefix.length && Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length);
    }
}
