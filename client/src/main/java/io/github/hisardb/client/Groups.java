package io.github.hisardb.client;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;

/** Which group holds a key, as {@code point.proto} says. */
final class Groups {
    private static final int HASHES = 1 << 16;

    private Groups() {}

    /** @throws IllegalArgumentException if the collection has another kind of key */
    static int of(Description collection, Key key) {
        requireKind(collection, key.partition());
        return collection.hashed() ? ofPartition(collection, key.partition())
                : collection.groups().get(range(collection.bounds(), key.key()));
    }

    static void requireKind(Description collection, Bytes partition) {
        if (collection.hashed() && partition == null) {
            throw new IllegalArgumentException("The collection " + collection.name()
                    + " is hashed, so a key needs a partition");
        }
        if (!collection.hashed() && partition != null) {
            throw new IllegalArgumentException("The collection " + collection.name()
                    + " is ordered, so a key has no partition");
        }
    }

    static int ofPartition(Description collection, Bytes partition) {
        return ofHash(hash(partition), collection.groups().size());
    }

    /**
     * The group that holds everything the scan reads, or -1 if several do.
     *
     * @throws IllegalArgumentException if the collection has another kind of key
     */
    static int of(Description collection, ScanRange range) {
        if (collection.hashed()) {
            if (range.partition() != null) {
                return ofPartition(collection, range.partition());
            }
            if (range.from() != null || range.to() != null) {
                throw new IllegalArgumentException("The keys of the collection " + collection.name()
                        + " have an order only inside a partition");
            }
            return collection.groups().size() == 1 ? 0 : -1;
        }
        requireKind(collection, range.partition());
        int first = range.from() == null ? 0 : range(collection.bounds(), range.from());
        // The end is not part of the interval, so it may be the bound where the next range begins.
        boolean ends = first == collection.bounds().size()
                || range.to() != null && range.to().compareTo(collection.bounds().get(first)) <= 0;
        return ends ? collection.groups().get(first) : -1;
    }

    /** The number of the bounds that are not above the key. */
    private static int range(List<Bytes> bounds, Bytes key) {
        int low = 0;
        int high = bounds.size();
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (bounds.get(middle).compareTo(key) <= 0) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    /** The first two bytes of the SHA-256. */
    static int hash(Bytes partition) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(partition.array());
            return Byte.toUnsignedInt(digest[0]) << Byte.SIZE | Byte.toUnsignedInt(digest[1]);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", e);
        }
    }

    static int ofHash(int hash, int groups) {
        int group = (int) ((long) hash * groups / HASHES);
        // The bounds are rounded down.
        return group + 1 < groups && (int) ((long) HASHES * (group + 1) / groups) <= hash ? group + 1 : group;
    }
}
