package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.Collection;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.List;

/** Which group holds a key, as {@code point.proto} says. */
final class Groups {
    private static final Comparator<ByteString> ORDER = ByteString.unsignedLexicographicalComparator();
    private static final int HASHES = 1 << 16;

    private Groups() {}

    /** @throws IllegalArgumentException if the collection has another kind of key */
    static int of(Collection collection, Key key) {
        if (collection.hasHashed()) {
            if (key.partition() == null) {
                throw new IllegalArgumentException("The collection " + collection.getName()
                        + " is hashed, so a key needs a partition");
            }
            return ofHash(hash(key.partition()), collection.getHashed().getGroups());
        }
        if (!collection.hasOrdered()) {
            throw new IllegalArgumentException("The collection " + collection.getName()
                    + " has a strategy that this version does not know");
        }
        if (key.partition() != null) {
            throw new IllegalArgumentException("The collection " + collection.getName()
                    + " is ordered, so a key has no partition");
        }
        List<ByteString> bounds = collection.getOrdered().getBoundsList();
        int low = 0;
        int high = bounds.size();
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (ORDER.compare(bounds.get(middle), key.key()) <= 0) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return collection.getOrdered().getGroups(low);
    }

    /** The first two bytes of the SHA-256. */
    static int hash(ByteString partition) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(partition.toByteArray());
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
