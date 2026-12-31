package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.ScanStart;
import java.util.Comparator;

/**
 * The interval and page size of a scan (ADR 0004). Keys compare as unsigned bytes. The lower bound is inclusive and
 * the upper bound exclusive; a null bound is unbounded on that side. Equal bounds describe an empty interval, which
 * needs no view. Reversed bounds are invalid.
 *
 * @param collection the identity of the one that the stored keys belong to, or null in a map without collections
 */
record ScanQuery(ByteString lower, ByteString upper, int limit, ByteString collection) {
    /** 2 MiB hold this many rows of up to 123 bytes with their framing; larger rows fill a page before (M2-07). */
    static final int MAX_ROWS = 16_384;
    static final Comparator<ByteString> ORDER = ByteString.unsignedLexicographicalComparator();

    ScanQuery {
        requireBound(lower, "lower");
        requireBound(upper, "upper");
        if (limit < 1 || limit > MAX_ROWS) {
            throw new IllegalArgumentException("Scan limit must be 1 to 16,384 rows");
        }
        if (lower != null && upper != null && ORDER.compare(lower, upper) > 0) {
            throw new IllegalArgumentException("Scan lower bound must not exceed its upper bound");
        }
    }

    ScanQuery(ByteString lower, ByteString upper, int limit) {
        this(lower, upper, limit, null);
    }

    /** Validates a request's start message. Every field rule here is an invalid-argument rejection. */
    static ScanQuery of(ScanStart start) {
        long limit = Integer.toUnsignedLong(start.getLimit());
        if (limit < 1 || limit > MAX_ROWS) {
            throw new IllegalArgumentException("Scan limit must be 1 to 16,384 rows");
        }
        if (start.getLower().size() > PointCommand.MAX_KEY_BYTES || start.getUpper().size() > PointCommand.MAX_KEY_BYTES) {
            throw new IllegalArgumentException("A scan bound of a request must contain 1 to 1,024 bytes");
        }
        return new ScanQuery(start.hasLower() ? start.getLower() : null, start.hasUpper() ? start.getUpper() : null,
                (int) limit);
    }

    /** Whether the interval holds no key at all, so a scan can answer without consensus or a view. */
    boolean empty() {
        return lower != null && upper != null && lower.equals(upper);
    }

    /** Whether a key lies inside the interval. */
    boolean contains(ByteString key) {
        return (lower == null || ORDER.compare(key, lower) >= 0) && (upper == null || ORDER.compare(key, upper) < 0);
    }

    private static void requireBound(ByteString bound, String name) {
        if (bound != null && (bound.isEmpty() || bound.size() > PointCommand.MAX_STORED_KEY_BYTES)) {
            throw new IllegalArgumentException("A set " + name + " scan bound must contain 1 to 1,034 bytes");
        }
    }
}
