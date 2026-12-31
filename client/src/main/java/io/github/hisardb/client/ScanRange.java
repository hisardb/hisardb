package io.github.hisardb.client;

import java.util.Arrays;
import java.util.Objects;

/**
 * What a scan reads. It never changes: each method returns another one.
 *
 * <pre>{@code
 * ScanRange.all()                                                  // the whole collection
 * ScanRange.all().from(Bytes.utf8("a")).to(Bytes.utf8("f"))        // of an ordered collection
 * ScanRange.partition(Bytes.utf8("user-5")).prefix(Bytes.utf8("order-"))
 * }</pre>
 */
public final class ScanRange {
    private static final int MAX_PAGE_ROWS = 16_384;
    private static final int PAGE_ROWS = 1_000;

    private final Bytes partition;
    private final Bytes from;
    private final Bytes to;
    private final int pageRows;

    private ScanRange(Bytes partition, Bytes from, Bytes to, int pageRows) {
        this.partition = partition;
        this.from = from;
        this.to = to;
        this.pageRows = pageRows;
    }

    /**
     * The whole collection. An ordered one comes in the order of its keys. In a hashed one the partitions come in no useful
     * order, and the keys inside each are in order.
     */
    public static ScanRange all() {
        return new ScanRange(null, null, null, PAGE_ROWS);
    }

    /** One partition of a hashed collection. The bounds are then sort keys. */
    public static ScanRange partition(Bytes partition) {
        return new ScanRange(Objects.requireNonNull(partition, "partition"), null, null, PAGE_ROWS);
    }

    /** Begins with this key, or the first one after it. The nodes refuse a bound that is longer than a key can be. */
    public ScanRange from(Bytes first) {
        return new ScanRange(partition, Objects.requireNonNull(first, "first"), to, pageRows);
    }

    /** Ends before this key. */
    public ScanRange to(Bytes end) {
        return new ScanRange(partition, from, Objects.requireNonNull(end, "end"), pageRows);
    }

    /** Only keys that begin with these bytes. Replaces both bounds. */
    public ScanRange prefix(Bytes prefix) {
        byte[] end = prefix.toByteArray();
        int last = end.length - 1;
        while (last >= 0 && end[last] == (byte) 0xff) {
            last--;
        }
        if (last >= 0) {
            end[last]++;
        }
        // Nothing comes after a prefix of 0xff only.
        return new ScanRange(partition, prefix.isEmpty() ? null : prefix,
                last < 0 ? null : Bytes.own(Arrays.copyOf(end, last + 1)), pageRows);
    }

    /**
     * How many rows are fetched at once, 1 to 16,384. 1,000 if nothing is said. A page also ends before 2 MiB. A program
     * that needs only the first few rows saves work with a smaller number.
     */
    public ScanRange pageRows(int rows) {
        if (rows < 1 || rows > MAX_PAGE_ROWS) {
            throw new IllegalArgumentException("A page has 1 to " + MAX_PAGE_ROWS + " rows, not " + rows);
        }
        return new ScanRange(partition, from, to, rows);
    }

    Bytes partition() {
        return partition;
    }

    Bytes from() {
        return from;
    }

    Bytes to() {
        return to;
    }

    int pageRows() {
        return pageRows;
    }

    /** Whether there cannot be a key in it. */
    boolean empty() {
        return to != null && (to.isEmpty() || from != null && from.compareTo(to) >= 0);
    }

    @Override
    public String toString() {
        return (partition == null ? "all keys" : "partition " + partition) + (from == null ? "" : " from " + from)
                + (to == null ? "" : " to " + to);
    }
}
