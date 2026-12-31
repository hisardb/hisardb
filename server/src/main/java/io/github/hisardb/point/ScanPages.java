package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanRow;
import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Status;

/**
 * Pages and continuation tokens over pinned scan views (ADR 0004 decisions 6 and 7, M1-03c). One instance serves one
 * process and holds the random key of its tokens in memory only, so a token from another process or an earlier run
 * meets an unknown scan ID and requires a restart of the scan.
 *
 * <p>Each page borrows the view's pinned snapshot, opens a fresh iterator, seeks to the exclusive last key of the
 * previous page and skips it by byte equality, never by deriving a next key. It stops at the row limit, or before the
 * serialized response with its token would exceed {@link #MAX_PAGE_BYTES}, and looks ahead one row to decide whether
 * a token follows. Deleted values stay in RocksDB until a compaction, and a page must not hold its snapshot while it
 * passes all of them (M1-46). It therefore passes them in steps of {@link #STEP}, and ends after
 * {@link #MAX_PAGE_TIME} with a token, also without a row. The iterator status is checked after every seek and next. A
 * storage or invariant failure discards the page, closes the borrow, releases the view and then reports the failure
 * through the callback, which fails stop the node unless the failure is transient (ADR 0008); it never returns rows, an empty page or a terminal
 * page.
 *
 * <p>A page is returned only if its view is still live after the read, so a lease that ends or a leadership change
 * that releases the view during the read requires a restart. This class neither submits markers nor checks the term:
 * {@link RatisPointNode#confirmScan} does both before a continuation page is read. It holds no lock while it reads.
 */
final class ScanPages {
    /** The serialized size cap of one {@link ScanResponse}, token included. */
    static final int MAX_PAGE_BYTES = 2 * 1_024 * 1_024;
    /**
     * Entries that one step of the iterator passes without finding a value before the page looks at the time. RocksDB
     * still holds a deleted value and its deletion, so this is about half as many deleted keys. It also reads the
     * deleted values, of up to 1 MiB each.
     */
    static final long STEP = 500;
    /** A page ends at the first look at the time after this. Usually only one over many deleted values needs so long. */
    static final Duration MAX_PAGE_TIME = Duration.ofMillis(250);

    /** A row as the iterator gives it, before it is copied into a page. */
    interface Cursor {
        void seekToFirst();

        void seek(byte[] key);

        void next();

        boolean isValid();

        /**
         * The key at the cursor. After a step that stopped with the status {@code Incomplete}, the key at which RocksDB
         * 9.10.0 stopped. RocksDB does not promise that, so {@link ScanPages} proves what it concludes from it.
         */
        byte[] key();

        byte[] value();

        /** Throws if the last seek or next failed, including when it left the cursor invalid. */
        void status() throws RocksDBException;
    }

    /**
     * A page and, unless the view is known to hold no other row, the token that continues the scan. A page whose time
     * ended has a token although it may be empty or the last one with rows.
     */
    record Page(List<ScanRow> rows, ByteString continuation) {
        Page {
            rows = List.copyOf(rows);
        }

        boolean terminal() {
            return continuation == null;
        }

        ScanResponse toResponse() {
            var response = ScanResponse.newBuilder().addAllRows(rows);
            if (continuation != null) {
                response.setContinuation(continuation);
            }
            return response.build();
        }
    }

    /** A verified token of a live view: the scan continues after {@code lastKey}, or begins if that is null. */
    record Continuation(ScanRegistry.Captured view, ByteString lastKey) {}

    /** A storage or invariant failure while reading a page. It was reported to the failure callback first. */
    static final class StorageFailure extends IOException {
        StorageFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final ScanRegistry registry;
    private final ByteString incarnation;
    private final byte[] secret;
    private final BiConsumer<String, Throwable> fence;
    private final Function<RocksIterator, Cursor> cursors;
    private long step = STEP;
    private LongSupplier nanoTime = System::nanoTime;

    ScanPages(ScanRegistry registry, ByteString incarnation, BiConsumer<String, Throwable> fence) {
        this(registry, incarnation, fence, newSecret(), ScanPages::rocksCursor);
    }

    /** Tests choose the key and wrap the iterator to inject failures. */
    ScanPages(ScanRegistry registry, ByteString incarnation, BiConsumer<String, Throwable> fence, byte[] secret,
            Function<RocksIterator, Cursor> cursors) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.incarnation = Objects.requireNonNull(incarnation, "incarnation");
        this.fence = Objects.requireNonNull(fence, "fence");
        if (secret == null || secret.length != ScanToken.KEY_BYTES) {
            throw new IllegalArgumentException("A scan token key holds " + ScanToken.KEY_BYTES + " bytes");
        }
        this.secret = secret.clone();
        this.cursors = Objects.requireNonNull(cursors, "cursors");
    }

    /** Tests choose the step and the clock. */
    void useLimits(long step, LongSupplier nanoTime) {
        this.step = step;
        this.nanoTime = nanoTime;
    }

    private static byte[] newSecret() {
        var secret = new byte[ScanToken.KEY_BYTES];
        new SecureRandom().nextBytes(secret);
        return secret;
    }

    /**
     * The first page of a view that the acquisition has just delivered. A terminal first page releases the view at
     * once, since its response creates no continuation that could replay it.
     */
    Page first(ScanRegistry.Captured view) throws IOException {
        var page = read(view, null);
        if (page.terminal()) {
            registry.release(view.scanId());
        }
        return page;
    }

    /** The token that reads a view from its first row. */
    ByteString begin(ScanRegistry.Captured view) {
        return token(view, ByteString.EMPTY);
    }

    /**
     * The page after {@code continuation.lastKey()}. A terminal continuation keeps the view for
     * {@link ScanRegistry#TERMINAL_HOLD} within its lease, unless it is closed or a new scan needs its pin, so a lost
     * terminal response can be replayed with the same token. The replay returns the same page, unless one of
     * the two ended by time; its own token then continues it while the view lasts.
     */
    Page next(Continuation continuation) throws IOException {
        var page = read(continuation.view(), continuation.lastKey());
        if (page.terminal()) {
            registry.finish(continuation.view().scanId());
        }
        return page;
    }

    /**
     * Checks a token against the live views of this process. A token that is not one in any known form, or whose MAC
     * fails while its scan ID is live, is an invalid argument ({@link IllegalArgumentException}). A token of an unknown
     * version or of a scan ID that is not live here (another process, an earlier run, a released or expired view) requires
     * a restart of the scan.
     */
    Continuation resolve(ByteString token) throws RatisPointNode.ScanRestartRequired {
        ScanToken decoded;
        try {
            decoded = ScanToken.decode(token);
        } catch (ScanToken.Invalid invalid) {
            if (invalid.rejection() == ScanToken.Rejection.UNKNOWN_VERSION) {
                throw new RatisPointNode.ScanRestartRequired(invalid.getMessage());
            }
            throw new IllegalArgumentException(invalid.getMessage());
        }
        var view = registry.captured(decoded.scanId()).orElseThrow(() -> new RatisPointNode.ScanRestartRequired(
                "The scan is not live on this process", registry.ended(decoded.scanId()).orElse(null)));
        if (!decoded.verify(secret, incarnation, view.generation())) {
            throw new IllegalArgumentException("The scan token was not issued for this scan");
        }
        if (decoded.lastKey().isEmpty()) {
            return new Continuation(view, null);
        }
        if (!view.query().contains(decoded.lastKey())) {
            throw new IllegalArgumentException("The scan token's last key lies outside the scan");
        }
        return new Continuation(view, decoded.lastKey());
    }

    /** Checks a token as {@link #resolve} does and keeps its view for another lease. Reads nothing. */
    ScanRegistry.Left renew(ByteString token) throws RatisPointNode.ScanRestartRequired {
        var scanId = resolve(token).view().scanId();
        return registry.sign(scanId).orElseThrow(() -> new RatisPointNode.ScanRestartRequired(
                "The scan is not live on this process", registry.ended(scanId).orElse(null)));
    }

    /**
     * Releases the view of a token (CloseScan). Accepts an unknown, released or expired scan and a token of an unknown
     * version: there is nothing to release. A malformed token, or a token whose MAC fails while its scan is live, is
     * an invalid argument, so a forged token cannot close another caller's scan.
     */
    void close(ByteString token) {
        ScanToken decoded;
        try {
            decoded = ScanToken.decode(token);
        } catch (ScanToken.Invalid invalid) {
            if (invalid.rejection() == ScanToken.Rejection.UNKNOWN_VERSION) {
                return;
            }
            throw new IllegalArgumentException(invalid.getMessage());
        }
        var view = registry.captured(decoded.scanId());
        if (view.isEmpty()) {
            return;
        }
        if (!decoded.verify(secret, incarnation, view.get().generation())) {
            throw new IllegalArgumentException("The scan token was not issued for this scan");
        }
        registry.release(decoded.scanId());
    }

    /** Releases the view of a token this process issued but could not deliver. */
    void releaseFor(ByteString token) {
        try {
            registry.release(ScanToken.decode(token).scanId());
        } catch (ScanToken.Invalid impossible) {
            throw new IllegalStateException("An issued scan token does not decode", impossible);
        }
    }

    private Page read(ScanRegistry.Captured view, ByteString after) throws IOException {
        PinnedSnapshots.Borrow borrow;
        try {
            borrow = registry.borrow(view.scanId());
        } catch (IOException released) {
            throw new RatisPointNode.ScanRestartRequired("The scan view is no longer live: " + released.getMessage());
        }
        Throwable failure = null;
        Page page = null;
        try (borrow) {
            page = readPage(borrow, view, after);
        } catch (RocksDBException | RuntimeException | LinkageError error) {
            failure = error;
        }
        if (failure != null) {
            // The borrow is closed first: fencing takes the state-machine monitor, whose holder may wait for borrowers.
            registry.release(view.scanId());
            var thrown = new StorageFailure("A scan page could not be read", failure);
            try {
                fence.accept("A scan page read failed", failure);
            } catch (RuntimeException fenceFailure) {
                thrown.addSuppressed(fenceFailure);
            }
            throw thrown;
        }
        // The lease may have ended, or the view been released by a leadership change, while the page was read.
        if (registry.captured(view.scanId()).isEmpty()) {
            throw new RatisPointNode.ScanRestartRequired("The scan view ended while its page was read",
                    registry.ended(view.scanId()).orElse(null));
        }
        return page;
    }

    private Page readPage(PinnedSnapshots.Borrow borrow, ScanRegistry.Captured view, ByteString after)
            throws RocksDBException {
        ScanQuery query = view.query();
        var walk = new Walk(borrow, query);
        if (!walk.to(after, false)) {
            return new Page(List.of(), token(view, walk.passed));
        }
        var rows = new ArrayList<ScanRow>();
        long size = 0;
        ByteString previous = after;
        while (true) {
            boolean full = rows.size() == query.limit();
            // The lookahead of a full page needs only the key, not a value of up to 1 MiB.
            var row = eligible(walk.at, query, previous, !full);
            if (row == null) {
                return new Page(rows, null);
            }
            if (full) {
                return new Page(rows, token(view, rows.getLast().getKey()));
            }
            long rowBytes = CodedOutputStream.computeMessageSize(ScanResponse.ROWS_FIELD_NUMBER, row);
            // A token is reserved for every row: the row may not be the last one of the view.
            if (size + rowBytes + tokenFieldBytes(row.getKey()) > MAX_PAGE_BYTES) {
                if (rows.isEmpty()) {
                    throw new IllegalStateException("A legal row does not fit a scan page");
                }
                return new Page(rows, token(view, rows.getLast().getKey()));
            }
            rows.add(row);
            size += rowBytes;
            previous = row.getKey();
            // Out of time, the page ends at its last row, also if no other row may follow.
            if (!walk.to(previous, true) || walk.at.isValid() && walk.late()) {
                return new Page(rows, token(view, previous));
            }
        }
    }

    /**
     * Finds the rows of one page. RocksDB 9.10.0 leaves an iterator that stopped at the limit of a step at the key it
     * looked at last, which may be a deleted one or a row. RocksJava does not promise that key. The walk therefore only
     * uses it to continue, and a second iterator without a limit proves that no row lies before the place where the walk
     * found the next one or ended. The proof reads the same entries again, so a page can take twice its time.
     */
    private final class Walk {
        private final PinnedSnapshots.Borrow borrow;
        private final ScanQuery query;
        private final byte[] upper;
        private final Cursor stepping;
        /** Everything opened after the stepping iterator is closed as soon as the page is done with it. */
        private final int opened;
        private final long began = nanoTime.getAsLong();
        /** On the next row, or not valid at the end of the scan. */
        private Cursor at;
        /** Without a row in time: the scan holds none up to and including this key. */
        private ByteString passed;

        Walk(PinnedSnapshots.Borrow borrow, ScanQuery query) {
            this.borrow = borrow;
            this.query = query;
            this.upper = query.upper() == null ? null : query.upper().toByteArray();
            this.stepping = cursors.apply(borrow.values(upper, step));
            this.opened = borrow.opened();
        }

        boolean late() {
            return nanoTime.getAsLong() - began >= MAX_PAGE_TIME.toNanos();
        }

        /**
         * Moves to the first row after {@code after}, or of the scan if it is null. Returns false if the time ended
         * first. With {@code onRow} the walk is on the row {@code after}, and {@link #passed} is not set then.
         */
        boolean to(ByteString after, boolean onRow) throws RocksDBException {
            boolean found;
            if (onRow && at == stepping) {
                stepping.next();
                found = found(stepping);
            } else {
                borrow.closeAfter(opened);
                found = begin(stepping, query, after);
            }
            at = stepping;
            ByteString stopped = null;
            while (!found) {
                var place = ByteString.copyFrom(stepping.key());
                if (place.isEmpty() || place.size() > PointCommand.MAX_STORED_KEY_BYTES || !query.contains(place)
                        || after != null && ScanQuery.ORDER.compare(place, after) <= 0
                        || stopped != null && ScanQuery.ORDER.compare(place, stopped) <= 0) {
                    return withoutSteps(after);
                }
                stopped = place;
                if (late()) {
                    return !onRow && end(after, stopped);
                }
                // At the place itself, which may be a row.
                stepping.seek(stopped.toByteArray());
                found = found(stepping);
            }
            return stopped == null || firstBefore(stopped.toByteArray(), after) == null || withoutSteps(after);
        }

        /** Ends the page at {@code stopped}, unless a row lies there or, against what RocksDB told, before it. */
        private boolean end(ByteString after, ByteString stopped) throws RocksDBException {
            // The next key in the order has the same bytes and a zero.
            var row = firstBefore(java.util.Arrays.copyOf(stopped.toByteArray(), stopped.size() + 1), after);
            if (row == null) {
                passed = stopped;
                return false;
            }
            return withoutSteps(after);
        }

        /** The first row after {@code after} and before {@code bound}, or null. */
        private ByteString firstBefore(byte[] bound, ByteString after) throws RocksDBException {
            var proof = cursors.apply(borrow.values(bound, 0));
            requireFound(begin(proof, query, after));
            var first = proof.isValid() ? ByteString.copyFrom(proof.key()) : null;
            // A page can need one proof for each of its rows.
            borrow.closeAfter(opened);
            return first;
        }

        /** Finds the next row however many entries lie before it. */
        private boolean withoutSteps(ByteString after) throws RocksDBException {
            at = cursors.apply(borrow.values(upper, 0));
            requireFound(begin(at, query, after));
            return true;
        }

        private static void requireFound(boolean found) {
            if (!found) {
                throw new IllegalStateException("An iterator without a limit stopped at one");
            }
        }
    }

    /** Moves to the first row after {@code after}, or of the scan. Returns false if it stopped before it knows. */
    private static boolean begin(Cursor cursor, ScanQuery query, ByteString after) throws RocksDBException {
        if (after != null) {
            cursor.seek(after.toByteArray());
            if (!found(cursor)) {
                return false;
            }
            if (!cursor.isValid() || !after.equals(ByteString.copyFrom(cursor.key()))) {
                return true;
            }
            cursor.next();
        } else if (query.lower() != null) {
            cursor.seek(query.lower().toByteArray());
        } else {
            cursor.seekToFirst();
        }
        return found(cursor);
    }

    /** Whether the last step found a row or the end, and did not stop at the limit of skipped entries. */
    private static boolean found(Cursor cursor) throws RocksDBException {
        try {
            cursor.status();
            return true;
        } catch (RocksDBException stopped) {
            if (stopped.getStatus() != null && stopped.getStatus().getCode() == Status.Code.Incomplete) {
                return false;
            }
            throw stopped;
        }
    }

    /** The row at the cursor if it lies in the scan after {@code previous}, or null at the end of the scan. */
    private static ScanRow eligible(Cursor cursor, ScanQuery query, ByteString previous, boolean withValue) {
        if (!cursor.isValid()) {
            return null;
        }
        var key = ByteString.copyFrom(cursor.key());
        if (query.upper() != null && ScanQuery.ORDER.compare(key, query.upper()) >= 0) {
            return null;
        }
        if (key.isEmpty() || key.size() > PointCommand.MAX_STORED_KEY_BYTES) {
            throw new IllegalStateException("A stored key has an illegal length of " + key.size() + " bytes");
        }
        if (previous != null && ScanQuery.ORDER.compare(key, previous) <= 0
                || query.lower() != null && ScanQuery.ORDER.compare(key, query.lower()) < 0) {
            throw new IllegalStateException("The iterator moved outside the order of the scan");
        }
        if (!withValue) {
            return ScanRow.newBuilder().setKey(key).build();
        }
        var value = cursor.value();
        if (value.length > PointCommand.MAX_VALUE_BYTES) {
            throw new IllegalStateException("A stored value has an illegal length of " + value.length + " bytes");
        }
        return ScanRow.newBuilder().setKey(key).setValue(ByteString.copyFrom(value)).build();
    }

    private ByteString token(ScanRegistry.Captured view, ByteString lastKey) {
        return ScanToken.issue(secret, incarnation, view.generation(), view.scanId(), lastKey);
    }

    /** The serialized size of the continuation field for a token whose last key is {@code lastKey}. */
    static int tokenFieldBytes(ByteString lastKey) {
        int tokenBytes = 1 + PointCommand.IDENTITY_BYTES + Integer.BYTES + lastKey.size() + ScanToken.MAC_BYTES;
        return CodedOutputStream.computeTagSize(ScanResponse.CONTINUATION_FIELD_NUMBER)
                + CodedOutputStream.computeUInt32SizeNoTag(tokenBytes) + tokenBytes;
    }

    /** The production cursor over a RocksDB iterator. Tests wrap it to inject failures. */
    static Cursor rocksCursor(RocksIterator iterator) {
        return new RocksCursor(iterator);
    }

    /** The production cursor: a RocksDB iterator over a pinned snapshot. */
    private record RocksCursor(RocksIterator iterator) implements Cursor {
        @Override
        public void seekToFirst() {
            iterator.seekToFirst();
        }

        @Override
        public void seek(byte[] key) {
            iterator.seek(key);
        }

        @Override
        public void next() {
            iterator.next();
        }

        @Override
        public boolean isValid() {
            return iterator.isValid();
        }

        @Override
        public byte[] key() {
            return iterator.key();
        }

        @Override
        public byte[] value() {
            return iterator.value();
        }

        @Override
        public void status() throws RocksDBException {
            iterator.status();
        }
    }
}
