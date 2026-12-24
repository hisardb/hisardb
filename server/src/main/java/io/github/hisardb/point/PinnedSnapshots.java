package io.github.hisardb.point;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksIterator;
import org.rocksdb.Slice;
import org.rocksdb.Snapshot;

/**
 * The RocksDB snapshots that scan views pin on one store generation, and every iterator over them (ADR 0004
 * decision 8). In RocksJava 9.10.0 only {@code RocksDB.releaseSnapshot} releases a snapshot, and {@code RocksDB.close}
 * frees the database even while snapshots or iterators are open, so a later release or read uses freed memory. This
 * class therefore owns them all, and {@link #close()} refuses new pins and borrows, waits for every open iterator to
 * be returned and releases every snapshot. The store calls it before it closes the database.
 *
 * <p>The monitor is a leaf lock: it is held only around bookkeeping and the native snapshot calls, never while calling
 * another component, so callers may hold the state-machine, store and registry monitors when they take it. A borrower
 * reads outside it.
 */
final class PinnedSnapshots {
    /** Takes and releases native snapshots. Tests replace it to inject failures. */
    interface Source {
        Snapshot take();

        void release(Snapshot snapshot);
    }

    private final RocksDB db;
    private final ColumnFamilyHandle values;
    private final Source source;
    private final Set<Pin> pins = new HashSet<>();
    private int borrowers;
    private boolean closed;
    /** Bytes that mutations wrote to this generation. Only the applying thread changes it, under the store monitor. */
    private volatile long written;

    PinnedSnapshots(RocksDB db, ColumnFamilyHandle values) {
        this(db, values, new Source() {
            @Override
            public Snapshot take() {
                return db.getSnapshot();
            }

            @Override
            public void release(Snapshot snapshot) {
                db.releaseSnapshot(snapshot);
            }
        });
    }

    PinnedSnapshots(RocksDB db, ColumnFamilyHandle values, Source source) {
        this.db = db;
        this.values = values;
        this.source = source;
    }

    /** One pinned snapshot. Released at most once, when it is released and no borrower holds it any more. */
    static final class Pin {
        private Snapshot snapshot;
        private final long writtenBefore;
        private int borrowers;
        private boolean released;

        private Pin(Snapshot snapshot, long writtenBefore) {
            this.snapshot = snapshot;
            this.writtenBefore = writtenBefore;
        }
    }

    /** Pins the current state of the generation. Fails if the generation is closed or RocksDB gives no snapshot. */
    synchronized Pin pin() throws IOException {
        if (closed) {
            throw new StorageErrors.Inactive("The store generation is closed");
        }
        Snapshot snapshot = source.take();
        if (snapshot == null) {
            throw new StorageErrors.CheckFailed("RocksDB returned no snapshot");
        }
        var pin = new Pin(snapshot, written);
        pins.add(pin);
        return pin;
    }

    @SuppressWarnings("NonAtomicOperationOnVolatileField")
    void wrote(long bytes) {
        written += bytes;
    }

    /** The bytes that mutations wrote since the pin. RocksDB keeps at most that much for it, before amplification. */
    long writtenSince(Pin pin) {
        return written - pin.writtenBefore;
    }

    /** Releases a pin now, or when its last borrower returns. Idempotent. */
    synchronized void release(Pin pin) {
        if (pin.released) {
            return;
        }
        pin.released = true;
        if (pin.borrowers == 0) {
            free(pin);
        }
    }

    /** Lends the pinned snapshot for one page. The caller must close the borrow, and holds no other lock meanwhile. */
    synchronized Borrow borrow(Pin pin) throws IOException {
        if (closed || pin.released) {
            throw new StorageErrors.Inactive("The view is released");
        }
        pin.borrowers++;
        borrowers++;
        return new Borrow(pin, pin.snapshot);
    }

    private synchronized void giveBack(Pin pin) {
        pin.borrowers--;
        borrowers--;
        if (pin.released && pin.borrowers == 0) {
            free(pin);
        }
        if (borrowers == 0) {
            notifyAll();
        }
    }

    private void free(Pin pin) {
        if (pins.remove(pin)) {
            Snapshot snapshot = pin.snapshot;
            pin.snapshot = null;
            source.release(snapshot);
        }
    }

    /**
     * Refuses new pins and borrows, waits until every borrower has returned its iterators and releases every snapshot.
     * Idempotent. The wait is not interruptible, because freeing the database under an open iterator corrupts memory; a
     * borrower copies at most one page. An interrupt is restored afterwards.
     */
    synchronized void close() {
        closed = true;
        boolean interrupted = false;
        while (borrowers > 0) {
            try {
                wait();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        for (Pin pin : List.copyOf(pins)) {
            pin.released = true;
            free(pin);
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    synchronized boolean isClosed() {
        return closed;
    }

    /** How many snapshots this generation holds, released or not, until their borrowers return. */
    synchronized int pinned() {
        return pins.size();
    }

    synchronized int borrowers() {
        return borrowers;
    }

    /** Iterators over one pinned snapshot for one borrower thread. Closing returns them all. */
    final class Borrow implements AutoCloseable {
        private final Pin pin;
        private final Snapshot snapshot;
        private final List<AutoCloseable> resources = new ArrayList<>();
        private boolean returned;

        private Borrow(Pin pin, Snapshot snapshot) {
            this.pin = pin;
            this.snapshot = snapshot;
        }

        /** A new iterator over the user values of the pinned snapshot. Closed with the borrow. */
        RocksIterator values() {
            return values(null, 0);
        }

        /**
         * The same below {@code upper}, or without an upper bound if it is null. A seek or next that passes more than
         * {@code maxSkipped} entries without finding a value stops with the status {@code Incomplete}; 0 sets no limit.
         */
        RocksIterator values(byte[] upper, long maxSkipped) {
            if (returned) {
                throw new IllegalStateException("The borrow is returned");
            }
            var options = new ReadOptions().setSnapshot(snapshot).setMaxSkippableInternalKeys(maxSkipped);
            resources.add(options);
            if (upper != null) {
                // The iterator reads the bound until it is closed.
                var bound = new Slice(upper);
                resources.add(resources.size() - 1, bound);
                options.setIterateUpperBound(bound);
            }
            var iterator = db.newIterator(values, options);
            resources.add(iterator);
            return iterator;
        }

        /** A mark for {@link #closeAfter}: what is open now stays open. */
        int opened() {
            return resources.size();
        }

        /** Closes the iterators that were opened after the mark. */
        void closeAfter(int opened) {
            RuntimeException failure = null;
            while (resources.size() > opened) {
                try {
                    resources.removeLast().close();
                } catch (Exception e) {
                    if (failure == null) {
                        failure = new IllegalStateException("Could not close a view iterator", e);
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public void close() {
            if (returned) {
                return;
            }
            returned = true;
            try {
                closeAfter(0);
            } finally {
                giveBack(pin);
            }
        }
    }
}
