package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The scans of one serving process (ADR 0004 decisions 2, 3 and 8). A scan starts as a reservation, made before its
 * marker is submitted, which charges the pin budget. The marker's apply moves it once to captured, with a pinned
 * snapshot, or the reservation is released. Every release returns the budget and the pin.
 *
 * <p>The monitor sits between the store monitor and the {@link PinnedSnapshots} monitor in the lock order: capture
 * takes it inside ordered apply, and it calls only into {@link PinnedSnapshots} while held. It never takes the
 * state-machine or store monitor and never waits.
 */
final class ScanRegistry implements AutoCloseable {
    static final int MAX_PINS = 64;
    static final Duration LEASE = Duration.ofSeconds(30);
    static final Duration SWEEP = Duration.ofSeconds(1);

    private final LongSupplier nanos;
    private final int maxPins;
    private final long leaseNanos;
    private final SecureRandom random = new SecureRandom();
    private final Map<ByteString, View> views = new HashMap<>();
    private long releaseFailures;
    private ScheduledExecutorService sweeper;
    private boolean closed;

    /** The registry is full: the scan is refused before anything is submitted. */
    static final class CapacityExhausted extends IOException {
        CapacityExhausted() {
            super("All " + MAX_PINS + " scan pins of this process are in use");
        }
    }

    /** What a captured view is bound to (ADR 0004 decision 4). */
    record Captured(ByteString scanId, ScanQuery query, long term, ByteString generation) {}

    private static final class View {
        final ByteString scanId;
        final ScanQuery query;
        final long term;
        final ByteString generation;
        final long deadline;
        PinnedSnapshots pins;
        PinnedSnapshots.Pin pin;

        View(ByteString scanId, ScanQuery query, long term, ByteString generation, long deadline) {
            this.scanId = scanId;
            this.query = query;
            this.term = term;
            this.generation = generation;
            this.deadline = deadline;
        }

        boolean captured() {
            return pin != null;
        }

        Captured describe() {
            return new Captured(scanId, query, term, generation);
        }
    }

    ScanRegistry() {
        this(System::nanoTime, MAX_PINS, LEASE);
    }

    ScanRegistry(LongSupplier nanos, int maxPins, Duration lease) {
        if (maxPins < 1 || lease.isNegative() || lease.isZero()) {
            throw new IllegalArgumentException("Invalid scan registry limits");
        }
        this.nanos = Objects.requireNonNull(nanos, "nanos");
        this.maxPins = maxPins;
        this.leaseNanos = lease.toNanos();
    }

    /** Expires leases on a timer as well as on access. Stopped by {@link #close()}. */
    synchronized void startSweeper() {
        if (sweeper != null || closed) {
            return;
        }
        sweeper = Executors.newSingleThreadScheduledExecutor(task -> {
            var thread = new Thread(task, "point-scan-sweeper");
            thread.setDaemon(true);
            return thread;
        });
        // An exception would cancel a periodic task for good, so the sweep never lets one escape.
        sweeper.scheduleWithFixedDelay(() -> {
            try {
                expire();
            } catch (RuntimeException unexpected) {
                countReleaseFailure();
            }
        }, SWEEP.toNanos(), SWEEP.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Reserves a pin for a scan that the caller is about to submit as leader of {@code term} on the store
     * {@code generation}. The lease starts now and is not renewed. Returns the new random scan ID.
     */
    synchronized ByteString reserve(ScanQuery query, long term, ByteString generation) throws IOException {
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(generation, "generation");
        if (closed) {
            throw new RatisPointNode.UnavailableException("The point node is closing");
        }
        expireLocked();
        if (views.size() >= maxPins) {
            throw new CapacityExhausted();
        }
        ByteString scanId;
        do {
            byte[] bytes = new byte[PointCommand.IDENTITY_BYTES];
            random.nextBytes(bytes);
            scanId = ByteString.copyFrom(bytes);
        } while (views.containsKey(scanId));
        views.put(scanId, new View(scanId, query, term, generation, nanos.getAsLong() + leaseNanos));
        return scanId;
    }

    /**
     * Runs inside ordered apply, under the store monitor, after the marker's progress is persisted. Pins a snapshot
     * only for a live reservation of this process whose term equals the marker entry's term and whose generation is
     * the applying store's, and only while this node applies as leader. A reservation that fails any of these checks
     * is released. Never throws: a failed capture fails only its scan, never the apply.
     */
    synchronized boolean capture(ByteString scanId, long entryTerm, boolean leader, ByteString generation,
            PinnedSnapshots pins) {
        var view = views.get(scanId);
        if (view == null || view.captured()) {
            return false;
        }
        if (closed || !leader || view.term != entryTerm || !view.generation.equals(generation)
                || expired(view, nanos.getAsLong())) {
            releaseLocked(view);
            return false;
        }
        try {
            view.pin = pins.pin();
            view.pins = pins;
            return true;
        } catch (IOException | RuntimeException | LinkageError failure) {
            releaseLocked(view);
            return false;
        }
    }

    /** The captured, unexpired view of a scan, if there is one. */
    synchronized Optional<Captured> captured(ByteString scanId) {
        var view = live(scanId);
        return view == null || !view.captured() ? Optional.empty() : Optional.of(view.describe());
    }

    /**
     * Lends the pinned snapshot of a captured, unexpired view. The caller copies rows out, holds no state-machine or
     * node lock meanwhile, and closes the borrow before it replies.
     */
    synchronized PinnedSnapshots.Borrow borrow(ByteString scanId) throws IOException {
        var view = live(scanId);
        if (view == null || !view.captured()) {
            throw new IOException("No captured view for this scan");
        }
        return view.pins.borrow(view.pin);
    }

    /** Releases a reservation or view. Idempotent; an unknown ID is ignored. */
    synchronized void release(ByteString scanId) {
        var view = views.get(scanId);
        if (view != null) {
            releaseLocked(view);
        }
    }

    /** Releases every view of a store generation, before that generation closes or is replaced. */
    synchronized int releaseGeneration(ByteString generation) {
        return releaseWhere(view -> view.generation.equals(generation));
    }

    /** Releases everything: on a leadership or term change and at shutdown. */
    synchronized int releaseAll() {
        return releaseWhere(view -> true);
    }

    /** Releases every view whose lease has run out. Runs on the sweeper and on access. */
    synchronized int expire() {
        return expireLocked();
    }

    /** Native releases that threw. Each one leaves a snapshot that only the generation's close releases. */
    synchronized long releaseFailures() {
        return releaseFailures;
    }

    private synchronized void countReleaseFailure() {
        releaseFailures++;
    }

    /** Reservations and views that hold the budget. */
    synchronized int size() {
        return views.size();
    }

    @Override
    public void close() {
        ScheduledExecutorService stopping;
        synchronized (this) {
            closed = true;
            releaseAll();
            stopping = sweeper;
            sweeper = null;
        }
        if (stopping != null) {
            stopping.shutdownNow();
        }
    }

    private View live(ByteString scanId) {
        var view = views.get(scanId);
        if (view != null && expired(view, nanos.getAsLong())) {
            releaseLocked(view);
            return null;
        }
        return view;
    }

    private int expireLocked() {
        long now = nanos.getAsLong();
        return releaseWhere(view -> expired(view, now));
    }

    private boolean expired(View view, long now) {
        return now - view.deadline >= 0;
    }

    private int releaseWhere(java.util.function.Predicate<View> condition) {
        List<View> matching = new ArrayList<>();
        for (View view : views.values()) {
            if (condition.test(view)) {
                matching.add(view);
            }
        }
        matching.forEach(this::releaseLocked);
        return matching.size();
    }

    private void releaseLocked(View view) {
        views.remove(view.scanId);
        if (view.captured()) {
            try {
                view.pins.release(view.pin);
            } catch (RuntimeException failure) {
                // The budget is returned anyway; the generation's close still releases the snapshot.
                releaseFailures++;
            }
        }
    }
}
