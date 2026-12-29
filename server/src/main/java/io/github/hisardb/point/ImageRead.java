package io.github.hisardb.point;

import java.io.IOException;
import java.time.Duration;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Reads the published image of a voter when a replacement asks for it, so that damage is found while the old group still
 * goes on (ADR 0009, amendment M2B-07). A checkpoint takes the tables that it keeps from the image before without reading
 * them, and the next group starts from such a one.
 */
final class ImageRead {
    enum State { READING, WHOLE, DAMAGED, REPAIRING }

    /**
     * {@code damage} says what is wrong with a damaged image, and {@code notRepaired} why the voter did not begin the
     * repair that was asked for. Both are empty otherwise.
     */
    record Answer(State state, String damage, String notRepaired) {
        static final Answer READING = new Answer(State.READING, "", "");
        static final Answer WHOLE = new Answer(State.WHOLE, "", "");
    }

    /** A read that began longer ago does not count any more, unless it took more than half of that time. */
    static final Duration MAX_AGE = Duration.ofMinutes(10);

    private static final System.Logger LOG = System.getLogger(ImageRead.class.getName());

    private final LocalCheckpoints checkpoints;
    private final String voter;
    private final long maxAgeNanos;
    private final LongSupplier nanoTime;
    private final Consumer<Throwable> ioErrors;
    private volatile boolean closed;
    private boolean reads;
    private long tookNanos;
    /** The image that the last read found damaged, and what is wrong with it, or null. */
    private String damagedImage;
    private String damage;

    /** @param ioErrors receives an I/O error of the local storage (ADR 0007) */
    ImageRead(LocalCheckpoints checkpoints, String voter, Duration maxAge, LongSupplier nanoTime,
            Consumer<Throwable> ioErrors) {
        this.checkpoints = checkpoints;
        this.voter = voter;
        this.maxAgeNanos = maxAge.toNanos();
        this.nanoTime = nanoTime;
        this.ioErrors = ioErrors;
    }

    /** Says what is known, and begins to read if that is not enough. It does not wait for the read. */
    Answer ask() throws IOException {
        var current = checkpoints.current();
        synchronized (this) {
            if (closed) {
                throw new StorageErrors.Inactive("The voter is closing");
            }
            if (reads) {
                return Answer.READING;
            }
            if (current.isEmpty()) {
                // The next image is the first one, and every table of it is read when it is written.
                return Answer.WHOLE;
            }
            if (current.get().imageName().equals(damagedImage)) {
                return new Answer(State.DAMAGED, damage, "");
            }
            var since = checkpoints.readSince();
            if (since.isPresent()
                    && nanoTime.getAsLong() - since.getAsLong() <= Math.max(maxAgeNanos, 2 * tookNanos)) {
                return Answer.WHOLE;
            }
            Thread.ofPlatform().daemon().name("hisardb-image-read-" + voter).start(this::read);
            reads = true;
            return Answer.READING;
        }
    }

    private void read() {
        long began = nanoTime.getAsLong();
        String image = null;
        String found = null;
        try (var pin = checkpoints.pin()) {
            if (pin != null) {
                image = pin.published().imageName();
                pin.read(() -> closed);
                LOG.log(System.Logger.Level.INFO, voter + ": read its image of "
                        + (pin.published().manifest().totalBytes() >> 20) + " MiB for a replacement, and it is whole. It took "
                        + (nanoTime.getAsLong() - began) / 1_000_000 + " ms");
            }
        } catch (StorageErrors.BaseDamaged | StorageErrors.CheckFailed damaged) {
            found = String.valueOf(damaged.getMessage());
            LOG.log(System.Logger.Level.WARNING, voter + ": the image that the voter would start from is damaged: "
                    + found);
        } catch (IOException | RuntimeException | Error failed) {
            if (StorageErrors.isIoError(failed)) {
                ioErrors.accept(failed);
            } else if (!closed) {
                LOG.log(System.Logger.Level.WARNING, voter + ": the image could not be read; the next question tries again",
                        failed);
            }
        } finally {
            synchronized (this) {
                reads = false;
                tookNanos = nanoTime.getAsLong() - began;
                damagedImage = found == null ? null : image;
                damage = found;
            }
        }
    }

    /** Ends a read that is under way at its next file. */
    void close() {
        closed = true;
    }
}
