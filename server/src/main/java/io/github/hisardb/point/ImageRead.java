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
    enum State {
        READING, WHOLE, DAMAGED, REPAIRING,
        /** The voter has no image yet. Its next one is read when it is written, but it has none to give to a peer. */
        NONE
    }

    /**
     * {@code damage} says what is wrong with a damaged image, and {@code notRepaired} why the voter cannot take another one
     * now. Both are empty otherwise.
     */
    record Answer(State state, String damage, String notRepaired) {
        static final Answer READING = new Answer(State.READING, "", "");
        static final Answer WHOLE = new Answer(State.WHOLE, "", "");
        static final Answer NONE = new Answer(State.NONE, "", "");
    }

    /** A read that began longer ago does not count any more, unless it took more than half of that time. */
    static final Duration MAX_AGE = Duration.ofMinutes(10);
    /** The same for the image that another voter is to take in place of a damaged one. */
    static final Duration SOURCE_AGE = Duration.ofMinutes(1);

    private static final System.Logger LOG = System.getLogger(ImageRead.class.getName());

    private final LocalCheckpoints checkpoints;
    private final String voter;
    private final long maxAgeNanos;
    private final LongSupplier nanoTime;
    private final Consumer<Throwable> ioErrors;
    private volatile boolean closed;
    private boolean reads;
    /** How long the last read took that found nothing wrong. */
    private long tookNanos;
    /** The image that the last read found damaged in another way than by its files, and what is wrong with it, or null. */
    private String damagedImage;
    private String damage;
    /** Whether a start would see that damage as one that a peer can repair. */
    private boolean replaceable;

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
        return ask(false);
    }

    /** With {@code asSource}, only a read counts that is as recent as {@link #SOURCE_AGE}. */
    Answer ask(boolean asSource) throws IOException {
        var current = checkpoints.current();
        synchronized (this) {
            if (closed) {
                throw new StorageErrors.Inactive("The voter is closing");
            }
            if (reads) {
                return Answer.READING;
            }
            if (current.isEmpty()) {
                return Answer.NONE;
            }
            var files = checkpoints.damagedFiles();
            if (!files.isEmpty()) {
                return new Answer(State.DAMAGED, "files that differ from their digests: " + String.join(", ", files), "");
            }
            if (current.get().imageName().equals(damagedImage)) {
                return new Answer(State.DAMAGED, damage,
                        replaceable ? "" : "a restart would not take another image for this");
            }
            var since = checkpoints.readSince();
            long age = asSource ? Math.min(maxAgeNanos, SOURCE_AGE.toNanos()) : maxAgeNanos;
            if (since.isPresent() && nanoTime.getAsLong() - since.getAsLong() <= Math.max(age, 2 * tookNanos)) {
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
        boolean byFiles = false;
        boolean whole = false;
        boolean repairs = false;
        try (var pin = checkpoints.pin()) {
            if (pin != null) {
                image = pin.published().imageName();
                pin.read(() -> closed);
                LOG.log(System.Logger.Level.INFO, voter + ": read its image of "
                        + (pin.published().manifest().totalBytes() >> 20) + " MiB for a replacement, and it is whole. It took "
                        + (nanoTime.getAsLong() - began) / 1_000_000 + " ms");
                whole = true;
            }
        } catch (StorageErrors.BaseDamaged | StorageErrors.CheckFailed damaged) {
            found = String.valueOf(damaged.getMessage());
            repairs = damaged instanceof StorageErrors.BaseDamaged;
            byFiles = damaged instanceof StorageErrors.BaseDamaged base && !base.files.isEmpty();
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
                if (whole) {
                    tookNanos = nanoTime.getAsLong() - began;
                }
                // Damaged files are remembered with the files, because the next image has them too.
                damagedImage = found == null || byFiles ? null : image;
                damage = found;
                replaceable = repairs;
            }
        }
    }

    /** Ends a read that is under way at its next file. */
    void close() {
        closed = true;
    }
}
