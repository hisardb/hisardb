package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import io.github.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Exclusive owner of one group's published local checkpoint. A published checkpoint is an immutable image directory
 * named by a digest-bound pointer file. Publication is the atomic replacement of that pointer followed by a sync of the
 * directory that holds it. Until that sync returns, nothing may purge log entries on the strength of the new image.
 *
 * <p>Pins do not outlive their owner: closing the owner releases the root, and a successor may prune a pinned
 * image. Layout: {@code publisher.lock}, {@code staging/} for unpublished stages, {@code images/} for published and
 * superseded images, {@code pointer} and a transient {@code pointer.tmp}. All callers go through one monitor. Every
 * publication compares its stage with what was read of it under that monitor and rechecks its ticket and the published position
 * immediately before the switch. If the switch may have happened but cannot be confirmed durable, the owner fences
 * itself and a restart decides from the surviving pointer.
 */
final class CheckpointPublisher implements AutoCloseable {
    static final String STAGING = "staging";
    static final String IMAGES = "images";
    static final String POINTER = "pointer";
    static final String POINTER_TMP = "pointer.tmp";
    static final String LOCK_FILE = "publisher.lock";

    private static final int POINTER_MAGIC = 0x48534355; // HSCU
    private static final int POINTER_VERSION = 1;
    private static final int MAX_POINTER_BYTES = 4 * 1024;
    private static final int MAX_NAME_BYTES = 128;
    private static final Pattern IMAGE_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    // The values keep the lock channels reachable, as in VoterGenesis.
    private static final Map<Object, Object> LOCKS_IN_THIS_PROCESS = new ConcurrentHashMap<>();

    /** Steps at which a test may abandon a publication to model process termination. */
    enum Cut {
        MANIFEST_CHECKED, IMAGE_MOVED, IMAGE_SYNCED, POINTER_STAGED, POINTER_SWITCHED, DIRECTORY_SYNCED
    }

    @FunctionalInterface
    interface Hook {
        void at(Cut cut) throws IOException;
    }

    /** A durable base. Its position is the checkpoint's own, never a later one. */
    record Published(long term, long index, String imageName, Path directory, CheckpointManifest manifest) {
        Path data() {
            return directory.resolve(CheckpointStage.DATA);
        }
    }

    /** Binds a publisher's right to publish to one owner generation. Only {@link #begin()} creates one. */
    static final class Ticket {
        private final CheckpointPublisher owner;
        private final long generation;

        private Ticket(CheckpointPublisher owner, long generation) {
            this.owner = owner;
            this.generation = generation;
        }
    }

    /** The caller's stage is older than, or conflicts with, the published checkpoint, or its ticket is retired. */
    static final class PublicationRejectedException extends IOException implements StorageErrors.Classified {
        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }

        PublicationRejectedException(String message) {
            super(message);
        }
    }

    /**
     * What the process that published an image knows of it: its name, the digest of its manifest, and the stamps of its
     * files when they were read or matched. It lives in memory only, so it says nothing after a restart of the process.
     * {@code allRead} is false if tables were matched with an older image: nobody may have read those for long.
     */
    record Evidence(String image, com.google.protobuf.ByteString manifestDigest,
            Map<String, CheckpointStage.Stamp> stamps, boolean allRead) {}

    /** Keeps one image in place, for example while it is transferred. */
    final class Pin implements AutoCloseable {
        private final Published published;
        private final String image;
        /** As they were published, or null if nobody knows. */
        private final Map<String, CheckpointStage.Stamp> publishedStamps = stamps;
        private boolean released;

        private Pin(Published published) {
            this.published = published;
            this.image = published.imageName();
        }

        /** The published base this pin keeps in place. */
        Published published() {
            return published;
        }

        /**
         * Reads the whole image and compares it with its manifest. If this publisher has just done that, when it opened
         * the image or took it over, then it compares only the stamps of the files, once.
         */
        Published verify(Identity expected, long limit) throws IOException {
            synchronized (CheckpointPublisher.this) {
                ensureUsable();
                if (released) {
                    throw new StorageErrors.Inactive("Checkpoint pin is closed");
                }
                if (!identity.equals(expected)) {
                    throw new StorageErrors.CheckFailed(
                            "Checkpoint belongs to a different group, incarnation or voter configuration");
                }
                var stamps = justRead;
                justRead = null;
                if (stamps != null && published == current && published.manifest().totalBytes() <= limit) {
                    CheckpointStage.checkStamps(published.directory(), identity, published.manifest(), stamps);
                } else {
                    verifyPublished(published, Math.min(limit, maxBytes));
                }
                return published;
            }
        }

        /**
         * Reads the whole image and compares it with its manifest, without keeping others from this publisher.
         * {@code givenUp} is asked before each file. A pin does not outlive its publisher: once that is closed, the next
         * owner may delete the image, which is not a failure of the device.
         */
        void read(java.util.function.BooleanSupplier givenUp) throws IOException {
            synchronized (CheckpointPublisher.this) {
                ensureUsable();
                if (released) {
                    throw new StorageErrors.Inactive("Checkpoint pin is closed");
                }
            }
            try {
                long began = System.nanoTime();
                var read = CheckpointStage.verify(published.directory(), identity, maxBytes, givenUp);
                if (!read.manifest().equals(published.manifest())) {
                    throw new StorageErrors.CheckFailed("The pinned checkpoint manifest changed after publication");
                }
                wasRead(image, read.stamps(), began);
            } catch (IOException failed) {
                synchronized (CheckpointPublisher.this) {
                    ensureUsable();
                    if (failed instanceof StorageErrors.BaseDamaged found) {
                        found.files.forEach((name, seen) -> damaged.put(name, java.util.Set.copyOf(java.util.List.of(seen,
                                publishedStamps == null ? seen : publishedStamps.getOrDefault(name, seen)))));
                    }
                }
                throw failed;
            }
        }

        /**
         * Remembers that {@link #read} met an I/O error, for a caller that goes on after it. The file that it names counts
         * as unreadable in this image and in later ones that share it. No file counts as read any more, because without a
         * name nobody knows where the error was.
         */
        void wasUnreadable(Throwable failed) {
            synchronized (CheckpointPublisher.this) {
                readAt = Map.of();
                if (failed instanceof StorageErrors.Unreadable found) {
                    var seen = new java.util.HashSet<CheckpointStage.Stamp>();
                    if (found.stamp != null) {
                        seen.add(found.stamp);
                    }
                    if (publishedStamps != null && publishedStamps.containsKey(found.file)) {
                        seen.add(publishedStamps.get(found.file));
                    }
                    unreadable.put(found.file, new NotRead(seen, String.valueOf(found.getMessage())));
                } else {
                    unreadableImage = image;
                }
                lookForUnreadable();
            }
        }

        @Override
        public void close() {
            synchronized (CheckpointPublisher.this) {
                if (!released) {
                    released = true;
                    pins.merge(image, -1, Integer::sum);
                    pins.remove(image, 0);
                    pruneSuperseded();
                }
            }
        }
    }

    private final Path root;
    private final Path staging;
    private final Path images;
    private final Identity identity;
    private final Identity legacyIdentity;
    private final long maxBytes;

    /** The logical size limit of one image this publisher stages, publishes or adopts. */
    long maxBytes() {
        return maxBytes;
    }
    private final Hook hook;
    private final Object fileIdentity;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final Map<String, Integer> pins = new HashMap<>();
    /** Written under this. */
    private volatile Published current;
    /** The stamps of the files of {@link #current} if all of them were read just now, for its first use; otherwise null. */
    private Map<String, CheckpointStage.Stamp> justRead;
    /** The stamps of the files of {@link #current} when each of them was read, or matched, or null if nobody knows. */
    private Map<String, CheckpointStage.Stamp> stamps;
    /** Whether all files of {@link #current} were read when they had these stamps. */
    private boolean allRead;
    private boolean openedUnread;
    /**
     * When the last whole read of each file of {@link #current} began, by {@link System#nanoTime}. A file that this owner
     * did not read is missing.
     */
    private Map<String, Long> readAt = Map.of();
    /**
     * The files that a read found damaged, with the stamps of the publication and of the read, which differ if the damage
     * changed them. Later images share the files until a compaction replaces them, and have the stamps of the read.
     */
    private final Map<String, java.util.Set<CheckpointStage.Stamp>> damaged = new HashMap<>();
    /** The same for files that a read could not read, see {@link Pin#wasUnreadable}. */
    private final Map<String, NotRead> unreadable = new HashMap<>();
    /** The last image whose read met an I/O error that names no file, or null. */
    private String unreadableImage;
    /** Written under this, after each change of what it depends on. */
    private volatile boolean currentUnreadable;
    private final AtomicLong generation = new AtomicLong();
    private IOException failure;
    private boolean closed;
    private volatile java.util.function.Consumer<Throwable> ioErrors = error -> {};

    private CheckpointPublisher(Path root, Identity identity, Identity legacyIdentity, long maxBytes, Hook hook,
            Object fileIdentity, FileChannel lockChannel, FileLock lock) {
        this.root = root;
        this.staging = root.resolve(STAGING);
        this.images = root.resolve(IMAGES);
        this.identity = identity;
        this.legacyIdentity = legacyIdentity;
        this.maxBytes = maxBytes;
        this.hook = hook;
        this.fileIdentity = fileIdentity;
        this.lockChannel = lockChannel;
        this.lock = lock;
    }

    /** Creates a new checkpoint root for a fresh voter. The directory must not exist. */
    static CheckpointPublisher create(Path root, Identity identity, long maxBytes) throws IOException {
        return create(root, identity, maxBytes, cut -> {});
    }

    static CheckpointPublisher create(Path root, Identity identity, long maxBytes, Hook hook) throws IOException {
        Path absolute = root.toAbsolutePath();
        Files.createDirectory(absolute);
        Files.createFile(absolute.resolve(LOCK_FILE));
        Files.createDirectory(absolute.resolve(STAGING));
        Files.createDirectory(absolute.resolve(IMAGES));
        force(absolute.resolve(STAGING));
        force(absolute.resolve(IMAGES));
        force(absolute);
        force(absolute.getParent());
        return open(absolute, identity, maxBytes, hook);
    }

    static CheckpointPublisher open(Path root, Identity identity, long maxBytes) throws IOException {
        return open(root, identity, maxBytes, cut -> {});
    }

    /**
     * Takes exclusive ownership, validates the surviving pointer and its image, and removes only unpublished leftovers.
     * A damaged pointer or image is an error. Recovery never silently falls back to an older checkpoint.
     */
    static CheckpointPublisher open(Path root, Identity identity, long maxBytes, Hook hook) throws IOException {
        return open(root, identity, maxBytes, hook, true);
    }

    /**
     * Like {@link #open(Path, Identity, long, Hook)}. With {@code pruneOnOpen} false, superseded images stay until the
     * caller has used the base and calls {@link #pruneSuperseded()}. A restart needs that order, because it may reject
     * the published base after opening, and must not have removed a newer image first.
     */
    static CheckpointPublisher open(Path root, Identity identity, long maxBytes, Hook hook, boolean pruneOnOpen)
            throws IOException {
        return open(root, identity, null, maxBytes, hook, pruneOnOpen, null);
    }

    /**
     * Supplies the legacy identity only for validating a base already named by this root's pointer. With {@code evidence}
     * of the published image, only the stamps of its files are compared; if they differ, or it is about another image,
     * the image is read as always.
     */
    static CheckpointPublisher open(Path root, Identity identity, Identity legacyIdentity, long maxBytes, Hook hook,
            boolean pruneOnOpen, Evidence evidence) throws IOException {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(hook, "hook");
        if (legacyIdentity != null && (!legacyIdentity.groupId().equals(identity.groupId())
                || !legacyIdentity.incarnation().equals(identity.incarnation()))) {
            throw new IllegalArgumentException("Legacy checkpoint identity must name the same group and incarnation");
        }
        if (maxBytes < 1) {
            throw new IllegalArgumentException("Invalid size limit");
        }
        Path absolute = root.toAbsolutePath();
        CheckpointPublisher owner = acquire(absolute, identity, legacyIdentity, maxBytes, hook);
        try {
            owner.requireOwnedDirectories();
            owner.recover(pruneOnOpen, evidence);
            return owner;
        } catch (IOException | RuntimeException | Error failure) {
            owner.release(failure);
            throw failure;
        }
    }

    /** The directory in which callers create stages for this owner. */
    Path stagingDirectory() {
        return staging;
    }

    synchronized Ticket begin() throws IOException {
        ensureUsable();
        return new Ticket(this, generation.get());
    }

    /**
     * Invalidates every outstanding ticket, for example when its division or install attempt is retired. It does not
     * wait for a publication in flight. That publication fails at its recheck right before the pointer switch. A
     * retirement that arrives after the switch cannot undo it, so callers that must exclude a publisher wait for or
     * fence it first. Retiring a closed or fenced owner is allowed.
     */
    void retire() {
        generation.incrementAndGet();
    }

    /** True when no pointer decides but image directories exist, which a lost pointer and a first-publish crash share. */
    synchronized boolean hasUnreferencedImages() throws IOException {
        ensureUsable();
        return current == null && !imageNames().isEmpty();
    }

    /** The published base, if any. Fails while the owner is fenced by an uncertain publication. */
    synchronized java.util.Optional<Published> current() throws IOException {
        ensureUsable();
        return java.util.Optional.ofNullable(current);
    }

    /** The size of the published image, or 0 without one. It does not wait for a publication that runs. */
    long imageBytes() {
        var published = current;
        return published == null ? 0 : published.manifest().totalBytes();
    }

    /** Pins the published base if there is one, in one step. */
    synchronized Pin pinIfPublished() throws IOException {
        ensureUsable();
        return current == null ? null : pin();
    }

    synchronized Pin pin() throws IOException {
        ensureUsable();
        if (current == null) {
            throw new StorageErrors.CheckFailed("No published checkpoint to pin");
        }
        pins.merge(current.imageName(), 1, Integer::sum);
        return new Pin(current);
    }

    /**
     * Publishes {@code stage}, a direct child of the staging directory. Returns only after the image is verified and
     * synced under this owner and the pointer replacement and its directory sync have succeeded. A stage at the
     * published position with the same term is discarded. This relies on the equal (term, index) naming the same
     * committed prefix, and the published image is re-verified before it is returned. A stage that fails after it was
     * moved into the owner's private image directory is discarded.
     */
    synchronized Published publish(Ticket ticket, Path stage) throws IOException {
        ensureUsable();
        requireCurrent(ticket);
        Path realStage = requireStage(stage);
        // Cheap checks first. Nothing is hashed until the stage sits in the owner's private directory.
        CheckpointManifest manifest = CheckpointStage.readManifest(realStage, identity);
        return publishChecked(ticket, realStage, manifest, false, image -> {
            // Only this owner can reach the image now, so what is verified is what the pointer will name.
            var verified = CheckpointStage.verify(image, identity, maxBytes);
            if (!verified.manifest().equals(manifest)) {
                throw new StorageErrors.CheckFailed("The staged image changed after its manifest was checked");
            }
            return verified.stamps();
        }, true, Map.of());
    }

    /**
     * Publishes a stage that arrived from a peer and was verified as a whole. As for one that this process sealed, the
     * stamps of its files are compared after the move instead of reading them again.
     */
    synchronized Published publish(Ticket ticket, CheckpointStage.Staged verified) throws IOException {
        ensureUsable();
        requireCurrent(ticket);
        Path realStage = requireStage(verified.directory());
        CheckpointStage.checkStamps(realStage, identity, verified.manifest(), verified.stamps());
        return publishChecked(ticket, realStage, verified.manifest(), false, image -> {
            CheckpointStage.checkStamps(image, identity, verified.manifest(), verified.stamps());
            return verified.stamps();
        }, true, Map.of());
    }

    /**
     * Publishes a stage this process sealed (ADR 0009 decision B). Instead of rehashing the image after the move, it
     * checks the metadata fence: the same manifest, file names and file stamps as when each file was hashed or matched.
     * Everything else is as in {@link #publish(Ticket, Path)}. The full verification remains at open and for pins.
     */
    synchronized Published publish(Ticket ticket, CheckpointStage.Sealed sealed) throws IOException {
        return publish(ticket, sealed, false);
    }

    /**
     * Like {@link #publish(Ticket, CheckpointStage.Sealed)}. With {@code replaceEqual}, a stage at the published
     * position with the same term replaces the published image instead of being discarded (ADR 0009 decision E). Both
     * images hold the same committed prefix in different files, so an image is named by its pointer's image name and
     * manifest digest, never by its position alone. The replaced image stays while it is pinned.
     */
    synchronized Published publish(Ticket ticket, CheckpointStage.Sealed sealed, boolean replaceEqual)
            throws IOException {
        ensureUsable();
        requireCurrent(ticket);
        Path realStage = requireStage(sealed.directory());
        CheckpointStage.checkSealed(realStage, identity, sealed);
        return publishChecked(ticket, realStage, sealed.manifest(), replaceEqual, image -> {
            CheckpointStage.checkSealed(image, identity, sealed);
            return sealed.stamps();
        }, false, sealed.readAt());
    }

    @FunctionalInterface
    private interface ImageCheck {
        /** Returns the stamps of the files. */
        Map<String, CheckpointStage.Stamp> check(Path image) throws IOException;
    }

    private Path requireStage(Path stage) throws IOException {
        Path realStage = stage.toAbsolutePath();
        if (!staging.equals(realStage.getParent()) || !Files.isDirectory(realStage, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("A stage must be a directory directly inside the staging directory");
        }
        return realStage;
    }

    private Published publishChecked(Ticket ticket, Path realStage, CheckpointManifest manifest, boolean replaceEqual,
            ImageCheck afterMove, boolean readAll, Map<String, Long> read) throws IOException {
        if (manifest.totalBytes() > maxBytes) {
            throw new StorageErrors.CheckFailed("Checkpoint manifest exceeds the size limit");
        }
        if (current != null) {
            if (manifest.index() < current.index()) {
                throw new PublicationRejectedException("Stage position " + manifest.index()
                        + " is below the published position " + current.index());
            }
            if (manifest.index() == current.index() && manifest.term() != current.term()) {
                throw new PublicationRejectedException("Stage and published checkpoint disagree on the term at index "
                        + manifest.index());
            }
            if (manifest.index() > current.index() && manifest.term() < current.term()) {
                throw new PublicationRejectedException("Stage term " + manifest.term()
                        + " is below the published term " + current.term() + " at a higher index");
            }
            if (manifest.index() == current.index() && !replaceEqual) {
                verifyPublished(current, maxBytes);
                CheckpointStage.deleteTree(realStage);
                return current;
            }
        }
        hook.at(Cut.MANIFEST_CHECKED);

        String name = "image-" + String.format("%020d", manifest.index()) + "-" + UUID.randomUUID();
        Path image = images.resolve(name);
        Path pointerTmp = root.resolve(POINTER_TMP);
        final Map<String, CheckpointStage.Stamp> checked;
        try {
            CheckpointStage.deleteTree(pointerTmp);
            Files.move(realStage, image, ATOMIC_MOVE);
            hook.at(Cut.IMAGE_MOVED);
            checked = afterMove.check(image);
            CheckpointStage.syncImage(image);
            force(images);
            force(staging);
            hook.at(Cut.IMAGE_SYNCED);
            writePointer(pointerTmp, encodePointer(
                    new Published(manifest.term(), manifest.index(), name, image, manifest), manifestDigest(image)));
            hook.at(Cut.POINTER_STAGED);
            // Immediately before the switch: a retirement since the ticket was issued ends this publication.
            requireCurrent(ticket);
        } catch (IOException | RuntimeException | Error beforeSwitch) {
            // The old pointer is still the only durable decision. Remove what this attempt created.
            cleanAfterFailure(pointerTmp, image, beforeSwitch);
            throw beforeSwitch;
        }

        try {
            Files.move(pointerTmp, root.resolve(POINTER), ATOMIC_MOVE);
            hook.at(Cut.POINTER_SWITCHED);
            force(root);
            hook.at(Cut.DIRECTORY_SYNCED);
        } catch (IOException | RuntimeException | Error uncertain) {
            // The switch may or may not be durable. A restart validates whichever pointer survived.
            failure = new IOException("Checkpoint publication outcome is uncertain", uncertain);
            throw failure;
        }
        current = new Published(manifest.term(), manifest.index(), name, image, manifest);
        var times = new HashMap<>(read);
        if (stamps != null) {
            // The files that it shares with the image before.
            for (var file : readAt.entrySet()) {
                if (checked.containsKey(file.getKey()) && checked.get(file.getKey()).equals(stamps.get(file.getKey()))) {
                    times.putIfAbsent(file.getKey(), file.getValue());
                }
            }
        }
        readAt = times;
        stamps = checked;
        allRead = readAll;
        justRead = readAll ? checked : null;
        lookForUnreadable();
        pruneSuperseded();
        return current;
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            release(null);
        }
    }

    /** Whether a failure fenced this publisher for good: only a fresh owner, after a restart, publishes again. */
    synchronized boolean isFenced() {
        return failure != null;
    }

    private void ensureUsable() throws IOException {
        if (closed) {
            throw new StorageErrors.Inactive("Checkpoint publisher is closed");
        }
        if (failure != null) {
            throw new StorageErrors.Inactive("Checkpoint publisher is fenced", failure);
        }
    }

    private void requireCurrent(Ticket ticket) throws IOException {
        if (ticket == null || ticket.owner != this || ticket.generation != generation.get()) {
            throw new PublicationRejectedException("The publisher's ticket was retired or belongs to another owner");
        }
    }

    /**
     * What a later owner in the same process needs to open the published image without reading it, or null. The caller
     * closes this publisher and hands it over at once.
     */
    synchronized Evidence evidence() throws IOException {
        ensureUsable();
        return current == null || stamps == null ? null : new Evidence(current.imageName(),
                com.google.protobuf.ByteString.copyFrom(manifestDigest(current.directory())), stamps, allRead);
    }

    private record NotRead(java.util.Set<CheckpointStage.Stamp> stamps, String why) {}

    /** Remembers that the files of {@code image} were read whole from {@code began} on, when they had these stamps. */
    private synchronized void wasRead(String image, Map<String, CheckpointStage.Stamp> read, long began) {
        if (stamps == null) {
            return;
        }
        if (current.imageName().equals(image)) {
            // The content is right, so a stamp that something else has changed is the one that counts from now on.
            stamps = read;
            lookForUnreadable();
        }
        var times = new HashMap<>(readAt);
        read.forEach((name, stamp) -> {
            if (stamp.equals(stamps.get(name))) {
                times.merge(name, began, (one, other) -> one - other > 0 ? one : other);
            }
        });
        readAt = times;
    }

    /** The files of the published image that a read found damaged, also when they were part of an earlier image then. */
    synchronized java.util.Set<String> damagedFiles() {
        var found = new java.util.TreeSet<String>();
        if (stamps != null) {
            damaged.forEach((name, known) -> {
                var stamp = stamps.get(name);
                if (stamp != null && known.contains(stamp)) {
                    found.add(name);
                }
            });
        }
        return found;
    }

    /** The files of the published image that a read met an I/O error on, each with the error. */
    synchronized java.util.SortedMap<String, String> unreadableFiles() {
        var found = new java.util.TreeMap<String, String>();
        if (stamps != null) {
            unreadable.forEach((name, known) -> {
                var stamp = stamps.get(name);
                if (stamp != null && known.stamps().contains(stamp)) {
                    found.put(name, known.why());
                }
            });
        }
        return found;
    }

    /**
     * Whether a read of the published image met an I/O error. Nobody should read it again without need. It waits for
     * nothing, also not for a publication.
     */
    boolean isUnreadable() {
        return currentUnreadable;
    }

    private void lookForUnreadable() {
        currentUnreadable = current != null && current.imageName().equals(unreadableImage) || !unreadableFiles().isEmpty();
    }

    /**
     * The time since which every file of the published image was read whole, by {@link System#nanoTime}, or empty if there
     * is one that this owner did not read.
     */
    synchronized java.util.OptionalLong readSince() {
        if (current == null || stamps == null || !readAt.keySet().containsAll(stamps.keySet())) {
            return java.util.OptionalLong.empty();
        }
        long now = System.nanoTime();
        return java.util.OptionalLong.of(now - stamps.keySet().stream().mapToLong(name -> now - readAt.get(name)).max()
                .orElse(0));
    }

    /** Whether this owner opened an image with evidence that names tables which nobody may have read for long. */
    synchronized boolean openedUnread() {
        return openedUnread;
    }

    private void recover(boolean pruneOnOpen, Evidence evidence) throws IOException {
        CheckpointStage.deleteTree(root.resolve(POINTER_TMP));
        // Anything under staging was never published, including a RocksDB checkpoint.tmp left by a crash.
        try (var entries = Files.newDirectoryStream(staging)) {
            for (Path entry : entries) {
                CheckpointStage.deleteTree(entry);
            }
        }
        Path pointer = root.resolve(POINTER);
        if (!Files.exists(pointer, NOFOLLOW_LINKS)) {
            // With no pointer there is no base. Images are kept until a valid pointer exists, because a lost pointer
            // cannot be told apart from a crash before the first switch. Callers see them through
            // hasUnreferencedImages() and must not read the empty base as an authorized genesis.
            current = null;
            return;
        }
        PointerRecord record = decodePointer(readPointer(pointer));
        Path image = images.resolve(record.imageName());
        try {
            // Not Files.isDirectory, which reads an I/O error as false: only a missing image is damage (ADR 0011).
            if (!Files.readAttributes(image, java.nio.file.attribute.BasicFileAttributes.class, NOFOLLOW_LINKS)
                    .isDirectory()) {
                throw new StorageErrors.BaseDamaged("The published pointer names a checkpoint image that is no directory");
            }
        } catch (java.nio.file.NoSuchFileException missing) {
            throw new StorageErrors.BaseDamaged("The published pointer names a missing checkpoint image");
        }
        var verified = trusted(evidence, record, image);
        openedUnread = verified != null && !evidence.allRead();
        allRead = !openedUnread;
        long began = System.nanoTime();
        boolean reads = verified == null;
        if (reads) {
            verified = CheckpointStage.verifyPublished(image, identity, legacyIdentity, maxBytes);
        }
        CheckpointManifest manifest = verified.manifest();
        if (manifest.term() != record.term() || manifest.index() != record.index()
                || !MessageDigest.isEqual(manifestDigest(image), record.manifestDigest())) {
            throw new StorageErrors.BaseDamaged("The published pointer does not match its checkpoint image");
        }
        current = new Published(record.term(), record.index(), record.imageName(), image, manifest);
        // A legacy manifest has another identity than this publisher, so its image is read again.
        justRead = manifest.isLegacy() ? null : verified.stamps();
        stamps = verified.stamps();
        if (reads) {
            wasRead(current.imageName(), stamps, began);
        }
        if (pruneOnOpen) {
            pruneSuperseded();
        }
    }

    /** The image as {@code evidence} describes it, or null if it has to be read. An I/O error is thrown. */
    private CheckpointStage.Staged trusted(Evidence evidence, PointerRecord record, Path image) throws IOException {
        if (evidence == null || !evidence.image().equals(record.imageName())
                || !MessageDigest.isEqual(evidence.manifestDigest().toByteArray(), record.manifestDigest())) {
            return null;
        }
        try {
            var manifest = CheckpointStage.readManifest(image, identity);
            CheckpointStage.checkStamps(image, identity, manifest, evidence.stamps());
            return manifest.totalBytes() > maxBytes ? null
                    : new CheckpointStage.Staged(image, manifest, evidence.stamps());
        } catch (IOException changed) {
            if (StorageErrors.isIoError(changed)) {
                throw changed;
            }
            // Reading it finds out what is wrong with it.
            return null;
        }
    }

    private void verifyPublished(Published published, long limit) throws IOException {
        var verified = CheckpointStage.verifyPublished(published.directory(), identity, legacyIdentity, limit);
        if (!published.manifest().equals(verified.manifest())) {
            throw new StorageErrors.CheckFailed("The pinned checkpoint manifest changed after publication");
        }
    }

    /**
     * Sets what receives an I/O error of the local storage met while pruning (ADR 0007). It runs on the pruning
     * thread with this publisher's monitor held, which by then is fenced, so it must not wait for a lock that a
     * caller of this publisher may hold.
     */
    void onStorageIoError(java.util.function.Consumer<Throwable> sink) {
        this.ioErrors = java.util.Objects.requireNonNull(sink, "sink");
    }

    /**
     * Deletes images no pointer needs. A failure leaves them for a later attempt and never fails publication, except
     * an I/O error of the local storage: it fences this publisher and goes to {@link #onStorageIoError} (ADR 0007).
     */
    synchronized void pruneSuperseded() {
        // ADR 0009 decision A6: a pin may close after its owner closed, and the directory lock may then belong to a
        // successor owner. A closed owner deletes nothing.
        if (closed || current == null) {
            return;
        }
        try (var entries = Files.newDirectoryStream(images)) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                if (!name.equals(current.imageName()) && !pins.containsKey(name)) {
                    try {
                        CheckpointStage.deleteTree(entry);
                    } catch (IOException failed) {
                        if (StorageErrors.isIoError(failed)) {
                            throw failed;
                        }
                        // Retried by the next prune or open.
                    }
                }
            }
            force(images);
        } catch (IOException | RuntimeException failed) {
            if (StorageErrors.isIoError(failed)) {
                if (failure == null) {
                    failure = new IOException("Pruning superseded checkpoint images failed", failed);
                } else {
                    // Keep the EIO visible: the earlier failure may say nothing about the device.
                    failure.addSuppressed(failed);
                }
                ioErrors.accept(failure);
            }
            // Otherwise a later prune removes what remains. Leftover images are never selected without a pointer.
        }
    }

    private void cleanAfterFailure(Path pointerTmp, Path image, Throwable failure) {
        try {
            CheckpointStage.deleteTree(pointerTmp);
            if (Files.exists(image, NOFOLLOW_LINKS)) {
                CheckpointStage.deleteTree(image);
            }
        } catch (IOException | RuntimeException cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    private static byte[] manifestDigest(Path image) throws IOException {
        return CheckpointManifest.sha256(Files.readAllBytes(image.resolve(CheckpointStage.MANIFEST)));
    }

    private record PointerRecord(long term, long index, String imageName, byte[] manifestDigest) {}

    static byte[] encodePointer(Published published, byte[] manifestDigest) {
        byte[] name = published.imageName().getBytes(StandardCharsets.US_ASCII);
        ByteBuffer body = ByteBuffer.allocate(4 + 4 + 2 * 8 + 2 + name.length + CheckpointManifest.DIGEST_BYTES);
        body.putInt(POINTER_MAGIC).putInt(POINTER_VERSION).putLong(published.term()).putLong(published.index())
                .putShort((short) name.length).put(name).put(manifestDigest);
        byte[] bytes = body.array();
        return ByteBuffer.allocate(bytes.length + CheckpointManifest.DIGEST_BYTES).put(bytes)
                .put(CheckpointManifest.sha256(bytes)).array();
    }

    private static PointerRecord decodePointer(byte[] encoded) throws IOException {
        if (encoded.length <= CheckpointManifest.DIGEST_BYTES) {
            throw new StorageErrors.BaseDamaged("Truncated checkpoint pointer");
        }
        int bodyLength = encoded.length - CheckpointManifest.DIGEST_BYTES;
        byte[] body = java.util.Arrays.copyOf(encoded, bodyLength);
        if (!MessageDigest.isEqual(CheckpointManifest.sha256(body),
                java.util.Arrays.copyOfRange(encoded, bodyLength, encoded.length))) {
            throw new StorageErrors.BaseDamaged("Checkpoint pointer digest mismatch");
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(body);
            if (in.getInt() != POINTER_MAGIC || in.getInt() != POINTER_VERSION) {
                throw new StorageErrors.CheckFailed("Unsupported checkpoint pointer");
            }
            long term = in.getLong();
            long index = in.getLong();
            int length = Short.toUnsignedInt(in.getShort());
            if (term < 0 || index < 0 || length == 0 || length > MAX_NAME_BYTES || length > in.remaining()) {
                throw new StorageErrors.CheckFailed("Invalid checkpoint pointer fields");
            }
            byte[] name = new byte[length];
            in.get(name);
            byte[] digest = new byte[CheckpointManifest.DIGEST_BYTES];
            if (in.remaining() != digest.length) {
                throw new StorageErrors.CheckFailed("Invalid checkpoint pointer length");
            }
            in.get(digest);
            String imageName = new String(name, StandardCharsets.US_ASCII);
            if (!IMAGE_NAME.matcher(imageName).matches()) {
                throw new StorageErrors.CheckFailed("Invalid checkpoint image name");
            }
            return new PointerRecord(term, index, imageName, digest);
        } catch (BufferUnderflowException e) {
            throw new StorageErrors.CheckFailed("Malformed checkpoint pointer", e);
        }
    }

    private static byte[] readPointer(Path pointer) throws IOException {
        var attributes = Files.readAttributes(pointer, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!attributes.isRegularFile() || attributes.size() > MAX_POINTER_BYTES) {
            throw new StorageErrors.CheckFailed("The checkpoint pointer must be a small regular file");
        }
        try (var in = Files.newInputStream(pointer, READ, NOFOLLOW_LINKS)) {
            byte[] bytes = in.readNBytes(MAX_POINTER_BYTES + 1);
            if (bytes.length > MAX_POINTER_BYTES) {
                throw new StorageErrors.CheckFailed("The checkpoint pointer must be a small regular file");
            }
            return bytes;
        }
    }

    private static void writePointer(Path target, byte[] bytes) throws IOException {
        try (var out = FileChannel.open(target, CREATE_NEW, WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                out.write(buffer);
            }
            out.force(true);
        }
    }

    private static CheckpointPublisher acquire(Path root, Identity identity, Identity legacyIdentity, long maxBytes,
            Hook hook) throws IOException {
        if (!Files.readAttributes(root, BasicFileAttributes.class, NOFOLLOW_LINKS).isDirectory()) {
            throw new StorageErrors.CheckFailed("The checkpoint root must be an existing directory");
        }
        Path lockPath = root.resolve(LOCK_FILE);
        var attributes = Files.readAttributes(lockPath, BasicFileAttributes.class, NOFOLLOW_LINKS);
        Object key = attributes.fileKey();
        if (!attributes.isRegularFile() || attributes.size() != 0 || key == null) {
            throw new StorageErrors.CheckFailed(
                    "The publisher lock must be an existing empty regular file with a stable identity");
        }
        if (LOCKS_IN_THIS_PROCESS.putIfAbsent(key, key) != null) {
            throw new StorageErrors.CheckFailed("The checkpoint root is already owned by this process");
        }
        FileChannel channel = null;
        try {
            channel = FileChannel.open(lockPath, WRITE, NOFOLLOW_LINKS);
            LOCKS_IN_THIS_PROCESS.put(key, channel);
            final FileLock exclusive;
            try {
                exclusive = channel.tryLock();
            } catch (OverlappingFileLockException e) {
                throw new IOException("The checkpoint root lock overlaps a lock in this process", e);
            }
            if (exclusive == null) {
                throw new StorageErrors.CheckFailed("The checkpoint root is already owned by another process");
            }
            if (!key.equals(Files.readAttributes(lockPath, BasicFileAttributes.class, NOFOLLOW_LINKS).fileKey())) {
                exclusive.release();
                throw new StorageErrors.CheckFailed("The publisher lock file was replaced while it was being locked");
            }
            return new CheckpointPublisher(root, identity, legacyIdentity, maxBytes, hook, key, channel, exclusive);
        } catch (IOException | RuntimeException | Error failure) {
            if (channel != null) {
                try {
                    channel.close();
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            LOCKS_IN_THIS_PROCESS.remove(key);
            throw failure;
        }
    }

    private void release(Throwable failure) {
        try {
            lock.release();
        } catch (IOException cleanup) {
            if (failure != null) {
                failure.addSuppressed(cleanup);
            }
        } finally {
            try {
                lockChannel.close();
            } catch (IOException cleanup) {
                if (failure != null) {
                    failure.addSuppressed(cleanup);
                }
            } finally {
                LOCKS_IN_THIS_PROCESS.remove(fileIdentity);
            }
        }
    }

    private static void force(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }

    private void requireOwnedDirectories() throws IOException {
        for (Path directory : List.of(staging, images)) {
            if (!Files.isDirectory(directory, NOFOLLOW_LINKS)
                    || !Files.getFileStore(directory).equals(Files.getFileStore(root))) {
                throw new StorageErrors.CheckFailed(
                        "The checkpoint root needs real staging and image directories on its filesystem");
            }
        }
    }

    /**
     * The position that the pointer of {@code root} names, read without taking the root, or nothing when there is no
     * pointer or it does not decode. A rebuild uses it to learn what a damaged base held (ADR 0011 decision 3). An
     * I/O error is thrown.
     */
    static java.util.Optional<PointRecoveryWitness.Position> pointerPosition(Path root) throws IOException {
        return pointed(root).filter(record -> record.term() > 0)
                .map(record -> new PointRecoveryWitness.Position(record.term(), record.index()));
    }

    /** The data of the image that the pointer of {@code root} names, read like the position. Nothing was verified. */
    static java.util.Optional<Path> pointedData(Path root) throws IOException {
        return pointed(root).map(record -> root.resolve(IMAGES).resolve(record.imageName()).resolve(CheckpointStage.DATA));
    }

    private static java.util.Optional<PointerRecord> pointed(Path root) throws IOException {
        Path pointer = root.resolve(POINTER);
        if (!Files.exists(pointer, NOFOLLOW_LINKS)) {
            return java.util.Optional.empty();
        }
        try {
            return java.util.Optional.of(decodePointer(readPointer(pointer)));
        } catch (StorageErrors.BaseDamaged | StorageErrors.CheckFailed undecodable) {
            return java.util.Optional.empty();
        }
    }

    /** Names of the image directories currently present, for tests and diagnostics. */
    synchronized List<String> imageNames() throws IOException {
        var names = new ArrayList<String>();
        try (var entries = Files.newDirectoryStream(images)) {
            for (Path entry : entries) {
                names.add(entry.getFileName().toString());
            }
        }
        names.sort(null);
        return names;
    }
}
