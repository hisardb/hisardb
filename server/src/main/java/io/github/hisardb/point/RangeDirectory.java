package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.zip.CRC32C;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * What a node keeps of one range of the keyspace map: a directory for each Raft group of the range in which it has a
 * voter, and next to them one record, the highest number of a group that the voter ever began (ADR 0014).
 *
 * <p>The record is written before anything else, with the number 0, when the operator asks for the founding. A directory
 * without it is therefore one that lost it, and a node without a directory never creates a voter by itself. The record
 * never goes down. It is raised after the group's directory is complete and before the voter starts. A group with a number
 * at or below it is never created again, and a directory above it is used as it is: the record may be what was lost.
 *
 * <p>A first voter goes through four durable steps, and a stop between any two is continued: the founding was asked for,
 * the voter has its ID, it has fixed the IDs of all three first voters, it has begun.
 *
 * <p>Next to the groups there may be one copy of a group's state that this voter was not in, fetched before a step names it
 * (ADR 0014 decision 6). Nothing ever starts from it. It only saves the transfer of the files that the state of the next
 * group still has.
 *
 * <p>A voter that comes later is prepared instead: it only draws its ID, and waits until a step to a next group names it.
 */
final class RangeDirectory implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(RangeDirectory.class.getName());

    static final String LOCK_FILE = "range.lock";
    static final String RECORD = "range-record";
    /** The ID of a voter that is in no group yet and can only be named by a step to a next group. */
    static final String WAITING = "voter-prepared";
    /** The operator had the voter deleted. Empty; there from the first step of that to the last one. */
    static final String DELETED = "voter-deleted";
    /** In the directory of a group: its voters by node and ID, written once. */
    static final String VOTERS = "group-voters";
    /** In the directory of every group but the first: the step that led to it, which says what the group is. */
    static final String STEP = "group-step";
    static final String GROUP_PREFIX = "group-";
    private static final String ABANDONED_PREFIX = "abandoned-";
    /** The directory of a next group while it is filled. Nobody has begun in it. */
    static final String NEXT_PREFIX = "next-";
    static final String COPY_PREFIX = "copied-";
    private static final String COPYING = "copying";
    /** A copy that is of no use any more. It gets this name first, so that one that cannot be deleted is not used again. */
    private static final String USELESS_PREFIX = "useless-";
    private static final String TEMP = ".tmp";
    private static final int RECORD_MAGIC = 0x48535252; // HSRR
    private static final int VOTERS_MAGIC = 0x48535256; // HSRV
    private static final int STEP_MAGIC = 0x48535253; // HSRS
    private static final int WAITING_MAGIC = 0x48535257; // HSRW
    private static final int VERSION = 1;
    private static final int RECORD_BYTES = 2 * Integer.BYTES + PointCommand.IDENTITY_BYTES + 3 * Long.BYTES
            + Integer.BYTES;
    private static final int MAX_VOTERS_BYTES = 64 * 1024;

    /** The durable steps of a founding, of giving one up, and of going on in the next group. */
    enum Step {
        /** Not durable: the mark that keeps the voter down is about to be written. */
        STOPPING,
        /** The mark is there. */
        STOPPED,
        /** The mark is gone. */
        CLEARED,
        ASKED, PREPARED, FIXED, BEGUN, MOVED, FORGOTTEN, FILLED, APPEARED, RAISED, COPIED, MARKED, EMPTIED,
        DELETED }

    /** Test seam: runs after a step is durable, and before anybody can learn of it. */
    @FunctionalInterface
    interface Hook {
        void at(Step step) throws IOException;
    }

    /**
     * What is durable. {@code voters} maps the nodes of the group to the IDs of their voters, or is null until this
     * voter has fixed the first ones. {@code number} is the one of the group, or 0 if the voter waits to be named.
     */
    record Held(ByteString voterId, Map<String, ByteString> voters, boolean begun, long number) {
        /** In the first group of the range. */
        Held(ByteString voterId, Map<String, ByteString> voters, boolean begun) {
            this(voterId, voters, begun, 1);
        }
    }

    /**
     * {@code step} led to the group, which began with the state at {@code from}. The first group has neither, and a voter
     * that waits to be named has no group either. {@code held} is null before the voter is prepared, and after the
     * founding was abandoned.
     */
    private record Place(long number, RaftGroup group, Succession step, PointRecoveryWitness.Position from, Held held) {
        Place with(Held now) {
            return new Place(number, group, step, from, now);
        }
    }

    /**
     * A copy in advance, whole and verified when it came.
     *
     * @param number of the group whose state it is
     * @param serial higher than that of the copy before
     * @param node that gave it: its next image shares most files with it, the one of another node none
     */
    record Copy(long number, long serial, String node, Path directory, CheckpointManifest manifest) {
        private static final java.util.regex.Pattern NAME =
                java.util.regex.Pattern.compile(COPY_PREFIX + "([1-9][0-9]{0,17})-([1-9][0-9]{0,17})-(.+)");

        CheckpointFetcher.Known known() {
            return new CheckpointFetcher.Known(directory.resolve(CheckpointStage.DATA), manifest.files());
        }

        private static String name(long number, long serial, String node) {
            return COPY_PREFIX + number + "-" + serial + "-" + node;
        }
    }

    private final Path root;
    private final DirectoryLock lock;
    private final RaftPeerId localId;
    /** The first group of the range, as the keyspace map has it. */
    private final RaftGroup first;
    /** The group that the voter is in and what it holds of it, in one value for those who read without the lock. */
    private volatile Place place;
    private final ByteString incarnation;
    private final Ownership ownership;
    private final Hook hook;
    /** How many of the steps that this node has heard of it remembers. */
    private static final int MAX_HEARD = 16;
    /** The steps to later groups of the range that this node has heard of, by number. Not durable. */
    private final java.util.concurrent.ConcurrentSkipListMap<Long, Succession> heard =
            new java.util.concurrent.ConcurrentSkipListMap<>();
    /** The number of the group that an instance of this voter serves in, or 0. */
    private volatile long serving;
    /** The step that ended the group with the number before its own, as far as this voter knows. Not durable. */
    private volatile Succession end;
    /** The number of the newest later group that has committed an entry of its own, or 0. Not durable. */
    private volatile long settled;
    /** The copy in advance that is here, or null. */
    private volatile Copy copy;
    /** See {@link #takeWrittenBase}. */
    private CheckpointPublisher.Evidence writtenBase;
    /** Guards {@link #mark}. Never held together with a transfer, because the apply of a voter needs it. */
    private final Object marking = new Object();
    /** What the disk says about a command against its definition, or null. It may come from another version. */
    private volatile MismatchMark mark;
    /** Why no instance of this voter may start in this process, or null (ADR 0016 decision 6). */
    private volatile String staysDown;
    /** Of the software, when the directory was opened. */
    private final String version = SoftwareVersion.current();
    /** Whoever owned the directory does not change it any more: another owner may have it. */
    private boolean closed;

    private RangeDirectory(Path root, DirectoryLock lock, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) {
        this.root = root;
        this.lock = lock;
        this.localId = localId;
        this.first = group;
        this.place = new Place(1, group, null, null, null);
        this.incarnation = incarnation;
        this.ownership = ownership;
        this.hook = hook;
    }

    /**
     * The operator asks for the founding of the range: prepares its first voter on this node, or goes on with one that
     * has not begun. Refused if the range had a voter here that began.
     */
    static RangeDirectory found(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) throws IOException {
        Path root = directory.toAbsolutePath();
        if (!exists(root)) {
            Files.createDirectory(root);
        }
        requireDirectory(root);
        if (!exists(root.resolve(LOCK_FILE))) {
            requireNothingBegun(root);
            createLockFile(root);
        }
        return owning(root, localId, group, incarnation, ownership, hook, range -> {
            if (exists(root.resolve(RECORD))) {
                if (range.readRecord() > 0) {
                    throw new StorageErrors.CheckFailed("The range " + ownership.rangeId() + " already had a voter on node "
                            + localId + ", so it cannot be founded again: " + root);
                }
            } else {
                requireNothingBegun(root);
                range.writeRecord(0);
                hook.at(Step.ASKED);
            }
            range.requireNoLaterGroup();
            if (exists(root.resolve(WAITING))) {
                throw new StorageErrors.CheckFailed("The voter on node " + localId + " was prepared to replace another"
                        + " one, so it founds nothing: " + root);
            }
            range.prepare();
        });
    }

    /**
     * The operator asks for a voter that is to replace another one: it draws its ID and waits until a step to a next group
     * names it. Repeating it changes nothing. Refused if the node has or had a voter of the range.
     */
    static RangeDirectory prepareToBeNamed(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) throws IOException {
        Path root = directory.toAbsolutePath();
        if (!exists(root)) {
            Files.createDirectory(root);
        }
        requireDirectory(root);
        if (!exists(root.resolve(LOCK_FILE))) {
            requireNothingBegun(root);
            createLockFile(root);
        }
        return owning(root, localId, group, incarnation, ownership, hook, range -> {
            if (exists(root.resolve(RECORD))) {
                if (range.readRecord() > 0 || !exists(root.resolve(WAITING))) {
                    throw new StorageErrors.CheckFailed("The range " + ownership.rangeId() + " has or had a voter on node "
                            + localId + ", so none is prepared: " + root);
                }
            } else {
                // The ID first: a record alone would be a founding.
                if (!holdsOnly(root, name -> name.equals(LOCK_FILE) || name.startsWith(ABANDONED_PREFIX)
                        || name.startsWith(WAITING) || name.equals(RECORD + TEMP))) {
                    requireNothingBegun(root);
                }
                range.storeWaiting(VoterId.draw());
                range.writeRecord(0);
                hook.at(Step.PREPARED);
            }
            range.waitToBeNamed();
        });
    }

    /** Opens what the node has of the range. Without a record there is nothing to start: a founding must be asked for. */
    static RangeDirectory open(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) throws IOException {
        Path root = directory.toAbsolutePath();
        if (!hasRecord(root)) {
            throw new StorageErrors.CheckFailed("Node " + localId + " has no voter of the range " + ownership.rangeId()
                    + " in " + root + ". A disk that was lost or replaced does not get a voter back by itself, and first"
                    + " voters are created only when the founding of the cluster is asked for.");
        }
        return owning(root, localId, group, incarnation, ownership, hook, range -> {
            long begun = range.readRecord();
            range.removeUnfinished();
            long newest = range.newestGroup();
            if (begun == 0 && exists(root.resolve(WAITING))) {
                if (newest > 1) {
                    range.enter(newest);
                } else {
                    range.waitToBeNamed();
                }
            } else if (begun == 0) {
                range.requireNoLaterGroup();
                range.prepare();
            } else if (newest < begun) {
                throw new StorageErrors.CheckFailed("The voter began in the group " + begun + " of its range and the"
                        + " directory of that group is lost: " + root);
            } else {
                range.enter(newest);
            }
        });
    }

    /**
     * Opens the directory only to {@link #abandon} what it holds. Of the voter's own files it reads nothing, so that a
     * founding can also be given up if they are damaged or belong to a keyspace map that was corrected since.
     */
    static RangeDirectory openToAbandon(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) throws IOException {
        Path root = directory.toAbsolutePath();
        if (!hasRecord(root)) {
            throw new StorageErrors.CheckFailed("Node " + localId + " founds no range in " + root);
        }
        return owning(root, localId, group, incarnation, ownership, hook, RangeDirectory::readRecord);
    }

    /** Whether the range has a record. Without one the directory must hold nothing of a voter either. */
    private static boolean hasRecord(Path root) throws IOException {
        if (!exists(root)) {
            return false;
        }
        requireDirectory(root);
        requireNotDeleted(root);
        if (exists(root.resolve(RECORD))) {
            return true;
        }
        requireNothingBegun(root);
        return false;
    }

    private static void requireNotDeleted(Path root) throws IOException {
        if (exists(root.resolve(DELETED))) {
            throw new StorageErrors.CheckFailed("The operator had the voter in " + root + " deleted, and a stop cut that"
                    + " short. The same request goes on with it.");
        }
    }

    @FunctionalInterface
    private interface Setup {
        void run(RangeDirectory range) throws IOException;
    }

    private static RangeDirectory owning(Path root, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook, Setup setup) throws IOException {
        Objects.requireNonNull(ownership, "ownership");
        requireNotDeleted(root);
        if (!exists(root.resolve(LOCK_FILE))) {
            throw new StorageErrors.CheckFailed("The range's directory lost its lock file: " + root);
        }
        var range = new RangeDirectory(root, DirectoryLock.acquire(root.resolve(LOCK_FILE)), localId, group,
                incarnation, ownership, hook);
        try {
            // What an earlier process renamed into place may not have been synced. Nothing here counts before it is.
            StoreGenerations.syncDirectory(root);
            StoreGenerations.syncDirectory(root.getParent());
            range.readMark();
            setup.run(range);
            return range;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                range.close();
            } catch (IOException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }

    private static void createLockFile(Path root) throws IOException {
        try {
            Files.createFile(root.resolve(LOCK_FILE));
        } catch (FileAlreadyExistsException another) {
            // Whoever created it may hold it. The lock decides.
        }
    }

    /** The attributes of {@code file}, or null if there is none. Unlike {@code Files.exists} it fails on an I/O error. */
    private static BasicFileAttributes attributes(Path file) throws IOException {
        try {
            return Files.readAttributes(file, BasicFileAttributes.class, NOFOLLOW_LINKS);
        } catch (NoSuchFileException absent) {
            return null;
        }
    }

    /** Fails unless it is certain. */
    static boolean exists(Path file) throws IOException {
        return attributes(file) != null;
    }

    private static void requireDirectory(Path root) throws IOException {
        if (!Files.readAttributes(root, BasicFileAttributes.class, NOFOLLOW_LINKS).isDirectory()) {
            throw new StorageErrors.CheckFailed("The range's directory is no directory: " + root);
        }
    }

    /** Without a record the directory may hold only what a founding leaves that stopped before it or was abandoned. */
    private static void requireNothingBegun(Path root) throws IOException {
        if (!holdsOnly(root, name -> name.equals(LOCK_FILE) || name.equals(RECORD + TEMP)
                || name.startsWith(ABANDONED_PREFIX))) {
            throw new StorageErrors.CheckFailed("The range's directory holds files but its record " + RECORD
                    + " is missing. The voter may have begun, so nothing is created or started: " + root);
        }
    }

    private static boolean holdsOnly(Path root, Predicate<String> names) throws IOException {
        try (var files = Files.list(root)) {
            return files.map(file -> file.getFileName().toString()).allMatch(names);
        }
    }

    private void storeWaiting(ByteString voterId) throws IOException {
        store(root, WAITING, seal(ByteBuffer.allocate(2 * Integer.BYTES + VoterId.BYTES).putInt(WAITING_MAGIC)
                .put(voterId.toByteArray())));
    }

    private ByteString readWaiting() throws IOException {
        String damaged = "The ID of the voter that waits to be named is damaged";
        Path file = root.resolve(WAITING);
        var body = unseal(file, 2 * Integer.BYTES + VoterId.BYTES, damaged);
        if (body.limit() != Integer.BYTES + VoterId.BYTES || body.getInt() != WAITING_MAGIC) {
            throw new StorageErrors.CheckFailed(damaged + ": " + file);
        }
        return ByteString.copyFrom(body);
    }

    private void waitToBeNamed() throws IOException {
        place = new Place(0, null, null, null, new Held(readWaiting(), null, false, 0));
        findCopy();
    }

    /**
     * Copies the state of {@code step}'s group, or of the first one if that is null, before this voter is named. An
     * earlier copy makes this cheap if {@code node} gave it too, and is replaced only by a whole one. It holds no lock
     * while it copies. The caller makes sure that nobody else copies meanwhile and that the voter joins no group.
     */
    void copy(Succession step, String node, SuccessorDirectory.Source source) throws IOException {
        long number = step == null ? 1 : step.number();
        var group = step == null ? first : step.group();
        Path copying = root.resolve(COPYING);
        final Copy earlier;
        synchronized (this) {
            requireOpen();
            var now = held();
            if (now == null || number <= now.number() || step != null && !step.rangeId().equals(ownership.rangeId())) {
                throw new StorageErrors.CheckFailed("The voter of " + ownership.rangeId() + " needs no copy of the group "
                        + number);
            }
            CheckpointStage.deleteTree(copying);
            earlier = copy;
        }
        final CheckpointStage.Staged staged;
        try {
            staged = source.fetch(LocalCheckpoints.identity(group, incarnation, ownership), copying,
                    LocalCheckpoints.MAX_BYTES, known(earlier));
        } catch (IOException failed) {
            dropIfUseless(earlier, failed);
            throw failed;
        }
        synchronized (this) {
            requireOpen();
            if (number <= held().number()) {
                CheckpointStage.deleteTree(copying);
                throw new StorageErrors.CheckFailed("The voter of " + ownership.rangeId() + " joined the group "
                        + held().number() + " while it copied the state of the group " + number);
            }
            long serial = earlier == null ? 1 : earlier.serial() + 1;
            Path target = root.resolve(Copy.name(number, serial, node));
            Files.move(copying, target, ATOMIC_MOVE);
            StoreGenerations.syncDirectory(root);
            hook.at(Step.COPIED);
            copy = new Copy(number, serial, node, target, staged.manifest());
            if (earlier != null) {
                CheckpointStage.deleteTree(earlier.directory());
            }
        }
    }

    private static CheckpointFetcher.Known known(Copy copy) {
        return copy == null ? CheckpointFetcher.Known.NOTHING : copy.known();
    }

    /** The copy in advance that is here, or null. */
    Copy copied() {
        return copy;
    }

    /**
     * Deletes the copy if it is damaged, and also after an I/O error, which may come from one of its files. That error
     * stops the process, and with the copy still here it would do so again at every start.
     */
    private synchronized void dropIfUseless(Copy used, IOException failed) {
        if (used == null || !(failed instanceof CheckpointFetcher.KnownDamaged) && !StorageErrors.isIoError(failed)) {
            return;
        }
        try {
            requireOpen();
            copy = null;
            removeCopy(used.directory());
        } catch (IOException kept) {
            failed.addSuppressed(kept);
        }
    }

    /** Fails only if the copy keeps its name. That it cannot be deleted costs its space, and the voter does not need it. */
    private void removeCopy(Path directory) throws IOException {
        if (exists(directory)) {
            Path useless = root.resolve(USELESS_PREFIX + UUID.randomUUID());
            Files.move(directory, useless, ATOMIC_MOVE);
            StoreGenerations.syncDirectory(root);
            deleteUseless(useless);
        }
    }

    private static void deleteUseless(Path directory) {
        try {
            CheckpointStage.deleteTree(directory);
        } catch (IOException kept) {
            LOG.log(System.Logger.Level.WARNING, "A copy in advance that is of no use cannot be deleted and takes space: "
                    + directory, kept);
        }
    }

    /** Takes the newest copy that can still help, and removes the others and what a stop left of one. */
    private void findCopy() throws IOException {
        copy = null;
        var found = new ArrayList<Copy>();
        try (var directories = Files.newDirectoryStream(root, COPY_PREFIX + "*")) {
            for (Path directory : directories) {
                var name = Copy.NAME.matcher(directory.getFileName().toString());
                if (name.matches() && Long.parseLong(name.group(1)) > place.number()) {
                    try {
                        // The files are compared when they are used.
                        found.add(new Copy(Long.parseLong(name.group(1)), Long.parseLong(name.group(2)), name.group(3),
                                directory, CheckpointManifest.decode(Files.readAllBytes(directory.resolve(
                                        CheckpointStage.MANIFEST)))));
                        continue;
                    } catch (IOException useless) {
                        // Also one that cannot be read: it only saves a transfer.
                        LOG.log(System.Logger.Level.WARNING, "A copy in advance is damaged and is removed: " + directory,
                                useless);
                    }
                }
                removeCopy(directory);
            }
        }
        found.sort(java.util.Comparator.comparingLong(Copy::serial));
        for (var older : found.subList(0, Math.max(0, found.size() - 1))) {
            removeCopy(older.directory());
        }
        removeCopy(root.resolve(COPYING));
        try (var useless = Files.newDirectoryStream(root, USELESS_PREFIX + "*")) {
            for (Path directory : useless) {
                deleteUseless(directory);
            }
        }
        copy = found.isEmpty() ? null : found.getLast();
    }

    /** For a voter whose record says that it never began. */
    private void requireNoLaterGroup() throws IOException {
        long newest = newestGroup();
        if (newest > 1) {
            throw new StorageErrors.CheckFailed("The voter's record says that it never began and there is a directory of"
                    + " the group " + newest + ": " + root);
        }
    }

    /** Creates the first voter unless it exists, and reads what it has fixed. */
    private void prepare() throws IOException {
        removeAbandoned();
        Path directory = groupDirectory();
        if (!exists(directory.resolve(VoterGenesis.MANIFEST))) {
            try {
                VoterGenesis.create(directory, localId, first, incarnation, ownership).close();
            } catch (FileAlreadyExistsException remnant) {
                throw new StorageErrors.CheckFailed("The voter's directory holds files but no identity: " + directory);
            }
            hook.at(Step.PREPARED);
        }
        place = place.with(load(place, false));
    }

    /** What the voter holds of the group with this number, checked against all that this node knows. */
    private Held load(Place of, boolean begun) throws IOException {
        Path directory = groupDirectory(of.number());
        if (!exists(directory.resolve(VoterGenesis.MANIFEST)) || !exists(directory.resolve(VoterGenesis.LOCK_FILE))) {
            throw new StorageErrors.CheckFailed("The voter's directory, its identity or its lock file is lost: "
                    + directory);
        }
        final ByteString voterId;
        try (var identity = VoterGenesis.open(directory, localId, of.group(), incarnation, ownership)) {
            voterId = identity.voterId();
        }
        var voters = of.step() == null ? readVoters(directory) : of.step().membership().voters();
        if (voters == null && begun) {
            throw new StorageErrors.CheckFailed("The voter began and the list of the group's voters is lost: " + directory);
        }
        if (voters != null && (!voters.keySet().equals(nodes(of.group())) || !voterId.equals(voters.get(localId.toString())))) {
            throw new StorageErrors.CheckFailed("The list of the group's voters does not name this voter: " + directory);
        }
        return new Held(voterId, voters, begun, of.number());
    }

    private static java.util.Set<String> nodes(RaftGroup group) {
        var nodes = new HashSet<String>();
        group.getPeers().forEach(peer -> nodes.add(peer.getId().toString()));
        return nodes;
    }

    /** What is durable now, or null after the founding was abandoned. */
    Held held() {
        return place.held();
    }

    Ownership ownership() {
        return ownership;
    }

    /** Who is in the group, once the voters are fixed. */
    Membership membership() {
        var in = place;
        return in.step() != null ? in.step().membership()
                : new Membership(ownership.rangeId(), ownership.rangeId(), 1, in.held().voters());
    }

    ByteString incarnation() {
        return incarnation;
    }

    /** The directory of the group that the voter is in. */
    Path groupDirectory() {
        return groupDirectory(place.number());
    }

    private Path groupDirectory(long number) {
        return root.resolve(GROUP_PREFIX + number);
    }

    /** The Raft group that the voter is in. */
    RaftGroup group() {
        return place.group();
    }

    /** The preferred leader of the group, or null for the first one: that is up to the keyspace map. */
    String preferredLeader() {
        var step = place.step();
        return step == null ? null : step.preferredLeader();
    }

    /**
     * Goes on with this voter in the next group of its range (ADR 0014 decision 5). The directory of that group is
     * filled next to the old one, gets its name at once, and then the record is raised. After a stop the same call, or
     * {@link #open}, goes on where it stopped. After an I/O error only a new process may do that (ADR 0007): a second sync
     * of the same file can succeed although the first one lost data. The directory of the old group is only read.
     *
     * @param image holds the last entry of the group that ended
     */
    synchronized void succeed(Succession step, SuccessorDirectory.Image image, StoreMemory memory) throws IOException {
        requireOpen();
        var now = held();
        if (now == null || !now.begun()) {
            throw new IllegalStateException("The voter has not begun");
        }
        var refusal = membership().refusal(step);
        if (refusal != null) {
            throw new StorageErrors.CheckFailed("The group " + place.number() + " of the range " + ownership.rangeId()
                    + " does not end with " + step + ": " + refusal);
        }
        if (!now.voterId().equals(step.membership().voters().get(localId.toString()))) {
            throw new StorageErrors.CheckFailed("The next group does not name the voter on node " + localId);
        }
        Path directory = groupDirectory(step.number());
        if (!exists(directory)) {
            if (step.number() <= readRecord()) {
                throw new StorageErrors.CheckFailed("The voter began in the group " + step.number() + " of its range and"
                        + " the directory of that group is lost: " + root);
            }
            appear(step, filling -> SuccessorDirectory.fill(filling, step, localId, incarnation, ownership, now.voterId(),
                    image, memory));
        }
        if (!step.equals(readStart(directory).step())) {
            throw new StorageErrors.CheckFailed("The directory of the next group came from another step: " + directory);
        }
        enter(step.number());
    }

    /**
     * Joins a later group of the range with a state that {@code source} gets from one of its voters (ADR 0014 decision 5).
     * For a voter that was prepared, for one that was away when its group ended, and for a first voter whose founding did
     * not end before its group did. Nothing changes until the state is here and whole. What is durable then is the same as
     * after {@link #succeed}, only that the state may be a later one.
     */
    synchronized void follow(Succession step, SuccessorDirectory.Source source) throws IOException {
        requireOpen();
        var now = held();
        if (now == null) {
            throw new StorageErrors.Inactive("The founding was abandoned");
        }
        if (!step.rangeId().equals(ownership.rangeId()) || step.number() <= now.number() || !goesOn(step)) {
            throw new StorageErrors.CheckFailed("The voter of " + ownership.rangeId() + " in the group " + now.number()
                    + " cannot follow " + step);
        }
        if (step.number() <= readRecord()) {
            throw new StorageErrors.CheckFailed("The voter began in the group " + step.number() + " of its range and the"
                    + " directory of that group is lost: " + root);
        }
        if (!exists(groupDirectory(step.number()))) {
            appear(step, filling -> {
                final SuccessorDirectory.Begin from;
                try {
                    from = SuccessorDirectory.fetch(filling, step, localId, incarnation, ownership, now.voterId(), source,
                            known(copy));
                } catch (IOException failed) {
                    dropIfUseless(copy, failed);
                    throw failed;
                }
                if (!now.begun() && now.number() > 0) {
                    // It will never begin in the first group. Without this, a record of 0 next to a later group is refused.
                    storeWaiting(now.voterId());
                }
                return from;
            });
        }
        if (!step.equals(readStart(groupDirectory(step.number())).step())) {
            throw new StorageErrors.CheckFailed("The directory of the group " + step.number() + " came from another step: "
                    + root);
        }
        enter(step.number());
    }

    @FunctionalInterface
    private interface Filler {
        /** Returns the position of the state that the group begins with here. */
        SuccessorDirectory.Begin fill(Path filling) throws IOException;
    }

    private void appear(Succession step, Filler filler) throws IOException {
        removeUnfinished();
        Path filling = Files.createDirectory(root.resolve(NEXT_PREFIX + step.number()));
        var begin = filler.fill(filling);
        var from = begin.from();
        var encoded = step.encode();
        store(filling, STEP, seal(ByteBuffer.allocate(2 * Integer.BYTES + 2 * Long.BYTES + encoded.size())
                .putInt(STEP_MAGIC).putLong(from.term()).putLong(from.index()).put(encoded.asReadOnlyByteBuffer())));
        hook.at(Step.FILLED);
        Files.move(filling, groupDirectory(step.number()), ATOMIC_MOVE);
        StoreGenerations.syncDirectory(root);
        writtenBase = begin.base();
        hook.at(Step.APPEARED);
    }

    /**
     * What this process knows of the base that it has just written for the voter's group, for the first start there: that
     * one need not read it. Null for every other start.
     */
    synchronized CheckpointPublisher.Evidence takeWrittenBase() {
        var base = writtenBase;
        writtenBase = null;
        return base;
    }

    /** Remembers a step that was committed, for those who ask. Takes no lock. */
    void hear(Succession step) {
        heard.putIfAbsent(step.number(), step);
        heard.headMap(place.number(), true).clear();
        while (heard.size() > MAX_HEARD) {
            heard.pollFirstEntry();
        }
    }

    /** An instance of the voter serves in the group with this number, or none does. Only then others get the state here. */
    void serves(long number) {
        serving = number;
    }

    /** Whether the voter knows that the group with this number has ended. */
    boolean knowsEndOf(long number) {
        var last = end;
        return last != null && last.number() == number + 1;
    }

    private void readMark() throws IOException {
        try {
            mark = MismatchMark.read(root);
            if (mark != null && mark.version().equals(version)) {
                staysDown = mark.told();
            }
        } catch (StorageErrors.CheckFailed damaged) {
            // Nothing says which version refused what, so none may start.
            staysDown = damaged.getMessage();
        }
    }

    /** Why no instance of this voter may start in this process, or null. */
    String staysDown() {
        return staysDown;
    }

    /** What the disk says about a command against its definition, or null. */
    MismatchMark mark() {
        return mark;
    }

    /**
     * No instance of this voter starts any more in this process, nor in a later one with the same version (ADR 0016
     * decision 6). If the mark cannot be written this throws, and the first of the two still holds.
     */
    void keepDown(long number, long term, long index, String reason) throws IOException {
        synchronized (marking) {
            // First, so that nothing that fails below lets the voter start again in this process.
            staysDown = "It met a committed command that does not fit the definition of its collection. " + reason;
            var next = new MismatchMark(number, term, index, version, reason);
            staysDown = next.told();
            requireOpen();
            hook.at(Step.STOPPING);
            next.write(root);
            mark = next;
            hook.at(Step.STOPPED);
        }
    }

    /**
     * Removes the mark of another version, once this one has an image at {@code index} of the group with this number that
     * holds what the command did.
     */
    void passed(long number, long index) throws IOException {
        synchronized (marking) {
            if (closed || mark == null || staysDown != null || !mark.isCoveredBy(number, index)) {
                return;
            }
            MismatchMark.remove(root);
            mark = null;
            hook.at(Step.CLEARED);
        }
    }

    /** The voter's group has ended with this step. */
    void ended(Succession step) {
        hear(step);
        end = step;
    }

    /** The step to the newest group of the range that this node knows of, or null. */
    Succession newest() {
        var own = place.step();
        var other = heard.lastEntry();
        return other == null || own != null && own.number() >= other.getKey() ? own : other.getValue();
    }

    /** The steps to later groups that this node has heard of. */
    java.util.Collection<Succession> heard() {
        return heard.values();
    }

    /** What this node says to one that asks for the newest group. */
    NewestGroup.Answer answer() {
        var in = place;
        return new NewestGroup.Answer(newest(), serving == in.number() ? in.step() : null, knowsEndOf(in.number()),
                settled, in.number());
    }

    /**
     * The later groups whose state another node gives to this voter, the newest one first. A group that ended is of use
     * only if the range still counts on this voter: then it holds the state that the voter needs to go on. One that has
     * not ended as far as its own voter knows may need this voter to find that out.
     */
    List<Succession> offers(java.util.Collection<NewestGroup.Answer> answers) {
        var now = held();
        if (now == null) {
            return List.of();
        }
        var newest = newest();
        boolean named = newest != null && newest.number() > now.number() && goesOn(newest);
        var offers = new java.util.TreeMap<Long, Succession>(java.util.Comparator.reverseOrder());
        for (var answer : answers) {
            var step = answer.begun();
            if (step != null && step.number() > now.number() && goesOn(step) && (named || !answer.ended())) {
                offers.put(step.number(), step);
            }
        }
        return List.copyOf(offers.values());
    }

    /** Whether {@code step} has this voter among those that go on. */
    boolean goesOn(Succession step) {
        var now = held();
        return now != null && now.voterId().equals(step.membership().voters().get(localId.toString()));
    }

    /**
     * Goes on in the next group if the voter's own base holds the end of its group and the step names this voter. No
     * instance of the voter may exist. So a step that was cut short is finished even if the old group could not start
     * any more. Returns whether the voter is in another group now. A base that cannot be used is left to the start of
     * the old group, which can get a new one from a peer.
     */
    synchronized boolean succeedFromBase(StoreMemory memory) throws IOException {
        requireOpen();
        Path base = groupDirectory().resolve(BaseRebuild.ROOT);
        try {
            var step = endIn(base);
            if (step == null) {
                return false;
            }
            ended(step);
            if (!goesOn(step)) {
                return false;
            }
            var identity = LocalCheckpoints.identity(group(), incarnation, ownership);
            // This verifies the image.
            try (var images = LocalCheckpoints.openPublisher(base, identity)) {
                var image = images.current();
                if (image.isEmpty()) {
                    return false;
                }
                succeed(step, new SuccessorDirectory.Image(image.get(), identity), memory);
                return true;
            }
        } catch (IOException failed) {
            if (StorageErrors.isIoError(failed)) {
                throw failed;
            }
            LOG.log(System.Logger.Level.WARNING, "The voter of " + ownership.rangeId() + " cannot go on in the next group"
                    + " from its own base", failed);
            return false;
        }
    }

    /**
     * The step in the image at {@code base}, or null. The image is not verified yet, because that reads all of it, and
     * most images hold no end. So whatever goes wrong here counts as damage: the start of the old group reads the same
     * files and tells an I/O error from it.
     */
    private Succession endIn(Path base) {
        try {
            var data = CheckpointPublisher.pointedData(base);
            return data.isEmpty() ? null : PointRecoveryWitness.readEnd(data.get()).orElse(null);
        } catch (IOException unreadable) {
            LOG.log(System.Logger.Level.WARNING, "The image of the voter of " + ownership.rangeId() + " cannot be read",
                    unreadable);
            return null;
        }
    }

    /**
     * The index of the entry that the group with this number began with, if the voter is in it; otherwise empty. Once the
     * group has committed a later entry, what is left of the older groups may go (ADR 0014 decision 8).
     */
    synchronized java.util.OptionalLong settlesBeyond(long number) {
        var in = place;
        return closed || in.number() != number || in.from() == null ? java.util.OptionalLong.empty()
                : java.util.OptionalLong.of(in.from().index());
    }

    /**
     * Tells the other nodes that the group with this number has committed an entry of its own, and deletes the
     * directories of the groups before it. Returns whether there were any. Only for a caller that has applied such an
     * entry.
     */
    synchronized boolean settled(long number) throws IOException {
        requireOpen();
        settled = Math.max(settled, number);
        var older = olderThan(number);
        for (Path directory : older) {
            CheckpointStage.deleteTree(directory);
        }
        if (!older.isEmpty()) {
            StoreGenerations.syncDirectory(root);
        }
        return !older.isEmpty();
    }

    /**
     * Deletes everything of the voter, which the operator does not want any more. The caller knows that nothing runs and
     * that nobody needs it. The marker comes first and goes last: after a stop in between nothing starts from what is
     * left, and {@link #finishDeletion} goes on.
     */
    synchronized void delete() throws IOException {
        requireOpen();
        place = place.with(null);
        copy = null;
        store(root, DELETED, new byte[0]);
        hook.at(Step.MARKED);
        deleteMarked();
        hook.at(Step.DELETED);
    }

    private void deleteMarked() throws IOException {
        try (var files = Files.newDirectoryStream(root)) {
            for (Path file : files) {
                String name = file.getFileName().toString();
                if (Files.isDirectory(file, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                    CheckpointStage.deleteTree(file);
                } else if (!name.equals(LOCK_FILE) && !name.equals(DELETED)) {
                    Files.delete(file);
                }
            }
        }
        StoreGenerations.syncDirectory(root);
        hook.at(Step.EMPTIED);
        Files.delete(root.resolve(DELETED));
        StoreGenerations.syncDirectory(root);
    }

    /** Goes on with a {@link #delete} that a stop cut short. Returns whether there was one. */
    static boolean finishDeletion(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) throws IOException {
        Path root = directory.toAbsolutePath();
        if (!exists(root.resolve(DELETED))) {
            return false;
        }
        try (var range = new RangeDirectory(root, DirectoryLock.acquire(root.resolve(LOCK_FILE)), localId, group,
                incarnation, ownership, hook)) {
            range.deleteMarked();
            hook.at(Step.DELETED);
            return true;
        }
    }

    /**
     * Deletes the first voter of a founding that is thrown away, whatever state its files are in. Nobody may have the
     * directory open. Refused if the voter has been in a later group or waits to be named: no founding made that one.
     */
    static void throwAway(Path directory, RaftPeerId localId, RaftGroup group, ByteString incarnation,
            Ownership ownership, Hook hook) throws IOException {
        Path root = directory.toAbsolutePath();
        if (!exists(root)) {
            return;
        }
        requireDirectory(root);
        if (!exists(root.resolve(LOCK_FILE))) {
            createLockFile(root);
        }
        try (var range = new RangeDirectory(root, DirectoryLock.acquire(root.resolve(LOCK_FILE)), localId, group,
                incarnation, ownership, hook)) {
            if (!exists(root.resolve(DELETED))) {
                if (range.newestGroup() > 1 || exists(root.resolve(WAITING))) {
                    throw new StorageErrors.CheckFailed("The voter in " + root + " is not one of the first ones, so no"
                            + " founding made it");
                }
                if (holdsOnly(root, LOCK_FILE::equals)) {
                    return;
                }
                store(root, DELETED, new byte[0]);
                hook.at(Step.MARKED);
            }
            range.deleteMarked();
            hook.at(Step.DELETED);
        }
    }

    private List<Path> olderThan(long number) throws IOException {
        return groups().stream().filter(older -> older < number).map(this::groupDirectory).toList();
    }

    /** From now on the voter is in the group with this number, whose directory is complete. */
    private void enter(long number) throws IOException {
        // The rename may have failed after it took effect.
        StoreGenerations.syncDirectory(root);
        // The first group is known from the keyspace map.
        var start = number == 1 ? null : readStart(groupDirectory(number));
        var step = start == null ? null : start.step();
        if (step != null && (step.number() != number || !step.rangeId().equals(ownership.rangeId()))) {
            throw new StorageErrors.CheckFailed("The directory of the group " + number + " belongs to the group "
                    + step.number() + " of the range " + step.rangeId() + ": " + root);
        }
        var next = step == null ? new Place(1, first, null, null, null)
                : new Place(number, step.group(), step, start.from(), null);
        var entered = load(next, true);
        if (readRecord() < number) {
            writeRecord(number);
            hook.at(Step.RAISED);
        }
        if (exists(root.resolve(WAITING))) {
            if (!readWaiting().equals(entered.voterId())) {
                throw new StorageErrors.CheckFailed("Another voter was prepared here than the one in the group " + number
                        + ": " + root);
            }
            Files.delete(root.resolve(WAITING));
            StoreGenerations.syncDirectory(root);
        }
        place = next.with(entered);
        findCopy();
    }

    /** The step that led to a group and the position of the state that it began with. */
    private record Start(Succession step, PointRecoveryWitness.Position from) {}

    private static Start readStart(Path directory) throws IOException {
        String damaged = "The step that led to the group is lost or damaged";
        var body = unseal(directory.resolve(STEP), MAX_VOTERS_BYTES, damaged);
        try {
            if (body.getInt() == STEP_MAGIC) {
                var from = new PointRecoveryWitness.Position(body.getLong(), body.getLong());
                return new Start(Succession.decode(ByteString.copyFrom(body)), from);
            }
        } catch (BufferUnderflowException | IllegalArgumentException malformed) {
            throw new StorageErrors.CheckFailed(damaged + ": " + directory, malformed);
        }
        throw new StorageErrors.CheckFailed("The step that led to the group has another format: " + directory);
    }

    /** The highest number of a group that has a directory, or 0. */
    private long newestGroup() throws IOException {
        return groups().stream().mapToLong(Long::longValue).max().orElse(0);
    }

    /** The numbers of the groups that have a directory. */
    private List<Long> groups() throws IOException {
        var numbers = new ArrayList<Long>();
        try (var directories = Files.newDirectoryStream(root, GROUP_PREFIX + "*")) {
            for (Path directory : directories) {
                String name = directory.getFileName().toString();
                long number;
                try {
                    number = Long.parseLong(name.substring(GROUP_PREFIX.length()));
                } catch (NumberFormatException other) {
                    number = 0;
                }
                if (number < 1 || !name.equals(GROUP_PREFIX + number)) {
                    throw new StorageErrors.CheckFailed("The range's directory holds an unknown group: " + directory);
                }
                numbers.add(number);
            }
        }
        return numbers;
    }

    /** Fixes the first voters for good. Repeating it with the same ones changes nothing. */
    synchronized void fix(Map<String, ByteString> voters) throws IOException {
        var now = requireFounding();
        if (!voters.keySet().equals(nodes(first)) || !now.voterId().equals(voters.get(localId.toString()))
                || new HashSet<>(voters.values()).size() != voters.size()
                || voters.values().stream().anyMatch(id -> id.size() != VoterId.BYTES)) {
            throw new IllegalArgumentException("The first voters are one of each node, this one included");
        }
        if (now.voters() != null) {
            if (!now.voters().equals(voters)) {
                throw new StorageErrors.CheckFailed("The voter has fixed other first voters already");
            }
            return;
        }
        store(groupDirectory(), VOTERS, encode(voters));
        hook.at(Step.FIXED);
        place = place.with(new Held(now.voterId(), Collections.unmodifiableMap(new TreeMap<>(voters)), false));
    }

    /** All first voters have fixed the same ones: from now on this voter may start, and it counts as having started. */
    synchronized void begin() throws IOException {
        var now = requireFounding();
        if (now.voters() == null) {
            throw new IllegalStateException("The first voters are not fixed");
        }
        writeRecord(1);
        hook.at(Step.BEGUN);
        place = place.with(new Held(now.voterId(), now.voters(), true));
    }

    private void requireOpen() throws IOException {
        if (closed) {
            throw new StorageErrors.Inactive("The range's directory was released: " + root);
        }
    }

    private Held requireFounding() throws IOException {
        requireOpen();
        var now = held();
        if (now == null) {
            throw new StorageErrors.Inactive("The founding was abandoned");
        }
        if (now.begun()) {
            throw new IllegalStateException("The voter has begun");
        }
        return now;
    }

    /**
     * The first voters that this one has fixed, or null, as the directory has them.
     *
     * @throws StorageErrors.CheckFailed if the voter has begun, or if the list is damaged
     */
    synchronized Map<String, ByteString> fixedByOneThatHasNotBegun() throws IOException {
        requireNotBegun();
        return readVoters(groupDirectory());
    }

    /** The record decides, not what this object remembers: a write of it may have failed halfway. */
    synchronized void requireNotBegun() throws IOException {
        requireOpen();
        if (readRecord() > 0) {
            throw new StorageErrors.CheckFailed("The voter of " + ownership.rangeId() + " on node " + localId
                    + " has begun. It may hold acknowledged writes.");
        }
        if (exists(root.resolve(WAITING))) {
            throw new StorageErrors.CheckFailed("The voter of " + ownership.rangeId() + " on node " + localId
                    + " is in no founding. A later group of the range may name it.");
        }
    }

    /**
     * Gives up a voter that has not begun, so that the founding can be asked for again. For the others that is the loss
     * of a disk: they never take the next voter of this node for this one. A stop after the first step leaves a founding
     * that goes on with a new voter; it can be given up again.
     */
    synchronized void abandon() throws IOException {
        requireNotBegun();
        // First: nothing may begin or answer any more.
        place = place.with(null);
        Path directory = groupDirectory();
        if (exists(directory)) {
            Files.move(directory, root.resolve(ABANDONED_PREFIX + UUID.randomUUID()), ATOMIC_MOVE);
            StoreGenerations.syncDirectory(root);
            hook.at(Step.MOVED);
        }
        // Only now: without the record the directory of a group would count as one that lost it.
        Files.deleteIfExists(root.resolve(RECORD));
        StoreGenerations.syncDirectory(root);
        hook.at(Step.FORGOTTEN);
        removeAbandoned();
    }

    private void removeAbandoned() throws IOException {
        removeAll(ABANDONED_PREFIX);
    }

    /** What a stop left of a next group before its directory was complete. */
    private void removeUnfinished() throws IOException {
        removeAll(NEXT_PREFIX);
    }

    private void removeAll(String prefix) throws IOException {
        boolean removed = false;
        try (var remnants = Files.newDirectoryStream(root, prefix + "*")) {
            for (Path directory : remnants) {
                CheckpointStage.deleteTree(directory);
                removed = true;
            }
        }
        if (removed) {
            StoreGenerations.syncDirectory(root);
        }
    }

    private void writeRecord(long number) throws IOException {
        var body = ByteBuffer.allocate(RECORD_BYTES).putInt(RECORD_MAGIC).putInt(VERSION)
                .put(incarnation.toByteArray()).putLong(ownership.rangeId().getMostSignificantBits())
                .putLong(ownership.rangeId().getLeastSignificantBits()).putLong(number);
        store(root, RECORD, seal(body));
    }

    private long readRecord() throws IOException {
        Path file = root.resolve(RECORD);
        var body = unseal(file, RECORD_BYTES, "The range's record is damaged, so nothing says what the voter began");
        byte[] cluster = new byte[PointCommand.IDENTITY_BYTES];
        if (body.limit() != RECORD_BYTES - Integer.BYTES || body.getInt() != RECORD_MAGIC || body.getInt() != VERSION) {
            throw new StorageErrors.CheckFailed("The range's record has another format: " + file);
        }
        body.get(cluster);
        if (!incarnation.equals(ByteString.copyFrom(cluster))
                || !ownership.rangeId().equals(new UUID(body.getLong(), body.getLong()))) {
            throw new StorageErrors.CheckFailed("The range's record belongs to another cluster or range: " + file);
        }
        long number = body.getLong();
        if (number < 0) {
            throw new StorageErrors.CheckFailed("The range's record names the unknown group " + number + ": " + file);
        }
        return number;
    }

    private static byte[] encode(Map<String, ByteString> voters) {
        var sorted = new TreeMap<>(voters);
        int bytes = 4 * Integer.BYTES;
        for (String node : sorted.keySet()) {
            bytes += Integer.BYTES + node.getBytes(StandardCharsets.UTF_8).length + VoterId.BYTES;
        }
        var body = ByteBuffer.allocate(bytes).putInt(VOTERS_MAGIC).putInt(VERSION).putInt(sorted.size());
        sorted.forEach((node, id) -> {
            byte[] name = node.getBytes(StandardCharsets.UTF_8);
            body.putInt(name.length).put(name).put(id.toByteArray());
        });
        return seal(body);
    }

    /** The voters that were fixed, or null. */
    private static Map<String, ByteString> readVoters(Path directory) throws IOException {
        Path file = directory.resolve(VOTERS);
        if (!exists(file)) {
            return null;
        }
        String damaged = "The list of the group's voters is damaged";
        var body = unseal(file, MAX_VOTERS_BYTES, damaged);
        var voters = new TreeMap<String, ByteString>();
        try {
            if (body.getInt() != VOTERS_MAGIC || body.getInt() != VERSION) {
                throw new StorageErrors.CheckFailed("The list of the group's voters has another format: " + file);
            }
            for (int left = body.getInt(); left > 0; left--) {
                byte[] name = new byte[Objects.checkIndex(body.getInt(), body.remaining())];
                byte[] id = new byte[VoterId.BYTES];
                body.get(name).get(id);
                voters.put(new String(name, StandardCharsets.UTF_8), ByteString.copyFrom(id));
            }
            if (body.hasRemaining()) {
                throw new StorageErrors.CheckFailed(damaged + ": " + file);
            }
        } catch (RuntimeException malformed) {
            throw new StorageErrors.CheckFailed(damaged + ": " + file);
        }
        return Collections.unmodifiableMap(voters);
    }

    /** Puts a checksum into the last four bytes. */
    /** With a checksum in its last four bytes. */
    static byte[] seal(ByteBuffer body) {
        var crc = new CRC32C();
        crc.update(body.array(), 0, body.capacity() - Integer.BYTES);
        return body.putInt((int) crc.getValue()).array();
    }

    static ByteBuffer unseal(Path file, int maxBytes, String damaged) throws IOException {
        var attributes = attributes(file);
        if (attributes == null || !attributes.isRegularFile() || attributes.size() > maxBytes
                || attributes.size() < Integer.BYTES) {
            throw new StorageErrors.CheckFailed(damaged + ": " + file);
        }
        byte[] bytes = Files.readAllBytes(file);
        var crc = new CRC32C();
        crc.update(bytes, 0, bytes.length - Integer.BYTES);
        var body = ByteBuffer.wrap(bytes);
        if (body.getInt(bytes.length - Integer.BYTES) != (int) crc.getValue()) {
            throw new StorageErrors.CheckFailed(damaged + ": " + file);
        }
        return body.limit(bytes.length - Integer.BYTES);
    }

    /** Durable once this returns, and whole or not there after a stop. */
    static void store(Path directory, String name, byte[] bytes) throws IOException {
        Path temp = directory.resolve(name + TEMP);
        Files.deleteIfExists(temp);
        try (var out = FileChannel.open(temp, CREATE_NEW, WRITE)) {
            var buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                out.write(buffer);
            }
            out.force(true);
        }
        Files.move(temp, directory.resolve(name), ATOMIC_MOVE, REPLACE_EXISTING);
        StoreGenerations.syncDirectory(directory);
    }

    /** Releases the directory. From then on this object changes nothing in it. */
    @Override
    public synchronized void close() throws IOException {
        synchronized (marking) {
            closed = true;
        }
        lock.close();
    }
}
