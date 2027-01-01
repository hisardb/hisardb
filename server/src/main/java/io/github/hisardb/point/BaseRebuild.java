package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.SizeInBytes;

/**
 * Rebuilds a voter's damaged published base from a peer, at start, before the Ratis server exists (ADR 0011). It
 * replaces only the checkpoint root. The Raft log, term and vote, the voter manifest and the witness ledger stay; the
 * normal restart then rebuilds the live store from the new base and the retained log.
 *
 * <p>On disk, a rebuild moves through these states, each of which the next start resolves:
 * <ol>
 *   <li>The damaged root is renamed to {@value #DAMAGED_PREFIX}{@code <uuid>}. From here, a voter directory with no
 *       {@code checkpoints} root and a set-aside root is a rebuild in progress, and the next start continues it.
 *   <li>A new root {@value #NEW_PREFIX}{@code <uuid>} is created, the peer's base is fetched into its staging
 *       directory and verified, the install record and the rebuild record name it, and it is published there. A
 *       start removes every new root that was not swapped in, and fetches again.
 *   <li>The new root is renamed to {@code checkpoints}. A start then opens it as usual and removes the set-aside
 *       roots after it opened.
 * </ol>
 */
final class BaseRebuild {
    static final String ROOT = "checkpoints";
    static final String DAMAGED_PREFIX = "checkpoints-damaged-";
    static final String NEW_PREFIX = "checkpoints-new-";
    static final String EVENT = "HisarDB rebuild: ";
    /** ADR 0011 decision 9: a fourth rebuild within an hour is refused. */
    static final int MAX_PER_HOUR = 3;
    private static final long MAX_BACKOFF_MILLIS = 10_000;
    private static final java.util.Set<Path> RUNNING = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private BaseRebuild() {}

    /** Test seam: the steps after which a test may stop a rebuild, to model a process stop there. */
    enum Step { SET_ASIDE, FETCHED, RECORDED, PUBLISHED, SWAPPED }

    @FunctionalInterface
    interface Hook {
        void at(Step step) throws IOException;
    }

    /**
     * How rebuilds run. {@code automatic} false refuses every rebuild ({@code hisardb.point.rebuild: never}).
     * {@code left} is what an image must leave free of what is free now. {@code events} receives the fixed-prefix event lines. {@code givenUp} says that the voter does not need the base any
     * more, because it goes on in a later group of its range or closes.
     */
    record Settings(boolean automatic, Duration idleTimeout, Duration deadline,
            java.util.function.LongUnaryOperator left, ProcessLimits limits,
            Clock clock, Hook hook, Consumer<String> events, java.util.function.BooleanSupplier givenUp) {
        Settings {
            Objects.requireNonNull(idleTimeout, "idleTimeout");
            Objects.requireNonNull(deadline, "deadline");
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(limits, "limits");
            Objects.requireNonNull(clock, "clock");
            Objects.requireNonNull(hook, "hook");
            Objects.requireNonNull(events, "events");
            Objects.requireNonNull(givenUp, "givenUp");
            if (idleTimeout.isNegative() || idleTimeout.isZero() || deadline.isNegative() || deadline.isZero()) {
                throw new IllegalArgumentException("The rebuild timeouts must be positive");
            }
        }

        static Consumer<String> standardError() {
            return line -> {
                System.err.println(line);
                System.err.flush();
            };
        }
    }

    /**
     * Before the publisher opens: removes every new root that was never swapped in, and tells whether a rebuild is in
     * progress, which is the case when the voter directory holds a set-aside root and no {@code checkpoints} root.
     */
    static boolean prepare(Path voterRoot) throws IOException {
        boolean removed = false;
        for (Path root : roots(voterRoot, NEW_PREFIX)) {
            CheckpointStage.deleteTree(root);
            removed = true;
        }
        if (removed) {
            StoreGenerations.syncDirectory(voterRoot);
        }
        return !Files.exists(voterRoot.resolve(ROOT), NOFOLLOW_LINKS) && !roots(voterRoot, DAMAGED_PREFIX).isEmpty();
    }

    /** After the publisher opened the swapped-in root: removes the set-aside roots, which are never rolled back to. */
    static void finish(Path voterRoot) throws IOException {
        boolean removed = false;
        for (Path root : roots(voterRoot, DAMAGED_PREFIX)) {
            CheckpointStage.deleteTree(root);
            removed = true;
        }
        if (removed) {
            StoreGenerations.syncDirectory(voterRoot);
        }
    }

    /**
     * Rebuilds the base from a peer and returns once a new {@code checkpoints} root is in place. {@code cause} says why.
     * A refusal throws: rebuilds are off, the limit is reached, or no peer offered a usable base before the deadline.
     * An I/O error of the local storage is thrown at once (ADR 0007).
     */
    static PointRecoveryWitness.Position rebuild(Path voterRoot, Path raft, RaftGroup group, ByteString incarnation,
            Ownership ownership, RaftPeerId localId, SizeInBytes maxEntrySize, String cause, Settings settings)
            throws IOException {
        var place = voterRoot.toAbsolutePath().normalize();
        RUNNING.add(place);
        try {
            return fetchAndReplace(voterRoot, raft, group, incarnation, ownership, localId, maxEntrySize, cause, settings);
        } finally {
            RUNNING.remove(place);
        }
    }

    /** Whether the voter in this directory gets its base from a peer now. It has no instance yet that could tell. */
    static boolean runs(Path voterRoot) {
        return RUNNING.contains(voterRoot.toAbsolutePath().normalize());
    }

    private static PointRecoveryWitness.Position fetchAndReplace(Path voterRoot, Path raft, RaftGroup group,
            ByteString incarnation, Ownership ownership, RaftPeerId localId, SizeInBytes maxEntrySize, String cause,
            Settings settings) throws IOException {
        if (!settings.automatic()) {
            emit(settings, EVENT + "refused reason=off cause=" + cause);
            throw new StorageErrors.CheckFailed("The published base is damaged and rebuilds are off: " + cause);
        }
        long now = settings.clock().millis();
        RebuildRecord.History history;
        try {
            history = RebuildRecord.readHistory(voterRoot);
        } catch (IOException failure) {
            emit(settings, EVENT + "refused reason=" + (StorageErrors.isIoError(failure) ? "io-error" : "history")
                    + " detail=" + failure.getMessage() + " cause=" + cause);
            throw failure;
        }
        long recent = history.rebuildsWithin(Duration.ofHours(1), now);
        if (recent >= MAX_PER_HOUR) {
            emit(settings, EVENT + "refused reason=limit rebuildsLastHour=" + recent + " cause=" + cause);
            throw new StorageErrors.CheckFailed("Rebuilt the damaged base too often: " + recent
                    + " rebuilds within the last hour. Check the disk, then set a new "
                    + RatisPointNode.REBUILD_LIMIT_RESET_KEY + " token to allow more. Cause: " + cause);
        }
        emit(settings, EVENT + "started cause=" + cause);
        Path root = voterRoot.resolve(ROOT);
        if (Files.exists(root, NOFOLLOW_LINKS)) {
            Files.move(root, voterRoot.resolve(DAMAGED_PREFIX + UUID.randomUUID()), ATOMIC_MOVE);
            StoreGenerations.syncDirectory(voterRoot);
        }
        settings.hook().at(Step.SET_ASIDE);
        var witnesses = new ArrayList<PointRecoveryWitness.Position>();
        long need;
        try {
            witnesses.addAll(PointRecoveryWitness.read(voterRoot, incarnation).positions());
            for (Path damaged : roots(voterRoot, DAMAGED_PREFIX)) {
                // A pointer that still decodes names what the damaged base held: the voter may have reported it.
                CheckpointPublisher.pointerPosition(damaged).ifPresent(witnesses::add);
            }
            witnesses.addAll(InstallRecord.read(voterRoot));
            long first = RatisLogRecovery.firstRetainedIndex(raft, group);
            need = Math.max(0, first - 1);
            for (var witness : witnesses) {
                need = Math.max(need, witness.index());
            }
        } catch (IOException | RuntimeException failure) {
            emit(settings, EVENT + "refused reason=" + (StorageErrors.isIoError(failure) ? "io-error" : "local")
                    + " detail=" + failure.getMessage());
            throw failure;
        }
        var identity = LocalCheckpoints.identity(group, incarnation, ownership);
        long deadline = System.nanoTime() + settings.deadline().toNanos();
        var reasons = new LinkedHashMap<String, String>();
        long backoff = 250;
        while (true) {
            for (RaftPeer peer : group.getPeers()) {
                requireNeeded(settings);
                if (peer.getId().equals(localId)) {
                    continue;
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                Rebuilt base;
                try {
                    base = attempt(voterRoot, raft, group, ownership, localId, maxEntrySize, peer, identity,
                            need, witnesses, Duration.ofNanos(remaining), settings);
                } catch (LocalRefusal refused) {
                    emit(settings, EVENT + "refused reason=verify peer=" + peer.getId() + " detail="
                            + refused.getCause().getMessage());
                    throw refused.local();
                } catch (IOException | RuntimeException failure) {
                    if (Files.exists(voterRoot.resolve(ROOT), NOFOLLOW_LINKS)) {
                        // Never reached while attempt deletes what it did not swap in; kept as a guard, so that no
                        // later attempt can write records for another base over a swapped-in root.
                        throw failure;
                    }
                    if (StorageErrors.isIoError(failure)) {
                        emit(settings, EVENT + "refused reason=io-error peer=" + peer.getId());
                        throw failure;
                    }
                    if (failure instanceof RatisLogRecovery.MarkNotReached lost) {
                        need = Math.max(need, lost.needed());
                    }
                    String reason = String.valueOf(failure.getMessage());
                    reasons.put(peer.getId().toString(), reason);
                    emit(settings, EVENT + "peer-skipped peer=" + peer.getId() + " need=" + need
                            + " reason=" + reason);
                    continue;
                }
                // The new root is in place: the rebuild is done whatever happens to its history entry, and no other
                // peer is tried (ADR 0011 decision 9).
                completed(voterRoot, base, peer, cause, settings);
                return base.position();
            }
            if (deadline - System.nanoTime() <= 0) {
                emit(settings, EVENT + "refused reason=no-usable-peer need=" + need);
                throw new StorageErrors.CheckFailed("No peer offered a usable base at or above index " + need
                        + " within " + settings.deadline().toMillis() + " ms: " + reasons + ". Cause: " + cause);
            }
            try {
                long waits = System.nanoTime() + Math.min(backoff * 1_000_000, Math.max(1, deadline - System.nanoTime()));
                while (System.nanoTime() < waits && !settings.givenUp().getAsBoolean()) {
                    Thread.sleep(Math.clamp((waits - System.nanoTime()) / 1_000_000, 1, 100));
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("Interrupted while rebuilding the base");
            }
            backoff = Math.min(MAX_BACKOFF_MILLIS, backoff * 2);
        }
    }

    /** What was set aside stays, so a later start goes on with the rebuild if the base is needed after all. */
    private static void requireNeeded(Settings settings) throws StorageErrors.CheckFailed {
        if (settings.givenUp().getAsBoolean()) {
            emit(settings, EVENT + "refused reason=given-up");
            throw new StorageErrors.CheckFailed("The base is not needed: the voter goes on in a later group or closes");
        }
    }

    private record Rebuilt(PointRecoveryWitness.Position position, long bytes) {}

    /**
     * Records a swapped-in rebuild in the history and prints its event. An I/O error of the local storage fails the
     * start (ADR 0007), which then starts from the swapped-in root. Any other failure, such as a full disk or a history
     * damaged since the limit check, loses only this history entry: the limit counts one rebuild less, and the base's
     * acceptance does not depend on the history.
     */
    private static void completed(Path voterRoot, Rebuilt base, RaftPeer peer, String cause, Settings settings)
            throws IOException {
        String done = EVENT + "completed peer=" + peer.getId() + " base=" + base.position().term() + ":"
                + base.position().index() + " bytes=" + base.bytes();
        RebuildRecord.History after;
        try {
            after = RebuildRecord.recordRebuild(voterRoot, settings.clock().millis(), base.position(),
                    peer.getId().toString(), base.bytes(), cause);
        } catch (IOException | RuntimeException failure) {
            emit(settings, done + " history=not-recorded reason=" + failure.getMessage());
            if (StorageErrors.isIoError(failure)) {
                throw failure;
            }
            return;
        }
        emit(settings, done + " rebuildsLastDay=" + RebuildRecord.Counters.of(after, settings.clock().millis())
                .lastDay() + " total=" + after.total());
    }

    /** Prints an event line. A failing consumer never changes what the rebuild does. */
    private static void emit(Settings settings, String line) {
        try {
            settings.events().accept(line);
        } catch (RuntimeException ignored) {
            // Events are diagnostics only.
        }
    }

    /** The restart's checks refused an offer for a reason no other offer can change: the start refuses. */
    private static final class LocalRefusal extends IOException {
        LocalRefusal(IOException cause) {
            super(cause.getMessage(), cause);
        }

        IOException local() {
            return (IOException) getCause();
        }
    }

    private static CheckpointStage.Staged fetch(Path voterRoot, RaftPeer peer, CheckpointManifest.Identity identity,
            RaftPeerId localId, long need, Path stage, long maxBytes, Duration remaining, Settings settings)
            throws IOException {
        try {
            return CheckpointFetcher.fetch(peer.getAddress(), identity, localId.toString(), need, stage, maxBytes,
                    settings.idleTimeout(), remaining, settings.left(), settings.limits(), settings.givenUp());
        } catch (StorageSpace.SpaceLow low) {
            // The set-aside roots are only diagnostic: free their space and try once more.
            if (!clearDamaged(voterRoot)) {
                throw low;
            }
            return CheckpointFetcher.fetch(peer.getAddress(), identity, localId.toString(), need, stage, maxBytes,
                    settings.idleTimeout(), remaining, settings.left(), settings.limits(), settings.givenUp());
        }
    }

    /** One peer: fetch into a new root, verify against the log and witnesses, record, publish and swap in. */
    private static Rebuilt attempt(Path voterRoot, Path raft, RaftGroup group, Ownership ownership,
            RaftPeerId localId, SizeInBytes maxEntrySize, RaftPeer peer, CheckpointManifest.Identity identity,
            long need, List<PointRecoveryWitness.Position> witnesses, Duration remaining, Settings settings)
            throws IOException {
        Path newRoot = voterRoot.resolve(NEW_PREFIX + UUID.randomUUID());
        CheckpointPublisher publisher = null;
        boolean swapped = false;
        try {
            publisher = CheckpointPublisher.create(newRoot, identity, LocalCheckpoints.MAX_BYTES);
            Path stage = publisher.stagingDirectory().resolve("rebuild-" + UUID.randomUUID());
            CheckpointStage.Staged staged;
            long until = System.nanoTime() + remaining.toNanos();
            try (var turn = settings.limits().rebuilds().take(() -> System.nanoTime() - until >= 0 || settings.givenUp().getAsBoolean())) {
                if (turn == null) {
                    throw new StorageErrors.CheckFailed("Another voter of this process rebuilt until the deadline");
                }
                staged = fetch(voterRoot, peer, identity, localId, need, stage, publisher.maxBytes(),
                        Duration.ofNanos(Math.max(1, until - System.nanoTime())), settings);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("Interrupted while waiting to fetch the base");
            }
            settings.hook().at(Step.FETCHED);
            PointRecoveryWitness.requireDefinitions(staged.directory().resolve(CheckpointStage.DATA), ownership);
            var offered = new PointRecoveryWitness.Position(staged.manifest().term(), staged.manifest().index());
            if (offered.index() < need) {
                throw new StorageErrors.CheckFailed("The offered base " + offered + " lies below the need " + need);
            }
            // The restart's own checks, with the offer as the base: no gap with the retained log, agreement with its
            // terms, and coverage of every position the voter may have acknowledged or applied. If the log holds
            // another term at the offer, the start drops its uncommitted tail (M1-35).
            var all = new ArrayList<>(witnesses);
            all.add(offered);
            try {
                RatisLogRecovery.verify(raft, group, identity.incarnation(), ownership, maxEntrySize, all, offered,
                        List.of(offered), offered);
            } catch (StorageErrors.CheckFailed refused) {
                if (refused instanceof RatisLogRecovery.MarkNotReached lost && offered.index() < lost.needed()) {
                    // The log lost entries that were synced (M1-51). A later base covers them.
                    throw lost;
                }
                // Every witness lies at or below need and the offer at or above it, so the coverage and gap checks
                // cannot depend on the offer: the voter's own log or witnesses are inconsistent.
                throw new LocalRefusal(refused);
            }
            InstallRecord.replace(voterRoot, offered.term(), offered.index());
            RebuildRecord.writeBase(voterRoot, offered);
            settings.hook().at(Step.RECORDED);
            var published = publisher.publish(publisher.begin(), staged);
            if (published.term() != offered.term() || published.index() != offered.index()) {
                throw new StorageErrors.CheckFailed("The published base differs from the verified offer");
            }
            settings.hook().at(Step.PUBLISHED);
            long bytes = published.manifest().totalBytes();
            publisher.close();
            publisher = null;
            Files.move(newRoot, voterRoot.resolve(ROOT), ATOMIC_MOVE);
            swapped = true;
            StoreGenerations.syncDirectory(voterRoot);
            settings.hook().at(Step.SWAPPED);
            return new Rebuilt(offered, bytes);
        } catch (IOException | RuntimeException | Error failure) {
            if (publisher != null) {
                publisher.close();
            }
            if (!swapped) {
                try {
                    CheckpointStage.deleteTree(newRoot);
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    /** Deletes the contents of the set-aside roots and keeps the directories, which mark the rebuild in progress. */
    private static boolean clearDamaged(Path voterRoot) throws IOException {
        boolean cleared = false;
        for (Path damaged : roots(voterRoot, DAMAGED_PREFIX)) {
            try (var entries = Files.newDirectoryStream(damaged)) {
                for (Path entry : entries) {
                    CheckpointStage.deleteTree(entry);
                    cleared = true;
                }
            }
        }
        if (cleared) {
            StoreGenerations.syncDirectory(voterRoot);
        }
        return cleared;
    }

    private static List<Path> roots(Path voterRoot, String prefix) throws IOException {
        var found = new ArrayList<Path>();
        try (var entries = Files.newDirectoryStream(voterRoot, prefix + "*")) {
            for (Path entry : entries) {
                if (Files.isDirectory(entry, NOFOLLOW_LINKS)) {
                    found.add(entry);
                }
            }
        }
        found.sort(null);
        return found;
    }
}
