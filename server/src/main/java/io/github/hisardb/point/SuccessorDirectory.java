package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * Builds what a voter needs to begin in the next Raft group of its range (ADR 0014 decision 5): a base at exactly the
 * last entry of the group before, under the identity of the new group, fresh witnesses that hold only that position, and
 * an empty log with the term of that entry and no vote. The voter then starts as any other one that restarts.
 */
final class SuccessorDirectory {
    private static final String BUILD = "build";

    private SuccessorDirectory() {}

    /**
     * An image that holds the last entry of a group. Whoever hands it over keeps it pinned.
     *
     * @param identity of the group that ended
     */
    record Image(CheckpointPublisher.Published published, CheckpointManifest.Identity identity) {}

    /** Where the state that the group begins with ends, and what this process knows of the base that holds it. */
    record Begin(PointRecoveryWitness.Position from, CheckpointPublisher.Evidence base) {}

    /**
     * Fills {@code directory}, which exists and is empty. Everything in it is durable when this returns; the name of the
     * directory itself is up to the caller. The tables of the image are linked, not copied.
     */
    static Begin fill(Path directory, Succession step, RaftPeerId localId, ByteString incarnation,
            Ownership ownership, ByteString voterId, Image image, StoreMemory memory) throws IOException {
        var successor = step.group();
        VoterGenesis.writeSuccessor(directory, localId, successor, incarnation, ownership, voterId);
        var last = image.published();
        var base = base(directory, step, LocalCheckpoints.identity(successor, incarnation, ownership), image, memory);
        return new Begin(beginAt(directory, successor, incarnation,
                new PointRecoveryWitness.Position(last.term(), last.index())), base);
    }

    /** Gets a base of the group from one of its voters. What is {@code known} need not be sent. */
    @FunctionalInterface
    interface Source {
        CheckpointStage.Staged fetch(CheckpointManifest.Identity identity, Path stage, long maxBytes,
                CheckpointFetcher.Known known) throws IOException;
    }

    /**
     * Like {@link #fill}, but with a base that a voter of the new group has published. It holds the last entry of the
     * group before or a later one, because every voter of the new group begins with a base at that entry.
     */
    static Begin fetch(Path directory, Succession step, RaftPeerId localId, ByteString incarnation,
            Ownership ownership, ByteString voterId, Source source, CheckpointFetcher.Known known) throws IOException {
        var successor = step.group();
        VoterGenesis.writeSuccessor(directory, localId, successor, incarnation, ownership, voterId);
        final PointRecoveryWitness.Position from;
        final CheckpointPublisher.Evidence base;
        try (var publisher = CheckpointPublisher.create(directory.resolve(BaseRebuild.ROOT),
                LocalCheckpoints.identity(successor, incarnation, ownership), LocalCheckpoints.MAX_BYTES)) {
            // The fetch compares the identity, which covers the group, and the digest of every file.
            var staged = source.fetch(LocalCheckpoints.identity(successor, incarnation, ownership),
                    publisher.stagingDirectory().resolve("first-" + java.util.UUID.randomUUID()), publisher.maxBytes(), known);
            PointRecoveryWitness.requireDefinitions(staged.directory().resolve(CheckpointStage.DATA), ownership);
            var published = publisher.publish(publisher.begin(), staged);
            from = new PointRecoveryWitness.Position(published.term(), published.index());
            base = publisher.evidence();
        }
        return new Begin(beginAt(directory, successor, incarnation, from), base);
    }

    private static PointRecoveryWitness.Position beginAt(Path directory, org.apache.ratis.protocol.RaftGroup successor,
            ByteString incarnation, PointRecoveryWitness.Position from) throws IOException {
        // Both say that the base may lie above an empty log, and that nothing below it is expected in the log.
        InstallRecord.replace(directory, from.term(), from.index());
        WitnessLedger.write(directory, incarnation, List.of(from));
        FirstStart.format(directory, successor, from.term());
        StoreGenerations.syncDirectory(directory);
        return from;
    }

    private static CheckpointPublisher.Evidence base(Path directory, Succession step, CheckpointManifest.Identity identity, Image image,
            StoreMemory memory) throws IOException {
        var last = image.published();
        Path build = directory.resolve(BUILD);
        final CheckpointPublisher.Evidence evidence;
        try (var publisher = CheckpointPublisher.create(directory.resolve(BaseRebuild.ROOT), identity,
                LocalCheckpoints.MAX_BYTES)) {
            try (var store = RocksPointStore.restore(build, last.data(), identity.incarnation(), last.term(), last.index(),
                    (term, index, command) -> {}, Files::createLink, null, image.identity(), false, memory)) {
                store.beginSuccessor(step, identity);
                var stage = CheckpointStage.capture(store, publisher.stagingDirectory(), BUILD);
                // The digests of the tables that the image already has are taken from its manifest.
                var sealed = CheckpointStage.seal(stage, publisher.stagingDirectory(), identity, publisher.maxBytes(), last,
                        () -> false, CheckpointStage.ReadObserver.NONE);
                publisher.publish(publisher.begin(), sealed);
                evidence = publisher.evidence();
            }
        }
        CheckpointStage.deleteTree(build);
        return evidence;
    }
}
