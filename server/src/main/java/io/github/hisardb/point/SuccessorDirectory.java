package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.ratis.protocol.RaftGroup;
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

    /**
     * Fills {@code directory}, which exists and is empty. Everything in it is durable when this returns; the name of the
     * directory itself is up to the caller. The tables of the image are linked, not copied.
     */
    static void fill(Path directory, Succession step, RaftPeerId localId, RaftGroup successor, ByteString incarnation,
            Ownership ownership, ByteString voterId, Image image, StoreMemory memory) throws IOException {
        VoterGenesis.writeSuccessor(directory, localId, successor, incarnation, ownership, voterId);
        var last = image.published();
        base(directory, step, LocalCheckpoints.identity(successor, incarnation, ownership), image, memory);
        // Both say that the base may lie above an empty log, and that nothing below it is expected in the log.
        InstallRecord.replace(directory, last.term(), last.index());
        WitnessLedger.write(directory, incarnation,
                List.of(new PointRecoveryWitness.Position(last.term(), last.index())));
        FirstStart.format(directory, successor, last.term());
        StoreGenerations.syncDirectory(directory);
    }

    private static void base(Path directory, Succession step, CheckpointManifest.Identity identity, Image image,
            StoreMemory memory) throws IOException {
        var last = image.published();
        Path build = directory.resolve(BUILD);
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
            }
        }
        CheckpointStage.deleteTree(build);
    }
}
