package io.github.hisardb.point;

import io.github.hisardb.point.CheckpointManifest.Identity;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Builds a writable point-store generation from the published checkpoint. The base stays pinned and is verified again
 * before any file is read, because publication proves the image only at the moment it was published.
 */
final class CheckpointRestore {
    private CheckpointRestore() {}

    /**
     * Restores a fresh generation into {@code generation}, which must not exist. The returned store sits at the
     * checkpoint position and expects the committed entry at the next index. A voter with no published base cannot use
     * this path.
     */
    static RocksPointStore restore(CheckpointPublisher publisher, Path generation, Identity identity, long maxBytes,
            RocksPointStore.BeforeWrite beforeWrite) throws IOException {
        return restore(publisher, generation, null, identity, maxBytes, beforeWrite, StoreMemory.DEFAULTS);
    }

    /** With a non-null {@code staging}, builds there and renames to {@code generation} when complete. */
    static RocksPointStore restore(CheckpointPublisher publisher, Path generation, Path staging, Identity identity,
            long maxBytes, RocksPointStore.BeforeWrite beforeWrite, StoreMemory memory) throws IOException {
        try (var pin = publisher.pin()) {
            CheckpointPublisher.Published base = pin.verify(identity, maxBytes);
            return RocksPointStore.restore(generation, base.data(), identity.incarnation(), base.term(), base.index(),
                    beforeWrite, Files::createLink, staging, identity, base.manifest().isLegacy(),
                    memory);
        }
    }
}
