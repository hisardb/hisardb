package io.github.sefamertkaya.hisardb.point;

import java.nio.file.Path;

/**
 * {@link PointCheckpointCrashIT}'s publication cuts and purge kills with a power loss instead of a plain kill
 * (M1-04c): the victim lives on a dm-flakey device that drops every write it had not synced before the restart. The
 * restart must still find a base its pointer names and a log that reaches it. One outcome differs from a kill: at
 * {@code POINTER_SWITCHED} the rename is not yet durable, so the pointer may name either base.
 */
class PointCheckpointDiskFaultIT extends PointCheckpointCrashIT {
    @Override
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.powerLoss(directory, slots);
    }
}
