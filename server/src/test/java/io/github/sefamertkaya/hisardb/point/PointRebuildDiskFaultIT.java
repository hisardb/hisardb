package io.github.sefamertkaya.hisardb.point;

import java.nio.file.Path;

/**
 * {@link PointRebuildCrashIT}'s steps with a power loss instead of a plain kill (ADR 0011 acceptance test 8): the
 * victim lives on a dm-flakey device that drops every write it had not synced. Each step's durable state must still
 * lead the next start to a complete rebuild or to the swapped-in root.
 */
class PointRebuildDiskFaultIT extends PointRebuildCrashIT {
    @Override
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.powerLoss(directory, slots);
    }
}
