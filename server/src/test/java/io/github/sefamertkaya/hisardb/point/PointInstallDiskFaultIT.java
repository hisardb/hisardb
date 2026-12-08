package io.github.sefamertkaya.hisardb.point;

import java.nio.file.Path;

/**
 * {@link PointInstallCrashIT} with a power loss after every kill (M1-04c): each voter lives on a dm-flakey device
 * that drops every write the killed voter had not synced before it restarts. This covers the install's publication
 * cuts and steps, the leader that dies during the transfer or before the answer, and the purge after an install. One
 * outcome differs from a kill: at {@code POINTER_SWITCHED} the rename is not yet durable, so the pointer may name
 * nothing and the restart installs again.
 */
class PointInstallDiskFaultIT extends PointInstallCrashIT {
    @Override
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.powerLoss(directory, slots);
    }
}
