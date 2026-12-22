package io.github.hisardb.point;

import java.nio.file.Path;

/**
 * {@link PointInstallStormIT} with a power loss at every restart (M1-38): each voter lives on a dm-flakey device that
 * drops every write the killed voter had not synced before it restarts.
 */
class PointInstallStormDiskFaultIT extends PointInstallStormIT {
    @Override
    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.powerLoss(directory, 3);
    }
}
