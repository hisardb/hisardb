package io.github.hisardb.point;

import java.nio.file.Path;

/**
 * {@link PlacementHistoryStormIT} with a power loss at every kill (M3-16): each node, with a voter of every group, lives
 * on a dm-flakey device that drops every write the killed node had not synced, however old, before it starts again. Also with
 * collections, which are created and used for the first time all the while.
 */
class PlacementHistoryStormDiskFaultIT extends PlacementHistoryStormIT {
    @Override
    VoterDisks disks(Path directory) throws Exception {
        var disks = VoterDisks.powerLoss(directory, PlacementProcesses.NODES + 1, 2_048);
        try {
            return disks.holdWriteback();
        } catch (Exception failure) {
            disks.close();
            throw failure;
        }
    }
}
