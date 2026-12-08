package io.github.sefamertkaya.hisardb.point;

import java.nio.file.Path;

/**
 * {@link PointRestartIT}'s acknowledgement-boundary cuts with a power loss instead of a plain kill (M1-04c): each
 * voter lives on a dm-flakey device, and after the leader is killed at the cut its device drops every write that was
 * not synced before the restart. The same assertions hold: what the majority committed is rebuilt, and an entry the
 * old leader only flushed is not.
 */
class PointRestartDiskFaultIT extends PointRestartIT {
    @Override
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.powerLoss(directory, slots);
    }

    /** Not repeated here: it stops a node in process and cuts nothing. */
    @Override
    void replaysLocalLogAndRejectsMissingHistoryWithoutFormatting(Path directory) {
    }
}
