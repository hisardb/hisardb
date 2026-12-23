package io.github.hisardb.point;

import java.nio.file.Path;

/** {@link PointLogTruncationCrashIT} on volumes that lose every write that was not synced when the voter stops (M1-43). */
class PointLogTruncationCrashDiskFaultIT extends PointLogTruncationCrashIT {
    @Override
    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.powerLoss(directory, 3);
    }
}
