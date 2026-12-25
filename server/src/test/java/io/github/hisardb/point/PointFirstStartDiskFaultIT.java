package io.github.hisardb.point;

import java.nio.file.Path;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * {@link PointFirstStartIT}'s kills with a power loss (M1-42): the device of the new voter drops every write that was
 * not synced before the kill, and the voter still starts again by itself.
 */
class PointFirstStartDiskFaultIT {
    @TempDir
    Path directory;

    @ParameterizedTest
    @CsvSource({"ext4, voter.lock", "ext4, voter-starting", "ext4, voter-genesis", "ext4, checkpoints", "ext4, points",
            "ext4, points/CURRENT", "ext4, raft", "ext4, raft/GROUP", "ext4, raft/GROUP/log-mark",
            "xfs, raft/GROUP/log-mark", "ext4, raft/GROUP/current/raft-meta.conf",
            "ext4, raft/GROUP/current/raft-meta.tmp", "ext4, raft/GROUP/current/raft-meta",
            "ext4, raft/GROUP/in_use.lock", "ext4, raft/GROUP/current/log_inprogress_0",
            "ext4, raft/GROUP/current/raft-meta.conf+", "xfs, voter-genesis", "xfs, points/CURRENT",
            "xfs, raft/GROUP/current/raft-meta.tmp", "xfs, raft/GROUP/current/raft-meta",
            "xfs, raft/GROUP/current/log_inprogress_0"})
    @Timeout(180)
    void aVoterThatLostPowerDuringItsFirstStartStartsAgain(String filesystem, String file) throws Exception {
        DiskFaultDevice.requireAvailable();
        PointFirstStartIT.killAndStartAgain(directory, filesystem, file);
    }

    @ParameterizedTest
    @CsvSource({"ext4, restore-*/MANIFEST-000001", "ext4, restore-*/CURRENT", "ext4, points-replay-*/CURRENT",
            "ext4, points-replay-*/MANIFEST-000005", "xfs, points-replay-*/CURRENT"})
    @Timeout(180)
    void aVoterThatLostPowerDuringItsSecondStartStartsAgain(String filesystem, String file) throws Exception {
        DiskFaultDevice.requireAvailable();
        PointFirstStartIT.killAndStartAgain(directory, filesystem, "raft/GROUP/current/raft-meta", file);
    }
}
