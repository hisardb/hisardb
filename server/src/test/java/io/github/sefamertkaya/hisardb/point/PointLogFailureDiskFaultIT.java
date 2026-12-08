package io.github.sefamertkaya.hisardb.point;

import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A real write failure of a voter's persistent Raft log (M1-04b). The voter's {@code raft} directory alone lives on a
 * dm-flakey device ({@link DiskFaultDevice}); its RocksDB generations and checkpoints stay on the normal disk. The
 * device then fails every write while the cluster takes writes. Ratis 3.2.1 reports a failed log write through
 * {@code notifyLogFailed}, and the node must fail stop with status 70 (ADR 0005, maintainer decision of December 8,
 * 2026). After an operator repairs the device, the voter restarts through the verified path and equals the others.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointLogFailureDiskFaultIT {
    @TempDir
    Path directory;

    @ParameterizedTest
    @EnumSource(DiskFaultCluster.Role.class)
    @Timeout(600)
    void aVoterWhoseRaftLogFailsAWriteFailsStopAndRestartsFromItsDisk(DiskFaultCluster.Role role) throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            cluster.write(leader, 30);
            cluster.awaitCaughtUp(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            cluster.write(cluster.awaitLeader(victim), 10);
            cluster.awaitCaughtUp(-1);
            cluster.failWritesAndRecover(victim, role, "Persistent Raft log failed");
            System.out.println("Raft log of the restarted voter:\n"
                    + DiskFaultCluster.listing(cluster.voterPath(victim).resolve("raft")));
        }
    }
}
