package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A real write failure of a voter's RocksDB store (M1-04c). Everything of the voter except its Raft log lives on a
 * dm-flakey device ({@link DiskFaultDevice}), so the restart builds its RocksDB generation there, while the log stays
 * on the normal disk. The device then fails every write while the cluster takes writes. The store writes without a
 * sync (ADR 0010), so those writes succeed in the page cache and the victim keeps acknowledging; the error surfaces at
 * the next store sync, here the one before a requested checkpoint's capture, whose WAL sync fails with EIO. After a
 * failed sync the page cache cannot be trusted (the PostgreSQL "fsyncgate" lesson), so the node must fail stop with
 * status 70 at the first failure instead of retrying (maintainer decision, December 8, 2026). After an operator repairs the device, the voter rebuilds a fresh generation and equals the others.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointStoreFailureDiskFaultIT {
    @TempDir
    Path directory;

    @ParameterizedTest
    @EnumSource(DiskFaultCluster.Role.class)
    @Timeout(600)
    void aVoterWhoseStoreFailsASyncFailsStopAndRebuilds(DiskFaultCluster.Role role) throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            cluster.write(leader, 30);
            cluster.awaitCaughtUp(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveStoreOntoDevice(victim);
            cluster.writeAvoiding(victim, 10);
            cluster.awaitCaughtUp(-1);
            String console = cluster.failWritesAndRecover(victim, role,
                    RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED, true);
            assertTrue(console.contains("org.rocksdb.RocksDBException"), "the failure came from RocksDB:\n" + console);
            console.lines().filter(line -> line.contains("org.rocksdb.RocksDBException")).findFirst()
                    .ifPresent(line -> System.out.println("Store failure as " + role + ": " + line.strip()));
        }
    }
}
