package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.ScanRequest;
import io.github.sefamertkaya.hisardb.v1.ScanResponse;
import io.github.sefamertkaya.hisardb.v1.ScanStart;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Real I/O errors of a voter's local storage outside committed application (M1-04g, ADR 0007): a local checkpoint
 * that meets a write error or a filesystem that ext4 remounted read-only, and a scan page that meets a read error.
 * Everything of the voter except its Raft log lives on a dm-flakey device ({@link DiskFaultDevice}). In each case the
 * voter must fail stop with status 70 at the first error instead of retrying, and after an operator repairs the device
 * it rebuilds a fresh generation and equals the others.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointStorageIoErrorDiskFaultIT {
    private static final int ROWS = 240;
    private static final int PAGE = 32;
    private static final int VALUE_BYTES = 1024;
    private static final String EIO = "Input/output error";
    private static final String EROFS = "Read-only file system";

    @TempDir
    Path directory;

    @ParameterizedTest
    @EnumSource(DiskFaultCluster.Role.class)
    @Timeout(600)
    void aCheckpointThatMeetsAWriteErrorFailsStopAndTheVoterRebuilds(DiskFaultCluster.Role role) throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int victim = victimOnDevice(cluster);
            cluster.writeAvoiding(victim, 10);
            cluster.awaitCaughtUp(-1);
            var failing = settle(cluster, victim, role);
            // No entry may commit from here on: the victim would meet the error in its WAL sync first, which ADR 0006
            // decision 6 already covers. A requested checkpoint flushes the memtable and stages an image, both on
            // the device.
            // A sync first commits the filesystem journal: a commit that failed under the fault would remount ext4
            // read-only, and the checkpoint would then see EROFS instead of EIO.
            cluster.device(victim).sync();
            cluster.device(victim).failWrites();
            failing.requestCheckpoint();
            String console = awaitFailStop(failing, RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED, EIO);
            System.out.println("Checkpoint failure as " + role + ": " + DiskFaultCluster.stopReport(console));
            System.out.println("Repair after the checkpoint failure: " + cluster.device(victim).repair());
            cluster.recoverAndConverge(victim);
        }
    }

    @Test
    @Timeout(600)
    void aCheckpointOnAFilesystemThatWentReadOnlyFailsStopAndTheVoterRebuilds() throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int victim = victimOnDevice(cluster);
            cluster.writeAvoiding(victim, 10);
            cluster.awaitCaughtUp(-1);
            var failing = settle(cluster, victim, DiskFaultCluster.Role.FOLLOWER);
            // ext4 remounts itself read-only after it detects an error. The device stays healthy, so the first write
            // the checkpoint makes fails with EROFS, not EIO. Before ADR 0007's revision this was retried.
            cluster.device(victim).sync();
            cluster.device(victim).remountReadOnly();
            failing.requestCheckpoint();
            // A committed entry that the follower applies meanwhile may meet the read-only volume first (disk fault run
            // 48368116251): either local write fails stop on EROFS.
            String console = awaitFailStop(failing, Set.of(RatisPointStateMachine.CHECKPOINT_STORAGE_FAILED,
                    "Point storage failed"), EROFS);
            System.out.println("Checkpoint failure on a read-only filesystem: " + DiskFaultCluster.stopReport(console));
            System.out.println("Repair after the read-only remount: " + cluster.device(victim).repair());
            cluster.recoverAndConverge(victim);
        }
    }

    @Test
    @Timeout(600)
    void aScanPageThatMeetsAReadErrorFailsStopAndTheVoterRebuilds() throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int victim = victimOnDevice(cluster);
            var failing = settle(cluster, victim, DiskFaultCluster.Role.LEADER);
            var stub = failing.stub();
            var random = new Random(7);
            var keys = new ArrayList<ByteString>();
            for (int i = 0; i < ROWS; i++) {
                // Incompressible values spread the rows over many table blocks.
                byte[] value = new byte[VALUE_BYTES];
                random.nextBytes(value);
                var key = ByteString.copyFromUtf8(String.format("scan-%04d", i));
                SetupWrites.put(cluster::voter, victim, () -> cluster.awaitLeader(-1), PutRequest.newBuilder()
                        .setKey(key).setValue(ByteString.copyFrom(value)).setClusterIncarnation(cluster.incarnation)
                        .setMutationId(mutation(cluster)).build());
                keys.add(key);
            }
            cluster.awaitCaughtUp(-1);
            // The checkpoint flushes the rows from the memtable into table files on the device.
            failing.requestCheckpoint();
            String checkpoint = failing.awaitCheckpointResult();
            assertTrue(checkpoint.startsWith("OK"), checkpoint);

            ScanResponse first = stub.withDeadlineAfter(20, TimeUnit.SECONDS).scan(ScanRequest.newBuilder()
                    .setStart(ScanStart.newBuilder().setLower(ByteString.copyFromUtf8("scan-"))
                            .setUpper(ByteString.copyFromUtf8("scan.")).setLimit(PAGE)).build());
            assertEquals(keys.subList(0, PAGE), first.getRowsList().stream().map(row -> row.getKey()).toList());
            assertTrue(first.hasContinuation());
            // The next page reads blocks that only the device holds: the first page cached only its own blocks in
            // RocksDB, and the page cache is dropped. Writes still succeed, so the continuation's marker applies and
            // the read is the first operation to fail.
            DiskFaultDevice.dropCaches();
            // Dropping the caches also dropped the filesystem metadata that the WAL append needs. Some writes read it
            // back, but no block of the scan rows beyond the first page; the sync then commits their metadata.
            cluster.write(victim, 12);
            cluster.device(victim).sync();
            cluster.device(victim).failReads();
            var refused = assertThrows(StatusRuntimeException.class, () -> stub.withDeadlineAfter(20, TimeUnit.SECONDS)
                    .scan(ScanRequest.newBuilder().setContinuation(first.getContinuation()).build()));
            System.out.println("The continuation answered " + refused.getStatus());
            String console = awaitFailStop(failing, RatisPointStateMachine.SCAN_STORAGE_FAILED, EIO);
            System.out.println("Scan read failure: " + DiskFaultCluster.stopReport(console));
            System.out.println("Repair after the read failure: " + cluster.device(victim).repair());

            // The convergence check compares the six tracked keys alone: remove the scan rows first.
            int survivor = cluster.awaitLeader(victim);
            for (var key : keys) {
                survivor = SetupWrites.delete(cluster::voter, survivor, () -> cluster.awaitLeader(victim),
                        DeleteRequest.newBuilder().setKey(key).setClusterIncarnation(cluster.incarnation)
                                .setMutationId(mutation(cluster)).build());
            }
            cluster.recoverAndConverge(victim);
        }
    }

    /** Writes a history, then moves a follower's store onto a faulty device and returns its slot. */
    private static int victimOnDevice(DiskFaultCluster cluster) throws Exception {
        int leader = cluster.awaitLeader(-1);
        cluster.write(leader, 30);
        cluster.awaitCaughtUp(-1);
        int victim = (leader + 1) % cluster.size();
        cluster.moveStoreOntoDevice(victim);
        return victim;
    }

    /** Gives the victim {@code role} and waits until it has applied everything committed. */
    private static PointVoterProcess settle(DiskFaultCluster cluster, int victim, DiskFaultCluster.Role role)
            throws Exception {
        if (role == DiskFaultCluster.Role.LEADER) {
            cluster.lead(victim);
        }
        cluster.awaitCaughtUp(-1);
        var voter = cluster.voter(victim);
        var progress = voter.sampleProgress();
        assertEquals(role == DiskFaultCluster.Role.LEADER, progress.leader(), "the victim's role");
        DiskFaultCluster.awaitApplied(voter, progress.committed());
        return voter;
    }

    private static ByteString mutation(DiskFaultCluster cluster) {
        return PointFaultCluster.uuidV7(PointFaultCluster.NOW, cluster.nextValue());
    }

    /**
     * Checks one fail stop with status 70, {@code reason} and a cause that reports {@code errno}, the C library's text,
     * which only this test reads, and returns the console.
     */
    private static String awaitFailStop(PointVoterProcess voter, Set<String> reasons, String errno) throws Exception {
        var exit = voter.awaitExit(Duration.ofSeconds(60));
        assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
        List<String> stops = exit.console().lines().filter(line -> line.startsWith("HisarDB fail stop:")).toList();
        assertEquals(1, stops.size(), exit.console());
        assertTrue(reasons.contains(stops.get(0).substring("HisarDB fail stop: ".length())), exit.console());
        assertTrue(exit.console().contains(errno), "the cause reports " + errno + ":\n" + exit.console());
        return exit.console();
    }

    private static String awaitFailStop(PointVoterProcess voter, String reason, String errno) throws Exception {
        var exit = voter.awaitExit(Duration.ofSeconds(60));
        assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
        List<String> stops = exit.console().lines().filter(line -> line.startsWith("HisarDB fail stop:")).toList();
        assertEquals(List.of("HisarDB fail stop: " + reason), stops, exit.console());
        assertTrue(exit.console().contains(errno), "the cause reports " + errno + ":\n" + exit.console());
        exit.console().lines().filter(line -> line.contains(errno)).findFirst()
                .ifPresent(line -> System.out.println("Cause of " + reason + ": " + line.strip()));
        return exit.console();
    }
}
