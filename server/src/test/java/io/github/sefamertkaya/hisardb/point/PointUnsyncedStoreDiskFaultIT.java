package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * ADR 0010 acceptance test 2: a voter whose store writes without a sync loses power under sustained writes, restarts
 * and converges with the committed history. Each voter's whole directory lives on a dm-flakey device. While Puts keep
 * arriving, the victim is killed and its device loses every write it had not synced: its store WAL keeps only what
 * writeback and the last store sync covered, while its Raft log keeps every flushed entry. The restart must accept the
 * old generation as a witness and rebuild a generation that equals the others and holds every acknowledged value.
 *
 * <p>The {@code switched} cases hold the victim's writeback from the start, then stop its store's background flushes
 * and switch its memtable, so that a closed WAL file holds unsynced batches that a newer WAL file follows: the state a
 * memtable switch leaves before the next flush syncs the closed file (RocksDB {@code SyncClosedWals}). Just before the
 * kill the test syncs the newer file alone, as writeback may legally do first, so the cut keeps the newer file's
 * batches and drops the closed file's unsynced ones. The rule before ADR 0010 required every closed file to be intact.
 * RocksDB 9.10.0's strict read accepts that state when the closed file ends inside a whole record or at a batch
 * boundary: its log reader treats a record cut short at the end of a file as the end of that file, and it does not check
 * the sequence gap to the newer file. The witness check then does not run, and the test shows only that the state does
 * not refuse and that the restart converges; the witness is still a position the voter applied. The test prints the
 * witness line when the check ran.
 *
 * <p>The cases without a switch check that a cut under sustained writes never refuses; where ext4 cuts the WAL at a
 * batch boundary, the strict read succeeds and the witness check does not run, so these cases would also pass with a
 * synced store. The RocksDB tests {@code PointRecoveryWitnessTest} and {@code ManifestWalsTest} cover the check itself.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}.
 */
class PointUnsyncedStoreDiskFaultIT {
    @TempDir
    Path directory;

    static Stream<Arguments> cases() {
        return Stream.of(DiskFaultCluster.Role.values()).flatMap(role -> Stream.of(Arguments.of(role, false),
                Arguments.of(role, true)));
    }

    @ParameterizedTest(name = "{0}, switched={1}")
    @MethodSource("cases")
    @Timeout(600)
    void aVoterThatLosesPowerUnderWritesRestartsAndConverges(DiskFaultCluster.Role role, boolean switched)
            throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(0, 1, 2), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            int victim = role == DiskFaultCluster.Role.LEADER ? leader : (leader + 1) % cluster.size();
            AutoCloseable hold = switched ? cluster.device(victim).holdWriteback() : () -> {};
            try (hold) {
                cluster.write(leader, 50);
                cluster.awaitCaughtUp(-1);
                if (switched) {
                    int wals = cluster.voter(victim).switchStoreMemtableWithoutFlush();
                    assertTrue(wals >= 2, "the switch left a closed WAL file and a new one: " + wals);
                    cluster.write(leader, 50);
                }
                long appliedBefore = cluster.voter(victim).progress().applied();
                List<Long> closedBefore = switched ? closedWalSizes(cluster.voterPath(victim)) : List.of();

                var cut = CompletableFuture.supplyAsync(() -> {
                    try {
                        TimeUnit.MILLISECONDS.sleep(1_500);
                        if (switched) {
                            syncFile(wals(cluster.voterPath(victim)).getLast());
                        }
                        cluster.voter(victim).kill();
                        return cluster.device(victim).cut();
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                });
                int writes = 0;
                while (!cut.isDone() || writes < 20) {
                    // A write to a killed leader is retried on the next one (SetupWrites).
                    cluster.write(cut.isDone() ? cluster.awaitLeader(victim) : leader, 1);
                    writes++;
                }
                var dropped = cut.join();
                System.out.printf("Power cut of the %s%s after it applied %d, during %d writes: %d sectors dropped%n",
                        role, switched ? " after a memtable switch" : "", appliedBefore, writes,
                        dropped.droppedSectors());
                assertTrue(dropped.droppedSectors() > 0, "the cut dropped unsynced writes");
                if (switched) {
                    List<Long> closedAfter = closedWalSizes(cluster.voterPath(victim));
                    System.out.println("Closed WAL sizes before the cut " + closedBefore + ", after it " + closedAfter);
                    assertEquals(closedBefore.size(), closedAfter.size(), "the closed files survive the cut");
                    assertTrue(closedAfter.getFirst() < closedBefore.getFirst(),
                            "the cut dropped the closed file's unsynced batches");
                }
            }

            cluster.recoverAndConverge(victim);
            String console = cluster.voter(victim).console();
            console.lines().filter(line -> line.contains("unsynced WAL tail")).forEach(line ->
                    System.out.println("Restart witness: " + line.strip()));
            assertEquals(0, console.lines().filter(line -> line.startsWith("HisarDB fail stop:")).count(), console);
        }
    }

    /** The WAL files of the voter's genesis store generation, the newest last. */
    private static List<Path> wals(Path voter) throws IOException {
        return WalFraming.walFiles(voter.resolve(StoreGenerations.GENESIS));
    }

    private static List<Long> closedWalSizes(Path voter) throws IOException {
        var files = wals(voter);
        var sizes = new ArrayList<Long>();
        for (Path file : files.subList(0, files.size() - 1)) {
            sizes.add(Files.size(file));
        }
        return sizes;
    }

    /** fdatasync of one file, as writeback may persist it before the others. */
    private static void syncFile(Path file) throws IOException, InterruptedException {
        var process = new ProcessBuilder("sync", "-d", file.toString()).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes());
        if (process.waitFor() != 0) {
            throw new IOException("sync -d failed: " + output);
        }
    }
}
