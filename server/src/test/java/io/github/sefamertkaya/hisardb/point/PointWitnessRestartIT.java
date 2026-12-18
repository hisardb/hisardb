package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR 0006 decisions 1 to 3 on a single voter: the witness ledger replaces the old generations, a restart retires
 * them, and a damaged tail of an old generation's WAL no longer blocks the restart, while damage below a synced size
 * that the MANIFEST records does (ADR 0010 decision 4).
 */
class PointWitnessRestartIT {
    private static final long NOW = 1_800_000_000_000L;

    @TempDir
    Path directory;

    private final RaftPeer local;
    private final RaftGroup group;
    private final ByteString incarnation = PointFaultCluster.newIncarnation();

    PointWitnessRestartIT() throws IOException {
        local = PointFaultCluster.newPeers().getFirst();
        group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
    }

    @Test
    @Timeout(90)
    void restartsKeepOneGenerationAndTheLedgerAloneStillChecksTheLog() throws Exception {
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            put(node, 0);
        }
        for (int round = 1; round <= 3; round++) {
            try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
                assertEquals(value(round - 1), awaitRead(node, round - 1));
                put(node, round);
            }
            assertEquals(1, generations(voter).size(), "one generation after restart " + round + ": "
                    + generations(voter));
            assertFalse(Files.exists(voter.resolve(StoreGenerations.GENESIS)), "the genesis was retired");
            var ledger = WitnessLedger.read(voter, incarnation).orElseThrow();
            assertFalse(ledger.isEmpty(), "the ledger holds the witnesses");
            System.out.printf("Witness ledger after restart %d: %s%n", round, ledger);
        }

        // The current generation is set aside, so only the ledger remembers what earlier generations applied.
        Path current = generations(voter).getFirst();
        Files.move(current, directory.resolve("set-aside"));
        // The ledger then names a position beyond the end of the log, as a log that lost its suffix would leave it, and
        // a position that the log holds with another term.
        Path ledgerFile = voter.resolve(WitnessLedger.FILE);
        byte[] original = Files.readAllBytes(ledgerFile);
        var ledger = WitnessLedger.read(voter, incarnation).orElseThrow();
        var last = ledger.getLast();
        var beyond = new ArrayList<>(ledger);
        beyond.add(new PointRecoveryWitness.Position(last.term(), last.index() + 1_000));
        WitnessLedger.write(voter, incarnation, beyond);
        var refused = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group,
                incarnation));
        assertTrue(refused.getMessage().contains("missing a durably applied"), refused::toString);
        var otherTerm = new ArrayList<>(ledger);
        otherTerm.set(1, new PointRecoveryWitness.Position(ledger.getFirst().term(), ledger.get(1).index()));
        assertTrue(ledger.get(1).term() != ledger.getFirst().term(), "the second position is of a later term");
        WitnessLedger.write(voter, incarnation, otherTerm);
        refused = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group,
                incarnation));
        assertTrue(refused.getMessage().contains("disagrees with durably applied"), refused::toString);
        Files.write(ledgerFile, original);
        Files.move(directory.resolve("set-aside"), current);
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            assertEquals(value(3), awaitRead(node, 3));
        }
    }

    @Test
    @Timeout(60)
    void aTornWalTailOfTheGenesisRestartsAndRetiresIt() throws Exception {
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            put(node, 0);
            put(node, 1);
        }
        Path wal = WalFraming.walFiles(voter.resolve(StoreGenerations.GENESIS)).getLast();
        truncate(wal, Files.size(wal) - 20);
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            assertEquals(value(1), awaitRead(node, 1), "the log restores what the torn batch held");
        }
        assertEquals(1, generations(voter).size());
        assertFalse(Files.exists(voter.resolve(StoreGenerations.GENESIS)), "the damaged genesis was retired");
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            assertEquals(value(1), awaitRead(node, 1));
        }
    }

    @Test
    @Timeout(60)
    void damageBelowTheSyncedSizeOfAClosedWalRefusesAndChangesNothing() throws Exception {
        Path voter = directory.resolve("voter");
        Path genesis = voter.resolve(StoreGenerations.GENESIS);
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            for (int key = 0; key < 10; key++) {
                put(node, key);
            }
            // A flush of one family closes the WAL file, syncs it and records its size in the MANIFEST; the other
            // families keep it alive (ADR 0010 decision 4).
            flushValuesFamily(node);
            for (int key = 10; key < 20; key++) {
                put(node, key);
            }
        }
        List<Path> wals = WalFraming.walFiles(genesis);
        assertEquals(2, wals.size(), wals::toString);
        Path closed = wals.getFirst();
        long synced = ManifestWals.syncedSizes(genesis).getOrDefault(WalFraming.number(closed), -1L);
        assertEquals(Files.size(closed), synced, "the MANIFEST records the closed file's whole size");
        flip(closed, synced / 2);
        var refused = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group,
                incarnation));
        assertTrue(String.valueOf(refused.getMessage()).contains("below its synced size"), refused::toString);
        assertEquals(List.of(genesis), generations(voter), "nothing was retired");
        assertFalse(Files.exists(voter.resolve(WitnessLedger.FILE)), "no ledger was written");
    }

    /**
     * ADR 0010 decision 4: RocksDB 9.10.0 never records the synced size of the active WAL file, so damage in its
     * middle is treated as the end of an unsynced tail. The witness drops to the prefix before it, and the log
     * restores the rest.
     */
    @Test
    @Timeout(60)
    void damageInTheActiveWalGivesThePrefixBeforeIt() throws Exception {
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            for (int key = 0; key < 20; key++) {
                put(node, key);
            }
        }
        Path wal = WalFraming.walFiles(voter.resolve(StoreGenerations.GENESIS)).getLast();
        flip(wal, Files.size(wal) / 2);
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            for (int key = 0; key < 20; key++) {
                assertEquals(value(key), awaitRead(node, key), "the log restores what the dropped batches held");
            }
        }
        assertFalse(Files.exists(voter.resolve(StoreGenerations.GENESIS)), "the damaged genesis was retired");
    }

    private static void flushValuesFamily(RatisPointNode node) throws Exception {
        Object machine = field(node, "stateMachine");
        var store = (RocksPointStore) field(machine, "store");
        var db = (org.rocksdb.RocksDB) field(store, "db");
        @SuppressWarnings("unchecked")
        var families = (List<org.rocksdb.ColumnFamilyHandle>) field(store, "families");
        try (var flush = new org.rocksdb.FlushOptions().setWaitForFlush(true)) {
            db.flush(flush, families.get(1));
        }
    }

    private static Object field(Object owner, String name) throws ReflectiveOperationException {
        var field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    @Test
    @Timeout(90)
    void aStopAfterTheLedgerOrDuringARetirementRestartsCleanly() throws Exception {
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            put(node, 0);
        }
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            awaitRead(node, 0);
            put(node, 1);
        }
        Path first = generations(voter).getFirst();
        Path copy = copyTree(first, directory.resolve("first-copy"));
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            awaitRead(node, 1);
            put(node, 2);
        }
        // As if the second restart stopped after its ledger rename and before retiring the first generation, and a
        // third had stopped while deleting a retired generation and while writing its ledger.
        copyTree(copy, first);
        copyTree(copy, voter.resolve(StoreGenerations.RETIRED_PREFIX + "partial"));
        Files.write(voter.resolve(WitnessLedger.TEMP), new byte[] {1, 2, 3});
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            assertEquals(value(2), awaitRead(node, 2));
        }
        try (Stream<Path> entries = Files.list(voter)) {
            var names = entries.map(path -> path.getFileName().toString()).toList();
            assertEquals(1, names.stream().filter(name -> name.startsWith("points")).count(), names::toString);
            assertFalse(names.contains(WitnessLedger.TEMP), names::toString);
        }
    }

    @Test
    @Timeout(60)
    void aDamagedOrMissingLedgerRefusesTheStart() throws Exception {
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            put(node, 0);
        }
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            awaitRead(node, 0);
        }
        Path ledger = voter.resolve(WitnessLedger.FILE);
        byte[] original = Files.readAllBytes(ledger);
        byte[] damaged = original.clone();
        damaged[damaged.length / 2] ^= 0x10;
        Files.write(ledger, damaged);
        var refused = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group,
                incarnation));
        assertTrue(refused.getMessage().contains("witness ledger"), refused::toString);
        Files.delete(ledger);
        refused = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group,
                incarnation));
        assertTrue(refused.getMessage().contains("neither a witness ledger nor its genesis"), refused::toString);
        Files.write(ledger, original);
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            assertEquals(value(0), awaitRead(node, 0));
        }
    }

    private void put(RatisPointNode node, int key) throws Exception {
        var command = new PointCommand.Put(key(key), value(key), incarnation, PointFaultCluster.uuidV7(NOW, key + 1),
                NOW);
        assertEquals(PointResult.Ack.OK, node.submit(command).get(10, TimeUnit.SECONDS));
    }

    private static ByteString key(int key) {
        return ByteString.copyFromUtf8("witness-" + key);
    }

    private static ByteString value(int key) {
        return ByteString.copyFromUtf8("value-" + key);
    }

    private static ByteString awaitRead(RatisPointNode node, int key) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                var result = node.submit(new PointCommand.Get(key(key))).get(1, TimeUnit.SECONDS);
                if (result instanceof PointResult.Found found) {
                    return found.value();
                }
                return fail("Key " + key + " is missing after the restart: " + result);
            } catch (ExecutionException failed) {
                if (!(failed.getCause() instanceof RatisPointNode.UnavailableException
                        || failed.getCause() instanceof TimeoutException)) {
                    throw failed;
                }
            } catch (TimeoutException pending) {
                // A replayed node answers only after a fresh committed read.
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("The restarted voter never served a read");
    }

    private static List<Path> generations(Path voter) throws IOException {
        return StoreGenerations.list(voter);
    }

    private Path logDirectory(Path voter) {
        return voter.resolve("raft").resolve(group.getGroupId().getUuid().toString()).resolve("current");
    }

    private static Path copyTree(Path from, Path to) throws IOException {
        Files.createDirectories(to);
        try (Stream<Path> files = Files.list(from)) {
            for (Path file : files.toList()) {
                if (!file.getFileName().toString().equals("LOCK")) {
                    Files.copy(file, to.resolve(file.getFileName()), StandardCopyOption.COPY_ATTRIBUTES);
                }
            }
        }
        return to;
    }

    private static void truncate(Path file, long length) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.setLength(length);
        }
    }

    private static void flip(Path file, long offset) throws IOException {
        try (var raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(offset);
            int value = raf.read();
            raf.seek(offset);
            raf.write(value ^ 0xff);
        }
    }
}
