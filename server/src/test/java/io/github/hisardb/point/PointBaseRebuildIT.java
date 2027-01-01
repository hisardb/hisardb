package io.github.hisardb.point;

import static io.github.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.RocksDB;

/** ADR 0011: a voter whose published base is damaged rebuilds it from a peer at start, keeping its Raft log. */
class PointBaseRebuildIT {
    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);

    enum Damage {
        /** A values table that the base shares with the live store, damaged in a data block. */
        SHARED_TABLE,
        POINTER,
        MANIFEST,
        /** A file of the image is gone. */
        IMAGE_FILE
    }

    /**
     * Acceptance tests 1, 2 and 5. The voter restarts, rebuilds from a peer and then holds the same state as a healthy
     * voter. The peers' bases lie below what the voter applied, so a peer captures a newer one on request. With the
     * shared table the leader keeps committing during the rebuild; otherwise the group is idle.
     */
    @ParameterizedTest
    @EnumSource(Damage.class)
    @Timeout(300)
    void aDamagedBaseIsRebuiltFromAPeerAndTheVoterEqualsAHealthyOne(Damage damage) throws Exception {
        int victim;
        int other;
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            victim = (leader + 1) % PointFaultCluster.VOTERS;
            other = (leader + 2) % PointFaultCluster.VOTERS;
            var setup = baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            String damagedTable = damage(root, damage);
            var events = new CopyOnWriteArrayList<String>();
            var writing = new AtomicBoolean(damage == Damage.SHARED_TABLE);
            var writes = new AtomicInteger();
            var writeFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var writer = Thread.startVirtualThread(() -> {
                int next = 1_000;
                while (writing.get()) {
                    try {
                        write(cluster, leader, next++, 1);
                        writes.incrementAndGet();
                    } catch (Exception | AssertionError failed) {
                        writeFailure.set(failed);
                        return;
                    }
                }
            });
            var told = new java.util.concurrent.atomic.AtomicBoolean();
            try (var rebuilt = recover(cluster, victim, events::add, step -> told.set(BaseRebuild.runs(root)),
                    properties -> {})) {
                assertTrue(told.get() && !BaseRebuild.runs(root), "the voter says that it rebuilds, until it has");
                writing.set(false);
                writer.join();
                if (writeFailure.get() != null) {
                    throw new AssertionError("the leader stopped committing during the rebuild", writeFailure.get());
                }
                if (damage == Damage.SHARED_TABLE) {
                    assertTrue(writes.get() > 0, "the leader committed during the rebuild");
                }
                long base = rebuilt.restoredFrom().orElseThrow().getIndex();
                assertTrue(base >= setup.applied(), "the new base " + base + " covers what the voter applied, "
                        + setup.applied());
                assertTrue(events.stream().anyMatch(line -> line.startsWith(BaseRebuild.EVENT + "completed")), events
                        .toString());
                assertEquals(1, rebuilt.rebuildCounters().total());
                if (damagedTable != null) {
                    // The placement check: the base's own verification met the flipped table, and nothing before it
                    // did, or the start would have refused instead of rebuilding.
                    assertTrue(events.stream().anyMatch(line -> line.startsWith(BaseRebuild.EVENT + "started")
                            && line.contains(damagedTable)), "the rebuild names the damaged table: " + events);
                }
                assertTrue(sideRoots(root).isEmpty(), "no set-aside or new root remains");
                long committed = cluster.nodes().get(leader).logProgress().committed();
                awaitApplied(rebuilt, committed);
                write(cluster, leader, 2_000, 10);
                long later = cluster.nodes().get(leader).logProgress().committed();
                awaitApplied(rebuilt, later);
                awaitApplied(cluster.nodes().get(other), later);
            }
        }
        assertSameState(victim, other);
    }

    /** Acceptance test 9: with rebuilds off, a damaged base refuses the start as before, also once set aside. */
    @Test
    @Timeout(300)
    void rebuildsOffRefuseTheStartAndChangeNothing() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            damage(root, Damage.POINTER);
            byte[] pointer = Files.readAllBytes(root.resolve("checkpoints").resolve(CheckpointPublisher.POINTER));
            Consumer<RaftProperties> off = properties -> properties.set(RatisPointNode.REBUILD_KEY, "never");
            var refused = assertThrows(IOException.class, () -> recover(cluster, victim, line -> {}, step -> {}, off));
            assertTrue(refused.getMessage().contains("rebuilds are off"), refused.getMessage());
            assertTrue(java.util.Arrays.equals(pointer,
                    Files.readAllBytes(root.resolve("checkpoints").resolve(CheckpointPublisher.POINTER))));
            assertTrue(sideRoots(root).isEmpty());
            // A rebuild stopped after setting the root aside, then restarted with rebuilds off.
            var stop = new IOException("Injected stop");
            assertThrows(IOException.class, () -> recover(cluster, victim, line -> {}, step -> {
                if (step == BaseRebuild.Step.SET_ASIDE) {
                    throw stop;
                }
            }, properties -> {}));
            assertFalse(Files.exists(root.resolve("checkpoints")));
            var stillOff = assertThrows(IOException.class, () -> recover(cluster, victim, line -> {}, step -> {},
                    off));
            assertTrue(stillOff.getMessage().contains("rebuilds are off"), stillOff.getMessage());
            try (var rebuilt = recover(cluster, victim, line -> {}, step -> {}, properties -> {})) {
                awaitApplied(rebuilt, cluster.nodes().get(leader).logProgress().committed());
            }
        }
    }

    /**
     * Acceptance test 9 and the maintainer's condition: the fourth rebuild within an hour is refused, and a new reset
     * token in the configuration, with no edit of the voter directory, starts a new window and keeps the history.
     */
    @Test
    @Timeout(400)
    void aFourthRebuildWithinAnHourIsRefusedUntilANewResetToken() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            for (int round = 1; round <= BaseRebuild.MAX_PER_HOUR; round++) {
                damage(root, Damage.POINTER);
                try (var rebuilt = recover(cluster, victim, line -> {}, step -> {}, properties -> {})) {
                    assertEquals(round, rebuilt.rebuildCounters().total());
                    write(cluster, leader, 100 * round, 5);
                    awaitApplied(rebuilt, cluster.nodes().get(leader).logProgress().committed());
                }
            }
            damage(root, Damage.POINTER);
            var events = new CopyOnWriteArrayList<String>();
            var refused = assertThrows(IOException.class, () -> recover(cluster, victim, events::add, step -> {},
                    properties -> {}));
            assertTrue(refused.getMessage().contains("Rebuilt the damaged base too often"), refused.getMessage());
            assertTrue(events.stream().anyMatch(line -> line.contains("refused reason=limit")), events.toString());
            assertTrue(Files.exists(root.resolve("checkpoints")), "a refused rebuild sets nothing aside");
            Consumer<RaftProperties> reset = properties ->
                    properties.set(RatisPointNode.REBUILD_LIMIT_RESET_KEY, "disk-checked-1");
            try (var rebuilt = recover(cluster, victim, events::add, step -> {}, reset)) {
                assertEquals(BaseRebuild.MAX_PER_HOUR + 1, rebuilt.rebuildCounters().total(),
                        "the reset keeps the history");
                awaitApplied(rebuilt, cluster.nodes().get(leader).logProgress().committed());
            }
            assertTrue(events.stream().anyMatch(line -> line.contains("limit-reset token=disk-checked-1")),
                    events.toString());
            var history = RebuildRecord.readHistory(root);
            assertEquals("disk-checked-1", history.token());
            assertEquals(1, history.rebuildsWithin(Duration.ofHours(1), System.currentTimeMillis()));
        }
    }

    /**
     * Acceptance tests 7 and 6 and the maintainer's condition on decision 7. While the voter is cut off, the group
     * elects a new leader, so the peers' bases carry a term above the voter's persisted term and lie beyond its log.
     * A stop right after the swap leaves that state on disk. Without the rebuild record the restart refuses such a
     * base as before; deleting the rebuild history changes nothing; with the record the voter starts with an empty log
     * and catches up on an idle group.
     */
    @Test
    @Timeout(400)
    void aBaseAboveThePersistedTermIsAcceptedOnlyThroughTheRebuildRecord() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            write(cluster, leader, 1, 20);
            awaitApplied(cluster.nodes().get(victim), cluster.nodes().get(leader).logProgress().committed());
            cluster.nodes().get(victim).takeCheckpoint(30).orElseThrow();
            isolated.set(victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            long persistedTerm = persistedTerm(root);
            long logEnd = lastRetainedIndex(root);
            // A new leader among the other two: the old leader restarts while the voter is away.
            cluster.nodes().get(leader).close();
            var live = new ArrayList<RatisPointNode>();
            try {
                live.add(RatisPointNode.recover(cluster.voterRoot(leader), cluster.peerId(leader), cluster.group(),
                        cluster.incarnation(), (t, i, c) -> {}, this::allowed, PointBaseRebuildIT::tuning));
                live.add(cluster.nodes().get(other));
                var excluded = new ArrayList<RatisPointNode>(live);
                int now = PointFaultCluster.awaitBootstrap(excluded, cluster.incarnation(), -1);
                try (var rpc = new PointFaultCluster.Rpc(live.get(now), PointFaultCluster.CLOCK)) {
                    for (int i = 100; i < 400; i++) {
                        put(rpc, cluster.incarnation(), i);
                    }
                }
                long committed = live.get(now).logProgress().committed();
                for (var node : live) {
                    awaitApplied(node, committed);
                    var base = node.takeCheckpoint(30).orElseThrow();
                    assertTrue(base.getTerm() > persistedTerm, "the peer base term " + base.getTerm()
                            + " is above the voter's persisted term " + persistedTerm);
                    assertTrue(base.getIndex() > logEnd, "the peer base lies beyond the voter's log");
                }
                damage(root, Damage.POINTER);
                isolated.set(-1);
                var stop = new IOException("Injected stop after the swap");
                assertThrows(IOException.class, () -> recover(cluster, victim, line -> {}, step -> {
                    if (step == BaseRebuild.Step.SWAPPED) {
                        throw stop;
                    }
                }, properties -> {}));
                var rebuilt = RebuildRecord.readBase(root).orElseThrow();
                assertTrue(rebuilt.term() > persistedTerm && rebuilt.index() > logEnd, rebuilt.toString());
                assertEquals(persistedTerm, persistedTerm(root), "the rebuild writes no Raft state");

                Path aside = root.resolve("rebuilt-base.aside");
                Files.move(root.resolve(RebuildRecord.BASE_FILE), aside);
                var refused = assertThrows(IOException.class, () -> recover(cluster, victim, line -> {}, step -> {},
                        properties -> {}));
                assertTrue(refused.getMessage().contains("above the persisted Raft term"), refused.getMessage());
                Files.move(aside, root.resolve(RebuildRecord.BASE_FILE));

                // An operator deletes the history to lift the limit: the evidence for the base is elsewhere.
                Files.deleteIfExists(root.resolve(RebuildRecord.HISTORY_FILE));
                try (var restarted = recover(cluster, victim, line -> {}, step -> {}, properties -> {})) {
                    assertEquals(rebuilt.index(), restarted.restoredFrom().orElseThrow().getIndex());
                    assertTrue(segmentStarts(root).allMatch(start -> start > rebuilt.index()),
                            "no retained segment at or below the rebuilt base");
                    // Idle: nothing is written from here, and the voter must still reach the committed index.
                    awaitApplied(restarted, live.get(now).logProgress().committed());
                }
            } finally {
                PointFaultCluster.closeNodes(live);
            }
        }
    }

    /**
     * Acceptance test 4: a peer whose published image no longer matches its manifest is skipped, and the next peer is
     * used. The damaged peer's base already covers the need, so it captures nothing newer that could hide the damage.
     */
    @Test
    @Timeout(300)
    void aPeerServingADamagedImageIsSkippedForTheNextPeer() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            int damagedPeer = victim == 0 ? 1 : 0;
            long committed = cluster.nodes().get(leader).logProgress().committed();
            awaitApplied(cluster.nodes().get(damagedPeer), committed);
            cluster.nodes().get(damagedPeer).takeCheckpoint(30).orElseThrow();
            Path peerImage = newestImage(cluster.voterRoot(damagedPeer).resolve("checkpoints"));
            try (Stream<Path> files = Files.list(peerImage.resolve(CheckpointStage.DATA))) {
                Path table = files.filter(file -> file.getFileName().toString().endsWith(".sst")).findFirst()
                        .orElseThrow();
                // A new inode: the peer's live store keeps its own copy intact.
                byte[] bytes = Files.readAllBytes(table);
                bytes[bytes.length / 2] ^= 0x10;
                Files.delete(table);
                Files.write(table, bytes);
            }
            damage(root, Damage.POINTER);
            var events = new CopyOnWriteArrayList<String>();
            try (var rebuilt = recover(cluster, victim, events::add, step -> {}, properties -> {})) {
                String skipped = BaseRebuild.EVENT + "peer-skipped peer=" + cluster.peerId(damagedPeer);
                assertTrue(events.stream().anyMatch(line -> line.startsWith(skipped)), events.toString());
                int healthy = 3 - victim - damagedPeer;
                assertTrue(events.stream().anyMatch(line -> line.startsWith(BaseRebuild.EVENT + "completed peer="
                        + cluster.peerId(healthy))), events.toString());
                awaitApplied(rebuilt, cluster.nodes().get(leader).logProgress().committed());
            }
        }
    }

    /**
     * Implementation review finding 2. The voter is a leader cut off from the group and appends entries that never
     * commit. The others elect a leader of a newer term and commit other entries at those indices, and their bases lie
     * inside the voter's conflicting tail. The voter takes such an offer, drops its tail and catches up, although the
     * group's log still ends inside the tail (M1-35).
     */
    @Test
    @Timeout(400)
    void anOfferInsideAnUncommittedConflictingTailReplacesTheTail() throws Exception {
        int victim;
        int other;
        try (var cluster = start()) {
            victim = cluster.awaitLeader();
            other = (victim + 1) % PointFaultCluster.VOTERS;
            write(cluster, victim, 1, 20);
            long applied = cluster.nodes().get(victim).logProgress().committed();
            for (var node : cluster.nodes()) {
                awaitApplied(node, applied);
            }
            cluster.nodes().get(victim).takeCheckpoint(30).orElseThrow();
            isolated.set(victim);
            var stranded = cluster.nodes().get(victim);
            for (int i = 0; i < 5; i++) {
                stranded.submit(new PointCommand.Bootstrap(cluster.incarnation(), PointFaultCluster.NOW,
                        stranded.clusterProfile()));
            }
            await(() -> stranded.logProgress().flushed() >= applied + 5, "the cut-off leader appends its tail");
            var root = cluster.voterRoot(victim);
            // Its last entry: only the five submitted entries were appended after the committed prefix.
            long tailEnd = stranded.logProgress().flushed();
            stranded.close();
            var live = new ArrayList<RatisPointNode>();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                if (slot != victim) {
                    live.add(cluster.nodes().get(slot));
                }
            }
            int now = PointFaultCluster.awaitBootstrap(live, cluster.incarnation(), -1);
            long early = live.get(now).logProgress().committed();
            for (var node : live) {
                awaitApplied(node, early);
                long base = node.takeCheckpoint(30).orElseThrow().getIndex();
                assertTrue(base > applied && base <= tailEnd, "the peer base " + base + " lies inside the tail ("
                        + applied + ", " + tailEnd + "]");
            }
            damage(root, Damage.POINTER);
            isolated.set(-1);
            var events = new CopyOnWriteArrayList<String>();
            try (var rebuilt = recover(cluster, victim, events::add, step -> {}, properties -> {})) {
                assertTrue(events.stream().noneMatch(line -> line.contains("peer-skipped")), events.toString());
                long base = rebuilt.restoredFrom().orElseThrow().getIndex();
                assertTrue(base > applied && base <= tailEnd, "the rebuilt base " + base + " lies inside the tail");
                assertTrue(segmentStarts(root).allMatch(start -> start > base), "the conflicting tail is retired");
                try (var rpc = new PointFaultCluster.Rpc(live.get(now), PointFaultCluster.CLOCK)) {
                    for (int i = 100; i < 130; i++) {
                        put(rpc, cluster.incarnation(), i);
                    }
                }
                long committed = live.get(now).logProgress().committed();
                assertTrue(committed > tailEnd, "the group commits past the tail");
                awaitApplied(rebuilt, committed);
                for (var node : live) {
                    awaitApplied(node, committed);
                }
            }
        }
        // The voter dropped its uncommitted tail and holds the committed history.
        assertSameState(victim, other);
    }

    /**
     * Implementation review finding 1: once the new root is swapped in, a history that cannot be written loses only
     * its entry. The rebuild is done, no other peer is tried, and the records name the swapped-in base.
     */
    @Test
    @Timeout(300)
    void aHistoryThatFailsAfterTheSwapLosesOnlyItsEntry() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            damage(root, Damage.POINTER);
            var events = new CopyOnWriteArrayList<String>();
            BaseRebuild.Hook hook = step -> {
                if (step == BaseRebuild.Step.SWAPPED) {
                    Files.writeString(root.resolve(RebuildRecord.HISTORY_FILE), "damaged after the swap");
                }
            };
            try (var rebuilt = recover(cluster, victim, events::add, hook, properties -> {})) {
                var completed = events.stream().filter(line -> line.startsWith(BaseRebuild.EVENT + "completed"))
                        .toList();
                assertEquals(1, completed.size(), events.toString());
                assertTrue(completed.getFirst().contains("history=not-recorded"), completed.toString());
                assertEquals(completed.getFirst(), events.getLast(), "no peer is tried after the swap");
                var base = rebuilt.restoredFrom().orElseThrow();
                var position = new PointRecoveryWitness.Position(base.getTerm(), base.getIndex());
                assertEquals(List.of(position), InstallRecord.read(root));
                assertEquals(position, RebuildRecord.readBase(root).orElseThrow());
                awaitApplied(rebuilt, cluster.nodes().get(leader).logProgress().committed());
            }
        }
    }

    /**
     * Acceptance test 6 (RATIS-2523). The voter installs a base P from the leader, which retires its log below P, and
     * then stops. The group commits more and goes idle. The voter's pointer is damaged beyond decoding, so only its
     * witness ledger still names P. The rebuild must not take a base below P, and the voter catches up while the group
     * stays idle.
     */
    @Test
    @Timeout(400)
    void aVoterThatInstalledABaseRebuildsAtOrAboveItAndCatchesUpOnAnIdleGroup() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            write(cluster, leader, 1, 5);
            awaitApplied(cluster.nodes().get(victim), cluster.nodes().get(leader).logProgress().committed());
            isolated.set(victim);
            long flushed = cluster.nodes().get(victim).logProgress().flushed();
            write(cluster, leader, 6, 300);
            awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
            await(() -> segmentStarts(cluster.voterRoot(leader)).min().orElseThrow() > flushed + 1,
                    "the leader purges past the isolated voter");
            isolated.set(-1);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            awaitApplied(cluster.nodes().get(victim), committed);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            var installed = CheckpointPublisher.pointerPosition(root.resolve("checkpoints")).orElseThrow();
            assertTrue(installed.index() > flushed, "the voter installed a base beyond its old log");
            write(cluster, leader, 400, 30);
            long later = cluster.nodes().get(leader).logProgress().committed();
            awaitApplied(cluster.nodes().get(other), later);
            byte[] pointer = Files.readAllBytes(root.resolve("checkpoints").resolve(CheckpointPublisher.POINTER));
            pointer[pointer.length / 2] ^= 0x10;
            Files.write(root.resolve("checkpoints").resolve(CheckpointPublisher.POINTER), pointer);
            assertTrue(CheckpointPublisher.pointerPosition(root.resolve("checkpoints")).isEmpty());
            try (var rebuilt = recover(cluster, victim, line -> {}, step -> {}, properties -> {})) {
                long base = rebuilt.restoredFrom().orElseThrow().getIndex();
                assertTrue(base >= installed.index(), "the new base " + base + " is not below the installed "
                        + installed.index());
                // Idle from here.
                awaitApplied(rebuilt, later);
            }
        }
    }

    /**
     * M1-51: the damaged base meets a damaged log. An entry that was never acknowledged is cut first. If synced entries
     * are gone, the voter asks for a base that covers the mark of the log.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(300)
    void aDamagedBaseIsRebuiltAlthoughTheLogLostItsEnd(boolean synced) throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            int victim = (leader + 1) % PointFaultCluster.VOTERS;
            baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            damage(root, Damage.POINTER);
            Path current = logDirectory(root);
            Path open;
            try (var files = Files.newDirectoryStream(current, "log_inprogress_*")) {
                open = files.iterator().next();
            }
            long marked = -1;
            if (synced) {
                // The peers have a base that covers all this voter applied, and not all it synced.
                int other = 3 - leader - victim;
                awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
                cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
                cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
                try (var mark = org.apache.ratis.server.raftlog.segmented.LogMark.open(current.getParent())) {
                    marked = cluster.nodes().get(leader).logProgress().committed() + 3;
                    mark.write(marked, mark.copies().first().term(),
                            org.apache.ratis.server.raftlog.segmented.LogMark.NO_TRUNCATION);
                }
            } else {
                try (var channel = java.nio.channels.FileChannel.open(open, java.nio.file.StandardOpenOption.WRITE)) {
                    channel.truncate(LogMarks.end(open, Integer.MAX_VALUE));
                    channel.write(java.nio.ByteBuffer.wrap(new byte[] {100, 1, 2, 3}), channel.size());
                }
            }
            write(cluster, leader, 900, 10);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            var events = new CopyOnWriteArrayList<String>();
            try (var rebuilt = recover(cluster, victim, events::add, step -> {}, properties -> {})) {
                long base = rebuilt.restoredFrom().orElseThrow().getIndex();
                System.out.println("M1-51 rebuilt from " + base + ", marked " + marked + ": " + events);
                assertTrue(base >= marked, base + " covers " + marked);
                assertEquals(synced, events.stream().anyMatch(line -> line.contains("does not hold what was synced")),
                        events.toString());
                awaitApplied(rebuilt, committed);
            }
        }
    }

    private static Path newestImage(Path checkpoints) throws IOException {
        try (Stream<Path> images = Files.list(checkpoints.resolve(CheckpointPublisher.IMAGES))) {
            return images.max(java.util.Comparator.comparing(path -> {
                try {
                    return Files.getLastModifiedTime(path);
                } catch (IOException failed) {
                    throw new java.io.UncheckedIOException(failed);
                }
            })).orElseThrow();
        }
    }

    /** Acceptance test 8: a stop after each step of a rebuild is resolved by the next start. */
    @Test
    @Timeout(600)
    void aStopAfterEachStepOfARebuildIsResolvedByTheNextStart() throws Exception {
        int victim;
        int other;
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            victim = (leader + 1) % PointFaultCluster.VOTERS;
            other = (leader + 2) % PointFaultCluster.VOTERS;
            baseThenMore(cluster, leader, victim);
            var root = cluster.voterRoot(victim);
            cluster.nodes().get(victim).close();
            int round = 0;
            for (var cut : BaseRebuild.Step.values()) {
                round++;
                damage(root, Damage.POINTER);
                var stop = new IOException("Injected stop at " + cut);
                assertThrows(IOException.class, () -> recover(cluster, victim, line -> {}, step -> {
                    if (step == cut) {
                        throw stop;
                    }
                }, properties -> {}), cut.toString());
                String token = "after-" + cut;
                try (var restarted = recover(cluster, victim, line -> {}, step -> {}, properties ->
                        properties.set(RatisPointNode.REBUILD_LIMIT_RESET_KEY, token))) {
                    assertTrue(sideRoots(root).isEmpty(), "no side root remains after " + cut);
                    write(cluster, leader, 100 * round, 5);
                    awaitApplied(restarted, cluster.nodes().get(leader).logProgress().committed());
                }
            }
            write(cluster, leader, 5_000, 5);
            awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
            try (var restarted = recover(cluster, victim, line -> {}, step -> {}, properties -> {})) {
                awaitApplied(restarted, cluster.nodes().get(leader).logProgress().committed());
            }
        }
        assertSameState(victim, other);
    }

    private record Setup(long base, long applied) {}

    /** Writes, takes a base on every voter, then writes more, so that the voter's applied index passes every base. */
    private static Setup baseThenMore(PointFaultCluster cluster, int leader, int victim) throws Exception {
        write(cluster, leader, 1, 40);
        long committed = cluster.nodes().get(leader).logProgress().committed();
        long base = 0;
        for (var node : cluster.nodes()) {
            awaitApplied(node, committed);
            base = Math.max(base, node.takeCheckpoint(30).orElseThrow().getIndex());
        }
        write(cluster, leader, 41, 30);
        long later = cluster.nodes().get(leader).logProgress().committed();
        awaitApplied(cluster.nodes().get(victim), later);
        return new Setup(base, cluster.nodes().get(victim).logProgress().applied());
    }

    private RatisPointNode recover(PointFaultCluster cluster, int slot, Consumer<String> events, BaseRebuild.Hook hook,
            Consumer<RaftProperties> extra) throws IOException {
        Path root = cluster.voterRoot(slot);
        RatisPointNode.REBUILD_SEAMS.put(root.toAbsolutePath().normalize(), new RatisPointNode.RebuildSeam(hook,
                events));
        try {
            return RatisPointNode.recover(root, cluster.peerId(slot), cluster.group(), cluster.incarnation(),
                    (t, i, c) -> {}, this::allowed, properties -> {
                        tuning(properties);
                        extra.accept(properties);
                    });
        } finally {
            RatisPointNode.REBUILD_SEAMS.remove(root.toAbsolutePath().normalize());
        }
    }

    /** Damages the published base, and returns the name of the flipped table, or null for another damage. */
    private static String damage(Path root, Damage damage) throws Exception {
        Path checkpoints = root.resolve("checkpoints");
        Path image;
        try (Stream<Path> images = Files.list(checkpoints.resolve(CheckpointPublisher.IMAGES))) {
            // The newest image is the published one: a restart prunes the others.
            image = images.max(java.util.Comparator.comparing(path -> {
                try {
                    return Files.getLastModifiedTime(path);
                } catch (IOException failed) {
                    throw new java.io.UncheckedIOException(failed);
                }
            })).orElseThrow();
        }
        switch (damage) {
            case POINTER -> flip(checkpoints.resolve(CheckpointPublisher.POINTER), 20);
            case MANIFEST -> flip(image.resolve(CheckpointStage.MANIFEST), 40);
            case IMAGE_FILE -> {
                try (Stream<Path> files = Files.list(image.resolve(CheckpointStage.DATA))) {
                    Files.delete(files.filter(file -> file.getFileName().toString().startsWith("OPTIONS"))
                            .findFirst().orElseThrow());
                }
            }
            case SHARED_TABLE -> {
                Path table = valuesTable(image.resolve(CheckpointStage.DATA));
                assertTrue((Integer) Files.getAttribute(table, "unix:nlink") > 1,
                        "the table is shared with the live store");
                // A data block near the start: the restart's witness read opens the store and reads only its state
                // key, from another family, so it never reads this block.
                flip(table, 64);
                return table.getFileName().toString();
            }
        }
        return null;
    }

    /** A table file of the values family in a checkpoint's data directory. */
    private static Path valuesTable(Path data) throws Exception {
        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var options = RocksPointStore.writableOptions(); var familyOptions = new ColumnFamilyOptions()) {
            var descriptors = List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
                    new ColumnFamilyDescriptor("values".getBytes(), familyOptions),
                    new ColumnFamilyDescriptor("outcomes".getBytes(), familyOptions),
                    new ColumnFamilyDescriptor("expiry".getBytes(), familyOptions));
            try (var db = RocksDB.openReadOnly(options, data.toString(), descriptors, handles)) {
                try {
                    var file = db.getLiveFilesMetaData().stream()
                            .filter(meta -> new String(meta.columnFamilyName()).equals("values")).findFirst()
                            .orElseThrow(() -> new AssertionError("no values table in the base"));
                    return data.resolve(file.fileName().replaceFirst("^/", ""));
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }
    }

    private static void flip(Path file, long offset) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            var one = ByteBuffer.allocate(1);
            channel.read(one, offset);
            one.flip();
            byte flipped = (byte) (one.get(0) ^ 0x5a);
            channel.write(ByteBuffer.wrap(new byte[] {flipped}), offset);
            channel.force(true);
        }
    }

    private static List<Path> sideRoots(Path root) throws IOException {
        try (Stream<Path> entries = Files.list(root)) {
            return entries.filter(path -> path.getFileName().toString().startsWith(BaseRebuild.DAMAGED_PREFIX)
                    || path.getFileName().toString().startsWith(BaseRebuild.NEW_PREFIX)).toList();
        }
    }

    private boolean allowed(RaftPeerId sender, RaftPeerId receiver) {
        int blocked = isolated.get();
        if (blocked < 0) {
            return true;
        }
        var id = RaftPeerId.valueOf("point-" + blocked);
        return !sender.equals(id) && !receiver.equals(id);
    }

    private PointFaultCluster start() throws IOException {
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        return PointFaultCluster.start(directory, hooks, this::allowed, PointBaseRebuildIT::tuning);
    }

    private static void tuning(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        properties.setLong(RatisPointNode.REBUILD_DEADLINE_KEY, 120_000);
        properties.setLong(RatisPointNode.REBUILD_IDLE_TIMEOUT_KEY, 20_000);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    }

    private void assertSameState(int victim, int other) throws Exception {
        var expected = dump(newestGeneration(directory.resolve("point-" + other)));
        var actual = dump(newestGeneration(directory.resolve("point-" + victim)));
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        String key = PointStoreInspection.hex("point-state");
        assertEquals(withoutPosition(expected.get("default").get(key)), withoutPosition(actual.get("default").get(key)),
                "watermark and retry counter");
        assertFalse(expected.get("outcomes").isEmpty());
    }

    private static String withoutPosition(String markerHex) {
        return markerHex.substring(0, 40) + markerHex.substring(72);
    }

    private static Path newestGeneration(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            var all = entries.filter(path -> path.getFileName().toString().equals("points")
                    || path.getFileName().toString().startsWith("points-replay-")).toList();
            Path newest = all.get(0);
            for (Path candidate : all) {
                if (Files.getLastModifiedTime(candidate).compareTo(Files.getLastModifiedTime(newest)) > 0) {
                    newest = candidate;
                }
            }
            return newest;
        }
    }

    private static Map<String, Map<String, String>> dump(Path generation) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        readStore(generation, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HexFormat.of().formatHex(iterator.key()),
                                HexFormat.of().formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                result.put(names[i], entries);
            }
        });
        return result;
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                put(rpc, cluster.incarnation(), i);
            }
        }
    }

    private static void put(PointFaultCluster.Rpc rpc, ByteString incarnation, int i) {
        byte[] value = new byte[100];
        java.util.Arrays.fill(value, (byte) i);
        var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i % 6))
                .setValue(ByteString.copyFrom(value)).setClusterIncarnation(incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
        assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
    }

    private static void awaitApplied(RatisPointNode node, long index) throws Exception {
        await(() -> node.logProgress().applied() >= index, "a voter applies index " + index + ", progress "
                + node.logProgress());
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static long persistedTerm(Path voterRoot) throws IOException {
        var state = new java.util.Properties();
        try (var reader = Files.newBufferedReader(logDirectory(voterRoot).resolve("raft-meta"))) {
            state.load(reader);
        }
        return Long.parseLong(state.getProperty("term"));
    }

    private static final java.util.regex.Pattern SEGMENT =
            java.util.regex.Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-(\\d+))");

    private static java.util.stream.LongStream segmentStarts(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            long[] starts = files.map(path -> SEGMENT.matcher(path.getFileName().toString()))
                    .filter(java.util.regex.Matcher::matches)
                    .mapToLong(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).toArray();
            return java.util.Arrays.stream(starts);
        }
    }

    /** The highest closed segment end, or an open segment's start, as a lower bound of the log end. */
    private static long lastRetainedIndex(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString()))
                    .filter(java.util.regex.Matcher::matches)
                    .mapToLong(m -> m.group(3) != null ? Long.parseLong(m.group(3)) : Long.parseLong(m.group(1)))
                    .max().orElse(-1);
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }

    /**
     * M1-35: a rebuild stops after it recorded a base inside the voter's conflicting tail. The group moves on, so the
     * next start is offered a later base. The recorded one still contradicts the log, which must not refuse the start.
     */
    @Test
    @Timeout(300)
    void aRebuildThatStoppedOnAContradictingTailStartsFromALaterBase() throws Exception {
        int victim;
        int other;
        try (var cluster = start()) {
            victim = cluster.awaitLeader();
            other = (victim + 1) % PointFaultCluster.VOTERS;
            write(cluster, victim, 1, 20);
            long applied = cluster.nodes().get(victim).logProgress().committed();
            for (var node : cluster.nodes()) {
                awaitApplied(node, applied);
            }
            cluster.nodes().get(victim).takeCheckpoint(30).orElseThrow();
            isolated.set(victim);
            var stranded = cluster.nodes().get(victim);
            for (int i = 0; i < 5; i++) {
                stranded.submit(new PointCommand.Bootstrap(cluster.incarnation(), PointFaultCluster.NOW,
                        stranded.clusterProfile()));
            }
            await(() -> stranded.logProgress().flushed() >= applied + 5, "the cut-off leader appends its tail");
            var root = cluster.voterRoot(victim);
            // Its last entry: only the five submitted entries were appended after the committed prefix.
            long tailEnd = stranded.logProgress().flushed();
            stranded.close();
            var live = new ArrayList<RatisPointNode>();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                if (slot != victim) {
                    live.add(cluster.nodes().get(slot));
                }
            }
            int now = PointFaultCluster.awaitBootstrap(live, cluster.incarnation(), -1);
            long early = live.get(now).logProgress().committed();
            for (var node : live) {
                awaitApplied(node, early);
                long base = node.takeCheckpoint(30).orElseThrow().getIndex();
                assertTrue(base > applied && base <= tailEnd, "the peer base " + base + " lies inside the tail ("
                        + applied + ", " + tailEnd + "]");
            }
            damage(root, Damage.POINTER);
            isolated.set(-1);
            var events = new CopyOnWriteArrayList<String>();
            try (var first = recover(cluster, victim, events::add, step -> {
                if (step == BaseRebuild.Step.RECORDED) {
                    throw new Error("the process stops here");
                }
            }, properties -> {})) {
                fail("started");
            } catch (Error stopped) {
                assertEquals("the process stops here", stopped.getMessage());
            }
            long recorded = InstallRecord.read(root).getLast().index();
            assertTrue(recorded > applied && recorded <= tailEnd, "the record " + recorded + " lies inside the tail");
            try (var rpc = new PointFaultCluster.Rpc(live.get(now), PointFaultCluster.CLOCK)) {
                put(rpc, cluster.incarnation(), 90);
            }
            for (var node : live) {
                awaitApplied(node, live.get(now).logProgress().committed());
                assertTrue(node.takeCheckpoint(30).orElseThrow().getIndex() > recorded);
            }
            try (var rebuilt = recover(cluster, victim, events::add, step -> {}, properties -> {})) {
                assertTrue(events.stream().noneMatch(line -> line.contains("peer-skipped")), events.toString());
                long base = rebuilt.restoredFrom().orElseThrow().getIndex();
                assertTrue(base > recorded, "the rebuilt base " + base + " lies after the recorded one " + recorded);
                assertTrue(segmentStarts(root).allMatch(start -> start > base), "the conflicting tail is retired");
                try (var rpc = new PointFaultCluster.Rpc(live.get(now), PointFaultCluster.CLOCK)) {
                    for (int i = 100; i < 130; i++) {
                        put(rpc, cluster.incarnation(), i);
                    }
                }
                long committed = live.get(now).logProgress().committed();
                awaitApplied(rebuilt, committed);
                for (var node : live) {
                    awaitApplied(node, committed);
                }
            }
        }
        // The voter dropped its uncommitted tail and holds the committed history.
        assertSameState(victim, other);
    }
}
