package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Local checkpoint production through the Ratis snapshot path, with the log fully retained. */
class PointCheckpointIT {
    private static final int WRITES = 40;
    private static final ByteString BULK = ByteString.copyFrom(new byte[1024]);

    @TempDir
    Path directory;

    @Test
    @Timeout(120)
    void everyVoterPublishesItsAppliedPrefixAndKeepsTheWholeLog() throws Exception {
        // Purging up to the snapshot index is on, so only the purge gap keeps the prefix. The node's own is 1.
        Consumer<RaftProperties> eager = properties -> {
            smallSegments().accept(properties);
            RaftServerConfigKeys.Log.setPurgeGap(properties, 1024);
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, eager)) {
            long applied = writeAndAwait(cluster);
            var snapshots = new ArrayList<TermIndex>();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                var base = node.takeCheckpoint(30).orElseThrow();
                // Ratis can apply a commit-metadata entry after the last client operation has acknowledged.
                assertTrue(base.getIndex() >= applied, "the base covers the written prefix on slot " + slot);
                assertTrue(node.logProgress().applied() >= base.getIndex(), "the base cannot lead durable apply");
                snapshots.add(base);
            }
            assertTrue(closedSegments(cluster.voterRoot(0)) >= 2, "the small segment size must roll the log");
            // Ratis replies before it purges and deletes files asynchronously, so give a purge time to show.
            Thread.sleep(2_000);
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                assertTrue(firstSegmentRetained(cluster.voterRoot(slot)),
                        "a published base must not purge the log on slot " + slot);
            }
            var restoredStates = new ArrayList<Path>();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                restoredStates.add(cluster.voterRoot(slot));
            }
            cluster.close();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                assertTrue(firstSegmentRetained(cluster.voterRoot(slot)), "still retained after shutdown, slot " + slot);
                Path image = soleImage(restoredStates.get(slot));
                var manifest = CheckpointManifest.decode(Files.readAllBytes(image.resolve(CheckpointStage.MANIFEST)));
                assertEquals(snapshots.get(slot).getIndex(), manifest.index());
                assertEquals(snapshots.get(slot).getTerm(), manifest.term());
                var restored = RocksPointStore.restore(directory.resolve("restored-" + slot),
                        image.resolve(CheckpointStage.DATA), cluster.incarnation(), manifest.term(), manifest.index(),
                        (term, index, command) -> {});
                restored.close();
                // Only metadata entries (new terms, configuration) can follow the base, and they change just the
                // position marker. Data, retry outcomes and expiry must be identical once writes have stopped.
                var live = dump(cluster.storePath(slot));
                var base = dump(directory.resolve("restored-" + slot));
                live.remove("default");
                base.remove("default");
                assertEquals(live, base, "the base holds the live data and retry state on slot " + slot);
            }
        }
    }

    @Test
    @Timeout(120)
    void theSameSegmentsAreRemovedWhenPurgeFollowsTheSnapshot() throws Exception {
        Consumer<RaftProperties> purging = properties -> {
            smallSegments().accept(properties);
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging)) {
            writeAndAwait(cluster);
            cluster.nodes().get(0).takeCheckpoint(30).orElseThrow();
            await(() -> !firstSegmentRetained(cluster.voterRoot(0)), "the control run purges the first segment");
        }
    }

    @Test
    @Timeout(120)
    void restartReplaysFromGenesisAndThenPublishesAgain() throws Exception {
        long applied;
        org.apache.ratis.protocol.RaftGroup group;
        ByteString incarnation;
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, smallSegments())) {
            applied = writeAndAwait(cluster);
            for (var node : cluster.nodes()) {
                node.takeCheckpoint(30).orElseThrow();
            }
            group = cluster.group();
            incarnation = cluster.incarnation();
        }
        var nodes = new ArrayList<RatisPointNode>();
        try {
            for (var peer : group.getPeers()) {
                nodes.add(RatisPointNode.recover(directory.resolve(peer.getId().toString()), peer.getId(), group,
                        incarnation));
            }
            int leader = PointFaultCluster.awaitBootstrap(nodes, incarnation, -1);
            for (var node : nodes) {
                await(() -> node.logProgress().applied() >= applied, "the replay reaches the old position");
            }
            try (var rpc = new PointFaultCluster.Rpc(nodes.get(leader), PointFaultCluster.CLOCK)) {
                // Ratis reported no earlier base, so it replayed every entry and the data is intact.
                assertEquals(BULK, rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .get(PointFaultCluster.get(ByteString.copyFromUtf8("key-0"))).getValue());
            }
            // The new process can publish again at the same position without disturbing the older base.
            long again = nodes.get(leader).takeCheckpoint(30).orElseThrow().getIndex();
            assertTrue(again >= applied, "the new base covers at least the replayed prefix");
            assertTrue(again <= nodes.get(leader).logProgress().applied());
        } finally {
            PointFaultCluster.closeNodes(nodes);
        }
    }

    @Test
    @Timeout(120)
    void withRebuildsOffADamagedCheckpointRootKeepsTheVoterFromStartingUntilItIsRepaired() throws Exception {
        org.apache.ratis.protocol.RaftGroup group;
        ByteString incarnation;
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, smallSegments())) {
            writeAndAwait(cluster);
            cluster.nodes().get(0).takeCheckpoint(30).orElseThrow();
            group = cluster.group();
            incarnation = cluster.incarnation();
            Path pointer = cluster.voterRoot(0).resolve("checkpoints").resolve(CheckpointPublisher.POINTER);
            cluster.close();
            byte[] good = Files.readAllBytes(pointer);
            byte[] bad = good.clone();
            bad[bad.length / 2] ^= 1;
            Files.write(pointer, bad);
            Path root = cluster.voterRoot(0);
            var id = org.apache.ratis.protocol.RaftPeerId.valueOf("point-0");
            // ADR 0011: with rebuilds on, the voter would rebuild its base from a peer; an operator who wants to inspect
            // the damage first turns them off.
            var refused = assertThrows(IOException.class, () -> RatisPointNode.recover(root, id, group,
                    cluster.incarnation(), (term, index, command) -> {}, (a, b) -> true,
                    properties -> properties.set(RatisPointNode.REBUILD_KEY, "never")));
            assertTrue(refused.getMessage().contains("rebuilds are off"), refused.getMessage());
            Files.write(pointer, good);
            // The failed attempt released the voter and checkpoint locks, so the repaired root starts.
            try (var node = RatisPointNode.recover(root, id, group, cluster.incarnation())) {
                assertTrue(node.logProgress().applied() >= -1);
            }
        }
    }

    @Test
    @Timeout(120)
    void anApplyFailureLeavesNoBaseThatCoversTheFailedEntry() throws Exception {
        var victim = new AtomicInteger(-1);
        var failing = new AtomicBoolean();
        var hooks = new ArrayList<RocksPointStore.BeforeWrite>();
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            int mine = slot;
            hooks.add((term, index, command) -> {
                if (failing.get() && victim.get() == mine && command instanceof PointCommand.Put) {
                    throw new IOException("Injected apply failure");
                }
            });
        }
        // Several voters share this JVM: the fail stop fences and is recorded instead of ending the test run.
        Consumer<RaftProperties> tuning = properties -> {
            smallSegments().accept(properties);
            properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        };
        try (var cluster = PointFaultCluster.start(directory, hooks, (a, b) -> true, tuning)) {
            long applied = writeAndAwait(cluster);
            int leader = cluster.awaitLeader();
            int fencedSlot = (leader + 1) % PointFaultCluster.VOTERS;
            var fenced = cluster.nodes().get(fencedSlot);
            long base = fenced.takeCheckpoint(30).orElseThrow().getIndex();
            assertTrue(base >= applied && base <= fenced.logProgress().applied());
            victim.set(fencedSlot);
            failing.set(true);
            try (var rpc = cluster.rpc(leader)) {
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(ByteString.copyFromUtf8("after"), BULK, 900)));
            }
            await(() -> cluster.nodes().get(leader).logProgress().applied() > applied, "the leader applies");
            long failedIndex = cluster.nodes().get(leader).logProgress().applied();
            assertTrue(fenced.logProgress().applied() < failedIndex, "the victim did not apply the failed Put");
            await(() -> {
                try {
                    fenced.takeCheckpoint(1);
                    return false;
                } catch (IOException fencedNow) {
                    return true;
                }
            }, "the victim fences on the injected failure");
            // The store refuses first; the voter stops as soon as the failure has left the store.
            await(() -> fenced.health().stopped(), "the failed application fails stop (ADR 0008)");
            assertThrows(IOException.class, () -> fenced.takeCheckpoint(3), "a fenced voter reports no new base");
            Path image = soleImage(cluster.voterRoot(fencedSlot));
            // The polling above can publish a later base before the failure, for example after a metadata entry.
            long published = CheckpointManifest.decode(Files.readAllBytes(
                    image.resolve(CheckpointStage.MANIFEST))).index();
            assertTrue(published >= base && published < failedIndex, "the base ends before the failed entry");
        }
    }

    private long writeAndAwait(PointFaultCluster cluster) throws Exception {
        int leader = cluster.awaitLeader();
        try (var rpc = cluster.rpc(leader)) {
            for (int i = 0; i < WRITES; i++) {
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(ByteString.copyFromUtf8("key-" + i % 7), BULK, i + 1)));
            }
        }
        long committed = cluster.nodes().get(leader).logProgress().committed();
        for (var node : cluster.nodes()) {
            await(() -> node.logProgress().applied() >= committed, "every voter applies the committed prefix");
        }
        return committed;
    }

    private static Consumer<RaftProperties> smallSegments() {
        return properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        };
    }

    private static List<RocksPointStore.BeforeWrite> noHooks() {
        return List.of((term, index, command) -> {}, (term, index, command) -> {}, (term, index, command) -> {});
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static long closedSegments(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.filter(path -> path.getFileName().toString().matches("log_\\d+-\\d+")).count();
        }
    }

    private static boolean firstSegmentRetained(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.anyMatch(path -> path.getFileName().toString().matches("log_0-\\d+|log_inprogress_0"));
        }
    }

    private static Path soleImage(Path voterRoot) throws IOException {
        try (Stream<Path> images = Files.list(voterRoot.resolve("checkpoints").resolve(CheckpointPublisher.IMAGES))) {
            var all = images.toList();
            assertEquals(1, all.size(), "exactly one published image");
            return all.getFirst();
        }
    }

    private static java.util.Map<String, java.util.Map<String, String>> dump(Path generation) throws Exception {
        var result = new java.util.TreeMap<String, java.util.Map<String, String>>();
        PointStoreInspection.readStore(generation, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new java.util.TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(java.util.HexFormat.of().formatHex(iterator.key()),
                                java.util.HexFormat.of().formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                result.put(names[i], entries);
            }
        });
        return result;
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
