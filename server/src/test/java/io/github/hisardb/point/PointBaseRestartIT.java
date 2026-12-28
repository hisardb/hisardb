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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Restart from a published base plus the retained committed suffix, against a restart from the first entry. */
class PointBaseRestartIT {
    private static final int BEFORE_BASE = 30;
    private static final int AFTER_BASE = 20;

    @TempDir
    Path directory;

    @Test
    @Timeout(180)
    void aBaseRestartReplaysOnlyTheSuffixAndEqualsAReplayFromTheFirstEntry() throws Exception {
        RaftGroup group;
        ByteString incarnation;
        var bases = new long[PointFaultCluster.VOTERS];
        long applied;
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, smallSegments())) {
            int leader = cluster.awaitLeader();
            try (var rpc = cluster.rpc(leader)) {
                for (int i = 1; i <= BEFORE_BASE; i++) {
                    put(cluster, rpc, i % 6, i, i);
                }
                for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                    long committed = cluster.nodes().get(leader).logProgress().committed();
                    await(() -> cluster.nodes().get(0).logProgress().applied() >= committed
                            && cluster.nodes().get(1).logProgress().applied() >= committed
                            && cluster.nodes().get(2).logProgress().applied() >= committed, "voters catch up");
                    bases[slot] = cluster.nodes().get(slot).takeCheckpoint(30).orElseThrow().getIndex();
                }
                for (int i = BEFORE_BASE + 1; i <= BEFORE_BASE + AFTER_BASE; i++) {
                    put(cluster, rpc, i % 6, i, i);
                }
                // A retry of a mutation committed before the base must still find its retained outcome.
                put(cluster, rpc, 5 % 6, 5, 5);
            }
            applied = cluster.nodes().get(leader).logProgress().committed();
            for (var node : cluster.nodes()) {
                await(() -> node.logProgress().applied() >= applied, "every voter applies the suffix");
            }
            group = cluster.group();
            incarnation = cluster.incarnation();
        }
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            assertTrue(bases[slot] > 0 && bases[slot] < applied, "a base precedes the suffix on slot " + slot);
        }
        // Slot 1 loses its pointer, so it has no base and replays from the first entry. Slot 0 has an interrupted
        // restore left under its staging name.
        Path pointer = directory.resolve("point-1").resolve("checkpoints").resolve(CheckpointPublisher.POINTER);
        Files.delete(pointer);
        Path stale = Files.createDirectory(directory.resolve("point-0").resolve("restore-leftover"));
        Files.writeString(stale.resolve("partial"), "partial copy");
        var before = new ArrayList<Set<String>>();
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            before.add(generations(directory.resolve("point-" + slot)));
        }

        var lowest = new AtomicLong[PointFaultCluster.VOTERS];
        var nodes = new ArrayList<RatisPointNode>();
        try {
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var seen = lowest[slot] = new AtomicLong(Long.MAX_VALUE);
                var id = RaftPeerId.valueOf("point-" + slot);
                nodes.add(RatisPointNode.recover(directory.resolve("point-" + slot), id, group, incarnation,
                        index -> {}, (term, index, command) -> seen.accumulateAndGet(index, Math::min),
                        (a, b) -> true));
            }
            assertFalse(Files.exists(stale), "an interrupted restore is removed at start");
            for (int slot : new int[] {0, 2}) {
                assertTrue(nodes.get(slot).logProgress().applied() >= bases[slot],
                        "the restored position counts as applied before any replay, slot " + slot);
            }
            assertEquals(bases[0], nodes.get(0).restoredFrom().orElseThrow().getIndex());
            assertTrue(nodes.get(1).restoredFrom().isEmpty(), "slot 1 has no base");
            assertEquals(bases[2], nodes.get(2).restoredFrom().orElseThrow().getIndex());

            int leader = PointFaultCluster.awaitBootstrap(nodes, incarnation, -1);
            for (var node : nodes) {
                await(() -> node.logProgress().applied() >= applied, "the replay reaches the old position");
            }
            try (var rpc = new PointFaultCluster.Rpc(nodes.get(leader), PointFaultCluster.CLOCK)) {
                // The retry sees its retained outcome whichever generation the leader rebuilt.
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(request(group, incarnation, 5 % 6, 5, 5)));
            }
            long committed = nodes.get(leader).logProgress().committed();
            for (var node : nodes) {
                await(() -> node.logProgress().applied() >= committed, "every voter applies the retry");
            }
        } finally {
            PointFaultCluster.closeNodes(nodes);
        }
        assertTrue(lowest[0].get() > bases[0], "slot 0 replayed only entries after its base");
        assertTrue(lowest[2].get() > bases[2], "slot 2 replayed only entries after its base");
        assertTrue(lowest[1].get() < bases[0], "slot 1 replayed entries that precede the bases");

        var rebuilt = new ArrayList<Map<String, Map<String, String>>>();
        var markers = new ArrayList<long[]>();
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            Set<String> after = generations(directory.resolve("point-" + slot));
            after.removeAll(before.get(slot));
            assertEquals(1, after.size(), "restart built exactly one new generation on slot " + slot);
            var state = dump(directory.resolve("point-" + slot).resolve(after.iterator().next()));
            markers.add(marker(state.remove("default").get(PointStoreInspection.hex("point-state"))));
            rebuilt.add(state);
        }
        assertFalse(rebuilt.get(1).get("outcomes").isEmpty(), "the comparison includes retry state");
        assertEquals(rebuilt.get(1), rebuilt.get(0), "a base restart equals a replay from the first entry");
        assertEquals(rebuilt.get(1), rebuilt.get(2));
        // Term and index can differ by metadata entries that arrived at different moments, but the admission
        // watermark and the retry counter are functions of the applied mutations alone.
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            assertEquals(markers.get(1)[3], markers.get(slot)[3], "watermark on slot " + slot);
            assertEquals(markers.get(1)[4], markers.get(slot)[4], "retry counter on slot " + slot);
        }
        assertTrue(markers.get(1)[4] > 0);
    }

    /** Decodes {format, term, index, watermark, count} from a hex-encoded point-state marker. */
    private static long[] marker(String hex) {
        var in = java.nio.ByteBuffer.wrap(java.util.HexFormat.of().parseHex(hex));
        int format = in.getInt();
        in.position(in.position() + PointCommand.IDENTITY_BYTES);
        return new long[] {format, in.getLong(), in.getLong(), in.getLong(), in.getInt()};
    }

    @Test
    @Timeout(180)
    void aBaseWhoseTermDisagreesWithTheRetainedLogKeepsTheVoterFromStarting() throws Exception {
        var failure = recoverWithForgedBase(-3);
        assertTrue(failure.getMessage().contains("disagrees with durably applied point position"),
                failure.getMessage());
    }

    @Test
    @Timeout(180)
    void aBaseBeyondTheRetainedLogKeepsTheVoterFromStarting() throws Exception {
        var failure = recoverWithForgedBase(5);
        assertTrue(failure.getMessage().contains("missing a durably applied point position"),
                failure.getMessage());
    }

    /** Publishes a forged base at {@code last + offset}, a position that no earlier point generation witnessed. */
    private IOException recoverWithForgedBase(int offsetFromLast) throws Exception {
        RaftGroup group;
        ByteString incarnation;
        long last;
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, smallSegments())) {
            int leader = cluster.awaitLeader();
            try (var rpc = cluster.rpc(leader)) {
                for (int i = 1; i <= BEFORE_BASE; i++) {
                    put(cluster, rpc, i % 6, i, i);
                }
            }
            long committed = cluster.nodes().get(leader).logProgress().committed();
            await(() -> cluster.nodes().get(0).logProgress().applied() >= committed, "slot 0 catches up");
            cluster.nodes().get(0).takeCheckpoint(30).orElseThrow();
            try (var rpc = cluster.rpc(leader)) {
                for (int i = BEFORE_BASE + 1; i <= BEFORE_BASE + 10; i++) {
                    put(cluster, rpc, i % 6, i, i);
                }
            }
            long committedLast = cluster.nodes().get(leader).logProgress().committed();
            await(() -> cluster.nodes().get(0).logProgress().applied() >= committedLast, "slot 0 applies the rest");
            group = cluster.group();
            incarnation = cluster.incarnation();
            last = cluster.nodes().get(0).logProgress().applied();
        }
        Path root = directory.resolve("point-0");
        publishForgedBase(root.resolve("checkpoints"), group, incarnation, last + offsetFromLast);
        var id = RaftPeerId.valueOf("point-0");
        var failure = assertThrows(IOException.class, () -> RatisPointNode.recover(root, id, group, incarnation));
        assertTrue(generations(root).stream().noneMatch(name -> name.startsWith("points-replay-")),
                "no generation was built from the rejected base");
        return failure;
    }

    /** A base at the last retained index but with a term that the retained log does not hold there. */
    private void publishForgedBase(Path checkpointRoot, RaftGroup group, ByteString incarnation, long index)
            throws Exception {
        try (var forged = RocksPointStore.create(directory.resolve("forged"), incarnation);
                var publisher = LocalCheckpoints.openPublisher(checkpointRoot, group, incarnation)) {
            forged.bindCheckpointIdentity(LocalCheckpoints.identity(group, incarnation));
            for (long i = 0; i <= index; i++) {
                forged.advance(7, i);
            }
            var stage = CheckpointStage.stage(forged, publisher.stagingDirectory(), "forged",
                    LocalCheckpoints.identity(group, incarnation), LocalCheckpoints.MAX_BYTES);
            publisher.publish(publisher.begin(), stage.directory());
        }
    }

    private static void put(PointFaultCluster cluster, PointFaultCluster.Rpc rpc, int key, int value, int suffix) {
        assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                .put(request(cluster.group(), cluster.incarnation(), key, value, suffix)));
    }

    private static io.github.hisardb.v1.PutRequest request(RaftGroup group, ByteString incarnation,
            int key, int value, int suffix) {
        byte[] bytes = new byte[512];
        java.util.Arrays.fill(bytes, (byte) value);
        return io.github.hisardb.v1.PutRequest.newBuilder()
                .setKey(ByteString.copyFromUtf8("key-" + key)).setValue(ByteString.copyFrom(bytes))
                .setClusterIncarnation(incarnation).setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix))
                .build();
    }

    private static Set<String> generations(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            var names = new HashSet<String>();
            entries.map(path -> path.getFileName().toString())
                    .filter(name -> name.equals("points") || name.startsWith("points-replay-")).forEach(names::add);
            return names;
        }
    }

    private static Map<String, Map<String, String>> dump(Path generation) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(generation, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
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

    private static Consumer<RaftProperties> smallSegments() {
        return properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
            // These tests replay from the first entry too, so a checkpoint must not remove it.
            RaftServerConfigKeys.Log.setPurgeGap(properties, 1024);
        };
    }

    private static List<RocksPointStore.BeforeWrite> noHooks() {
        return List.of((term, index, command) -> {}, (term, index, command) -> {}, (term, index, command) -> {});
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
