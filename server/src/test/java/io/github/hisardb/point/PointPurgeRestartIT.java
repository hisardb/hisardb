package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Restart after Ratis purged the log prefix that a published base covers. */
class PointPurgeRestartIT {
    private static final int WRITES = 40;
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");

    @TempDir
    Path directory;

    private record Scenario(RaftGroup group, ByteString incarnation, long applied, long[] bases) {}

    @Test
    @Timeout(240)
    void voterRestartsFromItsBaseAfterThePrefixWasPurged() throws Exception {
        var scenario = purgedCluster(false);
        var lowest = new AtomicLong[PointFaultCluster.VOTERS];
        var nodes = recoverAll(scenario, lowest);
        try {
            for (int slot = 0; slot < nodes.size(); slot++) {
                assertEquals(scenario.bases()[slot], nodes.get(slot).restoredFrom().orElseThrow().getIndex());
            }
            int leader = PointFaultCluster.awaitBootstrap(nodes, scenario.incarnation(), -1);
            for (var node : nodes) {
                await(() -> node.logProgress().applied() >= scenario.applied(), "the suffix is replayed");
            }
            try (var rpc = new PointFaultCluster.Rpc(nodes.get(leader), PointFaultCluster.CLOCK)) {
                for (int key = 0; key < 6; key++) {
                    int last = lastValueOf(key);
                    assertEquals(valueBytes(last), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                            .get(PointFaultCluster.get(ByteString.copyFromUtf8("key-" + key))).getValue(),
                            "value of key-" + key);
                }
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(request(scenario.incarnation(), 0, 99, 900)));
            }
            long committed = nodes.get(leader).logProgress().committed();
            for (var node : nodes) {
                await(() -> node.logProgress().applied() >= committed, "the new write replicates");
            }
            assertTrue(nodes.get(leader).takeCheckpoint(30).orElseThrow().getIndex() >= committed,
                    "a restarted voter can publish again");
        } finally {
            PointFaultCluster.closeNodes(nodes);
        }
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            assertTrue(lowest[slot].get() > scenario.bases()[slot], "only the suffix was replayed on slot " + slot);
        }
        var states = new ArrayList<Map<String, Map<String, String>>>();
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            var state = latestGeneration(directory.resolve("point-" + slot));
            state.remove("default");
            states.add(state);
        }
        assertFalse(states.get(0).get("outcomes").isEmpty());
        assertEquals(states.get(0), states.get(1));
        assertEquals(states.get(0), states.get(2));
    }

    @Test
    @Timeout(240)
    void aPurgedLogWithoutItsBaseKeepsTheVoterFromStarting() throws Exception {
        var scenario = purgedCluster(false);
        Files.delete(directory.resolve("point-0").resolve("checkpoints").resolve(CheckpointPublisher.POINTER));
        // ADR 0011 decision 2: with rebuilds on, the voter would rebuild a base from a peer (PointBaseRebuildIT).
        var failure = assertThrows(IOException.class, () -> org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(
                Duration.ofSeconds(90), () -> RatisPointNode.recover(directory.resolve("point-0"),
                        RaftPeerId.valueOf("point-0"), scenario.group(), scenario.incarnation(),
                        (term, index, command) -> {}, (a, b) -> true,
                        properties -> properties.set(RatisPointNode.REBUILD_KEY, "never")).close()));
        assertTrue(failure.getMessage().contains("rebuilds are off")
                && failure.getMessage().contains("pointer is missing while the retained Raft log starts at index"),
                failure.getMessage());
        // The restart's own log check still refuses the purged log without a base.
        var unchecked = assertThrows(IOException.class, () -> RatisLogRecovery.verify(
                directory.resolve("point-0").resolve("raft"), scenario.group(), scenario.incarnation(),
                org.apache.ratis.util.SizeInBytes.valueOf("4MB"), java.util.List.of(), null, java.util.List.of()));
        assertTrue(unchecked.getMessage().contains("starts after the first entry and no base covers it"),
                unchecked.getMessage());
        assertRejectedStartLeftNothing(0);
    }

    @Test
    @Timeout(240)
    void aPointerRolledBackBelowThePurgedPrefixKeepsTheVoterFromStarting() throws Exception {
        var scenario = purgedCluster(true);
        var failure = assertThrows(IOException.class, () -> recoverWithin(scenario, 0));
        assertTrue(failure.getMessage().contains("leaves a gap after the published base"), failure.getMessage());
        assertRejectedStartLeftNothing(0);
    }

    @Test
    @Timeout(240)
    void noPurgeHappensWhilePublicationFailsAndOneFollowsOnceItSucceeds() throws Exception {
        var failing = new AtomicBoolean(true);
        var fired = new java.util.concurrent.atomic.AtomicInteger();
        CheckpointPublisher.Hook hook = cut -> {
            if (failing.get() && cut == CheckpointPublisher.Cut.MANIFEST_CHECKED) {
                fired.incrementAndGet();
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
        };
        // The failure spaces out automatic attempts for an hour, so the control run below must bypass that spacing.
        Consumer<RaftProperties> tuning = purging().andThen(p -> p.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY,
                java.time.Duration.ofHours(1).toMillis()));
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, tuning, hook)) {
            writeAll(cluster);
            for (var node : cluster.nodes()) {
                assertThrows(IOException.class, () -> node.takeCheckpoint(3));
            }
            assertTrue(fired.get() >= PointFaultCluster.VOTERS, "the injected failure ran on every voter");
            Thread.sleep(2_000);
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                assertEquals(0, lowestSegmentStart(directory.resolve("point-" + slot)),
                        "nothing is purged while no base is published, slot " + slot);
            }
            failing.set(false);
            for (var node : cluster.nodes()) {
                node.takeCheckpoint(30).orElseThrow();
            }
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                int mine = slot;
                await(() -> lowestSegmentStart(directory.resolve("point-" + mine)) > 0,
                        "the control run purges once the base is published, slot " + slot);
            }
        }
    }

    @Test
    @Timeout(240)
    void noPurgeHappensWhenTheSwitchOutcomeIsUncertain() throws Exception {
        var fired = new java.util.concurrent.atomic.AtomicInteger();
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == CheckpointPublisher.Cut.POINTER_SWITCHED) {
                fired.incrementAndGet();
                throw new StorageErrors.CheckFailed("Injected failure after the pointer switch");
            }
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging(), hook)) {
            writeAll(cluster);
            for (var node : cluster.nodes()) {
                assertThrows(IOException.class, () -> node.takeCheckpoint(3));
            }
            assertTrue(fired.get() >= PointFaultCluster.VOTERS, "the injected failure ran on every voter");
            for (var node : cluster.nodes()) {
                // The publisher is fenced for good, so the voter fails stop (ADR 0008). Since ADR 0009 the fail stop
                // comes from a thread of its own after the publication thread reported the failure.
                await(() -> RatisPointStateMachine.CHECKPOINT_UNCERTAIN.equals(node.health().reason()),
                        "the voter fails stop with an uncertain publication");
            }
            Thread.sleep(2_000);
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                assertEquals(0, lowestSegmentStart(directory.resolve("point-" + slot)),
                        "an uncertain switch purges nothing, slot " + slot);
            }
        }
    }

    /** Runs three voters to a published base, a purged prefix and a clean shutdown. */
    private Scenario purgedCluster(boolean rollSlotZeroBack) throws Exception {
        var bases = new long[PointFaultCluster.VOTERS];
        long applied;
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging())) {
            writeAll(cluster);
            Path backup = null;
            if (rollSlotZeroBack) {
                long first = cluster.nodes().get(0).takeCheckpoint(30).orElseThrow().getIndex();
                await(() -> lowestSegmentStart(directory.resolve("point-0")) > 0, "the first purge");
                backup = directory.resolve("checkpoints-backup");
                copyTree(directory.resolve("point-0").resolve("checkpoints"), backup);
                int leader = cluster.awaitLeader();
                try (var rpc = cluster.rpc(leader)) {
                    for (int i = WRITES + 1; i <= WRITES + 60; i++) {
                        put(cluster, rpc, i % 6, i, i);
                    }
                }
                long committed = cluster.nodes().get(leader).logProgress().committed();
                await(() -> cluster.nodes().get(0).logProgress().applied() >= committed, "slot 0 catches up");
                cluster.nodes().get(0).takeCheckpoint(30).orElseThrow();
                await(() -> lowestSegmentStart(directory.resolve("point-0")) > first + 1,
                        "the second purge passes the first base");
            }
            int leader = cluster.awaitLeader();
            long committed = cluster.nodes().get(leader).logProgress().committed();
            for (var node : cluster.nodes()) {
                await(() -> node.logProgress().applied() >= committed, "voters catch up");
            }
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                bases[slot] = cluster.nodes().get(slot).takeCheckpoint(30).orElseThrow().getIndex();
                int mine = slot;
                await(() -> lowestSegmentStart(directory.resolve("point-" + mine)) > 0,
                        "the prefix is purged on slot " + slot);
            }
            try (var rpc = cluster.rpc(leader)) {
                // Key-0 is left alone, so its value can only come from the restored base.
                for (int i = 1; i <= 5; i++) {
                    put(cluster, rpc, i % 6, 200 + i, 200 + i);
                }
            }
            applied = cluster.nodes().get(leader).logProgress().committed();
            for (var node : cluster.nodes()) {
                await(() -> node.logProgress().applied() >= applied, "voters apply the suffix");
            }
            var scenario = new Scenario(cluster.group(), cluster.incarnation(), applied, bases);
            cluster.close();
            if (rollSlotZeroBack) {
                Path checkpoints = directory.resolve("point-0").resolve("checkpoints");
                CheckpointStage.deleteTree(checkpoints);
                copyTree(backup, checkpoints);
            }
            return scenario;
        }
    }

    private void writeAll(PointFaultCluster cluster) throws Exception {
        int leader = cluster.awaitLeader();
        try (var rpc = cluster.rpc(leader)) {
            for (int i = 1; i <= WRITES; i++) {
                put(cluster, rpc, i % 6, i, i);
            }
        }
        long committed = cluster.nodes().get(leader).logProgress().committed();
        for (var node : cluster.nodes()) {
            await(() -> node.logProgress().applied() >= committed, "every voter applies the writes");
        }
    }

    private List<RatisPointNode> recoverAll(Scenario scenario, AtomicLong[] lowest) throws IOException {
        var nodes = new ArrayList<RatisPointNode>();
        try {
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var seen = lowest[slot] = new AtomicLong(Long.MAX_VALUE);
                nodes.add(RatisPointNode.recover(directory.resolve("point-" + slot),
                        RaftPeerId.valueOf("point-" + slot), scenario.group(), scenario.incarnation(), index -> {},
                        (term, index, command) -> seen.accumulateAndGet(index, Math::min), (a, b) -> true));
            }
            return nodes;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                PointFaultCluster.closeNodes(nodes);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** A regression that lets a gap through hangs inside Ratis, so bound the attempt. */
    private void recoverWithin(Scenario scenario, int slot) throws IOException {
        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(Duration.ofSeconds(90), () -> recover(scenario, slot));
    }

    private void assertRejectedStartLeftNothing(int slot) throws IOException {
        Path root = directory.resolve("point-" + slot);
        try (Stream<Path> entries = Files.list(root)) {
            assertTrue(entries.noneMatch(path -> path.getFileName().toString().startsWith("points-replay-")
                    || path.getFileName().toString().startsWith("restore-")), "no generation was built");
        }
        try (Stream<Path> images = Files.list(root.resolve("checkpoints").resolve(CheckpointPublisher.IMAGES))) {
            assertTrue(images.findAny().isPresent(), "a rejected start keeps the published images");
        }
    }

    private void recover(Scenario scenario, int slot) throws IOException {
        RatisPointNode.recover(directory.resolve("point-" + slot), RaftPeerId.valueOf("point-" + slot),
                scenario.group(), scenario.incarnation()).close();
    }

    private static int lastValueOf(int key) {
        int last = 0;
        for (int i = 1; i <= WRITES; i++) {
            if (i % 6 == key) {
                last = i;
            }
        }
        for (int i = 1; i <= 5; i++) {
            if (i % 6 == key) {
                last = 200 + i;
            }
        }
        return last;
    }

    private static ByteString valueBytes(int value) {
        byte[] bytes = new byte[512];
        java.util.Arrays.fill(bytes, (byte) value);
        return ByteString.copyFrom(bytes);
    }

    private static void put(PointFaultCluster cluster, PointFaultCluster.Rpc rpc, int key, int value, int suffix) {
        assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                .put(request(cluster.incarnation(), key, value, suffix)));
    }

    private static PutRequest request(ByteString incarnation, int key, int value, int suffix) {
        return PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + key)).setValue(valueBytes(value))
                .setClusterIncarnation(incarnation).setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix))
                .build();
    }

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        Path current;
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            current = groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
        try (Stream<Path> files = Files.list(current)) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .mapToLong(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).min().orElseThrow();
        }
    }

    private static void copyTree(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                Path destination = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(path, destination);
                }
            }
        }
    }

    private Map<String, Map<String, String>> latestGeneration(Path voterRoot) throws Exception {
        Path newest;
        try (Stream<Path> entries = Files.list(voterRoot)) {
            newest = entries.filter(path -> path.getFileName().toString().startsWith("points-replay-"))
                    .max(java.util.Comparator.comparingLong(path -> {
                        try {
                            return Files.getLastModifiedTime(path).toMillis();
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    })).orElseThrow();
        }
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(newest, (db, families) -> {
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

    private static Consumer<RaftProperties> purging() {
        return properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
            properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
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
