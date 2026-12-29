package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A follower that misses entries while the other voters checkpoint and purge. Without follower installation the
 * follower can catch up only through the leader's retained log; with it, the purge no longer waits for the follower.
 */
class PointLaggingFollowerIT {
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);

    @Test
    @Timeout(300)
    void withInstallOffTheRatisDefaultPurgeBoundKeepsWhatTheLaggingFollowerNeeds() throws Exception {
        // Install is on by default since M1-08; this case keeps the profile without it.
        try (var cluster = start(PointLaggingFollowerIT::smallSegmentsWithoutInstall)) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            int next = write(cluster, leader, 1, 5);
            awaitAllApplied(cluster, leader);
            isolated.set(lagging);
            long followerFlushed = cluster.nodes().get(lagging).logProgress().flushed();
            // Well past the Ratis default purge gap of 1024 entries.
            next = write(cluster, leader, next, 1300);
            awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
            Thread.sleep(3_000);
            for (int slot : new int[] {leader, other}) {
                assertTrue(lowestSegmentStart(cluster.voterRoot(slot)) <= followerFlushed + 1,
                        "voter " + slot + " keeps the entries the isolated follower still needs");
            }

            isolated.set(-1);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            awaitApplied(cluster.nodes().get(lagging), committed);
            next = write(cluster, leader, next, 10);
            awaitAllApplied(cluster, leader);
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1,
                    "the leader purges once the follower has caught up");
        }
    }

    @Test
    @Timeout(300)
    void withPurgeUpToTheSnapshotAndInstallOffTheFollowerPurgedPastFailsStop() throws Exception {
        try (var cluster = start(PointLaggingFollowerIT::purgingUpToTheSnapshot)) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            int next = write(cluster, leader, 1, 5);
            awaitAllApplied(cluster, leader);
            isolated.set(lagging);
            var follower = cluster.nodes().get(lagging);
            long followerFlushed = follower.logProgress().flushed();
            write(cluster, leader, next, 300);
            awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
            await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1,
                    "the leader purges past the isolated follower");

            isolated.set(-1);
            long committed = cluster.nodes().get(leader).logProgress().committed();
            long previousApplied = follower.logProgress().applied();
            long until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < until && !follower.health().stopped()) {
                var progress = follower.logProgress();
                assertTrue(progress.applied() >= previousApplied, "applied never decreases");
                assertTrue(progress.applied() <= progress.flushed(), "applied never passes the local flush");
                previousApplied = progress.applied();
                Thread.sleep(50);
            }
            // Before M1-08 the follower stalled here unseen; now the install notification stops it (ADR 0003
            // decision 8).
            assertEquals(new RatisPointNode.Health(false, true, RatisPointStateMachine.INSTALL_OFF_PURGED),
                    follower.health());
            assertTrue(follower.logProgress().applied() < committed, "the follower applied no gap");
            System.out.printf("Lagging follower after the purge: flushed at isolation %d, leader committed %d, "
                    + "follower applied %d, stopped%n", followerFlushed, committed, follower.logProgress().applied());
        }
    }

    /**
     * The profile that the node derives with both install switches on (M1-02e7, switches enabled in tests only):
     * checkpoints are triggered by the number of applied entries and the purge is no longer bounded by the down
     * follower once that has been silent for a second (ten minutes by default, M2-11). Over 4000 writes the leader's retained log stays within the purge gap, the trigger threshold and a
     * segment; on its return the follower installs. Only the segment size, the trigger threshold, the silence and
     * the in-process fail stop are tuned.
     */
    @Test
    @Timeout(400)
    void withInstallTheLeaderLogStaysBoundedUnderADownFollowerWhichInstallsOnReturn() throws Exception {
        try (var cluster = start(PointLaggingFollowerIT::installingWithTriggeredCheckpoints)) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int next = write(cluster, leader, 1, 5);
            awaitAllApplied(cluster, leader);
            isolated.set(lagging);
            var follower = cluster.nodes().get(lagging);
            long followerFlushed = follower.logProgress().flushed();
            var leaderNode = cluster.nodes().get(leader);
            long bound = RaftServerConfigKeys.Log.PURGE_GAP_DEFAULT + TRIGGER_THRESHOLD + 200;
            for (int round = 1; round <= 4; round++) {
                next = write(cluster, leader, next, 1000);
                await(() -> leaderNode.logProgress().flushed() - lowestSegmentStart(cluster.voterRoot(leader)) <= bound,
                        "the leader's retained log fits the bound of " + bound + " entries");
                long last = leaderNode.logProgress().flushed();
                long first = lowestSegmentStart(cluster.voterRoot(leader));
                System.out.printf("Round %d with the follower down: leader log %d..%d (%d entries), base %s%n", round,
                        first, last, last - first + 1, leaderNode.publishedBase().orElse(null));
            }
            assertTrue(lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1,
                    "the leader purged past the down follower");

            isolated.set(-1);
            long committed = leaderNode.logProgress().committed();
            awaitApplied(follower, committed);
            assertTrue(follower.reloadsStarted() > 0, "Ratis reloaded the follower from an installed base");
            assertTrue(follower.publishedBase().orElseThrow().getIndex() > followerFlushed,
                    "the follower caught up through an installed base");
            write(cluster, leader, next, 10);
            awaitAllApplied(cluster, leader);
        }
    }

    /**
     * M1-11a (ADR 0003 decision 10 as amended): the image limit is gone. The removed setting, at a value far below the
     * leader's base, no longer refuses an install: the cut-off follower installs the base and catches up. The follower
     * is cut off from the start, so the leader is another voter.
     */
    @Test
    @Timeout(300)
    void theRemovedImageLimitSettingNoLongerRefusesAnInstall() throws Exception {
        var starts = new AtomicInteger();
        isolated.set(0);
        try (var cluster = start(properties -> {
            smallSegments(properties);
            RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
            properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
            if (starts.getAndIncrement() == 0) {
                properties.setLong("hisardb.point.checkpoint.max-image-bytes", 1024);
            }
        })) {
            int leader = cluster.awaitLeaderExcluding(0);
            int other = leader == 1 ? 2 : 1;
            write(cluster, leader, 1, 300);
            var leaderNode = cluster.nodes().get(leader);
            awaitApplied(cluster.nodes().get(other), leaderNode.logProgress().committed());
            leaderNode.takeCheckpoint(30).orElseThrow();
            cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
            await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > 1, "the leader purges past the cut-off voter");
            assertTrue(leaderNode.publishedBase().orElseThrow().getIndex() > 0);

            isolated.set(-1);
            var follower = cluster.nodes().get(0);
            awaitApplied(follower, leaderNode.logProgress().committed());
            assertTrue(follower.reloadsStarted() > 0, "the follower caught up through an installed base");
            assertFalse(follower.health().stopped(), "no fail stop");
            assertFalse(leaderNode.health().stopped());
        }
    }

    private PointFaultCluster start(Consumer<RaftProperties> tuning) throws IOException {
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        return PointFaultCluster.start(directory, hooks, (sender, receiver) -> {
            int blocked = isolated.get();
            if (blocked < 0) {
                return true;
            }
            var id = RaftPeerId.valueOf("point-" + blocked);
            return !sender.equals(id) && !receiver.equals(id);
        }, tuning);
    }

    private static void smallSegments(RaftProperties properties) {
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
    }

    private static void withoutInstall(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, false);
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, false);
    }

    private static void smallSegmentsWithoutInstall(RaftProperties properties) {
        smallSegments(properties);
        withoutInstall(properties);
    }

    private static final long TRIGGER_THRESHOLD = 300;

    /** Small segments, both install switches and a low checkpoint trigger; the purge settings stay derived. */
    private static void installingWithTriggeredCheckpoints(RaftProperties properties) {
        smallSegments(properties);
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, TRIGGER_THRESHOLD);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 1_000);
    }

    private static void purgingUpToTheSnapshot(RaftProperties properties) {
        smallSegments(properties);
        withoutInstall(properties);
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    }

    private static int write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                byte[] value = new byte[100];
                java.util.Arrays.fill(value, (byte) i);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i % 6))
                        .setValue(ByteString.copyFrom(value)).setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
                assertEquals(PutResponse.getDefaultInstance(),
                        rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
            }
        }
        return first + count;
    }

    private static void awaitAllApplied(PointFaultCluster cluster, int leader) throws Exception {
        long committed = cluster.nodes().get(leader).logProgress().committed();
        for (var node : cluster.nodes()) {
            awaitApplied(node, committed);
        }
    }

    private static void awaitApplied(RatisPointNode node, long index) throws Exception {
        await(() -> node.logProgress().applied() >= index, "a voter applies index " + index);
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

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
