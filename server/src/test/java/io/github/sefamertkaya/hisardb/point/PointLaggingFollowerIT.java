package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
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
 * A follower that misses entries while the other voters checkpoint and purge. Follower installation is disabled in
 * this profile, so the follower can catch up only through the leader's retained log.
 */
class PointLaggingFollowerIT {
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);

    @Test
    @Timeout(300)
    void withTheRatisDefaultPurgeBoundTheLeaderKeepsWhatTheLaggingFollowerNeeds() throws Exception {
        try (var cluster = start(PointLaggingFollowerIT::smallSegments)) {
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
    void withPurgeUpToTheSnapshotTheLeaderPurgesPastTheLaggingFollower() throws Exception {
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
            boolean caughtUp = false;
            while (System.nanoTime() < until && !caughtUp) {
                var progress = follower.logProgress();
                assertTrue(progress.applied() >= previousApplied, "applied never decreases");
                assertTrue(progress.applied() <= progress.flushed(), "applied never passes the local flush");
                previousApplied = progress.applied();
                caughtUp = progress.applied() >= committed;
                Thread.sleep(50);
            }
            System.out.printf("Lagging follower after the purge: flushed at isolation %d, leader committed %d, "
                    + "follower applied %d, caught up %s%n", followerFlushed, committed, previousApplied, caughtUp);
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

    private static void purgingUpToTheSnapshot(RaftProperties properties) {
        smallSegments(properties);
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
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
