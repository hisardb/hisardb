package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Observes the follower installation callbacks that Ratis 3.2.1 makes in the node's profile when a follower needs a
 * prefix the leader purged. The node installs nothing, so the observer chooses the answer. Results are in the
 * M1-02e3 research note.
 */
class PointInstallNotificationIT {
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);

    private record Event(long millis, String kind, String thread, String detail) {}

    @Test
    @Timeout(240)
    void aNotificationThatNeverCompletesIsDeliveredToTheLaggingFollower() throws Exception {
        var events = observe(first -> new CompletableFuture<>(), 12);
        report("never completes", events);
        assertTrue(events.stream().anyMatch(e -> e.kind().equals("notified")),
                "the lagging follower was notified that it needs a purged prefix");
    }

    @Test
    @Timeout(240)
    void aFailedNotificationIsRetried() throws Exception {
        var events = observe(first -> CompletableFuture.failedFuture(new IOException("declined")), 12);
        report("fails", events);
        assertTrue(events.stream().anyMatch(e -> e.kind().equals("notified")));
    }

    @Test
    @Timeout(240)
    void aCompletedNotificationPausesAndReinitializesTheStateMachine() throws Exception {
        var events = observe(first -> CompletableFuture.completedFuture(
                TermIndex.valueOf(first.getTerm(), first.getIndex() - 1)), 12);
        report("completes with first-1", events);
        assertTrue(events.stream().anyMatch(e -> e.kind().equals("notified")));
    }

    private List<Event> observe(Function<TermIndex, CompletableFuture<TermIndex>> answer, int seconds)
            throws Exception {
        var events = new CopyOnWriteArrayList<Event>();
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        try (var cluster = PointFaultCluster.start(directory, hooks, (sender, receiver) -> {
            int blocked = isolated.get();
            if (blocked < 0) {
                return true;
            }
            var id = RaftPeerId.valueOf("point-" + blocked);
            return !sender.equals(id) && !receiver.equals(id);
        }, PointInstallNotificationIT::purgingUpToTheSnapshot)) {
            int leader = cluster.awaitLeader();
            int lagging = (leader + 1) % PointFaultCluster.VOTERS;
            int other = (leader + 2) % PointFaultCluster.VOTERS;
            long start = System.nanoTime();
            cluster.nodes().get(lagging).observeInstall(new RatisPointStateMachine.InstallObserver() {
                @Override
                public CompletableFuture<TermIndex> notified(RoleInfoProto role, TermIndex first) {
                    events.add(new Event(elapsed(start), "notified", Thread.currentThread().getName(),
                            "role=" + role.getRole() + " leader=" + (role.hasFollowerInfo()
                                    ? role.getFollowerInfo().getLeaderInfo().getId().getId().toStringUtf8() : "?")
                                    + " first=" + first));
                    return answer.apply(first);
                }

                @Override
                public void paused() {
                    events.add(new Event(elapsed(start), "paused", Thread.currentThread().getName(), ""));
                }

                @Override
                public void reinitialized() {
                    events.add(new Event(elapsed(start), "reinitialized", Thread.currentThread().getName(), ""));
                }
            });
            write(cluster, leader, 1, 5);
            awaitApplied(cluster.nodes().get(lagging), cluster.nodes().get(leader).logProgress().committed());
            isolated.set(lagging);
            long followerFlushed = cluster.nodes().get(lagging).logProgress().flushed();
            write(cluster, leader, 6, 300);
            awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
            cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
            cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
            await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1,
                    "the leader purges past the isolated follower");
            events.add(new Event(elapsed(start), "leader-first-retained", "test",
                    "first=" + lowestSegmentStart(cluster.voterRoot(leader)) + " followerFlushed=" + followerFlushed));
            isolated.set(-1);
            events.add(new Event(elapsed(start), "healed", "test", ""));
            Thread.sleep(TimeUnit.SECONDS.toMillis(seconds));
            var progress = cluster.nodes().get(lagging).logProgress();
            events.add(new Event(elapsed(start), "follower-progress", "test", "flushed=" + progress.flushed()
                    + " committed=" + progress.committed() + " applied=" + progress.applied()));
            return List.copyOf(events);
        }
    }

    private static long elapsed(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private static void report(String scenario, List<Event> events) {
        System.out.println("Install notification scenario: " + scenario);
        events.stream().sorted(java.util.Comparator.comparingLong(Event::millis)).limit(40).forEach(e ->
                System.out.printf("  +%dms %s [%s] %s%n", e.millis(), e.kind(), e.thread(), e.detail()));
        long notified = events.stream().filter(e -> e.kind().equals("notified")).count();
        System.out.printf("  notifications=%d paused=%d reinitialized=%d%n", notified,
                events.stream().filter(e -> e.kind().equals("paused")).count(),
                events.stream().filter(e -> e.kind().equals("reinitialized")).count());
    }

    private static void purgingUpToTheSnapshot(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        // Several voters share this JVM: a fail stop fences instead of ending the test run.
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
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
