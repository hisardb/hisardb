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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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

/**
 * Stops a follower in the middle of an install, after its base is published, and restarts it. The published base then
 * lies beyond the follower's retained log. The stop is an in-process close: the files on disk are what a stop at that
 * step leaves, but page cache and fsync ordering are not exercised (M1-02e6b kills the process).
 */
class PointInstallRestartIT {
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-(\\d+))");

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);
    /** The voter that gets every message but AppendEntries, or -1. */
    private final AtomicInteger withoutAppends = new AtomicInteger(-1);

    @Test
    @Timeout(300)
    void aFollowerStoppedAfterPublishingAndBeforeTheAnswerRestartsFromTheInstalledBase() throws Exception {
        stopAndRestart(FollowerInstall.Step.PUBLISHED, false);
    }

    @Test
    @Timeout(300)
    void aFollowerStoppedAfterTheAnswerAndBeforeTheReloadRestartsFromTheInstalledBase() throws Exception {
        stopAndRestart(FollowerInstall.Step.RELOADING, false);
    }

    /**
     * Once Ratis has consumed the answer, its log starts behind the base and takes the leader's next entries while the
     * reload still runs. A stop then leaves the old segments below the base, a gap, and new entries behind the base.
     */
    @Test
    @Timeout(300)
    void aFollowerStoppedBeforeTheReloadWithNewEntriesBehindTheBaseRestartsFromTheInstalledBase() throws Exception {
        stopAndRestart(FollowerInstall.Step.RELOADING, true);
    }

    @Test
    @Timeout(300)
    void onlyAMatchingInstallRecordLetsTheBaseLieBeyondTheLog() throws Exception {
        try (var cluster = start()) {
            var stopped = stopDuringInstall(cluster, FollowerInstall.Step.PUBLISHED, false);
            checkVerificationRules(cluster, stopped);
            InstallRecord.delete(stopped.root());
            var failure = assertThrows(IOException.class, () -> RatisPointNode.recover(stopped.root(),
                    stopped.id(), cluster.group(), cluster.incarnation(), (t, i, c) -> {}, this::allowed,
                    PointInstallRestartIT::installing));
            // Without the record nothing explains a base beyond the log: the configuration or the base position is
            // missing from it, whichever check comes first.
            assertTrue(failure.getMessage().contains("missing a durably applied point position")
                    || failure.getMessage().contains("configuration is missing"), failure.getMessage());
        }
    }

    /**
     * ADR 0009 decision E: a voter whose installed base lies beyond its log replaces that base's image at the same
     * position. The install record names the position, so a restart accepts the other image too, and the voter ends with
     * what the others hold.
     */
    @Test
    @Timeout(300)
    void anInstalledBaseReplacedAtItsPositionBeforeTheLogPassesItStillRestarts() throws Exception {
        int lagged;
        int healthy;
        try (var cluster = start()) {
            var stopped = stopDuringInstall(cluster, FollowerInstall.Step.PUBLISHED, false);
            isolated.set(stopped.lagging());
            assertTrue(stopped.logEnd() < stopped.base(), "the published base lies beyond the retained log");
            String installedImage = image(stopped.root());
            try (var alone = RatisPointNode.recover(stopped.root(), stopped.id(), cluster.group(),
                    cluster.incarnation(), (t, i, c) -> {}, this::allowed, PointInstallRestartIT::installing)) {
                assertEquals(stopped.base(), alone.restoredFrom().orElseThrow().getIndex());
                PointStoreInspection.compact(alone);
                alone.storage().useProbe(() -> alone.storage().reserveBytes());
                await(() -> alone.recaptures() == 1 && !image(stopped.root()).equals(installedImage),
                        "the isolated voter replaces the installed image");
                assertEquals(stopped.base(), alone.publishedBase().orElseThrow().getIndex(), "at the same position");
                assertFalse(InstallRecord.read(stopped.root()).isEmpty(), "the log has not passed the base");
            }
            isolated.set(-1);
            try (var restarted = RatisPointNode.recover(stopped.root(), stopped.id(), cluster.group(),
                    cluster.incarnation(), (t, i, c) -> {}, this::allowed, PointInstallRestartIT::installing)) {
                assertEquals(stopped.base(), restarted.restoredFrom().orElseThrow().getIndex(),
                        "restart accepts the replaced image at the recorded position");
                write(cluster, stopped.leader(), 400, 20);
                long later = cluster.nodes().get(stopped.leader()).logProgress().committed();
                awaitApplied(restarted, later);
                awaitApplied(cluster.nodes().get(stopped.other()), later);
            }
            lagged = stopped.lagging();
            healthy = stopped.other();
        }
        var expected = dump(newestGeneration(directory.resolve("point-" + healthy)));
        var actual = dump(newestGeneration(directory.resolve("point-" + lagged)));
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
    }

    /** The one image under a voter's checkpoint root, or nothing while it is being replaced. */
    private static String image(Path voterRoot) throws IOException {
        try (Stream<Path> images = Files.list(voterRoot.resolve("checkpoints").resolve(CheckpointPublisher.IMAGES))) {
            var names = images.map(path -> path.getFileName().toString()).toList();
            return names.size() == 1 ? names.getFirst() : "";
        }
    }

    /**
     * Runs restart verification directly on the stopped follower's real log, with the base and record varied. Only
     * reads: the follower is closed and nothing is deleted.
     */
    private static void checkVerificationRules(PointFaultCluster cluster, Stopped stopped) throws Exception {
        Path raft = stopped.root().resolve("raft");
        var base = InstallRecord.read(stopped.root()).getFirst();
        var state = new java.util.Properties();
        try (var reader = Files.newBufferedReader(logDirectory(stopped.root()).resolve("raft-meta"))) {
            state.load(reader);
        }
        long hardTerm = Long.parseLong(state.getProperty("term"));
        var witnesses = new java.util.ArrayList<>(PointRecoveryWitness.load(stopped.root(), cluster.incarnation()));
        var size = SizeInBytes.valueOf("4MB");

        var accepted = RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size,
                with(witnesses, base), base, List.of(base));
        assertTrue(!accepted.coveredSegments().isEmpty(), "the retained segments below the base are covered");
        var earlier = new PointRecoveryWitness.Position(base.term(), base.index() - 50);
        RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(), size, with(witnesses, base), base,
                List.of(earlier, base));

        var differentRecord = new PointRecoveryWitness.Position(base.term(), base.index() - 1);
        assertThrows(IOException.class, () -> RatisLogRecovery.verify(raft, cluster.group(), cluster.incarnation(),
                size, with(witnesses, base), base, List.of(differentRecord)),
                "a record for another position explains nothing");

        var aboveHardTerm = new PointRecoveryWitness.Position(hardTerm + 1, base.index());
        var termFailure = assertThrows(IOException.class, () -> RatisLogRecovery.verify(raft, cluster.group(),
                cluster.incarnation(), size, with(witnesses, aboveHardTerm), aboveHardTerm, List.of(aboveHardTerm)));
        assertTrue(termFailure.getMessage().contains("above the persisted Raft term"), termFailure.getMessage());

        var beyond = new PointRecoveryWitness.Position(base.term(), base.index() + 1);
        var witnessFailure = assertThrows(IOException.class, () -> RatisLogRecovery.verify(raft, cluster.group(),
                cluster.incarnation(), size, with(with(witnesses, base), beyond), base, List.of(base)));
        assertTrue(witnessFailure.getMessage().contains("missing a durably applied point position"),
                witnessFailure.getMessage());
    }

    private static List<PointRecoveryWitness.Position> with(List<PointRecoveryWitness.Position> witnesses,
            PointRecoveryWitness.Position extra) {
        var all = new java.util.ArrayList<>(witnesses);
        all.add(extra);
        return all;
    }

    private record Stopped(int leader, int lagging, int other, Path root, RaftPeerId id, long base, long logEnd) {}

    private void stopAndRestart(FollowerInstall.Step step, boolean entriesBehind) throws Exception {
        int lagging;
        int other;
        try (var cluster = start()) {
            var stopped = stopDuringInstall(cluster, step, entriesBehind);
            lagging = stopped.lagging();
            other = stopped.other();
            System.out.printf("Stopped at %s: installed base %d, retained log ends at %d%n", step, stopped.base(),
                    stopped.logEnd());
            if (entriesBehind) {
                assertTrue(stopped.logEnd() > stopped.base(), "the log holds entries behind the published base");
            } else {
                assertTrue(stopped.logEnd() < stopped.base(), "the published base lies beyond the retained log");
            }
            try (var restarted = RatisPointNode.recover(stopped.root(), stopped.id(), cluster.group(),
                    cluster.incarnation(), (t, i, c) -> {}, this::allowed, PointInstallRestartIT::installing)) {
                assertEquals(stopped.base(), restarted.restoredFrom().orElseThrow().getIndex(),
                        "restart uses the installed base");
                // The segments below the base are gone; Ratis would otherwise keep an open one and never append to it.
                assertTrue(segmentStarts(stopped.root()).allMatch(start -> start > stopped.base()),
                        "no retained segment below the installed base");
                long committed = cluster.nodes().get(stopped.leader()).logProgress().committed();
                awaitApplied(restarted, committed);
                write(cluster, stopped.leader(), 400, 20);
                long later = cluster.nodes().get(stopped.leader()).logProgress().committed();
                awaitApplied(restarted, later);
                awaitApplied(cluster.nodes().get(other), later);
            }
        }
        var expected = dump(newestGeneration(directory.resolve("point-" + other)));
        var actual = dump(newestGeneration(directory.resolve("point-" + lagging)));
        for (String family : List.of("values", "outcomes", "expiry")) {
            assertEquals(expected.get(family), actual.get(family), "column family " + family);
        }
        String key = PointStoreInspection.hex("point-state");
        assertEquals(withoutPosition(expected.get("default").get(key)), withoutPosition(actual.get("default").get(key)),
                "watermark and retry counter");
        assertTrue(!expected.get("outcomes").isEmpty());
    }

    /**
     * Lags a follower past a purge, lets it install up to {@code step}, holds it there and closes it. Once its base
     * is published it gets no AppendEntries: the leader can have an entry behind the base, and Ratis would append it as soon as it
     * has consumed the answer (M1-26). With {@code entriesBehind}, it gets such entries on purpose before it closes.
     */
    private Stopped stopDuringInstall(PointFaultCluster cluster, FollowerInstall.Step step, boolean entriesBehind)
            throws Exception {
        int leader = cluster.awaitLeader();
        int lagging = (leader + 1) % PointFaultCluster.VOTERS;
        int other = (leader + 2) % PointFaultCluster.VOTERS;
        var follower = cluster.nodes().get(lagging);
        write(cluster, leader, 1, 5);
        awaitApplied(follower, cluster.nodes().get(leader).logProgress().committed());
        isolated.set(lagging);
        long followerFlushed = follower.logProgress().flushed();
        write(cluster, leader, 6, 300);
        awaitApplied(cluster.nodes().get(other), cluster.nodes().get(leader).logProgress().committed());
        cluster.nodes().get(leader).takeCheckpoint(30).orElseThrow();
        cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
        await(() -> lowestSegmentStart(cluster.voterRoot(leader)) > followerFlushed + 1,
                "the leader purges past the isolated follower");
        var reached = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        follower.onInstallStep(at -> {
            if (at == FollowerInstall.Step.PUBLISHED) {
                withoutAppends.set(lagging);
            }
            if (at == step) {
                reached.countDown();
                release.await();
            }
        });
        try {
            isolated.set(-1);
            assertTrue(reached.await(90, TimeUnit.SECONDS), "the install reached " + step);
            var root = cluster.voterRoot(lagging);
            long base = InstallRecord.read(root).getFirst().index();
            if (entriesBehind) {
                withoutAppends.set(-1);
                write(cluster, leader, 306, 5);
                await(() -> lastRetainedIndex(root) > base, "the follower appends behind the base");
            }
            var close = new FutureTask<Void>(() -> {
                follower.close();
                return null;
            });
            Thread.startVirtualThread(close);
            if (step == FollowerInstall.Step.RELOADING) {
                // Ratis joins its updater without interrupting it. Hold it at the cut until the node starts closing.
                await(follower::orderlyCloseStarted, "the follower starts orderly close");
                release.countDown();
            }
            // At PUBLISHED, orderly close interrupts the install worker before it can answer Ratis.
            close.get(90, TimeUnit.SECONDS);
            return new Stopped(leader, lagging, other, root, cluster.peerId(lagging), base, lastRetainedIndex(root));
        } finally {
            release.countDown();
            withoutAppends.set(-1);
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
        var filter = new RatisPointNode.PeerMessageFilter() {
            @Override
            public boolean test(RaftPeerId sender, RaftPeerId receiver) {
                return allowed(sender, receiver);
            }

            @Override
            public boolean allowAppend(RaftPeerId sender, RaftPeerId receiver) {
                return allowed(sender, receiver)
                        && !receiver.equals(RaftPeerId.valueOf("point-" + withoutAppends.get()));
            }
        };
        return PointFaultCluster.start(directory, hooks, filter, PointInstallRestartIT::installing);
    }

    private static void installing(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        // Several voters share this JVM: a fail stop fences instead of ending the test run.
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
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
        try {
            await(() -> node.logProgress().applied() >= index, "a voter applies index " + index);
        } catch (AssertionError timeout) {
            var cause = node.installFailure();
            var detail = new AssertionError(timeout.getMessage() + ", progress " + node.logProgress()
                    + ", last install failure " + cause.map(Throwable::toString).orElse("none"));
            cause.ifPresent(detail::initCause);
            throw detail;
        }
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .mapToLong(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).min().orElseThrow();
        }
    }

    private static java.util.stream.LongStream segmentStarts(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            long[] starts = files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .mapToLong(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).toArray();
            return java.util.Arrays.stream(starts);
        }
    }

    /**
     * The highest closed segment end, or for an open segment its start (a lower bound that is enough here: the
     * follower's open segment holds only the few entries it had before it was isolated). -1 without segments.
     */
    private static long lastRetainedIndex(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .mapToLong(m -> m.group(3) != null ? Long.parseLong(m.group(3))
                            : Long.parseLong(m.group(1))).max().orElse(-1);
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
}
