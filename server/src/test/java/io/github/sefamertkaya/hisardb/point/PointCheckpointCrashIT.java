package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Kills one voter's JVM while it publishes a checkpoint and while Ratis purges the prefix that the checkpoint
 * covers, then restarts it and compares it with the voters that kept running.
 *
 * <p>A SIGKILL ends the process but not the operating system, so the page cache survives. These tests therefore do
 * not show what a power loss at the same point would leave on disk; {@link PointCheckpointDiskFaultIT} does.
 */
class PointCheckpointCrashIT {
    private static final int VICTIM = 0;
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");
    private static final HexFormat HEX = HexFormat.of();

    @TempDir
    Path directory;

    private final Map<Integer, Integer> lastValue = new TreeMap<>();
    private int next = 1;
    private int inspections;

    /** Where the voters live. Here a kill leaves the page cache; the disk fault subclass cuts the power instead. */
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.normal(directory);
    }

    @ParameterizedTest
    @EnumSource(CheckpointPublisher.Cut.class)
    @Timeout(300)
    void aVoterKilledAtAPublicationCutRestartsFromTheBaseThePointerNames(CheckpointPublisher.Cut cut)
            throws Exception {
        try (var cluster = new Processes(directory, disks(directory, VICTIM + 1))) {
            cluster.startVoters(new PointVoterProcess.Options(cut, true));
            write(cluster, awaitLeader(cluster, -1), 60);
            awaitCaughtUp(cluster, -1);
            var victim = cluster.voter(VICTIM);
            victim.requestCheckpoint();
            long first = checkpointIndex(victim.awaitCheckpointResult());
            await(() -> lowestSegmentStart(cluster.voterPath(VICTIM)) > 0, "the first base purges the prefix");
            write(cluster, awaitLeader(cluster, -1), 30);
            awaitCaughtUp(cluster, -1);
            long appliedBefore = victim.sampleProgress().applied();

            victim.armPublisherCut();
            victim.requestCheckpoint();
            victim.awaitPublisherCut();
            long appliedAtCut = victim.sampleProgress().applied();
            // Ratis purges only from the value takeSnapshot returns, and the hook holds that call, so this checks the
            // purge boundary stays at the first base while the second publication is in flight. It cannot show
            // fsync ordering, because SIGKILL keeps the page cache.
            Thread.sleep(500);
            assertTrue(lowestSegmentStart(cluster.voterPath(VICTIM)) <= first + 1,
                    "the purge boundary stays at the first base while the second publication is held at " + cut);
            victim.kill();
            cluster.disks.afterKill(VICTIM);

            long expectedBase;
            var pointer = pointerOf(cluster, VICTIM);
            assertTrue(pointer.isPresent(), "the pointer survives a kill at " + cut);
            boolean renameLost = cut == CheckpointPublisher.Cut.POINTER_SWITCHED && cluster.disks.cutsPower()
                    && pointer.get().index() == first;
            if (renameLost) {
                // The switch is a rename that only the directory sync makes durable, so a power loss may undo it.
                expectedBase = first;
            } else if (cut.ordinal() >= CheckpointPublisher.Cut.POINTER_SWITCHED.ordinal()) {
                expectedBase = pointer.get().index();
                assertTrue(expectedBase >= appliedBefore && expectedBase <= appliedAtCut,
                        "the switched pointer names the checkpoint that was in flight: " + expectedBase);
                assertTrue(expectedBase > first);
            } else {
                expectedBase = first;
                assertEquals(first, pointer.get().index(), "an unswitched pointer still names the first base");
            }
            recoverAndConverge(cluster, expectedBase);
            System.out.printf("Verified %s at %s: first base %d, in-flight base %d, restarted from %d%n",
                    cluster.disks.cutsPower() ? "power loss" : "kill", cut, first, appliedAtCut, expectedBase);
        }
    }

    /**
     * Every cut of a background publication: the local ones before the publisher's (during the capture, once the stage is
     * captured, and while hashing), then the publisher's own.
     */
    static Stream<String> backgroundCuts() {
        return Stream.concat(Stream.of(LocalCheckpoints.Cut.values()).map(Enum::name),
                Stream.of(CheckpointPublisher.Cut.values()).map(Enum::name));
    }

    /**
     * ADR 0009 acceptance test 3, required by the maintainer: a voter killed at every cut of a background publication
     * while apply keeps running and writes keep arriving restarts from the old or the new base with a contiguous log
     * after it. While the publication is held, the victim applies the new writes and Ratis purges nothing past the
     * first base.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("backgroundCuts")
    @Timeout(300)
    void aVoterKilledAtABackgroundPublicationCutWhileWritesContinueRestartsFromADurableBase(String cut)
            throws Exception {
        boolean local = Stream.of(LocalCheckpoints.Cut.values()).anyMatch(c -> c.name().equals(cut));
        try (var cluster = new Processes(directory, disks(directory, VICTIM + 1))) {
            cluster.startVoters(new PointVoterProcess.Options(null, true));
            write(cluster, awaitLeader(cluster, -1), 60);
            awaitCaughtUp(cluster, -1);
            var victim = cluster.voter(VICTIM);
            victim.requestCheckpoint();
            long first = checkpointIndex(victim.awaitCheckpointResult());
            await(() -> lowestSegmentStart(cluster.voterPath(VICTIM)) > 0, "the first base purges the prefix");
            write(cluster, awaitLeader(cluster, -1), 30);
            awaitCaughtUp(cluster, -1);
            long appliedBefore = victim.sampleProgress().applied();

            if (local) {
                victim.armLocalCut(LocalCheckpoints.Cut.valueOf(cut));
            } else {
                victim.armPublisherCut(CheckpointPublisher.Cut.valueOf(cut));
            }
            victim.requestCheckpoint();
            assertEquals(cut, victim.awaitCutName());
            long appliedAtCut = victim.sampleProgress().applied();
            // Apply is off the publication: the victim keeps applying new writes while its publication is held.
            write(cluster, awaitLeader(cluster, -1), 40);
            awaitCaughtUp(cluster, -1);
            assertTrue(victim.sampleProgress().applied() > appliedAtCut, "the victim applies during the publication");
            assertTrue(lowestSegmentStart(cluster.voterPath(VICTIM)) <= first + 1,
                    "the purge boundary stays at the first base while the publication is held at " + cut);
            victim.kill();
            cluster.disks.afterKill(VICTIM);

            long expectedBase;
            var pointer = pointerOf(cluster, VICTIM);
            assertTrue(pointer.isPresent(), "the pointer survives a kill at " + cut);
            boolean switched = !local && CheckpointPublisher.Cut.valueOf(cut).ordinal()
                    >= CheckpointPublisher.Cut.POINTER_SWITCHED.ordinal();
            boolean renameLost = switched && cut.equals(CheckpointPublisher.Cut.POINTER_SWITCHED.name())
                    && cluster.disks.cutsPower() && pointer.get().index() == first;
            if (switched && !renameLost) {
                expectedBase = pointer.get().index();
                assertTrue(expectedBase >= appliedBefore && expectedBase <= appliedAtCut,
                        "the switched pointer names the checkpoint that was in flight: " + expectedBase);
                assertTrue(expectedBase > first);
            } else {
                expectedBase = first;
                assertEquals(first, pointer.get().index(), "an unswitched pointer still names the first base");
            }
            recoverAndConverge(cluster, expectedBase);
            System.out.printf("Verified %s at background cut %s: first base %d, in-flight base %d, restarted from %d%n",
                    cluster.disks.cutsPower() ? "power loss" : "kill", cut, first, appliedAtCut, expectedBase);
        }
    }

    @RepeatedTest(3)
    @Timeout(300)
    void aVoterKilledWhileTheLogPrefixIsPurgedRestartsFromItsBase() throws Exception {
        try (var cluster = new Processes(directory, disks(directory, VICTIM + 1))) {
            cluster.startVoters(new PointVoterProcess.Options(null, true));
            write(cluster, awaitLeader(cluster, -1), 800);
            awaitCaughtUp(cluster, -1);
            var victim = cluster.voter(VICTIM);
            Path voterRoot = cluster.voterPath(VICTIM);
            long segmentsBefore = segmentStarts(voterRoot).size();
            victim.requestCheckpoint();
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (segmentCountOrMax(voterRoot) >= segmentsBefore) {
                if (System.nanoTime() > deadline) {
                    fail("The first purge never started");
                }
                Thread.sleep(0, 200_000);
            }
            // The first file is gone: the pointer that justified the purge must already be visible.
            assertTrue(Files.exists(voterRoot.resolve("checkpoints").resolve(CheckpointPublisher.POINTER)),
                    "the pointer is durable before the first purged file disappears");
            victim.kill();
            cluster.disks.afterKill(VICTIM);
            var remaining = segmentStarts(voterRoot);
            assertContiguous(voterRoot);
            var pointer = pointerOf(cluster, VICTIM);
            assertTrue(pointer.isPresent(), "the pointer names a base after the kill");
            long base = pointer.get().index();
            assertTrue(remaining.getFirst() <= base + 1, "the retained log still reaches the base: " + remaining);
            // The kill lands inside the purge only sometimes. The assertions hold for every state, partial or not.
            System.out.printf("Killed at the first purge: %d segments before, %d after the kill (%s), base %d%n",
                    segmentsBefore, remaining.size(),
                    // The loop above saw a file deleted before the kill, so a full count means the cut undid it.
                    remaining.size() >= segmentsBefore ? "no deletion survived"
                            : remaining.size() > 1 ? "partial purge" : "purge complete",
                    base);
            recoverAndConverge(cluster, base);
        }
    }

    /**
     * M1-06: setup writes survive a leader change. A write sent to a follower, which answers UNAVAILABLE, and writes
     * sent to a killed leader, which answers nothing or UNKNOWN, are retried on the new leader with the same mutation
     * ID. Every acknowledged value is the one the new leader reads.
     */
    @Test
    @Timeout(180)
    void setupWritesRetargetToTheNewLeaderAfterTheLeaderIsKilled() throws Exception {
        // The subject is the client, not the disk: the disk fault subclass runs it on the normal disks too.
        try (var cluster = new Processes(directory, VoterDisks.normal(directory))) {
            cluster.startVoters(PointVoterProcess.Options.NONE);
            int leader = awaitLeader(cluster, -1);
            write(cluster, (leader + 1) % cluster.size(), 5);
            write(cluster, leader, 10);
            cluster.voter(leader).kill();
            cluster.disks.afterKill(leader);
            write(cluster, leader, 20);
            int next = awaitLeader(cluster, leader);
            assertTrue(next != leader, "a new leader serves");
            var stub = cluster.voter(next).stub();
            lastValue.forEach((key, value) -> assertEquals(valueBytes(value),
                    stub.withDeadlineAfter(20, TimeUnit.SECONDS).get(get(ByteString.copyFromUtf8("key-" + key)))
                            .getValue(), "key-" + key));
            assertEquals(6, lastValue.size());
        }
    }

    /** Restarts the victim after its kill and compares it with the voters that kept running. */
    private void recoverAndConverge(Processes cluster, long expectedBase) throws Exception {
        write(cluster, awaitLeader(cluster, VICTIM), 10);
        awaitCaughtUp(cluster, VICTIM);
        long barrier = cluster.voter(awaitLeader(cluster, VICTIM)).sampleProgress().committed();
        var restarted = cluster.recover(VICTIM);
        assertEquals(expectedBase, restarted.restoredFrom().orElseThrow(),
                "the voter restarts from the base its pointer names");
        awaitApplied(restarted, barrier);
        // The restart itself must have removed the orphans of the interrupted publication, before any new publish.
        assertRootHoldsOnly(cluster, VICTIM, expectedBase);
        write(cluster, awaitLeader(cluster, -1), 5);
        awaitCaughtUp(cluster, -1);
        restarted.requestCheckpoint();
        long again = checkpointIndex(restarted.awaitCheckpointResult());
        assertTrue(again >= barrier, "the restarted voter publishes a newer base: " + again);
        for (int slot = 0; slot < cluster.size(); slot++) {
            cluster.voter(slot).stopGracefully();
        }

        Path victimRoot = cluster.voterPath(VICTIM);
        try (Stream<Path> entries = Files.list(victimRoot)) {
            var names = entries.map(path -> path.getFileName().toString()).toList();
            assertEquals(1, names.stream().filter(name -> name.startsWith("points-replay-")).count(),
                    "one generation was built by the restart: " + names);
            assertFalse(names.stream().anyMatch(name -> name.startsWith("restore-")), "no staged restore is left");
        }
        var published = pointerOf(cluster, VICTIM).orElseThrow();
        assertEquals(again, published.index());
        try (Stream<Path> images = Files.list(victimRoot.resolve("checkpoints").resolve(CheckpointPublisher.IMAGES))) {
            assertEquals(Set.of(published.imageName()),
                    new TreeSet<>(images.map(path -> path.getFileName().toString()).toList()),
                    "only the published image remains");
        }
        var expected = new TreeMap<String, String>();
        lastValue.forEach((key, value) -> expected.put(HEX.formatHex(("key-" + key).getBytes()),
                HEX.formatHex(valueBytes(value).toByteArray())));
        var restartedState = dump(newestReplay(victimRoot));
        for (int slot = 1; slot < cluster.size(); slot++) {
            assertEquals(restartedState, dump(cluster.voterPath(slot).resolve("points")),
                    "voter " + slot + " and the restarted voter hold the same state");
        }
        assertEquals(expected, restartedState.get("values"), "the restarted voter holds the acknowledged values");
        assertFalse(restartedState.get("outcomes").isEmpty(), "the comparison includes retry state");
        assertTrue(Long.parseLong(restartedState.get("marker").get("retries")) > 0);
    }

    private void assertRootHoldsOnly(Processes cluster, int slot, long baseIndex) throws IOException {
        Path root = cluster.voterPath(slot).resolve("checkpoints");
        var published = pointerOf(cluster, slot).orElseThrow();
        assertEquals(baseIndex, published.index());
        try (Stream<Path> images = Files.list(root.resolve(CheckpointPublisher.IMAGES))) {
            assertEquals(Set.of(published.imageName()),
                    new TreeSet<>(images.map(path -> path.getFileName().toString()).toList()),
                    "restart removed the images of the interrupted publication");
        }
        assertFalse(Files.exists(root.resolve(CheckpointPublisher.POINTER_TMP)), "no staged pointer is left");
        try (Stream<Path> staged = Files.list(root.resolve(CheckpointPublisher.STAGING))) {
            assertEquals(List.of(), staged.toList(), "no stage is left");
        }
    }

    /**
     * Writes {@code count} acknowledged puts through {@code leader} and records them. A put with an unknown outcome is
     * retried on the current leader with the same mutation ID ({@link SetupWrites}).
     */
    private void write(Processes cluster, int leader, int count) {
        for (int i = 0; i < count; i++) {
            int value = next++;
            int key = value % 6;
            var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + key))
                    .setValue(valueBytes(value)).setClusterIncarnation(cluster.incarnation)
                    .setMutationId(uuidV7(NOW, value)).build();
            leader = SetupWrites.put(cluster::voter, leader, () -> awaitLeader(cluster, -1), request);
            lastValue.put(key, value);
        }
    }

    private static ByteString valueBytes(int value) {
        byte[] bytes = new byte[512];
        java.util.Arrays.fill(bytes, (byte) value);
        return ByteString.copyFrom(bytes);
    }

    private static long checkpointIndex(String result) {
        assertTrue(result.startsWith("OK "), "the checkpoint was published: " + result);
        return Long.parseLong(result.substring(3));
    }

    private static int awaitLeader(Processes cluster, int excluded) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot == excluded) {
                    continue;
                }
                if (cluster.voter(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("No eligible voter answered a committed read");
    }

    private static void awaitCaughtUp(Processes cluster, int excluded) throws Exception {
        long committed = cluster.voter(awaitLeader(cluster, excluded)).sampleProgress().committed();
        try {
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != excluded) {
                    awaitApplied(cluster.voter(slot), committed);
                }
            }
        } catch (AssertionError stalled) {
            System.out.println(PointVoterProcess.describeAll("caught-up", cluster.size(), cluster::voter));
            throw stalled;
        }
    }

    private static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        long applied;
        do {
            applied = voter.progress().applied();
            if (applied >= index) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(25);
        } while (System.nanoTime() < deadline);
        fail("A voter applied " + applied + " and never reached " + index + "\n" + voter.describeFailure());
    }

    /** The base a dead voter's pointer names, read from a copy so that the inspection leaves the original alone. */
    private Optional<CheckpointPublisher.Published> pointerOf(Processes cluster, int slot) throws IOException {
        Path copy = directory.resolve("inspection-" + inspections++);
        copyTree(cluster.voterPath(slot).resolve("checkpoints"), copy);
        try (var publisher = LocalCheckpoints.openPublisher(copy, cluster.group, cluster.incarnation)) {
            return publisher.current();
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

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        return segmentStarts(voterRoot).getFirst();
    }

    /** Tolerant of a purge that is deleting files while the directory is listed. */
    private static long segmentCountOrMax(Path voterRoot) {
        try {
            return segmentStarts(voterRoot).size();
        } catch (IOException | NoSuchElementException | java.io.UncheckedIOException racing) {
            return Long.MAX_VALUE;
        }
    }

    private static List<Long> segmentStarts(Path voterRoot) throws IOException {
        Path current;
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            current = groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
        try (Stream<Path> files = Files.list(current)) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .map(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).sorted().toList();
        }
    }

    /**
     * Ratis 3.2.1 unlinks purged segments oldest first (javap of {@code SegmentedRaftLogWorker$PurgeLog} and
     * {@code LogSegmentList.purge}), so a kill must leave one unbroken run that ends at the open segment. Unlinks
     * without a directory sync are not power-loss safe, which a SIGKILL cannot show.
     */
    private static void assertContiguous(Path voterRoot) throws IOException {
        Path current;
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            current = groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
        var closed = Pattern.compile("log_(\\d+)-(\\d+)");
        var open = Pattern.compile("log_inprogress_(\\d+)");
        var ranges = new TreeMap<Long, Long>();
        long openStart = -1;
        try (Stream<Path> files = Files.list(current)) {
            for (Path file : (Iterable<Path>) files::iterator) {
                Matcher matcher = closed.matcher(file.getFileName().toString());
                if (matcher.matches()) {
                    ranges.put(Long.parseLong(matcher.group(1)), Long.parseLong(matcher.group(2)));
                }
                Matcher inProgress = open.matcher(file.getFileName().toString());
                if (inProgress.matches()) {
                    openStart = Long.parseLong(inProgress.group(1));
                }
            }
        }
        long expectedStart = -1;
        for (var range : ranges.entrySet()) {
            assertTrue(expectedStart < 0 || range.getKey() == expectedStart,
                    "a gap in the retained closed segments " + ranges);
            expectedStart = range.getValue() + 1;
        }
        assertTrue(openStart < 0 || expectedStart < 0 || openStart == expectedStart,
                "a gap before the open segment " + openStart + " after " + ranges);
    }

    private static Path newestReplay(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            return entries.filter(path -> path.getFileName().toString().startsWith("points-replay-")).findFirst()
                    .orElseThrow();
        }
    }

    private static Map<String, Map<String, String>> dump(Path store) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(store, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HEX.formatHex(iterator.key()), HEX.formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                if (names[i].equals("default")) {
                    // Term and index differ by voter, because each applied its own metadata entries. The admission
                    // watermark and the retry counter are functions of the applied mutations alone.
                    var marker = marker(entries.get(PointStoreInspection.hex("point-state")));
                    result.put("marker", new TreeMap<>(Map.of("watermark", Long.toString(marker[3]),
                            "retries", Long.toString(marker[4]))));
                } else {
                    result.put(names[i], entries);
                }
            }
        });
        return result;
    }

    /** Decodes {format, term, index, watermark, count} from a hex-encoded point-state marker. */
    private static long[] marker(String hex) {
        var in = java.nio.ByteBuffer.wrap(HEX.parseHex(hex));
        int format = in.getInt();
        in.position(in.position() + PointCommand.IDENTITY_BYTES);
        return new long[] {format, in.getLong(), in.getLong(), in.getLong(), in.getInt()};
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
            Thread.sleep(10);
        }
        fail("Timed out waiting: " + description);
    }

    private static final class Processes implements AutoCloseable {
        private final Path directory;
        private final VoterDisks disks;
        private final ByteString incarnation = PointFaultCluster.newIncarnation();
        private final List<RaftPeer> peers;
        private final RaftGroup group;
        private final List<PointVoterProcess> voters = new ArrayList<>();
        private final List<PointVoterProcess> everStarted = new ArrayList<>();

        Processes(Path directory, VoterDisks disks) throws IOException {
            this.directory = directory;
            this.disks = disks;
            this.peers = PointFaultCluster.newPeers();
            this.group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        }

        int size() {
            return peers.size();
        }

        /**
         * Slot {@link #VICTIM} gets {@code victimOptions}. The other voters use the small segments, and the victim
         * alone checkpoints, so only it purges. A restarted voter runs with Ratis defaults, not this profile.
         */
        void startVoters(PointVoterProcess.Options victimOptions) throws Exception {
            for (int slot = 0; slot < peers.size(); slot++) {
                var options = slot == VICTIM ? victimOptions : new PointVoterProcess.Options(null, true);
                var voter = PointVoterProcess.start(voterPath(slot), directory.resolve("control-" + slot),
                        peers.get(slot).getId(), group, incarnation, false, PointVoterProcess.Cut.NONE,
                        ByteString.EMPTY, options);
                voters.add(voter);
                everStarted.add(voter);
            }
            for (var voter : voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
        }

        PointVoterProcess voter(int slot) {
            return voters.get(slot);
        }

        PointVoterProcess recover(int slot) throws Exception {
            var restarted = PointVoterProcess.start(voterPath(slot), directory.resolve("recovery-" + slot),
                    peers.get(slot).getId(), group, incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY,
                    PointVoterProcess.Options.NONE);
            voters.set(slot, restarted);
            everStarted.add(restarted);
            restarted.awaitReady();
            return restarted;
        }

        Path voterPath(int slot) {
            return disks.parent(slot).resolve(peers.get(slot).getId().toString());
        }

        @Override
        public void close() throws IOException {
            IOException failure = null;
            for (var voter : everStarted.reversed()) {
                try {
                    voter.close();
                } catch (IOException closeFailed) {
                    if (failure == null) {
                        failure = closeFailed;
                    } else {
                        failure.addSuppressed(closeFailed);
                    }
                }
            }
            try {
                disks.close();
            } catch (IOException closeFailed) {
                if (failure == null) {
                    failure = closeFailed;
                } else {
                    failure.addSuppressed(closeFailed);
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
