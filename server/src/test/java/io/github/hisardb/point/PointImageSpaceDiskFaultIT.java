package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M1-11a: the space rules of ADR 0006 once the checkpoint image limit is gone (ADR 0003 decision 10, amended
 * December 14, 2026), on a real filesystem. One voter keeps its whole directory, Raft log included, on a 1 GiB ext4
 * device ({@link DiskFaultDevice}), like a voter with one volume; the other two use the normal disk. Values are
 * random 1 MiB blobs, so RocksDB cannot compress them away.
 *
 * <p>Nothing but the space levels asks for a checkpoint here: Ratis takes one only after 400000 entries. Below
 * Normal, the voter asks for one every second, and the purge that follows frees the log.
 *
 * <p>A watcher samples the device every 20 ms. A drop shorter than that can escape it, so the measured peaks are
 * lower bounds.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointImageSpaceDiskFaultIT {
    private static final long MIB = 1L << 20;
    private static final int DEVICE_MEGABYTES = 1024;
    private static final long RESERVE = 128 * MIB;
    private static final long HEADROOM = 256 * MIB;
    private static final int VALUE_BYTES = PointCommand.MAX_VALUE_BYTES - 1024;
    /** Overwrites of twice the device, on keys that hold 32 MiB. Without a purge the log alone would not fit. */
    private static final int OVERWRITES = 2 * DEVICE_MEGABYTES;
    private static final int HOT_KEYS = 32;
    private static final Duration ADMISSION_WAIT = Duration.ofSeconds(60);
    /** These voters outlive the child watchdog's default of 180 seconds. */
    private static final java.util.List<String> LONG_LIVED =
            java.util.List.of("-D" + PointVoterProcess.WATCHDOG_PROPERTY + "=1500");

    @TempDir
    Path directory;
    private ByteString incarnation;
    private DiskFaultCluster cluster;
    private int mutation = 1;
    private int unknownOutcomes;
    /** The voter every request goes to, the term it last led in, since when, and how often it had to lead again. */
    private int leading;
    private long leadingTerm = -1;
    private long leadingSince;
    private int leaderChanges;
    // The usable space the watch had seen when the leader first rejected a Put for space: Low, not Critical, if it
    // is at least R. A read cannot tell them apart, since Critical serves reads too.
    private SpaceWatch rejectionWatch;
    private long minAtFirstRejection = -1;

    /**
     * The voters' console tails, which the CI log keeps, and their whole consoles under {@code target/child-consoles},
     * which CI uploads (M1-24): their processes write nothing else that survives the run.
     */
    @AfterEach
    void printConsoles(org.junit.jupiter.api.TestInfo test) {
        if (cluster == null) {
            return;
        }
        String name = test.getTestMethod().map(java.lang.reflect.Method::getName).orElse("space");
        for (int slot = 0; slot < cluster.size(); slot++) {
            System.out.println("Voter " + slot + ": kept=" + cluster.voter(slot).keepConsole(name + "-voter" + slot)
                    + " " + cluster.voter(slot).describe());
        }
    }

    /**
     * Keeps what holds the small device's space for CI (M1-24): every file with its size and hard-link count, and
     * RocksDB's own logs, which record its flushes, compactions and background errors. It runs before the cluster
     * closes and takes the device away.
     */
    private static void keepStorage(String label, Path root) {
        Path kept = Path.of(System.getProperty("basedir", ".")).resolve("target").resolve("child-consoles");
        var listing = new StringBuilder();
        try (Stream<Path> files = Files.walk(root)) {
            Files.createDirectories(kept);
            listing.append("usable ").append(usable(root)).append('\n');
            for (Path file : (Iterable<Path>) files.filter(Files::isRegularFile).sorted()::iterator) {
                try {
                    listing.append(Files.size(file)).append(' ').append(Files.getAttribute(file, "unix:nlink"))
                            .append(' ').append(root.relativize(file)).append('\n');
                    if (file.getFileName().toString().startsWith("LOG")) {
                        Files.copy(file, kept.resolve(label + "-rocksdb-"
                                + root.relativize(file).toString().replaceAll("[^A-Za-z0-9._-]", "_") + ".log"),
                                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                    }
                } catch (IOException | UnsupportedOperationException gone) {
                    listing.append("? ").append(root.relativize(file)).append(": ").append(gone).append('\n');
                }
            }
            Files.writeString(kept.resolve(label + "-files.txt"), listing);
        } catch (IOException | UncheckedIOException failed) {
            System.out.println("Could not keep the storage of " + root + ": " + failed);
        }
    }

    private static PointVoterProcess.Options options() {
        // Segments that hold several 1 MiB entries, as outside tests; the purging profile's 16 KB segments would not.
        return PointVoterProcess.Options.INSTALLING
                .with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, "8MB")
                .with(RaftServerConfigKeys.Log.PREALLOCATED_SIZE_KEY, "4MB")
                .with(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY, "8MB")
                .with(RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY, "4MB")
                .with(RatisPointNode.STORAGE_RESERVE_KEY, RESERVE)
                .with(RatisPointNode.STORAGE_HEADROOM_KEY, HEADROOM)
                .with(RatisPointNode.STORAGE_SAMPLE_KEY, 200)
                .with(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 1000);
    }

    /**
     * A leader whose writes would need more than its volume keeps publishing checkpoints and purging: overwrites of
     * twice the volume all commit, its log stays bounded and it never reaches Critical. A store that outgrows the
     * volume reaches Low first, where Puts are rejected and reads served; it may pass through Critical but stays up,
     * and Deletes and the checkpoints that follow bring it back to Normal.
     */
    @Test
    @Timeout(1500)
    void aLeaderKeepsItsLogBoundedAndReachesLowBeforeCritical() throws Throwable {
        int victim = 0;
        try (var cluster = DiskFaultCluster.start(directory, Set.of(victim), slot -> options(), DEVICE_MEGABYTES,
                LONG_LIVED);
                AutoCloseable kept = () -> keepStorage("victim" + victim, cluster.voterPath(victim))) {
            this.cluster = cluster;
            incarnation = cluster.incarnation;
            cluster.lead(victim);
            leading = victim;
            noteTerm();
            Path root = cluster.voterPath(victim);
            System.out.println("Usable on the leader's device: " + usable(root));
            try (var watch = SpaceWatch.start(root)) {
                // Overwrites: the store stays small, the log is what grows.
                rejectionWatch = watch;
                int rejections = 0;
                for (int i = 0; i < OVERWRITES; i++) {
                    rejections += putAdmitted(key("hot-", i % HOT_KEYS), value(i));
                }
                System.out.printf("Overwrites: %d MiB written, %d Put rejections, %d unknown outcomes, %s%n",
                        OVERWRITES, rejections, unknownOutcomes, watch.report());
                if (minAtFirstRejection >= 0) {
                    assertTrue(minAtFirstRejection >= RESERVE,
                            "the first rejection came at Low: " + minAtFirstRejection);
                }
                assertTrue(watch.minUsable() >= RESERVE, "the leader never reached Critical: " + watch.report());
                assertTrue(watch.maxLogBytes() < DEVICE_MEGABYTES * MIB / 2,
                        "the purge kept the log bounded: " + watch.report());
                assertTrue(cluster.voter(victim).isAlive());
            }

            int fresh = 0;
            try (var watch = SpaceWatch.start(root)) {
                // New keys: the store grows until the leader stays Low.
                rejectionWatch = watch;
                minAtFirstRejection = -1;
                while (true) {
                    while (true) {
                        try {
                            putAdmitted(key("fresh-", fresh), value(OVERWRITES + fresh));
                            fresh++;
                        } catch (StatusRuntimeException stillLow) {
                            if (stillLow.getStatus().getCode() == Status.Code.CANCELLED
                                    || stillLow.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) {
                                continue;
                            }
                            assertSpaceLow(stillLow);
                            break;
                        }
                        if (fresh > DEVICE_MEGABYTES) {
                            fail("The leader admitted more new data than its volume holds: " + watch.report());
                        }
                    }
                    System.out.printf("Low after %d new MiB: %s%n", fresh, watch.report());
                    assertTrue(minAtFirstRejection >= RESERVE,
                            "the first rejection came at Low: " + minAtFirstRejection);
                    // Low serves reads. It may pass into Critical while the voter keeps taking checkpoints (new WALs,
                    // compactions behind a held image); Critical rejects every request and keeps the voter up, which
                    // is all ADR 0006 promises below Low.
                    assertEquals(value(OVERWRITES + fresh - 1), get(key("fresh-", fresh - 1)),
                            "Low serves reads");
                    TimeUnit.SECONDS.sleep(10);
                    // Low is a level, not a latch (ADR 0006). A background publication that finishes while the leader
                    // is Low lets it purge the log that publication covers (ADR 0009), which can lift it back to
                    // Normal. The store has then not outgrown the volume yet, so the fill goes on.
                    try {
                        var probe = put(key("fresh-", fresh), value(OVERWRITES + fresh));
                        led(stub -> stub.put(probe));
                    } catch (StatusRuntimeException held) {
                        assertSpaceLow(held);
                        break;
                    }
                    fresh++;
                    System.out.printf("Left Low within 10 s, %d MiB usable: %s%n", usable(root) / MIB,
                            watch.report());
                }
                rejectionWatch = null;
                System.out.printf("Held at Low for 10 s: Critical %s, %s%n",
                        watch.minUsable() < RESERVE ? "reached" : "not reached", watch.report());
                assertTrue(cluster.voter(victim).isAlive(), "the voter stays up below Low");
            }

            try (var watch = SpaceWatch.start(root)) {
                // Deletes are the way back. Their tombstones and the compactions they cause write new table files
                // while the current image still holds the old ones, so the leader may pass through Critical, where it
                // rejects Deletes too; they are retried until served. The voter must stay up throughout.
                int deleteRejections = 0;
                for (int i = 0; i < fresh; i++) {
                    deleteRejections += deleteAdmitted(key("fresh-", i));
                }
                System.out.printf("Deletes: %d rejections, %s%n", deleteRejections, watch.report());
                assertTrue(cluster.voter(victim).isAlive(), "the Deletes did not fill the device");
                // A leader change appends an entry, so the ordinary checkpoint is due and replaces a stale image: then this
                // copy does not show that an idle leader gets the space back by itself (ADR 0009 decision E).
                noteTerm();
                long idleTerm = leadingTerm;
                var probe = put(key("hot-", 0), value(1));
                long until = System.nanoTime() + Duration.ofSeconds(180).toNanos();
                while (true) {
                    try {
                        assertEquals(PutResponse.getDefaultInstance(), led(stub -> stub.put(probe)));
                        break;
                    } catch (StatusRuntimeException rejected) {
                        if (rejected.getStatus().getCode() != Status.Code.CANCELLED
                                && rejected.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) {
                            assertSpaceLow(rejected);
                        }
                        if (System.nanoTime() > until) {
                            fail("The leader never returned to Normal after the Deletes: " + watch.report());
                        }
                        TimeUnit.MILLISECONDS.sleep(500);
                    }
                }
                noteTerm();
                System.out.printf("Normal after the Deletes: %s, %d leader changes, %s%n", watch.report(), leaderChanges,
                        leadingTerm == idleTerm ? "the leader stayed" : "the leader changed during the wait");
                assertTrue(cluster.voter(victim).isAlive(), "the leader stayed up");
                assertEquals(value(1), get(key("hot-", 0)), "the leader serves the value it acknowledged last");
            }
        }
    }

    /**
     * ADR 0009 decision F (M1-27): a leader at Low whose user deletes a quarter of the values, spread over all of them,
     * returns to Normal without another write. RocksDB starts no compaction for so few deletions, so the voter compacts
     * in steps, none of which takes the usable bytes below R. With the default H every step fits near its top. The
     * smaller H leaves little more room than one step needs, so a step that took more than planned would show.
     */
    @ParameterizedTest
    @ValueSource(ints = {1024, 640})
    @Timeout(900)
    void anIdleLeaderCompactsThinlySpreadDeletesAndReturnsToNormal(int headroomMib) throws Throwable {
        int victim = 0;
        long reserve = 256 * MIB;
        long headroom = headroomMib * MIB;
        var options = options().with(RatisPointNode.STORAGE_RESERVE_KEY, reserve)
                .with(RatisPointNode.STORAGE_HEADROOM_KEY, headroom);
        try (var cluster = DiskFaultCluster.start(directory, Set.of(victim), slot -> options, 2 * DEVICE_MEGABYTES,
                LONG_LIVED);
                AutoCloseable kept = () -> keepStorage("compaction-victim" + victim, cluster.voterPath(victim))) {
            this.cluster = cluster;
            incarnation = cluster.incarnation;
            cluster.lead(victim);
            leading = victim;
            noteTerm();
            Path root = cluster.voterPath(victim);
            int filled = 0;
            try (var watch = SpaceWatch.start(root)) {
                while (true) {
                    try {
                        putAdmitted(key("fresh-", filled), value(filled));
                        filled++;
                    } catch (StatusRuntimeException held) {
                        if (held.getStatus().getCode() == Status.Code.CANCELLED
                                || held.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) {
                            continue;
                        }
                        assertSpaceLow(held);
                        break;
                    }
                    assertTrue(filled <= 2 * DEVICE_MEGABYTES, "the leader reaches Low: " + watch.report());
                }
                System.out.printf("Held at Low after %d MiB: %s%n", filled, watch.report());
            }
            assertTrue(cluster.voter(victim).isAlive());
            int steps = compactionSteps(cluster.voter(victim));
            try (var watch = SpaceWatch.start(root)) {
                int deleted = 0;
                for (int i = 0; i < filled; i += 4) {
                    deleteAdmitted(key("fresh-", i));
                    deleted++;
                }
                long started = System.nanoTime();
                System.out.printf("%d of %d values deleted, %d MiB usable%n", deleted, filled, usable(root) / MIB);
                long until = started + Duration.ofSeconds(240).toNanos();
                // Exactly Normal: there the voter stops compacting.
                while (usable(root) < reserve + headroom) {
                    assertTrue(System.nanoTime() < until, "the deleted values give their space back: " + watch.report());
                    TimeUnit.MILLISECONDS.sleep(200);
                }
                System.out.printf("Normal %d s after the Deletes, %d MiB usable: %s%n",
                        TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started), usable(root) / MIB, watch.report());
                assertTrue(watch.minUsable() >= reserve, "no step went below the reserve: " + watch.report());
            }
            // The fill already caused steps at Low, so the count tells whether the Deletes needed one too.
            System.out.printf("Compaction steps before and after the Deletes: %d, %d%n", steps,
                    compactionSteps(cluster.voter(victim)));
            putAdmitted(key("fresh-", 0), value(1));
            for (int i = 0; i < filled; i += 37) {
                if (i % 4 != 0) {
                    assertEquals(value(i), get(key("fresh-", i)), "value " + i);
                }
            }
        }
    }

    private static int compactionSteps(PointVoterProcess voter) throws IOException {
        return voter.console().split("Compacted deleted or overwritten values", -1).length - 1;
    }

    /**
     * Rule 8 of ADR 0006: a follower fetches an image only if its free space minus the image stays at least R. A
     * follower without that room refuses the leader's image, keeps running, and installs once space returns; the
     * install takes about the image, and a later restart over its retained log less than R (rule 7).
     */
    @Test
    @Timeout(900)
    void aFollowerWithoutRoomForTheImageWaitsAndInstallsOnceSpaceReturns() throws Throwable {
        int victim = 1;
        try (var cluster = DiskFaultCluster.start(directory, Set.of(victim), slot -> options(), DEVICE_MEGABYTES,
                LONG_LIVED);
                AutoCloseable kept = () -> keepStorage("victim" + victim, cluster.voterPath(victim))) {
            this.cluster = cluster;
            incarnation = cluster.incarnation;
            int leader = 0;
            int other = 2;
            cluster.lead(leader);
            leading = leader;
            noteTerm();
            for (int i = 0; i < 128; i++) {
                putAdmitted(key("base-", i), value(i));
            }
            cluster.awaitCaughtUp(-1);
            long victimFlushed = cluster.voter(victim).sampleProgress().flushed();

            // Cut the victim off, and let the others write, checkpoint and purge past it.
            cluster.voter(victim).isolateInbound();
            cluster.voter(leader).blockSender(cluster.peers.get(victim).getId());
            cluster.voter(other).blockSender(cluster.peers.get(victim).getId());
            for (int i = 0; i < 64; i++) {
                putAdmitted(key("later-", i), value(1000 + i));
            }
            long committed = cluster.voter(leader).sampleProgress().committed();
            DiskFaultCluster.awaitApplied(cluster.voter(other), committed);
            for (int slot : new int[] {leader, other}) {
                cluster.voter(slot).requestCheckpoint();
                String result = cluster.voter(slot).awaitCheckpointResult(Duration.ofSeconds(120));
                assertTrue(result.startsWith("OK "), "the checkpoint was published: " + result);
            }
            Path leaderRoot = cluster.voterPath(leader);
            await(() -> lowestSegmentStart(leaderRoot) > victimFlushed + 1, "the leader purges past the victim");
            long image = newestImageBytes(leaderRoot);

            // Leave the victim less than the image plus R, though more than R. Its own checkpoint first flushes the
            // memtables and drops their WAL, which would otherwise free space under the ballast. Below Normal the
            // victim keeps asking for checkpoints, so the ballast is topped up until the space settles.
            Path root = cluster.voterPath(victim);
            cluster.voter(victim).requestCheckpoint();
            String own = cluster.voter(victim).awaitCheckpointResult(Duration.ofSeconds(120));
            assertTrue(own.startsWith("OK "), "the victim published its own checkpoint: " + own);
            Path ballast = root.resolve("ballast");
            long target = image + RESERVE - 96 * MIB;
            for (int round = 0; round < 5; round++) {
                fillTo(ballast, root, target);
                TimeUnit.SECONDS.sleep(3);
            }
            System.out.printf("Image %d bytes; the victim has %d usable bytes%n", image, usable(root));
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).healInbound();
            }
            TimeUnit.SECONDS.sleep(20);
            assertTrue(cluster.voter(victim).isAlive(), "the refused fetch is retried, not a fail stop");
            // The child reports no install failure, so the cause, rule 8, shows only as an untouched disk below.
            assertTrue(cluster.voter(victim).progress().applied() < committed,
                    "without room for the image the victim cannot catch up");
            long waited = usable(root);
            System.out.printf("After the refused fetches the victim has %d usable bytes%n", waited);
            assertTrue(waited < image + RESERVE, "the victim still lacked room for the image: " + waited);
            assertTrue(waited >= target - 32 * MIB, "the refused fetch wrote nothing large: " + waited);

            Files.delete(ballast);
            long before = usable(root);
            try (var watch = SpaceWatch.start(root)) {
                DiskFaultCluster.awaitApplied(cluster.voter(victim), committed);
                long peak = before - watch.minUsable();
                System.out.printf("Install: image %d, usable before %d, peak use %d, %s%n", image, before, peak,
                        watch.report());
                // The restore links the fetched files; the slack covers the new generation's WAL and the log.
                assertTrue(peak <= image + 128 * MIB, "the install took about the image: " + peak);
                assertTrue(watch.minUsable() >= RESERVE, "the install left the reserve: " + watch.report());
            }

            // Rule 7 checks for R before the restart builds its generation; rule 9 sizes R to cover the replay of
            // the retained log. The replay writes each entry to the new store's WAL and then to a table file, so it
            // takes about twice the retained log. Nothing bounds the retained log in bytes yet (M1-11b), so the
            // test checks that cost, not R.
            for (int i = 0; i < 64; i++) {
                putAdmitted(key("after-", i), value(2000 + i));
            }
            cluster.awaitCaughtUp(-1);
            cluster.voter(victim).stopGracefully();
            long stopped = usable(root);
            long retained = bytesUnder(root.resolve("raft"));
            try (var watch = SpaceWatch.start(root)) {
                var restarted = cluster.recover(victim);
                DiskFaultCluster.awaitApplied(restarted, cluster.voter(leader).sampleProgress().committed());
                long peak = stopped - watch.minUsable();
                System.out.printf("Restart: retained log %d, usable when stopped %d, peak use %d (R %d), %s%n",
                        retained, stopped, peak, RESERVE, watch.report());
                assertTrue(peak <= 5 * retained / 2 + 32 * MIB,
                        "the restart took about twice the retained log: " + peak + " for " + retained);
            }

            // The victim holds what the others hold.
            cluster.awaitCaughtUp(-1);
            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.voter(slot).stopGracefully();
            }
            var expected = DiskFaultCluster.dump(cluster.voterPath(leader).resolve("points"));
            assertEquals(expected, DiskFaultCluster.dump(cluster.voterPath(other).resolve("points")));
            assertEquals(expected, DiskFaultCluster.dump(newestGeneration(root)), "the victim equals the others");
        }
    }

    @FunctionalInterface
    private interface Call<T> {
        T on(PointServiceGrpc.PointServiceBlockingStub stub);
    }

    /**
     * Sends one request to the voter under test. This test is about that voter's space levels, not about leader
     * stability: on the CI runner a single Raft log flush can take longer than the election timeout (M1-24, M1-07). So
     * when the voter answers {@code UNAVAILABLE} because it lost the leadership, it wins the leadership back and gets
     * the same request again. The same mutation ID makes that safe, whatever became of the first attempt. A voter that
     * still leads in the same term has no such excuse: its {@code UNAVAILABLE} fails the test, except shortly after an
     * election.
     */
    private <T> T led(Call<T> call) throws Exception {
        long until = System.nanoTime() + ADMISSION_WAIT.toNanos();
        while (true) {
            try {
                return call.on(deadline(cluster.voter(leading).stub()));
            } catch (StatusRuntimeException rejected) {
                if (rejected.getStatus().getCode() != Status.Code.UNAVAILABLE || System.nanoTime() > until
                        || !cluster.voter(leading).isAlive()) {
                    throw rejected;
                }
                cluster.leadByRole(leading);
                boolean changed = noteTerm();
                System.out.println(java.time.LocalTime.now() + " Voter " + leading + " answered " + rejected.getStatus()
                        + " and leads term " + leadingTerm + (changed ? " after a leader change" : ""));
                if (!changed && System.nanoTime() - leadingSince > Duration.ofSeconds(10).toNanos()) {
                    throw new AssertionError("The voter was unavailable while it led term " + leadingTerm, rejected);
                }
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    /** Records the term the voter under test leads in. Returns whether it is another one than before. */
    private boolean noteTerm() throws Exception {
        long term = cluster.voter(leading).sampleProgress().term();
        if (term == leadingTerm) {
            return false;
        }
        if (leadingTerm >= 0) {
            leaderChanges++;
        }
        leadingTerm = term;
        leadingSince = System.nanoTime();
        return true;
    }

    private ByteString get(ByteString key) throws Exception {
        return led(stub -> stub.get(PointFaultCluster.get(key))).getValue();
    }

    /** Puts through the leader, waiting while it rejects for space. Returns the number of rejections. */
    private int putAdmitted(ByteString key, ByteString value) throws Exception {
        var request = put(key, value);
        long until = System.nanoTime() + ADMISSION_WAIT.toNanos();
        int rejections = 0;
        while (true) {
            try {
                assertEquals(PutResponse.getDefaultInstance(), led(stub -> stub.put(request)));
                return rejections;
            } catch (StatusRuntimeException rejected) {
                if (rejected.getStatus().getCode() == Status.Code.CANCELLED
                        || rejected.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) {
                    // The deadline passed: the outcome is unknown. The same mutation ID makes the retry safe.
                    unknownOutcomes++;
                    System.out.println("A Put outlived its deadline: " + rejected.getStatus());
                } else {
                    assertSpaceLow(rejected);
                    rejections++;
                    if (rejectionWatch != null && minAtFirstRejection < 0) {
                        minAtFirstRejection = rejectionWatch.minUsable();
                    }
                }
                if (System.nanoTime() > until) {
                    throw rejected;
                }
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
    }

    /** Deletes through the leader, retrying while it rejects for space. Returns the number of rejections. */
    private int deleteAdmitted(ByteString key) throws Exception {
        var request = delete(key);
        long until = System.nanoTime() + Duration.ofSeconds(180).toNanos();
        int rejections = 0;
        while (true) {
            try {
                led(stub -> stub.delete(request));
                return rejections;
            } catch (StatusRuntimeException rejected) {
                if (rejected.getStatus().getCode() == Status.Code.CANCELLED
                        || rejected.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED) {
                    unknownOutcomes++;
                } else {
                    assertSpaceLow(rejected);
                    rejections++;
                }
                if (System.nanoTime() > until) {
                    throw rejected;
                }
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
    }

    private PutRequest put(ByteString key, ByteString value) {
        return PutRequest.newBuilder().setKey(key).setValue(value).setClusterIncarnation(incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 5_000_000 + mutation++)).build();
    }

    private DeleteRequest delete(ByteString key) {
        return DeleteRequest.newBuilder().setKey(key).setClusterIncarnation(incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 5_000_000 + mutation++)).build();
    }

    private static ByteString key(String prefix, int index) {
        return ByteString.copyFromUtf8(prefix + index);
    }

    /** A random value that depends only on {@code seed}. */
    private static ByteString value(int seed) {
        var bytes = new byte[VALUE_BYTES];
        new Random(seed).nextBytes(bytes);
        return ByteString.copyFrom(bytes);
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    private static void assertSpaceLow(org.junit.jupiter.api.function.Executable call) {
        try {
            call.execute();
        } catch (StatusRuntimeException rejected) {
            assertSpaceLow(rejected);
            return;
        } catch (Throwable other) {
            throw new AssertionError("expected a rejection for space", other);
        }
        fail("expected a rejection for space");
    }

    private static void assertSpaceLow(StatusRuntimeException rejected) {
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode(), rejected::toString);
        assertEquals(PointRpcService.STORAGE_SPACE_LOW, rejected.getTrailers().get(PointRpcService.REJECTION_REASON),
                rejected::toString);
    }

    private static long usable(Path root) throws IOException {
        return Files.getFileStore(root).getUsableSpace();
    }

    /** Grows the ballast with synced zeros until the device has at most {@code target} usable bytes. */
    private static void fillTo(Path ballast, Path root, long target) throws IOException {
        var chunk = ByteBuffer.allocateDirect((int) MIB);
        try (var channel = FileChannel.open(ballast, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            while (usable(root) > target) {
                long missing = usable(root) - target;
                for (long written = 0; written < missing; written += MIB) {
                    chunk.clear();
                    while (chunk.hasRemaining()) {
                        channel.write(chunk);
                    }
                }
                channel.force(true);
            }
        }
    }

    /** The data bytes of the newest published image under a voter's checkpoint root. */
    private static long newestImageBytes(Path voterRoot) throws IOException {
        Path images = voterRoot.resolve("checkpoints").resolve(CheckpointPublisher.IMAGES);
        Path newest;
        try (Stream<Path> entries = Files.list(images)) {
            newest = entries.max(Comparator.comparing(PointImageSpaceDiskFaultIT::modified)).orElseThrow();
        }
        return bytesUnder(newest.resolve(CheckpointStage.DATA));
    }

    /** The generation the voter used last: RocksDB keeps writing into its directory until the orderly stop. */
    private static Path newestGeneration(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            return entries.filter(path -> path.getFileName().toString().startsWith("points"))
                    .max(Comparator.comparing(PointImageSpaceDiskFaultIT::modified)).orElseThrow();
        }
    }

    private static java.nio.file.attribute.FileTime modified(Path path) {
        try {
            return Files.getLastModifiedTime(path);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static long bytesUnder(Path root) throws IOException {
        try (Stream<Path> files = Files.walk(root)) {
            return files.filter(Files::isRegularFile).mapToLong(path -> {
                try {
                    return Files.size(path);
                } catch (IOException gone) {
                    return 0;
                }
            }).sum();
        }
    }

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        Path log;
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            log = groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
        try (Stream<Path> files = Files.list(log)) {
            return files.map(path -> path.getFileName().toString())
                    .filter(name -> name.startsWith("log_"))
                    .mapToLong(name -> Long.parseLong(name.replace("log_inprogress_", "").replace("log_", "")
                            .split("-")[0]))
                    .min().orElseThrow();
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.holds()) {
            if (System.nanoTime() > until) {
                fail("Timed out waiting until " + description);
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    /** Samples a voter's device and Raft log every 20 ms on a daemon thread. */
    private static final class SpaceWatch implements AutoCloseable {
        private final Path root;
        private final AtomicLong minUsable = new AtomicLong(Long.MAX_VALUE);
        private final AtomicLong maxLogBytes = new AtomicLong();
        private final AtomicLong samples = new AtomicLong();
        private final Thread thread;
        private volatile boolean running = true;

        private SpaceWatch(Path root) {
            this.root = root;
            this.thread = Thread.ofPlatform().daemon().name("space-watch").unstarted(this::run);
        }

        static SpaceWatch start(Path root) {
            var watch = new SpaceWatch(root);
            watch.thread.start();
            return watch;
        }

        private void run() {
            while (running) {
                try {
                    minUsable.accumulateAndGet(usable(root), Math::min);
                    maxLogBytes.accumulateAndGet(bytesUnder(root.resolve("raft")), Math::max);
                    samples.incrementAndGet();
                    TimeUnit.MILLISECONDS.sleep(20);
                } catch (InterruptedException stop) {
                    return;
                } catch (IOException | UncheckedIOException racedWithADeletion) {
                    // A file went away during the walk; the next sample counts again.
                }
            }
        }

        long minUsable() {
            return minUsable.get();
        }

        long maxLogBytes() {
            return maxLogBytes.get();
        }

        String report() {
            return Map.of("minUsable", minUsable(), "maxLogBytes", maxLogBytes(), "samples", samples.get()).toString();
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.interrupt();
            thread.join();
        }
    }
}
