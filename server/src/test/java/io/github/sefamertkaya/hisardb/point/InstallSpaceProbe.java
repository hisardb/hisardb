package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServerConfigKeys;

/**
 * Research harness for M1-11: the peak disk use of a follower that installs a checkpoint, and of a voter that restarts
 * from its base over a long retained log, as a function of the store size.
 *
 * <p>{@code DIR STORE_MIB} starts three child voters with the reference install profile (install and transfer on,
 * purge past followers), but with production-sized log segments, all on the disk that holds {@code DIR}. It loads
 * {@code STORE_MIB} values of 1 MiB under distinct keys and checkpoints every voter. Then:
 *
 * <ol>
 *   <li><b>install</b>: it stops one follower, overwrites every key once, checkpoints the two others so that they purge
 *       past it, and restarts it. The follower restores its own base, is told to install, fetches the leader's image,
 *       publishes it, restores a new generation and retires the old one.</li>
 *   <li><b>restart</b>: it overwrites every key once more without a checkpoint, stops the other follower, and restarts
 *       it. That voter restores its base and replays the retained log of about {@code STORE_MIB}.</li>
 * </ol>
 *
 * <p>During each phase a sampler walks the restarted voter's directory, and the leader's, every 100 ms. It counts the
 * bytes of regular files with each inode once, in all and by top-level entry (the Raft log {@code raft}, the
 * checkpoints, each store generation). It prints one {@code PHASE} line with the peak and its composition, and
 * {@code TRACE} lines once a second.
 *
 * <p>Run it from the repository root with the test classpath and a long child watchdog, for example:
 *
 * <pre>
 * mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 * java --enable-native-access=ALL-UNNAMED -Dhisardb.probe.child-watchdog-seconds=3600 \
 *     -cp server/target/test-classes:server/target/classes:"$(cat /tmp/cp.txt)" \
 *     io.github.sefamertkaya.hisardb.point.InstallSpaceProbe /tmp/space 1024
 * </pre>
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-10-checkpoint-image-limit.md.
 */
public final class InstallSpaceProbe {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final int VALUE_BYTES = 1 << 20;
    private static final Duration LONG = Duration.ofMinutes(30);

    private InstallSpaceProbe() {
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("resume")) {
            resume(Path.of(args[1]).toAbsolutePath(), Integer.parseInt(args[2]));
            return;
        }
        Path directory = Path.of(args[0]).toAbsolutePath();
        int keys = Integer.parseInt(args[1]);
        Files.createDirectories(directory);
        // Production log sizes (RatisPointNode), so that a 1 MiB entry fits a segment as it does outside tests.
        var options = PointVoterProcess.Options.INSTALLING
                .with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, "32MB")
                .with(RaftServerConfigKeys.Log.PREALLOCATED_SIZE_KEY, "4MB")
                .with(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY, "8MB")
                .with(RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY, "4MB");
        var peers = PointFaultCluster.newPeers();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var incarnation = PointFaultCluster.newIncarnation();
        var voters = new ArrayList<PointVoterProcess>();
        int controls = 0;
        try {
            for (var peer : peers) {
                voters.add(PointVoterProcess.start(root(directory, peer.getId().toString()),
                        directory.resolve("control-" + controls++), peer.getId(), group, incarnation, false,
                        PointVoterProcess.Cut.NONE, ByteString.EMPTY, options));
            }
            for (var voter : voters) {
                voter.awaitReady(LONG);
                voter.requestBootstrap();
            }
            var writer = new Writer(voters, incarnation, keys);
            long began = System.nanoTime();
            int leader = writer.writeAll(awaitLeader(voters, -1));
            System.out.printf("LOADED keys=%d seconds=%d%n", keys, seconds(began));
            for (var voter : voters) {
                checkpoint(voter);
            }

            // Phase 1: install.
            int installing = (leader + 1) % voters.size();
            int other = (leader + 2) % voters.size();
            Path installingRoot = root(directory, peers.get(installing).getId().toString());
            voters.get(installing).stopGracefully();
            began = System.nanoTime();
            leader = writer.writeAll(awaitLeader(voters, installing));
            System.out.printf("OVERWRITTEN seconds=%d%n", seconds(began));
            checkpoint(voters.get(leader));
            checkpoint(voters.get(other));
            long target = voters.get(leader).progress().committed();
            Path leaderRoot = root(directory, peers.get(leader).getId().toString());
            voters.get(installing).close();
            try (var sampler = new Sampler("install", installingRoot, leaderRoot)) {
                voters.set(installing, PointVoterProcess.start(installingRoot,
                        directory.resolve("control-" + controls++), peers.get(installing).getId(), group,
                        incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options));
                voters.get(installing).awaitReady(LONG);
                awaitApplied(voters.get(installing), target);
                TimeUnit.SECONDS.sleep(5);
            }

            // Phase 2: restart over a long retained log.
            leader = writer.writeAll(awaitLeader(voters, -1));
            target = voters.get(leader).progress().committed();
            int restarting = leader == other ? installing : other;
            for (int slot = 0; slot < voters.size(); slot++) {
                awaitApplied(voters.get(slot), target);
            }
            Path restartingRoot = root(directory, peers.get(restarting).getId().toString());
            voters.get(restarting).stopGracefully();
            leaderRoot = root(directory, peers.get(leader).getId().toString());
            voters.get(restarting).close();
            try (var sampler = new Sampler("restart", restartingRoot, leaderRoot)) {
                voters.set(restarting, PointVoterProcess.start(restartingRoot,
                        directory.resolve("control-" + controls++), peers.get(restarting).getId(), group,
                        incarnation, true, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options));
                voters.get(restarting).awaitReady(LONG);
                awaitApplied(voters.get(restarting), target);
                TimeUnit.SECONDS.sleep(5);
            }
        } catch (Exception failure) {
            failure.printStackTrace();
            throw failure;
        } finally {
            for (var voter : voters) {
                if (voter.isAlive()) {
                    voter.stopGracefully();
                }
                voter.close();
            }
        }
        System.exit(0);
    }

    /**
     * {@code resume DIR SLOT} restarts the three voters that an earlier run left in {@code DIR}, with the group and
     * incarnation read from their genesis files, and samples voter {@code SLOT} until it applies what the leader
     * committed or exits. It diagnoses a restart that failed during a run; put a logging provider on the classpath.
     */
    private static void resume(Path directory, int slot) throws Exception {
        byte[] genesis = Files.readAllBytes(directory.resolve("point-0").resolve("voter-genesis"));
        var buffer = java.nio.ByteBuffer.wrap(genesis);
        buffer.getInt();
        buffer.getInt();
        byte[] incarnationBytes = new byte[16];
        buffer.get(incarnationBytes);
        byte[] groupBytes = new byte[16];
        buffer.get(groupBytes);
        int localBytes = buffer.getInt();
        buffer.position(buffer.position() + localBytes);
        var peers = new ArrayList<org.apache.ratis.protocol.RaftPeer>();
        for (int count = buffer.getInt(); count > 0; count--) {
            byte[] peer = new byte[buffer.getInt()];
            buffer.get(peer);
            peers.add(org.apache.ratis.util.ProtoUtils.toRaftPeer(
                    org.apache.ratis.proto.RaftProtos.RaftPeerProto.parseFrom(peer)));
        }
        peers.sort(java.util.Comparator.comparing(peer -> peer.getId().toString()));
        var group = RaftGroup.valueOf(RaftGroupId.valueOf(
                org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(groupBytes)), peers);
        var incarnation = ByteString.copyFrom(incarnationBytes);
        var options = PointVoterProcess.Options.INSTALLING
                .with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, "32MB")
                .with(RaftServerConfigKeys.Log.PREALLOCATED_SIZE_KEY, "4MB")
                .with(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY, "8MB")
                .with(RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY, "4MB");
        var voters = new ArrayList<PointVoterProcess>();
        String run = Long.toString(System.currentTimeMillis());
        try (var sampler = new Sampler("resume", root(directory, peers.get(slot).getId().toString()),
                root(directory, peers.get((slot + 1) % peers.size()).getId().toString()))) {
            for (var peer : peers) {
                voters.add(PointVoterProcess.start(root(directory, peer.getId().toString()),
                        directory.resolve("resume-" + run + "-" + peer.getId()), peer.getId(), group, incarnation,
                        true, PointVoterProcess.Cut.NONE, ByteString.EMPTY, options));
            }
            for (var voter : voters) {
                voter.awaitReady(LONG);
            }
            int leader = awaitLeader(voters, slot);
            long target = voters.get(leader).progress().committed();
            System.out.printf("RESUMED leader=%d target=%d%n", leader, target);
            awaitApplied(voters.get(slot), target);
            System.out.println("APPLIED " + voters.get(slot).progress());
            // Then restart that voter alone, as the run did, while the others keep serving.
            Path slotRoot = root(directory, peers.get(slot).getId().toString());
            for (int cycle = 1; cycle <= Integer.getInteger("research.restart.cycles", 0); cycle++) {
                voters.get(slot).stopGracefully();
                voters.get(slot).close();
                try (var restart = new Sampler("restart-" + cycle, slotRoot,
                        root(directory, peers.get(leader).getId().toString()))) {
                    voters.set(slot, PointVoterProcess.start(slotRoot,
                            directory.resolve("resume-" + run + "-" + cycle + "-" + peers.get(slot).getId()),
                            peers.get(slot).getId(), group, incarnation, true, PointVoterProcess.Cut.NONE,
                            ByteString.EMPTY, options));
                    voters.get(slot).awaitReady(LONG);
                    leader = awaitLeader(voters, -1);
                    awaitApplied(voters.get(slot), voters.get(leader).progress().committed());
                }
            }
        } catch (Exception failure) {
            // Printed here, so that a failure of the orderly stop below cannot hide it.
            failure.printStackTrace();
            throw failure;
        } finally {
            for (var voter : voters) {
                if (voter.isAlive()) {
                    voter.stopGracefully();
                }
                voter.close();
            }
        }
        System.exit(0);
    }

    private static Path root(Path directory, String id) {
        return directory.resolve(id);
    }

    private static long seconds(long began) {
        return TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - began);
    }

    private static void checkpoint(PointVoterProcess voter) throws Exception {
        voter.requestCheckpoint();
        String result = voter.awaitCheckpointResult(LONG);
        System.out.println("CHECKPOINT " + result);
        if (!result.startsWith("OK")) {
            throw new IllegalStateException("Checkpoint failed: " + result);
        }
    }

    private static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
        long deadline = System.nanoTime() + LONG.toNanos();
        while (voter.progress().applied() < index) {
            if (!voter.isAlive()) {
                throw new IllegalStateException("The voter exited before applying " + index);
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The voter did not apply " + index);
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
    }

    private static int awaitLeader(List<PointVoterProcess> voters, int excluded) throws Exception {
        long deadline = System.nanoTime() + LONG.toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < voters.size(); slot++) {
                if (slot != excluded && voters.get(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        throw new IllegalStateException("No voter answered a committed read");
    }

    /** Writes every key once with a fresh random 1 MiB value, each put retried on the current leader. */
    private static final class Writer {
        private final List<PointVoterProcess> voters;
        private final ByteString incarnation;
        private final int keys;
        private final SplittableRandom random = new SplittableRandom(7);
        private int next;

        Writer(List<PointVoterProcess> voters, ByteString incarnation, int keys) {
            this.voters = voters;
            this.incarnation = incarnation;
            this.keys = keys;
        }

        int writeAll(int leader) {
            byte[] value = new byte[VALUE_BYTES];
            for (int key = 0; key < keys; key++) {
                random.nextBytes(value);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8(String.format("k%08d", key)))
                        .setValue(ByteString.copyFrom(value)).setClusterIncarnation(incarnation)
                        .setMutationId(uuidV7(NOW, next++)).build();
                leader = SetupWrites.put(voters::get, leader, () -> awaitLeader(voters, -1), request);
            }
            return leader;
        }
    }

    /** Samples the unique bytes of two voter directories every 100 ms and prints the peak of the first at close. */
    private static final class Sampler implements AutoCloseable {
        private final String phase;
        private final Path watched;
        private final Path leader;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final Thread thread;
        private final long began = System.nanoTime();
        private long peak;
        private Map<String, Long> peakParts = Map.of();
        private long leaderPeak;

        Sampler(String phase, Path watched, Path leader) throws IOException {
            this.phase = phase;
            this.watched = watched;
            this.leader = leader;
            System.out.printf("START phase=%s before=%s%n", phase, parts(watched));
            thread = Thread.ofPlatform().daemon().name("space-sampler").start(this::run);
        }

        private void run() {
            long lastTrace = 0;
            while (running.get()) {
                try {
                    var parts = parts(watched);
                    long total = parts.get("total");
                    long leaderTotal = parts(leader).get("total");
                    synchronized (this) {
                        if (total > peak) {
                            peak = total;
                            peakParts = parts;
                        }
                        leaderPeak = Math.max(leaderPeak, leaderTotal);
                    }
                    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
                    if (elapsed - lastTrace >= 1000) {
                        System.out.printf("TRACE phase=%s ms=%d leader=%d %s%n", phase, elapsed, leaderTotal, parts);
                        lastTrace = elapsed;
                    }
                    TimeUnit.MILLISECONDS.sleep(100);
                } catch (IOException | UncheckedIOException transientWalk) {
                    // A file vanished during the walk; the next sample sees the new state.
                } catch (InterruptedException interrupted) {
                    return;
                }
            }
        }

        @Override
        public void close() throws Exception {
            running.set(false);
            thread.join();
            synchronized (this) {
                System.out.printf("PHASE phase=%s seconds=%d peak=%d leaderPeak=%d at=%s after=%s%n", phase,
                        TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - began), peak, leaderPeak, peakParts,
                        parts(watched));
            }
        }

        /** Unique bytes in all ({@code total}) and under each top-level entry, each inode counted once per entry. */
        private static Map<String, Long> parts(Path root) throws IOException {
            Map<Object, Long> all = new HashMap<>();
            Map<String, Long> result = new TreeMap<>();
            try (Stream<Path> entries = Files.list(root)) {
                for (Path entry : (Iterable<Path>) entries::iterator) {
                    Map<Object, Long> own = new HashMap<>();
                    try (Stream<Path> files = Files.walk(entry)) {
                        for (Path file : (Iterable<Path>) files::iterator) {
                            try {
                                if (Files.isRegularFile(file)) {
                                    Object inode = Files.getAttribute(file, "unix:ino");
                                    long size = Files.size(file);
                                    own.put(inode, size);
                                    all.put(inode, size);
                                }
                            } catch (NoSuchFileException deleted) {
                                // Removed between the listing and the read.
                            }
                        }
                    } catch (NoSuchFileException | UncheckedIOException deleted) {
                        // The entry was removed or renamed during the walk.
                    }
                    String name = entry.getFileName().toString();
                    String key = name.startsWith("points-replay-") ? "replay-" + name.substring(14, 18)
                            : name.startsWith("points-retired-") ? "retired-" + name.substring(15, 19) : name;
                    result.merge(key, own.values().stream().mapToLong(Long::longValue).sum(), Long::sum);
                }
            }
            result.put("total", all.values().stream().mapToLong(Long::longValue).sum());
            return result;
        }
    }
}
