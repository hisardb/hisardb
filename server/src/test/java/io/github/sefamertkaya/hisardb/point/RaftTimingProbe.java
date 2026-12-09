package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServerConfigKeys;

/**
 * Research harness for M1-07: how often does a three-voter group change its leader under a controlled fsync load, and
 * how long does a failover take, for a given Raft timing profile?
 *
 * <p>{@code DIR LABEL MIN_MS MAX_MS REQUEST_MS LOAD_PROCESSES SECONDS} starts three child voters whose election
 * timeout is drawn from {@code [MIN_MS, MAX_MS]} and whose request timeout is {@code REQUEST_MS}, all on the disk that
 * holds {@code DIR}. It writes sequential 512-byte puts for {@code SECONDS} while {@code scripts/research/load.py}
 * runs {@code LOAD_PROCESSES} fsync loops in {@code DIR} (none for 0), and counts the elections: increases of the
 * highest term any voter reports, sampled every 20 ms. A put that meets a leader change is retried on the current
 * leader ({@link SetupWrites}), so its latency includes the unavailability. Then, without load, it kills the leader
 * with SIGKILL and measures the time until another voter reports leadership and until a put commits there. It prints
 * one {@code RESULT} line.
 *
 * <p>Run it from the repository root with the test classpath, for example:
 *
 * <pre>
 * mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 * java --enable-native-access=ALL-UNNAMED \
 *     -cp server/target/test-classes:server/target/classes:"$(cat /tmp/cp.txt)" \
 *     io.github.sefamertkaya.hisardb.point.RaftTimingProbe /tmp/timing default 150 300 3000 4 60
 * </pre>
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-09-raft-timing-profile.md.
 */
public final class RaftTimingProbe {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final int VOTERS = 3;

    private RaftTimingProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]).toAbsolutePath();
        String label = args[1];
        long minMs = Long.parseLong(args[2]);
        long maxMs = Long.parseLong(args[3]);
        long requestMs = Long.parseLong(args[4]);
        int loadProcesses = Integer.parseInt(args[5]);
        int seconds = Integer.parseInt(args[6]);
        Files.createDirectories(directory);
        var options = PointVoterProcess.Options.NONE
                .with(RaftServerConfigKeys.Rpc.TIMEOUT_MIN_KEY, minMs + "ms")
                .with(RaftServerConfigKeys.Rpc.TIMEOUT_MAX_KEY, maxMs + "ms")
                .with(RaftServerConfigKeys.Rpc.REQUEST_TIMEOUT_KEY, requestMs + "ms");
        var peers = PointFaultCluster.newPeers();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var incarnation = PointFaultCluster.newIncarnation();
        var voters = new ArrayList<PointVoterProcess>();
        try {
            for (int slot = 0; slot < VOTERS; slot++) {
                var peer = peers.get(slot);
                voters.add(PointVoterProcess.start(directory.resolve(peer.getId().toString()),
                        directory.resolve("control-" + slot), peer.getId(), group, incarnation, false,
                        PointVoterProcess.Cut.NONE, ByteString.EMPTY, options));
            }
            for (var voter : voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
            var writer = new Writer(voters, incarnation);
            writer.write(awaitLeader(voters, -1), 50, null);

            var monitor = new TermMonitor(voters);
            monitor.start();
            long termBefore = monitor.highest();
            Process load = null;
            Path loadDirectory = directory.resolve("load");
            if (loadProcesses > 0) {
                Files.createDirectories(loadDirectory);
                load = new ProcessBuilder("python3", "scripts/research/load.py", "fsync",
                        Integer.toString(loadProcesses), Integer.toString(seconds + 2), "--directory",
                        loadDirectory.toString()).redirectErrorStream(true).start();
                TimeUnit.SECONDS.sleep(1);
            }
            var latencies = new ArrayList<Long>();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            int leader = awaitLeader(voters, -1);
            while (System.nanoTime() < until) {
                leader = writer.write(leader, 1, latencies);
            }
            long elections = monitor.highest() - termBefore;
            long noLeaderMs = monitor.noLeaderMillis();
            String slowestFsync = "-";
            if (load != null) {
                slowestFsync = new String(load.getInputStream().readAllBytes()).strip().replace('\n', ' ');
                load.waitFor();
            }
            monitor.stop();

            TimeUnit.SECONDS.sleep(3);
            int victim = awaitLeader(voters, -1);
            long began = System.nanoTime();
            voters.get(victim).kill();
            long newLeaderMs = -1;
            while (newLeaderMs < 0) {
                for (int slot = 0; slot < VOTERS; slot++) {
                    if (slot != victim && voters.get(slot).progress().leader()) {
                        newLeaderMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
                    }
                }
                if (System.nanoTime() - began > TimeUnit.SECONDS.toNanos(60)) {
                    throw new IllegalStateException("No new leader within 60 s");
                }
                TimeUnit.MILLISECONDS.sleep(5);
            }
            writer.write(awaitLeader(voters, victim), 1, null);
            long writeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);

            Collections.sort(latencies);
            System.out.printf("RESULT label=%s timeout=%d-%dms request=%dms load=%d seconds=%d elections=%d"
                    + " puts=%d p50=%dms p99=%dms max=%dms noLeader=%dms failoverLeader=%dms failoverWrite=%dms"
                    + " fsync=[%s]%n", label, minMs, maxMs, requestMs, loadProcesses, seconds, elections,
                    latencies.size(), percentile(latencies, 0.50), percentile(latencies, 0.99),
                    latencies.isEmpty() ? 0 : latencies.getLast(), noLeaderMs, newLeaderMs, writeMs, slowestFsync);
        } finally {
            for (var voter : voters) {
                if (voter.isAlive()) {
                    voter.stopGracefully();
                }
                voter.close();
            }
        }
        // Child voters are stopped; exit even if a non-daemon thread of the parent's channels lingers.
        System.exit(0);
    }

    private static long percentile(List<Long> sorted, double rank) {
        if (sorted.isEmpty()) {
            return 0;
        }
        return sorted.get(Math.min(sorted.size() - 1, (int) Math.ceil(rank * sorted.size()) - 1));
    }

    private static int awaitLeader(List<PointVoterProcess> voters, int excluded) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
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

    private static final class Writer {
        private final List<PointVoterProcess> voters;
        private final ByteString incarnation;
        private int next;

        Writer(List<PointVoterProcess> voters, ByteString incarnation) {
            this.voters = voters;
            this.incarnation = incarnation;
        }

        /** Writes {@code count} puts, each retried on the current leader; records each put's latency if asked. */
        int write(int leader, int count, List<Long> latencies) {
            for (int i = 0; i < count; i++) {
                int value = next++;
                byte[] bytes = new byte[512];
                java.util.Arrays.fill(bytes, (byte) value);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + value % 64))
                        .setValue(ByteString.copyFrom(bytes)).setClusterIncarnation(incarnation)
                        .setMutationId(uuidV7(NOW, value)).build();
                long began = System.nanoTime();
                leader = SetupWrites.put(voters::get, leader, () -> awaitLeader(voters, -1), request);
                if (latencies != null) {
                    latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began));
                }
            }
            return leader;
        }
    }

    /** Samples every voter's published term and role every 20 ms. */
    private static final class TermMonitor {
        private final List<PointVoterProcess> voters;
        private final AtomicLong highest = new AtomicLong();
        private final AtomicLong noLeaderNanos = new AtomicLong();
        private final AtomicBoolean running = new AtomicBoolean(true);
        private Thread thread;

        TermMonitor(List<PointVoterProcess> voters) throws IOException {
            this.voters = voters;
            sample();
        }

        private boolean sample() throws IOException {
            boolean anyLeader = false;
            for (var voter : voters) {
                var progress = voter.progress();
                highest.accumulateAndGet(progress.term(), Math::max);
                anyLeader |= progress.leader();
            }
            return anyLeader;
        }

        void start() {
            thread = Thread.ofPlatform().daemon().name("term-monitor").start(() -> {
                long last = System.nanoTime();
                while (running.get()) {
                    try {
                        boolean anyLeader = sample();
                        long now = System.nanoTime();
                        if (!anyLeader) {
                            noLeaderNanos.addAndGet(now - last);
                        }
                        last = now;
                        TimeUnit.MILLISECONDS.sleep(20);
                    } catch (IOException | RuntimeException transientRead) {
                        // A progress file replaced while read; the next sample reads it again.
                    } catch (InterruptedException interrupted) {
                        return;
                    }
                }
            });
        }

        long highest() {
            return highest.get();
        }

        long noLeaderMillis() {
            return TimeUnit.NANOSECONDS.toMillis(noLeaderNanos.get());
        }

        void stop() throws InterruptedException {
            running.set(false);
            thread.join();
        }
    }
}
