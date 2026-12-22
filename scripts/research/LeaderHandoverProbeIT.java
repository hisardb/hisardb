package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * M1-15 feasibility: does Ratis hand the leadership of a leader that is held at its replay debt bound to a named voter?
 * The leader's publications fail or hang; the other voters publish. With {@code reads}, Gets run while the transfer is
 * asked for. The patch beside this file adds the call and holds every proposal before it; without the hold, a late read
 * marker can cost the target the election. The last two arguments delay each answer to a vote request, for a time after
 * the transfer was asked for: they stand for a slow sync of the term and the vote.
 *
 * <p>Research use only. Run in a copy of the repository: apply {@code scripts/research/LeaderHandoverProbe.patch}, copy
 * this file to {@code server/src/test/java/io/github/hisardb/point/}, then {@code mvn verify -pl server -am -Dtest=none
 * -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=LeaderHandoverProbeIT -Dfailsafe.failIfNoSpecifiedTests=false}.
 * It prints one HANDOVER line per case. Add {@code JDK_JAVA_OPTIONS=-Dhisardb.test.log.level=INFO} for Ratis's log.
 * Results: docs/research/2026-12-22-leader-at-the-debt-bound.md.
 */
class LeaderHandoverProbeIT {
    private static final ByteString VALUE = ByteString.copyFrom(new byte[16 << 10]);

    @ParameterizedTest
    @CsvSource({"fail,false,1,0,0", "hang,false,1,0,0", "fail,true,1,0,0", "fail,true,2,0,0", "hang,true,1,0,0",
            "hang,false,1,100,20000", "hang,false,2,350,20000", "hang,false,3,350,1500"})
    @Timeout(120)
    void handOver(String mode, boolean reads, int round, long voteMillis, long slowFor, @TempDir Path directory) throws Exception {
        var sick = new AtomicReference<String>("");
        var release = new CountDownLatch(1);
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED
                    && Thread.currentThread().getName().startsWith(sick.get() + "@")) {
                if (mode.equals("fail")) {
                    throw new StorageErrors.CheckFailed("Injected publication failure");
                }
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    throw new java.io.InterruptedIOException();
                }
            }
        };
        java.util.function.Consumer<RaftProperties> tuning = properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(128 << 10));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf(4096));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf(128 << 10));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf(64 << 10));
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, 3 << 20);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, 1 << 20);
            properties.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY, 100);
        };
        try (var cluster = PointFaultCluster.start(directory, java.util.Collections.<RocksPointStore.BeforeWrite>nCopies(3, (p0, p1, p2) -> {}), (a, b) -> true, tuning,
                hook)) {
            int leader = cluster.awaitLeader();
            cluster.awaitNoEmptyLog();
            sick.set(cluster.peerId(leader).toString());
            var node = cluster.nodes().get(leader);
            var done = new AtomicBoolean();
            var got = new AtomicInteger();
            Thread reader = null;
            try (var rpc = cluster.rpc(leader)) {
                int puts = 0;
                long firstHeld = 0;
                long lastHeld = 0;
                // Held for three seconds without one admission, while the followers go on publishing.
                while (firstHeld == 0 || lastHeld - firstHeld < 3_000_000_000L) {
                    try {
                        rpc.stub().withDeadlineAfter(10, TimeUnit.SECONDS)
                                .put(cluster.put(ByteString.copyFromUtf8("key-" + puts), VALUE, puts + 1));
                        puts++;
                        firstHeld = 0;
                    } catch (StatusRuntimeException held) {
                        lastHeld = System.nanoTime();
                        firstHeld = firstHeld == 0 ? lastHeld : firstHeld;
                        Thread.sleep(50);
                    }
                }
                var debts = cluster.nodes().stream().map(RatisPointNode::replayDebt).toList();
                int target = -1;
                for (int slot = 0; slot < 3; slot++) {
                    if (slot != leader && (target < 0 || debts.get(slot) < debts.get(target))) {
                        target = slot;
                    }
                }
                if (reads) {
                    reader = Thread.ofPlatform().start(() -> {
                        while (!done.get()) {
                            try {
                                rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                                        .get(PointFaultCluster.get(ByteString.copyFromUtf8("key-1")));
                                got.incrementAndGet();
                            } catch (StatusRuntimeException moved) {
                                // The leadership moved, or G is spent.
                            }
                        }
                    });
                    Thread.sleep(300);
                }
                System.out.println("ASK " + java.time.LocalTime.now() + " target " + target);
                long asked = System.nanoTime();
                // Stands for a slow sync of the term and the vote, which every voter does before it answers.
                org.apache.ratis.util.CodeInjectionForTesting.put("RaftServerImpl.requestVote",
                        (local, remote, args) -> {
                            if (System.nanoTime() - asked < slowFor * 1_000_000) {
                                try {
                                    Thread.sleep(voteMillis);
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                            return true;
                        });
                var reply = node.transferTo(cluster.peerId(target), 5_000);
                long replied = System.nanoTime();
                System.out.printf("SLOWVOTE vote_ms=%d slow_for=%d success=%s exception=%s reply_ms=%d%n", voteMillis,
                        slowFor, reply.isSuccess(), reply.getException(), (replied - asked) / 1_000_000);
                org.apache.ratis.util.CodeInjectionForTesting.remove("RaftServerImpl.requestVote");
                System.out.println("REPLY " + java.time.LocalTime.now() + " " + reply.isSuccess());
                int next = cluster.awaitLeaderExcluding(leader);
                try (var other = cluster.rpc(next)) {
                    long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    int refused = 0;
                    while (true) {
                        try {
                            other.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                                    .put(cluster.put(ByteString.copyFromUtf8("after"), VALUE, 9_000));
                            break;
                        } catch (StatusRuntimeException rejected) {
                            refused++;
                            if (System.nanoTime() > until) {
                                fail("never admitted: " + rejected);
                            }
                            Thread.sleep(20);
                        }
                    }
                    long admitted = System.nanoTime();
                    System.out.printf("HANDOVER mode=%s reads=%s round=%d puts=%d debts=%s leader=%d target=%d next=%d"
                            + " success=%s exception=%s reply_ms=%d put_ms=%d refused=%d gets=%d%n", mode, reads, round,
                            puts, debts, leader, target, next, reply.isSuccess(), reply.getException(),
                            (replied - asked) / 1_000_000, (admitted - asked) / 1_000_000, refused, got.get());
                    long committed = cluster.nodes().get(next).logProgress().committed();
                    long wait = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                    while (node.logProgress().applied() < committed && System.nanoTime() < wait) {
                        Thread.sleep(20);
                    }
                    assertTrue(node.logProgress().applied() >= committed, "the old leader follows");
                    assertTrue(node.health().serving(), "the old leader is healthy");
                }
            } finally {
                done.set(true);
                release.countDown();
                if (reader != null) {
                    reader.join();
                }
            }
        }
    }
}
