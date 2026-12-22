package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M1-40 research probe: what the group does while a flush of its leader's Raft log does not return, with both followers
 * and with one of them cut off. See docs/research/2026-12-22-apply-that-never-returns.md. The stall limit is off.
 */
class HungLogProbeIT {
    private static final int WRITERS = 16;

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void probe(boolean isolateOne) throws Exception {
        var hung = new AtomicInteger(-1);
        var release = new CountDownLatch(1);
        var flushes = IntStream.range(0, 3).<LongConsumer>mapToObj(slot -> index -> {
            if (hung.get() == slot) {
                try {
                    release.await();
                } catch (InterruptedException closing) {
                    Thread.currentThread().interrupt();
                }
            }
        }).toList();
        var partition = new PointFaultCluster.Partition();
        var none = IntStream.range(0, 3).<RocksPointStore.BeforeWrite>mapToObj(s -> (t, i, c) -> {}).toList();
        var ended = new AtomicBoolean();
        try (var cluster = PointFaultCluster.start(directory, none, flushes, partition,
                properties -> properties.setLong(RatisPointNode.LEADER_STALL_LIMIT_KEY, 86_400_000), cut -> {})) {
            try {
                int leader = cluster.awaitLeader();
                cluster.awaitNoEmptyLog();
                if (isolateOne) {
                    partition.isolate(cluster.peerId((leader + 1) % 3));
                    Thread.sleep(500);
                }
                hung.set(leader);
                long began = System.nanoTime();
                var acknowledged = new AtomicInteger();
                var failed = new ConcurrentHashMap<String, Integer>();
                var writers = IntStream.range(0, WRITERS).mapToObj(w -> Thread.ofPlatform().start(() -> {
                    var key = ByteString.copyFromUtf8("w" + w);
                    try (var rpc = cluster.rpc(leader)) {
                        for (int i = 1; !ended.get(); i++) {
                            try {
                                rpc.stub().withDeadlineAfter(5, TimeUnit.SECONDS)
                                        .put(cluster.put(key, key, w * 1_000_000 + i));
                                acknowledged.incrementAndGet();
                            } catch (StatusRuntimeException e) {
                                failed.merge(e.getStatus().getCode().name(), 1, Integer::sum);
                            }
                        }
                    } catch (Exception e) {
                        failed.merge(e.toString(), 1, Integer::sum);
                    }
                })).toList();
                for (int tick = 0; tick < 6; tick++) {
                    Thread.sleep(5_000);
                    var roles = new StringBuilder();
                    for (int slot = 0; slot < 3; slot++) {
                        var node = cluster.nodes().get(slot);
                        roles.append(' ').append(slot).append(node.isLeader() ? "=LEADER" : "=follower").append(" t")
                                .append(node.currentTerm());
                    }
                    System.out.println("PROBE one follower cut off=" + isolateOne + " +"
                            + (System.nanoTime() - began) / 1_000_000_000 + "s acknowledged=" + acknowledged
                            + " failed=" + new TreeMap<>(failed) + roles + " leader "
                            + cluster.nodes().get(leader).logProgress());
                }
                ended.set(true);
                release.countDown();
                for (var writer : writers) {
                    writer.join(10_000);
                }
            } finally {
                ended.set(true);
                release.countDown();
            }
        }
    }
}
