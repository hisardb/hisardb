package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What the group does while an apply of its leader does not return. */
class HungApplyProbeIT {
    @TempDir
    Path directory;

    @Test
    void probe() throws Exception {
        var hung = new AtomicInteger(-1);
        var release = new CountDownLatch(1);
        var key = ByteString.copyFromUtf8("hang");
        var hooks = IntStream.range(0, 3).<RocksPointStore.BeforeWrite>mapToObj(slot -> (term, index, command) -> {
            if (hung.get() == slot && command instanceof PointCommand.Put put && put.key().equals(key)) {
                try {
                    release.await();
                } catch (InterruptedException closing) {
                    Thread.currentThread().interrupt();
                }
            }
        }).toList();
        try (var cluster = PointFaultCluster.start(directory, hooks, (a, b) -> true)) {
            try {
                int leader = cluster.awaitLeader();
                cluster.awaitNoEmptyLog();
                hung.set(leader);
                long began = System.nanoTime();
                try (var rpc = cluster.rpc(leader)) {
                    for (int i = 0; System.nanoTime() - began < TimeUnit.SECONDS.toNanos(90); i++) {
                        String put = code(() -> rpc.stub().withDeadlineAfter(8, TimeUnit.SECONDS)
                                .put(cluster.put(key, key, 100)));
                        String get = code(() -> rpc.stub().withDeadlineAfter(8, TimeUnit.SECONDS)
                                .get(PointFaultCluster.get(key)));
                        var roles = new StringBuilder();
                        for (int slot = 0; slot < 3; slot++) {
                            var info = cluster.nodes().get(slot);
                            roles.append(' ').append(slot).append(info.isLeader() ? "=LEADER" : "=follower").append(" term ")
                                    .append(info.currentTerm());
                        }
                        System.out.println("PROBE +" + (System.nanoTime() - began) / 1_000_000_000 + "s put=" + put + " get="
                                + get + roles + " grpc threads=" + Thread.getAllStackTraces().keySet().stream()
                                        .filter(thread -> thread.getName().startsWith("grpc-default-executor")).count());
                    }
                }
                release.countDown();
                Thread.sleep(3000);
                try (var rpc = cluster.rpc(leader)) {
                    System.out.println("PROBE after the release: " + code(() -> rpc.stub()
                            .withDeadlineAfter(8, TimeUnit.SECONDS).put(cluster.put(key, key, 200))));
                }
            } finally {
                release.countDown();
            }
        }
    }

    private static String code(java.util.concurrent.Callable<?> call) throws Exception {
        long t = System.nanoTime();
        try {
            call.call();
            return "OK";
        } catch (StatusRuntimeException failed) {
            return failed.getStatus().getCode() + "@" + (System.nanoTime() - t) / 1_000_000 + "ms";
        }
    }
}
