package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * M1-39: the apply or the log of one group stands still on its leader, which also leads the other groups of its process.
 * Requests of the stalled group end within the submission timeout and keep no thread; the other groups go on as before,
 * although all of them share one client endpoint and one connection (M2-01g).
 */
class PointStalledApplyIT {
    /** Keys of group 0 start with "a" and so on. */
    private static final ByteString[] BOUNDS = {ByteString.copyFromUtf8("b"), ByteString.copyFromUtf8("c"),
            ByteString.copyFromUtf8("d")};
    private static final int GROUPS = BOUNDS.length + 1;
    private static final int STALLED = 0;
    private static final long TIMEOUT_MILLIS = 1_000;
    /** Far from a timeout, so that a request which waits for the stalled apply cannot pass. */
    private static final long HOLD_MILLIS = 6_000;
    private static final int WAITING = 100;

    @TempDir
    Path directory;

    private final AtomicInteger mutations = new AtomicInteger(1_000);

    /** Together more than the queue of the Raft log holds (32 MiB). */
    private static final int LARGE = 60;
    private static final ByteString LARGE_VALUE = ByteString.copyFrom(new byte[1_000_000]);

    enum Stall {
        APPLY,
        /** The lock that every apply takes, as a checkpoint capture that hangs holds it. */
        LOCK,
        LOG,
        /** With so many bytes waiting that the queue of the log would fill. */
        LOG_LARGE
    }

    @ParameterizedTest
    @EnumSource(Stall.class)
    @Timeout(240)
    void aStalledGroupHoldsNeitherItsRequestsNorTheOtherGroups(Stall stall) throws Exception {
        var channels = new ArrayList<ManagedChannel>();
        var servers = new ArrayList<Server>();
        try (var cluster = HostCluster.withBounds(directory, properties ->
                properties.setLong(RatisPointNode.SUBMISSION_TIMEOUT_KEY, TIMEOUT_MILLIS), BOUNDS);
                var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var armed = new AtomicBoolean();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var flushed = new AtomicReference<Runnable>(() -> {});
            cluster.onLogFlush(STALLED, index -> flushed.get().run());
            cluster.startAll();
            int leader = cluster.awaitLeader(STALLED, -1);
            for (int group = 0; group < GROUPS; group++) {
                cluster.lead(group, leader);
            }
            var server = cluster.hosts[leader].serveLoopback(PointFaultCluster.CLOCK);
            servers.add(server);
            channels.add(ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).disableRetry()
                    .usePlaintext().build());
            var stalled = PointServiceGrpc.newBlockingStub(channels.getFirst());

            var before = load(cluster, channels, clients, 3_000);
            var updater = new AtomicReference<String>();
            Runnable hold = () -> {
                if (Thread.currentThread().getName().startsWith(cluster.id(leader) + "@")
                        && armed.compareAndSet(true, false)) {
                    updater.set(Thread.currentThread().getName());
                    entered.countDown();
                    awaitQuietly(release);
                }
            };
            if (stall == Stall.LOCK) {
                Thread.ofPlatform().daemon().name(cluster.id(leader) + "@lock").start(() -> {
                    synchronized (cluster.node(leader, STALLED).machine()) {
                        while (!armed.get()) {
                            Thread.onSpinWait();
                        }
                        hold.run();
                    }
                });
            } else if (stall == Stall.APPLY) {
                cluster.onApply(STALLED, (term, index, command) -> {
                    if (command instanceof PointCommand.Put) {
                        hold.run();
                    }
                });
            } else {
                flushed.set(hold);
            }
            armed.set(true);
            clients.submit(() -> stalled.withDeadlineAfter(30, TimeUnit.SECONDS).put(put(cluster, "a-stalled")));
            assertTrue(entered.await(20, TimeUnit.SECONDS), "the leader's " + stall + " is held");
            var during = clients.submit(() -> load(cluster, channels, clients, HOLD_MILLIS - 1_000));
            var answers = new ArrayList<Future<long[]>>();
            var refused = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
            for (int i = 0; i < (stall == Stall.LOG_LARGE ? LARGE : 0); i++) {
                String key = "a-large-" + i;
                answers.add(clients.submit(() -> {
                    long start = System.nanoTime();
                    Status.Code code = Status.Code.OK;
                    try {
                        stalled.withDeadlineAfter(30, TimeUnit.SECONDS)
                                .put(put(cluster, key).toBuilder().setValue(LARGE_VALUE).build());
                    } catch (StatusRuntimeException failed) {
                        code = failed.getStatus().getCode();
                        if (code == Status.Code.UNAVAILABLE) {
                            refused.add(key);
                        }
                    }
                    return new long[] {TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), code.value()};
                }));
            }
            for (int i = 0; i < WAITING; i++) {
                int id = i;
                answers.add(clients.submit(() -> {
                    long start = System.nanoTime();
                    Status.Code code;
                    try {
                        if (id % 10 == 1) {
                            stalled.withDeadlineAfter(30, TimeUnit.SECONDS).scan(ScanRequest.newBuilder()
                                    .setStart(ScanStart.newBuilder().setLimit(10).setUpper(BOUNDS[STALLED])).build());
                        } else if (id % 2 == 0) {
                            stalled.withDeadlineAfter(30, TimeUnit.SECONDS).put(put(cluster, "a-waiting-" + id));
                        } else {
                            stalled.withDeadlineAfter(30, TimeUnit.SECONDS)
                                    .get(PointFaultCluster.get(ByteString.copyFromUtf8("a-waiting")));
                        }
                        code = Status.Code.OK;
                    } catch (StatusRuntimeException failed) {
                        code = failed.getStatus().getCode();
                    }
                    return new long[] {TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), code.value()};
                }));
            }
            TimeUnit.MILLISECONDS.sleep(TIMEOUT_MILLIS / 2);
            long blocked = threadsThatStayIn(PointRpcService.class)
                    + threadsThatStayIn(HostRpcService.class);
            long longest = 0;
            var codes = new java.util.TreeMap<Status.Code, Integer>();
            for (var answer : answers) {
                var result = answer.get(60, TimeUnit.SECONDS);
                longest = Math.max(longest, result[0]);
                codes.merge(Status.fromCodeValue((int) result[1]).getCode(), 1, Integer::sum);
            }
            var others = during.get(60, TimeUnit.SECONDS);
            boolean stillHeld = release.getCount() == 1;
            release.countDown();
            System.out.println("STALL " + stall + " of " + updater + " answers=" + codes + " longest=" + longest + "ms"
                    + " threads that wait=" + blocked
                    + " other groups before: " + describe(before) + " during: " + describe(others));

            assertTrue(stillHeld, "the apply was held all the time");
            assertEquals(0, blocked, "no request keeps a server thread");
            // A few scans can meet the limit of pages at once, and large values the limit of what may wait.
            var expected = java.util.EnumSet.of(Status.Code.DEADLINE_EXCEEDED, Status.Code.RESOURCE_EXHAUSTED);
            if (stall == Stall.LOG_LARGE) {
                expected.add(Status.Code.UNAVAILABLE);
                assertTrue(refused.size() >= LARGE / 4 && refused.size() < LARGE,
                        "some large values wait and some are refused at once: " + refused.size());
            } else {
                assertTrue(codes.get(Status.Code.DEADLINE_EXCEEDED) >= WAITING * 9 / 10, codes::toString);
            }
            assertTrue(expected.containsAll(codes.keySet()), "no request tells more than is known: " + codes);
            assertTrue(longest < TIMEOUT_MILLIS + 1_500, "the last request ended after " + longest + " ms");
            // A failure of another group throws in load().
            assertTrue(others.length > before.length / 2, "the other groups went on: " + others.length + " requests in "
                    + (HOLD_MILLIS - 1_000) + " ms, " + before.length + " in 3000 ms before");
            assertTrue(percentile(others, 99) < TIMEOUT_MILLIS / 2, "the other groups answer: " + describe(others));

            // Everything that was proposed is applied now, and the group serves on. The leader may have changed.
            cluster.put(STALLED, "a-after", "stall", mutations.incrementAndGet());
            for (int i = 0; i < WAITING; i += 2) {
                var read = cluster.node(cluster.awaitLeader(STALLED, -1), STALLED)
                        .submit(new PointCommand.Get(ByteString.copyFromUtf8("a-waiting-" + i))).get(20, TimeUnit.SECONDS);
                assertEquals(new PointResult.Found(ByteString.copyFromUtf8("a-waiting-" + i)), read);
            }
            for (String key : refused) {
                var read = cluster.node(cluster.awaitLeader(STALLED, -1), STALLED)
                        .submit(new PointCommand.Get(ByteString.copyFromUtf8(key))).get(20, TimeUnit.SECONDS);
                assertTrue(read instanceof PointResult.Missing, "a refused write was not proposed: " + key);
            }
            assertEquals(List.of(), cluster.processStops);
        } finally {
            for (var channel : channels) {
                channel.shutdownNow();
            }
            for (var server : servers) {
                server.shutdownNow();
            }
        }
    }

    /** Four clients for each other group, one request after the other. Returns the sorted times in microseconds. */
    private long[] load(HostCluster cluster, List<ManagedChannel> channels,
            java.util.concurrent.ExecutorService clients, long millis) throws Exception {
        long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        var running = new ArrayList<Future<List<Long>>>();
        for (int group = 1; group < GROUPS; group++) {
            var stub = PointServiceGrpc.newBlockingStub(channels.getFirst());
            String prefix = "abcd".charAt(group) + "-load-";
            for (int client = 0; client < 4; client++) {
                String key = prefix + client;
                Callable<List<Long>> task = () -> {
                    var times = new ArrayList<Long>();
                    while (System.nanoTime() < until) {
                        long start = System.nanoTime();
                        stub.withDeadlineAfter(30, TimeUnit.SECONDS).put(put(cluster, key));
                        times.add(TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start));
                    }
                    return times;
                };
                running.add(clients.submit(task));
            }
        }
        var all = new ArrayList<Long>();
        for (var each : running) {
            all.addAll(each.get(60, TimeUnit.SECONDS));
        }
        return all.stream().mapToLong(Long::longValue).sorted().toArray();
    }

    private static long percentile(long[] sorted, int percent) {
        return TimeUnit.MICROSECONDS.toMillis(sorted[(int) ((sorted.length - 1L) * percent / 100)]);
    }

    private static String describe(long[] sorted) {
        return sorted.length + " requests, p50 " + percentile(sorted, 50) + "ms, p99 " + percentile(sorted, 99) + "ms, max "
                + percentile(sorted, 100) + "ms";
    }

    /** Threads inside {@code type} in each of several looks: requests of the other groups pass through it briefly. */
    private static long threadsThatStayIn(Class<?> type) throws InterruptedException {
        var staying = threadsIn(type);
        for (int look = 0; look < 5; look++) {
            TimeUnit.MILLISECONDS.sleep(40);
            staying.retainAll(threadsIn(type));
        }
        return staying.size();
    }

    private static java.util.Set<Thread> threadsIn(Class<?> type) {
        var inside = new java.util.HashSet<Thread>();
        Thread.getAllStackTraces().forEach((thread, stack) -> {
            if (Arrays.stream(stack).anyMatch(frame -> frame.getClassName().equals(type.getName()))) {
                inside.add(thread);
            }
        });
        return inside;
    }

    private PutRequest put(HostCluster cluster, String key) {
        return PutRequest.newBuilder().setKey(ByteString.copyFromUtf8(key)).setValue(ByteString.copyFromUtf8(key))
                .setClusterIncarnation(cluster.incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutations.incrementAndGet())).build();
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
