package io.github.hisardb.point;

import io.github.hisardb.v1.PutRequest;
import io.grpc.StatusRuntimeException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * M2B-06: what the replacement of a voter costs the clients of a large range under load (ADR 0014, how we check it,
 * point 5). Four processes on the disk of the machine. The first group gets the state in values of 64 KiB, because it
 * remembers at most 65,536 writes of the last minute. Then writes of 4 KiB at a fixed rate overwrite other keys of the
 * same group. The latency of a write counts from the moment at which it was due.
 *
 * <pre>ReplacementPauseProbe DIRECTORY STATE_MIB WRITES_PER_SECOND ROUNDS</pre>
 *
 * It prints a line for each replacement: the time before the pause (the copy in advance), the pause, which is the
 * longest time without an acknowledged write, and from its begin until the new voter serves, the time with two voters.
 */
final class ReplacementPauseProbe extends PlacementProcesses {
    private static final int FILLED = 64 << 10;
    private static final int WRITTEN = 4 << 10;
    private static final int WRITTEN_KEYS = 20_000;

    private enum Kind {
        A_FOLLOWER_MOVES,
        THE_LEADER_MOVES,
        A_DISK_IS_LOST
    }

    private record Ack(long due, long end) {}

    private final int keys;
    private final AtomicInteger mutations = new AtomicInteger();
    private final AtomicInteger leading = new AtomicInteger();
    private final ConcurrentLinkedQueue<Ack> acks = new ConcurrentLinkedQueue<>();
    private final byte[] noise = new byte[1 << 20];
    private volatile boolean ended;

    private ReplacementPauseProbe(Path directory, int mebibytes) throws Exception {
        super(directory, 3_600, 1);
        keys = (int) ((long) mebibytes * (1 << 20) / FILLED);
        // Values that no compression makes smaller.
        new Random(1).nextBytes(noise);
    }

    @Override
    List<String> options(int node) {
        var options = new ArrayList<>(List.of("-D" + PlacementNodeProcess.AS_SERVED + "=true"));
        // For a small volume.
        System.getProperties().stringPropertyNames().stream().filter(name -> name.startsWith("hisardb.point."))
                .forEach(name -> options.add("-D" + name + "=" + System.getProperty(name)));
        return options;
    }

    public static void main(String[] arguments) throws Exception {
        try (var probe = new ReplacementPauseProbe(Files.createDirectories(Path.of(arguments[0])),
                Integer.parseInt(arguments[1]))) {
            probe.run(Integer.parseInt(arguments[1]), Integer.parseInt(arguments[2]), Integer.parseInt(arguments[3]));
        }
        System.exit(0);
    }

    private void run(int mebibytes, int rate, int rounds) throws Exception {
        startAll();
        bootstrap();
        long started = System.nanoTime();
        fill();
        System.out.println("RESULT filled " + mebibytes + " MiB in " + millis(System.nanoTime() - started) + " ms");
        var load = Thread.ofPlatform().daemon().start(() -> load(rate));
        TimeUnit.SECONDS.sleep(20);
        report("before", now() - TimeUnit.SECONDS.toNanos(15), now());
        for (int round = 0; round < rounds; round++) {
            for (var kind : Kind.values()) {
                replaceOne(kind);
                // Until the next one the copies and the checkpoints of the last one are over.
                TimeUnit.SECONDS.sleep(20);
                throwFailure();
            }
        }
        report("after", now() - TimeUnit.SECONDS.toNanos(15), now());
        ended = true;
        load.join();
        awaitCaughtUp();
        System.out.println("RESULT every voter has applied the same");
    }

    private void replaceOne(Kind kind) throws Exception {
        int leader = leaderOf(0);
        int gone = kind == Kind.THE_LEADER_MOVES ? leader : otherVoter(0, leader);
        if (kind == Kind.A_DISK_IS_LOST) {
            nodes.get(gone).kill();
            CheckpointStage.deleteTree(root(gone).resolve(id(0)));
            start(gone);
            TimeUnit.SECONDS.sleep(10);
        }
        int host = kind == Kind.A_DISK_IS_LOST ? gone : away(0);
        long repeated = commands.sum();
        long asked = now();
        replace(0, gone, host, -1, 0);
        long serves = now();
        TimeUnit.SECONDS.sleep(5);
        var ends = acks.stream().mapToLong(Ack::end).filter(end -> end >= asked).sorted().toArray();
        long from = asked;
        long pause = 0;
        for (int i = 1; i < ends.length; i++) {
            if (ends[i] - ends[i - 1] > pause) {
                pause = ends[i] - ends[i - 1];
                from = ends[i - 1];
            }
        }
        System.out.println("RESULT " + kind + " before the pause " + millis(from - asked) + " ms, pause " + millis(pause)
                + " ms, two voters " + (kind == Kind.A_DISK_IS_LOST ? "since the loss" : millis(serves - from) + " ms")
                + ", command " + millis(serves - asked) + " ms, repeated " + (commands.sum() - repeated) + ", sizes MiB "
                + sizes());
        report(kind + " copy", asked, from - TimeUnit.MILLISECONDS.toNanos(200));
        // Meanwhile the voters that stay read their bases. The writes that waited are over after a second.
        report(kind + " afterwards", from + pause + TimeUnit.SECONDS.toNanos(1), serves + TimeUnit.SECONDS.toNanos(5));
        // The voter that was left behind makes room for the next round.
        if (host != gone) {
            delete(0, gone);
        }
    }

    private List<Long> sizes() throws Exception {
        var sizes = new ArrayList<Long>();
        for (int node = 0; node < count; node++) {
            long bytes = 0;
            if (Files.exists(root(node).resolve(id(0)))) {
                var du = new ProcessBuilder("du", "-sk", root(node).resolve(id(0)).toString()).start();
                bytes = Long.parseLong(new String(du.getInputStream().readAllBytes()).split("\\s")[0]) / 1024;
            }
            sizes.add(bytes);
        }
        return sizes;
    }

    private void report(String what, long from, long to) {
        var waits = acks.stream().filter(ack -> ack.due() >= from && ack.due() < to).mapToLong(ack -> ack.end()
                - ack.due()).sorted().toArray();
        if (waits.length == 0) {
            System.out.println("RESULT " + what + ": no writes");
            return;
        }
        System.out.println("RESULT " + what + ": " + waits.length + " writes in " + millis(to - from) + " ms, p50 "
                + waits[waits.length / 2] / 1_000 + " us, p99 " + waits[(int) (waits.length * 0.99)] / 1_000
                + " us, longest " + waits[waits.length - 1] / 1_000 + " us");
    }

    private void fill() throws Exception {
        var next = new AtomicInteger();
        var threads = new ArrayList<Thread>();
        for (int i = 0; i < 32; i++) {
            threads.add(Thread.ofPlatform().start(() -> {
                try {
                    for (int key = next.getAndIncrement(); key < keys; key = next.getAndIncrement()) {
                        put("filled-" + key, FILLED);
                    }
                } catch (Throwable failed) {
                    failure.compareAndSet(null, failed);
                }
            }));
        }
        for (var thread : threads) {
            thread.join();
        }
        throwFailure();
        for (int node = 0; node < count - 1; node++) {
            nodes.get(node).ask("checkpoint " + id(0));
        }
    }

    /** Never more than 512 at once, or a long pause would only measure how the writes that wait are sent. */
    private void load(int rate) {
        var places = new Semaphore(512);
        var random = new Random(2);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            long due = System.nanoTime();
            while (!ended) {
                due = Math.max(due + 1_000_000_000L / rate, System.nanoTime() - 1_000_000_000L);
                TimeUnit.NANOSECONDS.sleep(due - System.nanoTime());
                places.acquire();
                int key = random.nextInt(WRITTEN_KEYS);
                long at = due - began;
                clients.execute(() -> {
                    try {
                        put("written-" + key, WRITTEN);
                        acks.add(new Ack(at, now()));
                    } catch (Throwable failed) {
                        failure.compareAndSet(null, failed);
                    } finally {
                        places.release();
                    }
                });
            }
        } catch (InterruptedException nobodyInterrupts) {
            throw new IllegalStateException(nobodyInterrupts);
        }
    }

    private void put(String key, int length) throws Exception {
        int mutation = mutations.incrementAndGet();
        var request = PutRequest.newBuilder().setKey(bytes(LETTERS.charAt(0) + "-" + key))
                .setClusterIncarnation(map.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), mutation))
                .setValue(com.google.protobuf.ByteString.copyFrom(noise,
                        (int) (mutation * 31L % (noise.length - length)), length))
                .build();
        long start = now();
        while (true) {
            int node = leading.get();
            var process = nodes.get(node);
            try {
                process.stub().withDeadlineAfter(5, TimeUnit.SECONDS).put(request);
                return;
            } catch (StatusRuntimeException unanswered) {
                int hint = requireUsual(process, unanswered, millis(now() - start));
                leading.compareAndSet(node, hint >= 0 ? hint : (node + 1) % count);
                TimeUnit.MILLISECONDS.sleep(10);
            }
        }
    }
}
