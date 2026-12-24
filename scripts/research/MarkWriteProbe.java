import com.sun.nio.file.ExtendedOpenOption;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * What the mark of M1-51 costs on one file system, by the way it is written. Research use only.
 *
 * <p>{@code java MarkWriteProbe.java DIRECTORY DEVICE LABEL ROUNDS STEPS}. A step is what a log worker does for a group
 * of entries: write 1 KiB to a preallocated log file and sync it, then write the two copies of the mark. Each round
 * runs every variant in a random order, with one log and with twelve logs at once, so that slow phases of a machine hit
 * all of them. DEVICE names an entry of /sys/block: its flushes and writes per step show what really reached the disk.
 */
public final class MarkWriteProbe {
    private static final int BLOCK = 4096;
    private static final int DISTANCE = 1 << 20;
    private static final int LOG_BYTES = 8 << 20;

    enum Variant { NONE, BUFFERED, DIRECT, DIRECT_PARALLEL }

    /** One log with its mark file. */
    private static final class Log implements AutoCloseable {
        private final FileChannel entries;
        private final FileChannel buffered;
        private final FileChannel direct;
        private final ByteBuffer entry = ByteBuffer.allocateDirect(1024);
        private final ByteBuffer[] marks = new ByteBuffer[2];
        private final ExecutorService second = Executors.newSingleThreadExecutor(task -> {
            var thread = new Thread(task);
            thread.setDaemon(true);
            return thread;
        });
        private long position;
        private long sequence;

        Log(Path directory) throws Exception {
            Files.createDirectories(directory);
            entries = create(directory.resolve("log"), LOG_BYTES);
            buffered = create(directory.resolve("mark"), DISTANCE + BLOCK);
            direct = FileChannel.open(directory.resolve("mark"), StandardOpenOption.WRITE, StandardOpenOption.DSYNC,
                    ExtendedOpenOption.DIRECT);
            for (int copy = 0; copy < 2; copy++) {
                marks[copy] = ByteBuffer.allocateDirect(2 * BLOCK).alignedSlice(BLOCK).limit(BLOCK).slice()
                        .alignedSlice(BLOCK);
            }
        }

        private static FileChannel create(Path file, int bytes) throws Exception {
            var channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            var zeros = ByteBuffer.allocateDirect(bytes);
            while (zeros.hasRemaining()) {
                channel.write(zeros, zeros.position());
            }
            channel.force(true);
            return channel;
        }

        /** Returns the times of the entry's sync and of the mark in nanoseconds. */
        long[] step(Variant variant) throws Exception {
            long started = System.nanoTime();
            entry.clear();
            entry.putLong(0, ++sequence);
            entries.write(entry, position);
            position = (position + entry.capacity()) % LOG_BYTES;
            entries.force(false);
            long synced = System.nanoTime();
            switch (variant) {
                case NONE -> { }
                case BUFFERED -> {
                    for (int copy = 0; copy < 2; copy++) {
                        var mark = mark(copy).limit(512);
                        buffered.write(mark, (long) copy * DISTANCE);
                    }
                    buffered.force(false);
                }
                case DIRECT -> {
                    write(0);
                    write(1);
                }
                case DIRECT_PARALLEL -> {
                    var other = CompletableFuture.runAsync(() -> write(1), second);
                    write(0);
                    other.get();
                }
            }
            return new long[] {synced - started, System.nanoTime() - synced};
        }

        private ByteBuffer mark(int copy) {
            return marks[copy].clear().putLong(0, sequence);
        }

        private void write(int copy) {
            try {
                int written = direct.write(mark(copy), (long) copy * DISTANCE);
                if (written != BLOCK) {
                    throw new IllegalStateException("Wrote " + written + " bytes");
                }
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }

        @Override
        public void close() throws Exception {
            second.shutdownNow();
            entries.close();
            buffered.close();
            direct.close();
        }
    }

    public static void main(String[] arguments) throws Exception {
        var directory = Path.of(arguments[0]);
        var statistics = Path.of("/sys/block", arguments[1], "stat");
        String label = arguments[2];
        int rounds = Integer.parseInt(arguments[3]);
        int steps = Integer.parseInt(arguments[4]);
        var random = new Random(20261224);
        for (int logs : new int[] {1, 12}) {
            var opened = new ArrayList<Log>();
            for (int i = 0; i < logs; i++) {
                opened.add(new Log(directory.resolve("logs-" + logs + "-" + i)));
            }
            for (Variant variant : Variant.values()) {
                run(opened, variant, steps); // warm-up
            }
            for (int round = 0; round < rounds; round++) {
                List<Variant> order = new ArrayList<>(List.of(Variant.values()));
                Collections.shuffle(order, random);
                for (Variant variant : order) {
                    long[] before = device(statistics);
                    long[][] times = run(opened, variant, steps);
                    long[] after = device(statistics);
                    double all = (double) logs * steps;
                    System.out.printf("MARK %s logs %d round %d %s entry us p50 %.0f p99 %.0f mark us p50 %.0f p99 %.0f "
                            + "flushes %.2f writes %.2f%n", label, logs, round, variant, at(times[0], 50),
                            at(times[0], 99), at(times[1], 50), at(times[1], 99), (after[1] - before[1]) / all,
                            (after[0] - before[0]) / all);
                }
            }
            for (Log log : opened) {
                log.close();
            }
        }
        System.exit(0);
    }

    private static long[][] run(List<Log> logs, Variant variant, int steps) throws Exception {
        long[][] times = new long[2][logs.size() * steps];
        var start = new CyclicBarrier(logs.size());
        var threads = new ArrayList<CompletableFuture<Void>>();
        for (int i = 0; i < logs.size(); i++) {
            int number = i;
            var done = new CompletableFuture<Void>();
            threads.add(done);
            Thread.ofPlatform().daemon().start(() -> {
                try {
                    start.await();
                    for (int step = 0; step < steps; step++) {
                        long[] time = logs.get(number).step(variant);
                        times[0][number * steps + step] = time[0];
                        times[1][number * steps + step] = time[1];
                    }
                    done.complete(null);
                } catch (Throwable failure) {
                    done.completeExceptionally(failure);
                }
            });
        }
        for (var thread : threads) {
            thread.get();
        }
        Arrays.sort(times[0]);
        Arrays.sort(times[1]);
        return times;
    }

    private static double at(long[] sorted, int percentile) {
        return sorted[Math.min(sorted.length - 1, sorted.length * percentile / 100)] / 1000.0;
    }

    /** Completed writes and flushes of the device. */
    private static long[] device(Path statistics) throws Exception {
        String[] fields = Files.readString(statistics).trim().split("\\s+");
        return new long[] {Long.parseLong(fields[4]), fields.length > 15 ? Long.parseLong(fields[15]) : -1};
    }
}
