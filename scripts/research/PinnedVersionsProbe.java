package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

/**
 * Research harness for the 30 seconds of a scan view (M2-02): how much disk does a store need while snapshots stay
 * pinned for longer? What a snapshot holds depends on the bytes written while it is pinned and not on the time as such,
 * so the pinned time is given in bytes: 600 MB are 30 s at 20 MB/s or 300 s at 2 MB/s.
 *
 * <p>Arguments: {@code DIR LIVE_MB VALUE_BYTES MB_PER_S QUARTERS}. QUARTERS is a list with commas of the pinned volumes,
 * in quarters of the live data. For each of them it loads a new store and overwrites random rows, with one snapshot at a time or with sixteen that follow each other
 * at equal distances, each pinned for that volume. It writes the pinned volume once to fill up and then measures while it
 * writes at least the live data and the pinned volume again. It uses the store of one voter without Raft. Not a test.
 * See docs/research/2026-12-24-scan-view-time.md.
 */
public final class PinnedVersionsProbe {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);
    private static final long TIME = 1_800_000_000_000L;

    private PinnedVersionsProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        long live = Long.parseLong(args[1]) << 20;
        int valueBytes = Integer.parseInt(args[2]);
        double rate = Double.parseDouble(args[3]) * (1 << 20);
        for (String quarters : args[4].split(",")) {
            long volume = live / 4 * Integer.parseInt(quarters);
            for (int snapshots : volume == 0 ? new int[] {0} : new int[] {1, 16}) {
                run(directory.resolve(volume + "-" + snapshots), live, valueBytes, rate, volume, snapshots);
            }
        }
    }

    private static void run(Path path, long live, int valueBytes, double rate, long volume, int snapshots)
            throws Exception {
        int rows = (int) (live / valueBytes);
        var random = new Random(7);
        try (var store = RocksPointStore.create(path, INCARNATION)) {
            store.advance(1, 0);
            store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME));
            long index = 1;
            for (int row = 0; row < rows; row++) {
                put(store, ++index, row, valueBytes, random);
            }
            var pins = new ArrayDeque<PinnedSnapshots.Pin>();
            var pinnedAt = new ArrayDeque<Long>();
            long distance = snapshots == 0 ? Long.MAX_VALUE : volume / snapshots;
            long written = 0;
            long nextPin = 0;
            long nextSample = 0;
            long peak = 0;
            long sum = 0;
            long samples = 0;
            long end = volume + Math.max(live, volume) + live;
            long began = System.nanoTime();
            while (written < end) {
                while (snapshots > 0 && written >= nextPin) {
                    if (pins.size() == snapshots) {
                        store.pins().release(pins.remove());
                    }
                    pins.add(store.pins().pin());
                    nextPin += distance;
                }
                put(store, ++index, random.nextInt(rows), valueBytes, random);
                written += valueBytes;
                if (written >= nextSample) {
                    nextSample += live / 64;
                    long ahead = (long) (written / rate * 1e9) - (System.nanoTime() - began);
                    if (ahead > 0) {
                        Thread.sleep(ahead / 1_000_000);
                    }
                    if (written >= volume) {
                        long used = tables(path);
                        peak = Math.max(peak, used);
                        sum += used;
                        samples++;
                    }
                }
            }
            double seconds = (System.nanoTime() - began) / 1e9;
            for (var pin : pins) {
                store.pins().release(pin);
            }
            System.out.printf("RESULT live %d MB pinned volume %d MB snapshots %d: tables mean %.2f peak %.2f times the live"
                    + " data; written %.0f MB/s%n", live >> 20, volume >> 20, snapshots, (double) sum / samples / live,
                    (double) peak / live, written / seconds / (1 << 20));
        }
        try (Stream<Path> files = Files.walk(path)) {
            for (Path file : files.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
        }
    }

    private static void put(RocksPointStore store, long index, int row, int valueBytes, Random random) throws Exception {
        var value = new byte[valueBytes];
        random.nextBytes(value);
        // A millisecond later for each write, so that the store forgets old mutation IDs before it is full of them.
        long time = TIME + index;
        var result = store.apply(1, index, new PointCommand.Put(ByteString.copyFromUtf8("%09d".formatted(row)),
                ByteString.copyFrom(value), INCARNATION, PointFaultCluster.uuidV7(time, (int) index), time));
        if (result != PointResult.Ack.OK) {
            throw new IllegalStateException("A write was refused: " + result);
        }
    }

    /** The table files only: the WAL and the memtable do not depend on snapshots. */
    private static long tables(Path path) throws Exception {
        long total = 0;
        try (Stream<Path> files = Files.walk(path)) {
            for (Path file : (Iterable<Path>) files.filter(file -> file.toString().endsWith(".sst"))::iterator) {
                try {
                    total += Files.size(file);
                } catch (java.nio.file.NoSuchFileException gone) {
                    // A compaction deleted it meanwhile.
                }
            }
        } catch (java.io.UncheckedIOException gone) {
            // The next sample counts again.
        }
        return total;
    }
}
