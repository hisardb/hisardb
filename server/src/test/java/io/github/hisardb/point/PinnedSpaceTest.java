package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.LRUCache;
import org.rocksdb.RocksDB;

/**
 * What a client that never stops renewing costs on the disk (M2-02c2). One store of 8 MB is overwritten at random
 * while such a client starts a new scan as soon as its view ends. The clock follows the written bytes. The limit
 * bounds the bytes that are written while a view is pinned; the tables may grow by 2.5 times as much (M2-06).
 */
@Timeout(300)
class PinnedSpaceTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);
    private static final int ROWS = 2_048;
    private static final int VALUE = 4_096;
    private static final long LIMIT = 4L << 20;
    /** One lease passes while this is written, and one sweep in an eighth of it. */
    private static final long BYTES_IN_A_LEASE = 2L << 20;

    @TempDir
    Path directory;

    @Test
    void theLimitInBytesBoundsWhatARenewingClientCosts() throws Exception {
        // The limit has to hold in every run. How far the tables grow without it depends on when RocksDB compacts in the
        // background, and in a rare run that stays within the bound too. Then the run shows nothing and is repeated.
        for (int run = 1; run <= 5; run++) {
            if (exceedsWithoutTheLimitOnly(run)) {
                return;
            }
        }
        fail("the load would exceed the bound without the limit");
    }

    private boolean exceedsWithoutTheLimitOnly(int run) throws Exception {
        long[] peaks = new long[3];
        try (var threads = Executors.newFixedThreadPool(3)) {
            var runs = List.of(threads.submit(() -> peak("without-" + run, false, LIMIT)),
                    threads.submit(() -> peak("bounded-" + run, true, LIMIT)),
                    threads.submit(() -> peak("unbounded-" + run, true, Long.MAX_VALUE)));
            for (int i = 0; i < peaks.length; i++) {
                peaks[i] = runs.get(i).get();
            }
        }
        long without = peaks[0];
        long bounded = peaks[1];
        long unbounded = peaks[2];
        System.out.printf("PINNED SPACE peak of the tables: %d MB without a scan, %d MB with the limit of %d MB, %d MB"
                + " without a limit%n", without >> 20, bounded >> 20, LIMIT >> 20, unbounded >> 20);
        long allowed = without + LIMIT * 5 / 2;
        assertTrue(bounded <= allowed, "at most " + (allowed >> 20) + " MB");
        return unbounded > allowed;
    }

    private long peak(String name, boolean scans, long limit) throws Exception {
        RocksDB.loadLibrary();
        var now = new AtomicLong();
        var random = new Random(1);
        long peak = 0;
        try (var cache = new LRUCache(8 << 20);
                var store = RocksPointStore.create(directory.resolve(name), INCARNATION,
                        (term, index, command) -> {}, new StoreMemory(cache, 1 << 20))) {
            store.advance(1, 0);
            store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 100));
            var registry = new ScanRegistry(now::get, 4, ScanRegistry.LEASE);
            registry.useLimits(Duration.ofDays(1), () -> {});
            var views = new ExtendedViews();
            views.add(registry);
            ByteString view = null;
            long index = 2;
            int writes = 12 * ROWS;
            int sweep = (int) (BYTES_IN_A_LEASE / VALUE / 8);
            for (int i = 0; i < writes; i++) {
                put(store, index++, i < ROWS ? i : random.nextInt(ROWS), random);
                now.addAndGet(ScanRegistry.LEASE.toNanos() * VALUE / BYTES_IN_A_LEASE);
                if (i % sweep == 0) {
                    views.enforce(limit);
                    if (scans && i >= ROWS && (view == null || registry.sign(view).isEmpty())) {
                        view = registry.reserve(new ScanQuery(null, null, 1), 1, store.generation());
                        var scanId = view;
                        store.apply(1, index++, new PointCommand.ScanMarker(scanId), (term, marker) -> registry.capture(
                                scanId, term, 0, true, store.generation(), store.pins()));
                    }
                    peak = Math.max(peak, tables(directory.resolve(name)));
                }
            }
            registry.close();
        }
        return peak;
    }

    private static void put(RocksPointStore store, long index, int row, Random random) throws IOException {
        var value = new byte[VALUE];
        random.nextBytes(value);
        store.apply(1, index, new PointCommand.Put(ByteString.copyFromUtf8("%08d".formatted(row)),
                ByteString.copyFrom(value), INCARNATION, PointFaultCluster.uuidV7(100, (int) index), 100));
    }

    private static long tables(Path directory) throws IOException {
        long bytes = 0;
        try (var files = Files.newDirectoryStream(directory, "*.sst")) {
            for (var file : files) {
                try {
                    bytes += Files.size(file);
                } catch (java.nio.file.NoSuchFileException compacted) {
                    // It is not on the disk any more.
                }
            }
        }
        return bytes;
    }
}
