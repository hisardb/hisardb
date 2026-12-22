package io.github.hisardb.point;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.LiveFileMetaData;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/**
 * Compacts one store generation's values in bounded steps, so that deleted and overwritten values give their space back
 * although RocksDB's own triggers do not fire (ADR 0009 decision F). A step is one {@code compactRange}. Its tables stay
 * on disk until it ends, and until a new image replaces the published one, so a step runs only if everything it may
 * write fits into the room the caller gives.
 *
 * <p>RocksDB cuts the tables it writes above the last level so that each reaches at most {@link #REACH_BYTES} of the
 * next level. That option is what keeps the steps small, however thinly the deletions are spread.
 *
 * <p>Each step moves at least one table toward the last level, and no table is tried twice at one level, so a store to
 * which nothing is applied runs out of steps.
 *
 * <p>The monitor is a leaf lock, held only around bookkeeping. RocksDB frees the database on close even while a
 * compaction runs, so {@link #close()} cancels a running step and waits for it.
 */
final class ValueCompactor {
    /** {@code max_compaction_bytes} of every column family. RocksDB's default is 25 tables, 1.6 GiB. */
    static final long REACH_BYTES = 128L << 20;
    /** RocksDB's default {@code target_file_size_base}. */
    static final long TABLE_BYTES = 64L << 20;
    private static final String VALUES = "values";

    enum Outcome {
        /** A step ran. */
        COMPACTED,
        /** No table above the last level reaches older entries that it could drop. */
        NOTHING_LEFT,
        /** Every remaining step could take more than the room. */
        NO_ROOM,
        /** RocksDB is compacting values itself, or a step already runs. */
        BUSY,
        /** The step was canceled and gave back what it had written. */
        CANCELED
    }

    /** {@code bytes} is the room needed by the step that ran, was canceled or is the smallest that does not fit. */
    record Result(Outcome outcome, long bytes) {}

    /** What the planner reads of a table. */
    record Table(String name, int level, long bytes, byte[] smallest, byte[] largest, long entries, long deletions,
            boolean busy) {
        static Table of(LiveFileMetaData file) {
            return new Table(file.fileName(), file.level(), file.size(), file.smallestKey(), file.largestKey(),
                    file.numEntries(), file.numDeletions(), file.beingCompacted());
        }

        private Attempt attempt() {
            return new Attempt(name, level);
        }
    }

    /** A table at a level: RocksDB can move a table down without rewriting it. */
    record Attempt(String table, int level) {}

    /**
     * One {@code compactRange} over {@code [begin, end]}, which starts at {@code table} and writes at most {@code bytes}.
     * {@code follow} is for a compaction that RocksDB may start by itself because of what the step wrote.
     */
    record Step(Table table, byte[] begin, byte[] end, long bytes, long follow, double gain) {
        /** The room the step needs. */
        long room() {
            return Math.addExact(bytes, follow);
        }
    }

    private final RocksDB db;
    private final ColumnFamilyHandle values;
    private final long reach;
    private final long tableBytes;
    private final int last;
    private final Set<Attempt> done = new HashSet<>();
    private final Map<Attempt, Integer> cancels = new HashMap<>();
    /** The options of the running step, through which it is canceled, or null. */
    private CompactRangeOptions running;
    private boolean canceled;
    private boolean closed;

    /** Runs right before RocksDB compacts. A test may throw to stand for a failure or cancel the step. */
    @FunctionalInterface
    interface BeforeStep {
        void beforeStep(Step step) throws RocksDBException;
    }

    ValueCompactor(RocksDB db, ColumnFamilyHandle values) {
        this(db, values, REACH_BYTES, TABLE_BYTES);
    }

    /** For tests with smaller tables: the family's {@code max_compaction_bytes} and {@code target_file_size_base}. */
    ValueCompactor(RocksDB db, ColumnFamilyHandle values, long reach, long tableBytes) {
        this.db = db;
        this.values = values;
        this.reach = reach;
        this.tableBytes = tableBytes;
        try (var options = RocksPointStore.familyOptions()) {
            last = options.numLevels() - 1;
        }
    }

    /** Runs the best step that needs at most {@code room} bytes. Callers hold no lock: this takes as long as the step. */
    Result step(long room, BeforeStep hook) throws IOException {
        var options = new CompactRangeOptions().setExclusiveManualCompaction(false);
        synchronized (this) {
            if (closed) {
                options.close();
                throw new StorageErrors.Inactive("The store generation is closed");
            }
            if (running != null) {
                options.close();
                return new Result(Outcome.BUSY, 0);
            }
            running = options;
            canceled = false;
        }
        Step step = null;
        try {
            var tables = db.getLiveFilesMetaData().stream()
                    .filter(file -> VALUES.equals(new String(file.columnFamilyName(),
                            java.nio.charset.StandardCharsets.US_ASCII)))
                    .map(Table::of).toList();
            if (tables.stream().anyMatch(Table::busy)) {
                return new Result(Outcome.BUSY, 0);
            }
            var steps = steps(tables, Math.toIntExact(db.getLongProperty(values, "rocksdb.base-level")), last,
                    reach, tableBytes, db.getLongProperty(values, "rocksdb.cur-size-all-mem-tables"));
            steps = steps.stream().filter(candidate -> !done.contains(candidate.table().attempt())).toList();
            if (steps.isEmpty()) {
                return new Result(Outcome.NOTHING_LEFT, 0);
            }
            // A step that was canceled must find more room than before, so that it cannot run and be canceled forever.
            var fitting = steps.stream().filter(candidate -> needed(candidate) <= room).findFirst();
            if (fitting.isEmpty()) {
                return new Result(Outcome.NO_ROOM, steps.stream().mapToLong(this::needed).min().orElseThrow());
            }
            step = fitting.get();
            hook.beforeStep(step);
            db.compactRange(values, step.begin(), step.end(), options);
            done.add(step.table().attempt());
            return new Result(Outcome.COMPACTED, step.room());
        } catch (RocksDBException failure) {
            synchronized (this) {
                if (canceled && step != null && !isStorageFailure(failure)) {
                    cancels.merge(step.table().attempt(), 1, Integer::sum);
                    return new Result(Outcome.CANCELED, step.room());
                }
            }
            throw new IOException("Compacting deleted values failed", failure);
        } finally {
            synchronized (this) {
                running = null;
                options.close();
                notifyAll();
            }
        }
    }

    private static boolean isStorageFailure(RocksDBException failure) {
        return switch (StorageErrors.classify(failure)) {
            case IO_ERROR, CORRUPTION, OUT_OF_SPACE -> true;
            case TRANSFER, VALIDATION, STATE -> false;
        };
    }

    private long needed(Step step) {
        return Math.multiplyExact(step.room(), 1L << Math.min(10, cancels.getOrDefault(step.table().attempt(), 0)));
    }

    /** Asks a running step to stop. RocksDB removes what the step has written. */
    synchronized void cancel() {
        if (running != null) {
            canceled = true;
            running.setCanceled(true);
        }
    }

    /** Refuses new steps, cancels a running one and waits for its end. Idempotent, and not interruptible. */
    synchronized void close() {
        closed = true;
        cancel();
        boolean interrupted = false;
        while (running != null) {
            try {
                wait();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * The steps that may give space back: first those that start at tables with deletions, then those that start at
     * tables with newer versions of older entries, each by the space they may free per byte written.
     *
     * @param base the level that RocksDB compacts level 0 into
     * @param reach the bytes of the next level that a table reaches at most
     * @param tableBytes the size of a table
     * @param memtable the bytes of the memtables, which a step flushes if its range reaches them
     */
    static List<Step> steps(List<Table> tables, int base, int last, long reach, long tableBytes,
            long memtable) {
        var steps = new ArrayList<Step>();
        for (var table : tables) {
            if (table.level() == last) {
                // RocksDB drops the deletions of the last level by itself.
                continue;
            }
            var older = new ArrayList<Table>();
            long bytes = table.level() == 0 ? fromLevelZero(table, tables, base, last, reach + tableBytes, older)
                    : fromLowerLevel(table, tables, last, reach, older);
            if (bytes < 0 || older.isEmpty()) {
                // Nothing older to drop, or not this table's turn yet.
                continue;
            }
            long olderBytes = older.stream().mapToLong(Table::bytes).sum();
            long olderEntries = older.stream().mapToLong(Table::entries).sum();
            double freed = olderBytes * Math.min(1, (double) table.entries() / Math.max(1, olderEntries));
            byte[] end = table.level() == 0 ? table.smallest() : table.largest();
            // The memtable is written to level 0 and, at most, once more by the compaction.
            bytes = Math.addExact(bytes, 2 * memtable);
            // New tables on the base level can raise its score so far that RocksDB moves one of them down.
            long follow = table.level() == 0 && base < last ? reach + tableBytes : 0;
            steps.add(new Step(table, table.smallest(), end, bytes, follow, freed / Math.max(1, bytes)));
        }
        steps.sort(Comparator.comparing((Step step) -> step.table().deletions() == 0)
                .thenComparing(Comparator.comparingDouble(Step::gain).reversed())
                .thenComparing(step -> step.table().name()));
        return steps;
    }

    /**
     * Level 0 is compacted into the base level from one key on. RocksDB takes every overlapping table of both levels,
     * and then follows that key down: at each level, one table that was just written and what it reaches.
     */
    private static long fromLevelZero(Table table, List<Table> tables, int base, int last, long perLevel,
            List<Table> older) {
        long bytes = 0;
        for (var other : tables) {
            if (other.level() == 0 || other.level() == base) {
                bytes += other.bytes();
            }
            if (other != table && overlap(other, table.smallest(), table.largest())) {
                older.add(other);
            }
        }
        return bytes + (last - base) * perLevel;
    }

    /**
     * A lower table is compacted over its key range down to the last level. Returns -1 if a table above it overlaps,
     * because RocksDB would start there: that table's own step comes first.
     */
    private static long fromLowerLevel(Table table, List<Table> tables, int last, long reach, List<Table> older) {
        byte[] low = table.smallest();
        byte[] high = table.largest();
        for (var other : tables) {
            if (other.level() < table.level() && overlap(other, low, high)) {
                return -1;
            }
        }
        long total = 0;
        long previous = 0;
        long peak = 0;
        for (int level = table.level(); level <= last; level++) {
            long added = 0;
            // Tables of one level can share a boundary key, and RocksDB then takes them together.
            boolean grew = true;
            var taken = new HashSet<Table>();
            while (grew) {
                grew = false;
                for (var other : tables) {
                    if (other.level() == level && !taken.contains(other) && overlap(other, low, high)) {
                        taken.add(other);
                        grew = true;
                        added += other.bytes();
                        low = min(low, other.smallest());
                        high = max(high, other.largest());
                        if (other != table) {
                            older.add(other);
                        }
                    }
                }
            }
            total += added;
            if (level > table.level()) {
                // RocksDB writes the tables once per level, empty levels included, and what it wrote one level up is
                // still there while it writes this one.
                peak = Math.max(peak, previous + total);
                previous = total;
            }
        }
        // RocksDB may add neighbors as long as the whole compaction stays below its bound.
        return Math.max(peak, Math.min(reach, tables.stream().mapToLong(Table::bytes).sum()));
    }

    private static boolean overlap(Table table, byte[] low, byte[] high) {
        return Arrays.compareUnsigned(table.smallest(), high) <= 0 && Arrays.compareUnsigned(table.largest(), low) >= 0;
    }

    private static byte[] min(byte[] a, byte[] b) {
        return Arrays.compareUnsigned(a, b) <= 0 ? a : b;
    }

    private static byte[] max(byte[] a, byte[] b) {
        return Arrays.compareUnsigned(a, b) >= 0 ? a : b;
    }
}
