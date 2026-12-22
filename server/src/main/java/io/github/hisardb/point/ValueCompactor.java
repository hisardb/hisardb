package io.github.hisardb.point;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import org.rocksdb.AbstractEventListener;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.CompactionJobInfo;
import org.rocksdb.CompactionReason;
import org.rocksdb.LiveFileMetaData;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/**
 * Compacts one store generation's values in bounded steps, so that deleted and overwritten values give their space back
 * although RocksDB's own triggers do not fire (ADR 0009 decision F). The tables a step replaces stay on disk until a new
 * image replaces the published one, so a step runs only if everything it may write fits into the room the caller gives.
 *
 * <p>A step is one pass of {@code compactRange} from one level into the next, started at a single key:
 * <ul>
 *   <li>RocksDB starts at the highest level that holds the key, and flushes the memtable only if the key is in it.
 *   <li>RocksDB would follow the key down to the last level. {@link Passes} cancels the compaction when its first pass is
 *       installed, so the tables a step reads are known from the table list.
 *   <li>If RocksDB nevertheless starts with more input than planned, because an entry for that key arrived meanwhile,
 *       {@link Passes} cancels the pass as it begins. So the plan is a limit and not only an estimate.
 * </ul>
 * RocksDB cuts the tables it writes above the last level so that each reaches about {@link #REACH_BYTES} of the next
 * level. That option keeps the passes small, however thinly the deletions are spread.
 *
 * <p>Each pass moves data toward the last level, and no table is compacted twice at one level, so a store to which nothing
 * is applied runs out of steps.
 *
 * <p>The monitor is a leaf lock, held only around bookkeeping. RocksDB frees the database on close even while a
 * compaction runs, so {@link #close()} cancels a running step and waits for it.
 */
final class ValueCompactor {
    /** {@code max_compaction_bytes} of the values. RocksDB's default is 25 tables, 1.6 GiB. */
    static final long REACH_BYTES = 128L << 20;
    /**
     * On top of a pass: a WAL block that a flush preallocates and the preallocated end of a table, 70.4 MiB each. A table
     * above the last level can be twice the target size, so a pass that may cause another compaction there adds half.
     */
    static final long MARGIN_BYTES = 144L << 20;
    private static final byte[] VALUES = "values".getBytes(StandardCharsets.US_ASCII);
    private static final Duration BACKOFF = Duration.ofSeconds(30);
    private static final int MAX_BACKOFF_DOUBLINGS = 4;

    enum Outcome {
        /** A step ran. */
        COMPACTED,
        /** No table above the last level reaches older entries that it could drop. */
        NOTHING_LEFT,
        /** Every remaining step could take more than the room. */
        NO_ROOM,
        /** RocksDB is compacting values itself, a step already runs, or a canceled one was too recent. */
        BUSY,
        /** The step was canceled, by a caller or because it met more than planned, and gave back what it had written. */
        CANCELED
    }

    /**
     * {@code bytes} is the room needed by the step that ran, was canceled or is the smallest that does not fit. For a
     * step that started higher than planned and did not fit, it is what that start needs.
     */
    record Result(Outcome outcome, long bytes) {}

    /** What the planner reads of a table. */
    record Table(String name, int level, long bytes, byte[] smallest, byte[] largest, long entries, long deletions,
            boolean busy) {
        static Table of(LiveFileMetaData file) {
            return new Table(file.fileName(), file.level(), file.size(), file.smallestKey(), file.largestKey(),
                    file.numEntries(), file.numDeletions(), file.beingCompacted());
        }

        /** RocksDB lists a table with a leading slash. */
        private String file() {
            return name.substring(name.lastIndexOf('/') + 1);
        }

        private Attempt attempt() {
            return new Attempt(name, level);
        }

        private boolean spans(byte[] key) {
            return overlaps(key, key);
        }

        private boolean overlaps(byte[] low, byte[] high) {
            return Arrays.compareUnsigned(smallest, high) <= 0 && Arrays.compareUnsigned(largest, low) >= 0;
        }
    }

    /** A table at a level: RocksDB can move a table down without rewriting it. */
    record Attempt(String table, int level) {}

    /**
     * One pass that starts at {@code key} of {@code table} and reads, and so writes, at most {@code bytes}.
     * {@code follow} is for a compaction that RocksDB may start by itself because of what the pass wrote. A step is
     * {@code covered} if a higher level may hold the key, so that RocksDB may start there instead.
     */
    record Step(Table table, byte[] key, boolean covered, long bytes, long follow, double gain) {}

    /** The sizes that bound a pass: {@code max_compaction_bytes} of the values, and the margin. */
    record Limits(long reach, long margin) {
        static final Limits DEFAULT = new Limits(REACH_BYTES, MARGIN_BYTES);

        /** What the output level gains can raise its score so far that RocksDB compacts one of its tables. */
        private long follow(int output, int last) {
            return output < last ? 2 * reach + margin / 2 : 0;
        }
    }

    /** Runs right before RocksDB compacts. A test may throw to stand for a failure or cancel the step. */
    @FunctionalInterface
    interface BeforeStep {
        void beforeStep(Step step) throws RocksDBException;
    }

    /**
     * Ends a step after its first pass, and at once if that pass reads more than planned. RocksDB calls it from its own
     * threads without holding its mutex, before it starts another pass. The store registers it when it opens the database
     * and closes it after the database.
     */
    static final class Passes extends AbstractEventListener {
        private final Path directory;
        /** The running step, or null. */
        private Running running;

        Passes(Path directory) {
            super(EnabledEventCallback.ON_COMPACTION_BEGIN, EnabledEventCallback.ON_COMPACTION_COMPLETED);
            this.directory = directory;
        }

        private synchronized void watch(Running step) {
            running = step;
        }

        @Override
        public synchronized void onCompactionBegin(RocksDB db, CompactionJobInfo info) {
            var step = running;
            if (step == null || !ofStep(info)) {
                return;
            }
            try {
                long bytes = 0;
                boolean table = false;
                var names = new ArrayList<String>();
                for (String input : info.inputFiles()) {
                    // Paths are as RocksDB joins them, so only the name counts.
                    String name = Path.of(input).getFileName().toString();
                    bytes += Files.size(directory.resolve(name));
                    table |= step.table.file().equals(name);
                    names.add(name);
                }
                step.other = !table;
                // A step into the last level plans no room for a compaction that follows. If RocksDB starts at a higher
                // level instead, one may follow.
                long follow = step.limits.follow(info.outputLevel(), step.last);
                if (bytes > step.planned || Math.addExact(bytes, follow) > step.room) {
                    step.blocked = new Blocked(names, bytes, follow);
                    step.overrun = true;
                }
            } catch (IOException | RuntimeException unknown) {
                // Without its size the pass is not known to fit. The step reports the failure.
                step.failure = unknown;
                step.overrun = true;
            }
            if (step.overrun) {
                step.options.setCanceled(true);
            }
        }

        @Override
        public synchronized void onCompactionCompleted(RocksDB db, CompactionJobInfo info) {
            var step = running;
            if (step != null && ofStep(info) && info.status().getCode() == org.rocksdb.Status.Code.Ok) {
                step.passed = true;
                step.options.setCanceled(true);
            }
        }

        private static boolean ofStep(CompactionJobInfo info) {
            return info.compactionReason() == CompactionReason.kManualCompaction
                    && Arrays.equals(VALUES, info.columnFamilyName());
        }
    }

    /** A step of a table from one of its ends. */
    record Start(Attempt attempt, java.nio.ByteBuffer key) {
        private static Start of(Table table, byte[] key) {
            return new Start(table.attempt(), java.nio.ByteBuffer.wrap(key));
        }
    }

    /** While the tables {@code inputs} exist, a step reads {@code bytes}, and RocksDB may then add {@code follow}. */
    private record Blocked(List<String> inputs, long bytes, long follow) {
        private boolean holds(List<Table> tables) {
            return inputs.stream().allMatch(input -> tables.stream().anyMatch(table -> table.file().equals(input)));
        }
    }

    /** The native options of a running step, through which it is canceled. */
    private static final class Running {
        /** RocksDB reads the flag of a running pass only if it was set before: the first call creates it. */
        private final CompactRangeOptions options =
                new CompactRangeOptions().setExclusiveManualCompaction(false).setCanceled(false);
        /** The table to compact and the bytes its pass may read. */
        private volatile Table table;
        private volatile long planned;
        /** What its pass and a compaction that follows may take, and what the pass is checked against. */
        private volatile long room;
        private final Limits limits;
        private final int last;
        /** Its pass reads other tables than planned, because a higher level held the key. */
        private volatile boolean other;
        /** Its pass would have read more than planned, or it and what may follow do not fit. */
        private volatile boolean overrun;
        /** What its pass would have needed. Set with {@code overrun}. */
        private volatile Blocked blocked;
        /** The input of its pass could not be read. */
        private volatile Exception failure;
        /** Its pass is installed. */
        private volatile boolean passed;
        private volatile boolean canceled;

        Running(Limits limits, int last) {
            this.limits = limits;
            this.last = last;
        }

        void cancel() {
            canceled = true;
            options.setCanceled(true);
        }
    }

    private final RocksDB db;
    private final ColumnFamilyHandle values;
    private final Passes passes;
    private final Limits limits;
    private final LongSupplier clock;
    private final int last;
    private final Set<Attempt> done = new HashSet<>();
    /** Tables for which RocksDB found nothing to compact. Another step changes what they meet. */
    private final Set<Attempt> deferred = new HashSet<>();
    /** Steps that met more than planned, so that the next plan counts what they need or takes the table's other end. */
    private final HashMap<Start, Blocked> blocked = new HashMap<>();
    private Running running;
    private boolean closed;
    private int cancels;
    private long notBefore;

    ValueCompactor(RocksDB db, ColumnFamilyHandle values, Passes passes) {
        this(db, values, passes, Limits.DEFAULT, System::nanoTime);
    }

    ValueCompactor(RocksDB db, ColumnFamilyHandle values, Passes passes, Limits limits, LongSupplier clock) {
        this.db = db;
        this.values = values;
        this.passes = passes;
        this.limits = limits;
        this.clock = clock;
        try (var options = RocksPointStore.familyOptions()) {
            last = options.numLevels() - 1;
        }
    }

    /** Runs the best step that needs at most {@code room} bytes. Callers hold no lock: this takes as long as the step. */
    Result step(long room, BeforeStep hook) throws IOException {
        var current = new Running(limits, last);
        synchronized (this) {
            if (closed || running != null || (cancels > 0 && clock.getAsLong() - notBefore < 0)) {
                current.options.close();
                if (closed) {
                    throw new StorageErrors.Inactive("The store generation is closed");
                }
                return new Result(Outcome.BUSY, 0);
            }
            running = current;
        }
        Step step = null;
        long needed = 0;
        try {
            var tables = db.getLiveFilesMetaData().stream()
                    .filter(file -> Arrays.equals(VALUES, file.columnFamilyName())).map(Table::of).toList();
            if (tables.stream().anyMatch(Table::busy)) {
                return new Result(Outcome.BUSY, 0);
            }
            blocked.values().removeIf(each -> !each.holds(tables));
            var all = steps(tables, Math.toIntExact(db.getLongProperty(values, "rocksdb.base-level")), last,
                    limits, blocked::get).stream()
                    .filter(candidate -> !done.contains(candidate.table().attempt())).toList();
            var steps = all.stream().filter(candidate -> !deferred.contains(candidate.table().attempt())).toList();
            if (steps.isEmpty()) {
                // Deferred tables get another try at the next request.
                deferred.clear();
                return new Result(all.isEmpty() ? Outcome.NOTHING_LEFT : Outcome.BUSY, 0);
            }
            // A flush of the memtable, and what is applied until the step starts is within the margin.
            long fixed = Math.addExact(limits.margin(), db.getLongProperty(values, "rocksdb.cur-size-all-mem-tables"));
            var fitting = steps.stream().filter(candidate -> needed(candidate, fixed) <= room).findFirst();
            if (fitting.isEmpty()) {
                deferred.clear();
                return new Result(Outcome.NO_ROOM,
                        steps.stream().mapToLong(candidate -> needed(candidate, fixed)).min().orElseThrow());
            }
            step = fitting.get();
            needed = needed(step, fixed);
            current.table = step.table();
            current.planned = step.bytes();
            current.room = room - fixed;
            passes.watch(current);
            hook.beforeStep(step);
            db.compactRange(values, step.key(), step.key(), current.options);
            if (current.failure != null) {
                throw unreadable(current.failure);
            }
            if (!current.passed) {
                // RocksDB found nothing to compact at the key: the tables changed after the plan.
                deferred.add(step.table().attempt());
                return new Result(Outcome.BUSY, 0);
            }
            return completed(step, current, needed);
        } catch (RocksDBException failure) {
            if (current.failure != null) {
                throw unreadable(current.failure);
            }
            if (step != null && !isStorageFailure(failure)) {
                if (current.passed) {
                    return completed(step, current, needed);
                }
                if (current.canceled || current.overrun) {
                    deleteLeftovers();
                }
                if (current.canceled) {
                    return canceled(needed);
                }
                if (current.overrun) {
                    blocked.put(Start.of(step.table(), step.key()), current.blocked);
                    // The memtable and the margin, which the room of the pass leaves out, belong to the need.
                    return new Result(Outcome.CANCELED, Math.addExact(room - current.room,
                            Math.addExact(current.blocked.bytes(), current.blocked.follow())));
                }
            }
            throw new IOException("Compacting deleted values failed", failure);
        } finally {
            passes.watch(null);
            synchronized (this) {
                running = null;
                current.options.close();
                notifyAll();
            }
        }
    }

    private synchronized Result completed(Step step, Running run, long needed) {
        if (!run.other) {
            done.add(step.table().attempt());
        }
        deferred.clear();
        cancels = 0;
        return new Result(Outcome.COMPACTED, needed);
    }

    /** What canceled the step may last or come again, so the next one waits, longer each time. */
    private synchronized Result canceled(long needed) {
        notBefore = clock.getAsLong() + (BACKOFF.toNanos() << Math.min(cancels, MAX_BACKOFF_DOUBLINGS));
        cancels++;
        return new Result(Outcome.CANCELED, needed);
    }

    /**
     * Removes the tables that a canceled pass had finished. RocksDB leaves them until it next scans its directory, which
     * after a failed compaction it does at once, but not after a canceled one. Turning file deletions off and on again
     * makes it scan. The calls nest, so a capture that holds deletions off meanwhile only delays the scan to its end.
     * The scan spares the tables written since the start of any flush or compaction that still runs; the next one takes
     * them.
     */
    private void deleteLeftovers() throws IOException {
        try {
            db.disableFileDeletions();
            db.enableFileDeletions();
        } catch (RocksDBException failure) {
            throw new IOException("Removing the files of a canceled compaction failed", failure);
        }
    }

    private static IOException unreadable(Exception failure) {
        return new IOException("Reading the sizes of a compaction's tables failed", failure);
    }

    private static boolean isStorageFailure(RocksDBException failure) {
        return switch (StorageErrors.classify(failure)) {
            case IO_ERROR, CORRUPTION, OUT_OF_SPACE -> true;
            case TRANSFER, VALIDATION, STATE -> false;
        };
    }

    /** The room above the reserve that a step needs. */
    private static long needed(Step step, long fixed) {
        return Math.addExact(Math.addExact(step.bytes(), step.follow()), fixed);
    }

    /** Asks a running step to stop. The step then removes what it has written. */
    synchronized void cancel() {
        if (running != null) {
            running.cancel();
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
     * The passes that bring entries closer to older ones below them: first those that no higher table may get in the way
     * of, first those of tables with deletions, then by the space they may free per byte written.
     *
     * @param base the level that RocksDB compacts level 0 into
     */
    static List<Step> steps(List<Table> tables, int base, int last, Limits limits) {
        return steps(tables, base, last, limits, start -> null);
    }

    /**
     * As above, but a step that met more than planned from one end of its table counts what it met, and starts at the
     * other end if that needs less.
     */
    private static List<Step> steps(List<Table> tables, int base, int last, Limits limits,
            java.util.function.Function<Start, Blocked> blocked) {
        var levels = new HashMap<Integer, List<Table>>();
        for (var table : tables) {
            levels.computeIfAbsent(table.level(), level -> new ArrayList<>()).add(table);
        }
        var steps = new ArrayList<Step>();
        for (var table : tables) {
            if (table.level() == last) {
                // RocksDB drops the deletions of the last level by itself.
                continue;
            }
            var older = tables.stream().filter(other -> other != table && other.level() >= table.level()
                    && other.overlaps(table.smallest(), table.largest())).toList();
            if (older.isEmpty()) {
                continue;
            }
            // Often one end lies outside every higher table. If not, a higher table still rarely holds just this key.
            boolean covered = covered(table.smallest(), table, tables);
            byte[] key = covered ? table.largest() : table.smallest();
            covered = covered && covered(key, table, tables);
            long olderEntries = older.stream().mapToLong(Table::entries).sum();
            double freed = bytes(older) * Math.min(1, (double) table.entries() / Math.max(1, olderEntries));
            var step = from(key, covered, table, levels, base, last, limits, freed, blocked);
            if (blocked.apply(Start.of(table, key)) != null) {
                byte[] end = key == table.smallest() ? table.largest() : table.smallest();
                var other = from(end, covered(end, table, tables), table, levels, base, last, limits, freed, blocked);
                step = needed(other, 0) < needed(step, 0) ? other : step;
            }
            steps.add(step);
        }
        steps.sort(Comparator.comparing(Step::covered).thenComparing(step -> step.table().deletions() == 0)
                .thenComparing(Comparator.comparingDouble(Step::gain).reversed())
                .thenComparing(step -> step.table().name()));
        return steps;
    }

    private static Step from(byte[] key, boolean covered, Table table, Map<Integer, List<Table>> levels, int base,
            int last, Limits limits, double freed, java.util.function.Function<Start, Blocked> blocked) {
        int output = table.level() == 0 ? base : table.level() + 1;
        long bytes = pass(key, levels, table.level(), output, limits.reach());
        long follow = limits.follow(output, last);
        var known = blocked.apply(Start.of(table, key));
        if (known != null) {
            // The pass starts as planned or as it did before, so the need is the larger of the two, not a mix of both.
            long need = Math.max(Math.addExact(bytes, follow), Math.addExact(known.bytes(), known.follow()));
            bytes = Math.max(bytes, known.bytes());
            follow = need - bytes;
        }
        return new Step(table, key, covered, bytes, follow, freed / Math.max(1, bytes));
    }

    /** Whether a higher table spans the key, so that it may hold it. */
    private static boolean covered(byte[] key, Table table, List<Table> tables) {
        return tables.stream().anyMatch(other -> other.level() < table.level() && other.spans(key));
    }

    /** The most a pass from {@code key} reads: the tables RocksDB must take, or what it may add to them. */
    private static long pass(byte[] key, Map<Integer, List<Table>> levels, int input, int output, long reach) {
        var above = levels.getOrDefault(input, List.of());
        var below = levels.getOrDefault(output, List.of());
        // Level 0 tables overlap, and tables of a lower level can share a boundary key: RocksDB takes them together.
        var taken = closure(above, key, key);
        byte[] low = taken.stream().map(Table::smallest).min(Arrays::compareUnsigned).orElseThrow();
        byte[] high = taken.stream().map(Table::largest).max(Arrays::compareUnsigned).orElseThrow();
        long needed = bytes(taken) + bytes(closure(below, low, high));
        // It adds neighbors of the input level while the whole pass stays below twice the bound.
        return Math.max(needed, Math.min(2 * reach, bytes(above) + bytes(below)));
    }

    /** The tables that overlap the range, and those that overlap these, and so on. */
    private static Set<Table> closure(List<Table> tables, byte[] low, byte[] high) {
        var taken = new HashSet<Table>();
        boolean grew = true;
        while (grew) {
            grew = false;
            for (var table : tables) {
                if (!taken.contains(table) && table.overlaps(low, high)) {
                    taken.add(table);
                    low = Arrays.compareUnsigned(table.smallest(), low) < 0 ? table.smallest() : low;
                    high = Arrays.compareUnsigned(table.largest(), high) > 0 ? table.largest() : high;
                    grew = true;
                }
            }
        }
        return taken;
    }

    private static long bytes(Iterable<Table> tables) {
        long bytes = 0;
        for (var table : tables) {
            bytes += table.bytes();
        }
        return bytes;
    }
}
