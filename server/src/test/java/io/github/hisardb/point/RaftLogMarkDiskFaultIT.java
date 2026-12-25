package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M1-51 on a real file system: entries that share a sync, and the mark behind them, with power losses and failed syncs.
 * After each one the log goes through what the start of a voter does.
 */
@Timeout(600)
class RaftLogMarkDiskFaultIT {
    private static final int ROUNDS = 10;
    private static final int MOST_WAITING = 200;

    @TempDir
    Path directory;

    static java.util.stream.Stream<String> many() {
        return java.util.stream.IntStream.range(0, Integer.getInteger("hisardb.probe.repeats", 60)).mapToObj(i -> i % 4 == 3 ? "xfs" : "ext4");
    }

    private static volatile long progress;
    private static volatile String step = "none";

    private static void at(String now) {
        step = now;
        progress = System.nanoTime();
    }

    static {
        progress = System.nanoTime();
        var watch = new Thread(() -> {
            try {
                while (System.nanoTime() - progress < 90_000_000_000L) {
                    Thread.sleep(1_000);
                }
                for (int i = 0; i < 2; i++) {
                    var text = new StringBuilder("PROBE HANG at " + step + "\n");
                    Thread.getAllStackTraces().forEach((thread, stack) -> {
                        text.append("PROBE thread ").append(thread.getName()).append(' ').append(thread.getState()).append('\n');
                        for (var frame : stack) {
                            text.append("PROBE    ").append(frame).append('\n');
                        }
                    });
                    System.out.println(text);
                    shell("ps -eo pid,ppid,stat,wchan:40,etimes,args | grep -v '\\]$'");
                    shell("ps -eLo pid,lwp,stat,wchan:40,comm | awk '$3 ~ /^D/'");
                    shell("sudo -n dmsetup info; sudo -n dmsetup table; sudo -n dmsetup udevcookies");
                    shell("sudo -n sh -c 'echo w > /proc/sysrq-trigger'; sleep 1; sudo -n dmesg | tail -250");
                    shell("cat /proc/meminfo | head -40; df -h; grep . /proc/sys/vm/dirty_*; uptime");
                    Thread.sleep(20_000);
                }
            } catch (Exception failure) {
                failure.printStackTrace(System.out);
            }
            System.out.flush();
            Runtime.getRuntime().halt(3);
        }, "probe-watch");
        watch.setDaemon(true);
        watch.start();
    }

    private static void shell(String command) throws Exception {
        Path out = Files.createTempFile("probe", ".txt");
        var process = new ProcessBuilder("timeout", "15", "sh", "-c", command).redirectErrorStream(true)
                .redirectOutput(out.toFile()).start();
        process.waitFor(20, TimeUnit.SECONDS);
        System.out.println("PROBE $ " + command);
        Files.readString(out).lines().forEach(line -> System.out.println("PROBE " + line));
    }

    private DiskFaultDevice device(String filesystem, int megabytes) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        return DiskFaultDevice.create(directory.resolve("disk.img"), mount, megabytes, filesystem);
    }

    /**
     * The power fails while entries are written, synced, marked and truncated. The start never refuses, and the log
     * holds every entry whose write had completed, unless a later truncation dropped it.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("many")
    void everyCompletedWriteSurvivesAPowerLossDuringSharedSyncs(String filesystem) throws Exception {
        long seed = Long.getLong("hisardb.test.seed", System.nanoTime());
        System.out.println("M1-51 power losses, " + filesystem + ", seed " + seed);
        var random = new Random(seed);
        try (var device = device(filesystem, 2_048)) {
            Path raft = empty(directory.resolve("disk"));
            device.sync();
            var written = new Written();
            int shared = 0;
            int tornByPowerLoss = 0;
            int tornOnPurpose = 0;
            try (var hold = device.holdWriteback()) {
                for (int round = 0; round < ROUNDS; round++) {
                    long required;
                    long syncs;
                    long first = written.last + 1;
                    at(filesystem + " round " + round + " opening");
                    try (var storage = RaftLogTruncationTest.storage(raft)) {
                        var machine = new Syncs();
                        var log = log(storage, machine);
                        try {
                            var stop = new CountDownLatch(1);
                            // A tail can be torn on purpose only if the power loss meets no truncation.
                            boolean truncate = round % 2 == 0;
                            var writer = CompletableFuture.runAsync(() -> written.write(log, random, truncate, stop));
                            for (int i = 0; machine.count == 0 && i < 10_000; i++) {
                                TimeUnit.MILLISECONDS.sleep(1);
                            }
                            TimeUnit.MILLISECONDS.sleep(random.nextInt(400));
                            // What completes until here was synced before the device drops anything.
                            required = written.completed();
                            syncs = machine.count;
                            at("drop");
                            device.dropWrites();
                            at("wait for the writer");
                            stop.countDown();
                            writer.get(60, TimeUnit.SECONDS);
                        } finally {
                            at("close");
                            log.close();
                        }
                    }
                    at("cut");
                    device.cut();
                    at("look");
                    var mark = LogMark.read(raft);
                    assertTrue(mark.readable() && mark.first().index() >= required && mark.second().index() >= required,
                            "completed up to " + required + ", marked " + mark);
                    // No power loss tore an entry here so far, so every round but the first does it on purpose if it can.
                    long intact = lastIntact(raft);
                    String tail = round == 0 ? "as it is" : tear(raft, mark);
                    tornByPowerLoss += tail.equals("torn by the power loss") ? 1 : 0;
                    at("start");
                    var end = RaftLogTruncationTest.start(raft).logEnd();
                    at("compare");
                    long last = end == null ? -1 : end.index();
                    System.out.printf("M1-51 %s round %d | from %d, completed %d, found %d, %d syncs, tail %s | %s%n",
                            filesystem, round, first, required, last, syncs, tail, mark);
                    if (tail.equals("torn on purpose")) {
                        tornOnPurpose++;
                        assertEquals(intact, last, "the start cut the torn entry and nothing else");
                    }
                    written.requireIn(raft, required, last);
                    shared += syncs > 0 && required - first > 2 * syncs ? 1 : 0;
                }
            }
            assertTrue(shared > 0, "entries shared syncs in at least one round");
            System.out.println("M1-51 " + filesystem + ": " + tornByPowerLoss + " tails torn by a power loss, " + tornOnPurpose
                    + " on purpose");
            assertTrue(tornOnPurpose + tornByPowerLoss > 0, "the start cut a torn entry in at least one round");
        }
    }

    /** M1-20 with the mark: after a failed sync the page cache shows entries, and a mark, that the device lacks. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs"})
    void aFailedSyncOfTheLogThenARestartOnTheSameKernelThenAPowerLoss(String filesystem) throws Exception {
        try (var device = device(filesystem, 512)) {
            Path raft = empty(directory.resolve("disk"));
            append(raft, 0, 19);
            device.sync();
            failSync(device, raft, 20);
            restartAndCut(device, raft, 19);
        }
    }

    /** The segments lie on another disk, which stays healthy, so only the sync of the mark fails. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs"})
    void aFailedSyncOfTheMarkThenARestartOnTheSameKernelThenAPowerLoss(String filesystem) throws Exception {
        try (var device = device(filesystem, 512)) {
            Path raft = empty(directory.resolve("disk"));
            Path elsewhere = Files.createDirectory(directory.resolve("segments"));
            Path current = raft.resolve("current");
            try (var files = Files.list(current)) {
                for (Path file : files.toList()) {
                    Files.move(file, elsewhere.resolve(file.getFileName()));
                }
            }
            device.bind(elsewhere, current);
            append(raft, 0, 19);
            device.sync();
            failSync(device, raft, 20);
            restartAndCut(device, raft, 19);
        }
    }

    /** Without room for a copy the open segment is shortened in place, and a power loss afterwards changes nothing. */
    @ParameterizedTest
    @ValueSource(strings = {"ext4", "xfs"})
    void aTornEntryIsCutOnAFullVolume(String filesystem) throws Exception {
        try (var device = device(filesystem, 512)) {
            Path mount = directory.resolve("disk");
            Path raft = empty(mount);
            append(raft, 0, 60);
            Path open;
            try (var files = Files.newDirectoryStream(raft.resolve("current"), "log_inprogress_*")) {
                open = files.iterator().next();
            }
            // The last entry lost its end, and the mark is the one from before its sync.
            try (var channel = FileChannel.open(open, StandardOpenOption.WRITE)) {
                channel.truncate(channel.size() - 1_000);
                channel.force(true);
            }
            try (var mark = LogMark.open(raft)) {
                mark.write(59, 1, LogMark.NO_TRUNCATION);
            }
            long torn = Files.size(open);
            try (var filler = FileChannel.open(mount.resolve("filler"), StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)) {
                for (int size = 1 << 20; size >= 512; size /= 2) {
                    var block = java.nio.ByteBuffer.allocate(size);
                    try {
                        while (true) {
                            filler.write(block.clear());
                        }
                    } catch (IOException full) {
                        assertEquals(StorageErrors.Kind.OUT_OF_SPACE, StorageErrors.classify(full));
                    }
                }
                filler.force(true);
            }
            Path probe = mount.resolve("probe");
            assertThrows(IOException.class, () -> Files.write(probe, new byte[(int) torn]), "no room for a copy");
            Files.deleteIfExists(probe);
            assertEquals(59, RaftLogTruncationTest.start(raft).logEnd().index());
            assertTrue(Files.size(open) < torn, "the torn entry is gone");
            long shorter = Files.size(open);
            device.cut();
            assertEquals(shorter, Files.size(open), "the cut is on the device");
            assertEquals(59, RaftLogTruncationTest.start(raft).logEnd().index());
            Files.delete(mount.resolve("filler"));
            append(raft, 60, 61);
            assertEquals(61, RaftLogTruncationTest.start(raft).logEnd().index());
        }
    }

    /** The last entry of a log that nothing damaged, or -1. */
    private static long lastIntact(Path raft) {
        try {
            var last = LogMarks.lastEntry(raft);
            return last == null ? -1 : last.getIndex();
        } catch (IOException | RuntimeException damaged) {
            return -1;
        }
    }

    /** Leaves half an entry behind the last one, unless the start could not cut it or the power loss tore one. */
    private static String tear(Path raft, LogMark.Copies mark) throws Exception {
        if (!mark.equal() || mark.first().truncating()) {
            return "of a truncation or a mark write";
        }
        try (var files = Files.newDirectoryStream(raft.resolve("current"), "log_inprogress_*")) {
            for (Path open : files) {
                long end;
                try {
                    end = LogMarks.end(open, Integer.MAX_VALUE);
                } catch (IOException | RuntimeException damaged) {
                    return "torn by the power loss";
                }
                byte[] half = new byte[5_000];
                Arrays.fill(half, (byte) 0x7F);
                try (var channel = FileChannel.open(open, StandardOpenOption.WRITE)) {
                    channel.write(java.nio.ByteBuffer.wrap(half), end);
                    channel.force(true);
                }
                return "torn on purpose";
            }
        }
        return "without an open segment";
    }

    private static void failSync(DiskFaultDevice device, Path raft, long index) throws Exception {
        try (var storage = RaftLogTruncationTest.storage(raft)) {
            var failed = new CountDownLatch(1);
            var log = log(storage, new BaseStateMachine() {
                @Override
                public void notifyLogFailed(Throwable cause, LogEntryProto entry) {
                    System.out.println("M1-51 the log failed: " + cause);
                    failed.countDown();
                }
            });
            boolean healed = false;
            device.failWrites();
            try {
                var write = log.appendEntry(RaftLogTruncationTest.entry(index, 1));
                assertThrows(Exception.class, () -> write.get(30, TimeUnit.SECONDS));
                assertTrue(failed.await(10, TimeUnit.SECONDS));
                assertEquals(index - 1, log.getFlushIndex());
                // A voter halts here and closes nothing. Closing the log while writes fail syncs metadata, and that
                // stops the whole file system.
                device.healWrites();
                healed = true;
                long lacking = DiskFaultDevice.bytesNotOnDevice(raft.resolve(LogMark.FILE_NAME));
                try (var files = Files.newDirectoryStream(raft.resolve("current"), "log_inprogress_*")) {
                    for (Path file : files) {
                        lacking += DiskFaultDevice.bytesNotOnDevice(file);
                    }
                }
                System.out.println("M1-51 the page cache shows " + LogMark.read(raft) + ", bytes that the device lacks: "
                        + lacking);
                assertTrue(lacking > 0, "the page cache shows what the device lacks");
            } finally {
                if (!healed) {
                    device.healWrites();
                }
                try {
                    log.close();
                } catch (IOException | RuntimeException expected) {
                    System.out.println("M1-51 closing the failed log: " + expected);
                }
            }
        }
    }

    /** What the restarted voter counts as synced has to be on the device. */
    private static void restartAndCut(DiskFaultDevice device, Path raft, long least) throws Exception {
        var end = RaftLogTruncationTest.start(raft).logEnd();
        assertTrue(end.index() >= least, end.toString());
        try (var storage = RaftLogTruncationTest.storage(raft); var log = log(storage, new BaseStateMachine())) {
            assertEquals(end.index(), log.getFlushIndex());
        }
        device.cut();
        var mark = LogMark.read(raft);
        assertTrue(mark.equal(), mark.toString());
        assertEquals(end.index(), mark.first().index(), "the mark reached the device");
        assertFalse(mark.first().truncating());
        assertEquals(end, RaftLogTruncationTest.start(raft).logEnd());
        append(raft, end.index() + 1, end.index() + 3);
    }

    private static Path empty(Path mount) throws Exception {
        Path raft = RaftLogTruncationTest.groupDirectory(mount);
        FirstStart.format(mount, RaftLogTruncationTest.GROUP);
        Files.writeString(raft.resolve("current").resolve("raft-meta"), "term=1000000\nvotedFor=\n");
        return raft;
    }

    private static void append(Path raft, long first, long last) throws Exception {
        try (var storage = RaftLogTruncationTest.storage(raft); var log = log(storage, new BaseStateMachine())) {
            for (long index = first; index <= last; index++) {
                log.appendEntry(RaftLogTruncationTest.entry(index, 1)).get(30, TimeUnit.SECONDS);
            }
        }
    }

    private static SegmentedRaftLog log(org.apache.ratis.server.storage.RaftStorage storage, BaseStateMachine machine)
            throws Exception {
        var properties = new RaftProperties();
        RaftServerConfigKeys.Log.setForceSyncNum(properties, 128);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("8MB"));
        return RaftLogTruncationTest.log(storage, machine, properties);
    }

    /** Counts the syncs of the log. */
    private static final class Syncs extends BaseStateMachine
            implements org.apache.ratis.statemachine.StateMachine.DataApi {
        private volatile long count;

        @Override
        public CompletableFuture<Void> flush(long index) {
            count++;
            return CompletableFuture.completedFuture(null);
        }
    }

    /** The entries that the log was given last at each index, and which of them completed. */
    private static final class Written {
        private final TreeMap<Long, Long> terms = new TreeMap<>();
        private long completed = -1;
        private long last = -1;
        private long term = 1;
        /** Nothing up to here is truncated anymore. */
        private long floor = -1;

        synchronized long completed() {
            floor = completed;
            return completed;
        }

        /** Returns false if the batch would truncate what must be found after the power loss. */
        private synchronized boolean issued(List<LogEntryProto> batch) {
            long first = batch.getFirst().getIndex();
            if (first <= floor) {
                return false;
            }
            terms.tailMap(first, true).clear();
            completed = Math.min(completed, first - 1);
            batch.forEach(entry -> terms.put(entry.getIndex(), entry.getTerm()));
            last = batch.getLast().getIndex();
            return true;
        }

        private synchronized void complete(long index, long itsTerm) {
            if (Long.valueOf(itsTerm).equals(terms.get(index))) {
                completed = Math.max(completed, index);
            }
        }

        void write(SegmentedRaftLog log, Random random, boolean truncate, CountDownLatch stop) {
            var waiting = new Semaphore(MOST_WAITING);
            try {
                while (stop.getCount() > 0) {
                    long first = last + 1;
                    if (truncate && first > 10 && random.nextInt(40) == 0) {
                        first -= 1 + random.nextInt(10);
                        term++;
                    }
                    var batch = new ArrayList<LogEntryProto>();
                    int count = 1 + random.nextInt(8);
                    for (int i = 0; i < count; i++) {
                        batch.add(RaftLogTruncationTest.entry(first + i, term));
                    }
                    while (!waiting.tryAcquire(count, 100, TimeUnit.MILLISECONDS)) {
                        if (stop.getCount() == 0) {
                            return;
                        }
                    }
                    if (!issued(batch)) {
                        waiting.release(count);
                        continue;
                    }
                    long itsTerm = term;
                    long end = batch.getLast().getIndex();
                    log.append(batch).getLast().whenComplete((index, failure) -> {
                        if (failure == null) {
                            complete(end, itsTerm);
                        }
                        waiting.release(count);
                    });
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        /** Compares the log after a power loss, and goes on from what it holds. */
        void requireIn(Path raft, long required, long found) throws Exception {
            assertTrue(found >= required, "completed up to " + required + ", found up to " + found);
            try (var storage = RaftLogTruncationTest.storage(raft); var log = log(storage, new BaseStateMachine())) {
                long[] wrong = java.util.stream.LongStream.rangeClosed(0, required).filter(index -> {
                    var entry = log.getTermIndex(index);
                    return entry == null || entry.getTerm() != terms.get(index);
                }).toArray();
                assertEquals("[]", Arrays.toString(wrong), "every completed entry has its term");
                terms.clear();
                for (long index = 0; index <= found; index++) {
                    terms.put(index, log.getTermIndex(index).getTerm());
                }
            }
            last = found;
            completed = found;
            term++;
        }
    }
}
