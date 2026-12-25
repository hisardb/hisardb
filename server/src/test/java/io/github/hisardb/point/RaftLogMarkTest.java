package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedOutputStream;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * What a restart concludes from the Raft log and its mark (M1-51): it cuts a damaged entry only behind the mark, and
 * refuses a log that does not hold what the mark names. The log is that of {@link RaftLogTruncationTest}: entries 0 to
 * 14 in the segments 0-4, 5-9 and an open one from 10, in the terms 1, 2 and 3.
 */
@Timeout(120)
class RaftLogMarkTest {
    private static final SizeInBytes MAX_ENTRY = SizeInBytes.valueOf("4MB");
    private static final int COPY_DISTANCE = 1 << 20;

    @TempDir
    Path directory;
    private Path raft;
    private Path open;

    @BeforeEach
    void write() throws Exception {
        raft = RaftLogTruncationTest.groupDirectory(directory);
        RaftLogTruncationTest.write(raft);
        open = raft.resolve("current").resolve("log_inprogress_10");
        assertEquals(new LogMark.Value(mark().sequence(), 14, 3, LogMark.NO_TRUNCATION), mark());
    }

    /** Every sector of the open segment, zeroed and overwritten, with a mark in the middle of its entries. */
    @Test
    void aDamagedSectorIsCutBehindTheMarkOnly() throws Exception {
        mark(12, 3, LogMark.NO_TRUNCATION);
        // As if more space was allocated for the segment than its entries need.
        byte[] whole = Arrays.copyOf(Files.readAllBytes(open), (int) offset(15) + 2_048);
        int cut = 0;
        int refused = 0;
        for (byte value : new byte[] {0, (byte) 0xFF}) {
            for (int sector = 0; sector < whole.length; sector += 512) {
                byte[] damaged = whole.clone();
                Arrays.fill(damaged, sector, Math.min(sector + 512, whole.length), value);
                if (Arrays.equals(damaged, whole)) {
                    continue;
                }
                Files.write(open, damaged);
                long first = 10;
                while (first < 15 && offset(first + 1) <= sector) {
                    first++;
                }
                String what = "sector " + sector / 512 + " set to " + value + ", entry " + first;
                if (first <= 12) {
                    assertThrows(IOException.class, this::accept, what);
                    assertArrayEquals(damaged, Files.readAllBytes(open), what + " stays as it is");
                    refused++;
                } else {
                    assertEquals(position(3, first - 1), accept().logEnd(), what);
                    assertArrayEquals(Arrays.copyOf(whole, (int) offset(first)), Files.readAllBytes(open), what);
                    cut++;
                }
            }
        }
        System.out.println("M1-51 sectors: " + refused + " refused, " + cut + " cut");
        assertTrue(refused > 100 && cut > 60, refused + " refused, " + cut + " cut");
    }

    /** Lost entries that read as unused space, or a segment that is shorter: nothing looks damaged. */
    @Test
    void aLogThatEndsBeforeTheMarkIsRefusedAlthoughNothingLooksDamaged() throws Exception {
        mark(12, 3, LogMark.NO_TRUNCATION);
        byte[] whole = Files.readAllBytes(open);
        for (long first = 10; first <= 15; first++) {
            byte[] zeroed = whole.clone();
            Arrays.fill(zeroed, (int) offset(first), zeroed.length, (byte) 0);
            for (byte[] content : List.of(zeroed, Arrays.copyOf(whole, (int) offset(first)))) {
                Files.write(open, content);
                if (first <= 12) {
                    assertThrows(StorageErrors.CheckFailed.class, this::accept, "the log ends before " + first);
                } else {
                    assertEquals(position(3, first - 1), accept().logEnd());
                }
                assertArrayEquals(content, Files.readAllBytes(open), "nothing is cut");
            }
        }
        // The first entry of the segment that is not damaged, and still not there.
        Files.delete(open);
        assertThrows(StorageErrors.CheckFailed.class, this::accept);
    }

    @Test
    void aClosedSegmentIsNeverCut() throws Exception {
        Files.delete(open);
        mark(3, 1, LogMark.NO_TRUNCATION);
        Path closed = raft.resolve("current").resolve("log_5-9");
        byte[] content = Files.readAllBytes(closed);
        content[content.length - 100] ^= 1;
        Files.write(closed, content);
        assertThrows(IOException.class, this::accept);
        assertArrayEquals(content, Files.readAllBytes(closed));
    }

    /** An entry that can be read and contradicts the log is no interrupted write. */
    @Test
    void anIntactEntryThatContradictsTheLogIsNotCut() throws Exception {
        mark(12, 3, LogMark.NO_TRUNCATION);
        byte[] whole = Files.readAllBytes(open);
        // Entry 14 follows entry 12.
        byte[] gap = new byte[whole.length - (int) (offset(14) - offset(13))];
        System.arraycopy(whole, 0, gap, 0, (int) offset(13));
        System.arraycopy(whole, (int) offset(14), gap, (int) offset(13), gap.length - (int) offset(13));
        Files.write(open, gap);
        assertThrows(StorageErrors.CheckFailed.class, this::accept);
        assertArrayEquals(gap, Files.readAllBytes(open));
    }

    @Test
    void theMarkMustNameTheTermThatTheLogHolds() throws Exception {
        mark(12, 2, LogMark.NO_TRUNCATION);
        assertThrows(StorageErrors.CheckFailed.class, this::accept);
        mark(12, 0, LogMark.NO_TRUNCATION);
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "only a base covers an entry without a term");
    }

    @Test
    void bothCopiesOfTheMarkMustBeReadable() throws Exception {
        Path file = raft.resolve(LogMark.FILE_NAME);
        byte[] whole = Files.readAllBytes(file);
        for (int copy : new int[] {0, COPY_DISTANCE}) {
            for (int at : new int[] {0, 8, 16, 24, 32, 100, 511}) {
                byte[] damaged = whole.clone();
                damaged[copy + at] ^= 1;
                Files.write(file, damaged);
                assertThrows(StorageErrors.CheckFailed.class, this::accept, "byte " + at + " of the copy at " + copy);
                assertFalse(LogMark.read(raft).readable());
                assertThrows(IOException.class, () -> LogMark.open(raft).close());
            }
            byte[] zeroed = whole.clone();
            Arrays.fill(zeroed, copy, copy + 512, (byte) 0);
            Files.write(file, zeroed);
            assertThrows(StorageErrors.CheckFailed.class, this::accept);
        }
        Files.write(file, Arrays.copyOf(whole, COPY_DISTANCE));
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "the second copy is gone");
        Files.delete(file);
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "a missing mark");
        Files.write(file, whole);
        accept();
    }

    /** The power failed while the mark was written. The log was synced before, so it is whole. */
    @Test
    void differentCopiesAcceptAnUndamagedLogThatReachesBothAndCutNothing() throws Exception {
        Path file = raft.resolve(LogMark.FILE_NAME);
        mark(12, 3, LogMark.NO_TRUNCATION);
        byte[] older = Files.readAllBytes(file);
        mark(13, 3, LogMark.NO_TRUNCATION);
        byte[] newer = Files.readAllBytes(file);
        byte[] whole = Files.readAllBytes(open);
        for (boolean firstIsNew : new boolean[] {true, false}) {
            byte[] mixed = (firstIsNew ? newer : older).clone();
            System.arraycopy(firstIsNew ? older : newer, COPY_DISTANCE, mixed, COPY_DISTANCE, 512);
            Files.write(file, mixed);
            assertFalse(LogMark.read(raft).equal());
            assertEquals(position(3, 14), accept().logEnd());
            Files.write(open, Arrays.copyOf(whole, (int) offset(13)));
            assertThrows(StorageErrors.CheckFailed.class, this::accept, "the log ends at 12, before one of the copies");
            byte[] torn = Arrays.copyOf(whole, whole.length - 100);
            Files.write(open, torn);
            assertThrows(StorageErrors.CheckFailed.class, this::accept, "damage behind both copies");
            assertArrayEquals(torn, Files.readAllBytes(open));
            Files.write(open, whole);
        }
    }

    @Test
    void aTruncationExplainsAShorterLogOnlyIfItsLastSegmentEndsAtAnEntry() throws Exception {
        byte[] whole = Files.readAllBytes(open);
        mark(14, 3, 11);
        assertEquals(position(3, 14), accept().logEnd(), "the truncation had not begun");
        for (long last = 10; last <= 13; last++) {
            byte[] shorter = Arrays.copyOf(whole, (int) offset(last + 1));
            Files.write(open, shorter);
            if (last < 11) {
                assertThrows(StorageErrors.CheckFailed.class, this::accept, "an entry that the truncation keeps is gone");
            } else {
                assertEquals(position(3, last), accept().logEnd());
            }
            Files.write(open, Arrays.copyOf(shorter, whole.length));
            assertThrows(StorageErrors.CheckFailed.class, this::accept, "the segment lost its tail after " + last);
        }
        Files.write(open, Arrays.copyOf(whole, whole.length - 100));
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "damage during a truncation");
        Files.write(open, Arrays.copyOf(whole, SegmentedRaftLogFormat.getHeaderLength()));
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "a segment that lost everything");

        // Whole segments go from the last one down.
        mark(14, 3, 3);
        Files.delete(open);
        assertEquals(position(2, 9), accept().logEnd());
        Files.delete(raft.resolve("current").resolve("log_5-9"));
        assertEquals(position(1, 4), accept().logEnd());
        Files.delete(raft.resolve("current").resolve("log_0-4"));
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "entries up to 3 stay");
        mark(14, 3, -1);
        assertNull(accept().logEnd(), "a truncation at the first entry");
    }

    /** A base below acknowledged entries does not excuse their loss. One that covers the mark does. */
    @Test
    void aBaseCoversOnlyWhatItHolds() throws Exception {
        byte[] whole = Files.readAllBytes(open);
        Files.write(open, Arrays.copyOf(whole, (int) offset(14)));
        assertThrows(StorageErrors.CheckFailed.class, () -> accept(position(2, 7)), "entry 14 was acknowledged");
        assertThrows(StorageErrors.CheckFailed.class, () -> accept(position(3, 13)));
        assertEquals(position(3, 13), accept(position(3, 20)).logEnd());
        assertEquals(14, assertThrows(RatisLogRecovery.MarkNotReached.class, () -> accept(position(3, 13))).needed());
        assertEquals(15, assertThrows(RatisLogRecovery.MarkNotReached.class, () -> accept(position(4, 14))).needed(),
                "another entry was committed there, so a later base helps");

        mark(20, 0, LogMark.NO_TRUNCATION);
        assertThrows(StorageErrors.CheckFailed.class, this::accept, "the base that the mark names is gone");
        assertThrows(StorageErrors.CheckFailed.class, () -> accept(position(3, 19)));
        accept(position(3, 20));
        for (Path segment : segments()) {
            Files.delete(segment);
        }
        assertNull(accept(position(3, 20)).logEnd());
        assertThrows(StorageErrors.CheckFailed.class, this::accept);
    }

    /** An installed base that contradicts the log replaces it. A stop between two segments must not refuse the rest. */
    @Test
    void aBaseThatReplacesTheLogCanBeStoppedAnywhere() throws Exception {
        var base = position(8, 12);
        var accepted = accept(base);
        assertEquals(3, accepted.coveredSegments().size());
        mark(14, 3, 12);
        for (Path segment : accepted.coveredSegments()) {
            Files.delete(segment);
            var again = accept(base);
            assertTrue(again.logEnd() == null || again.logEnd().index() < 10);
        }
        write(accept(base));
        assertEquals(new LogMark.Value(mark().sequence(), 12, 0, LogMark.NO_TRUNCATION), mark());
    }

    @Test
    void theSameLogWithoutTheMarkOfTheReplacementIsRefused() throws Exception {
        var base = position(8, 12);
        Files.delete(accept(base).coveredSegments().getFirst());
        assertThrows(StorageErrors.CheckFailed.class, () -> accept(base), "entries 13 and 14 were acknowledged");
    }

    @Test
    void aStartMarksTheEndOfTheLog() throws Exception {
        mark(12, 3, LogMark.NO_TRUNCATION);
        write(accept());
        assertEquals(new LogMark.Value(mark().sequence(), 14, 3, LogMark.NO_TRUNCATION), mark(), "whole entries stay");
        write(accept(position(8, 12)));
        assertEquals(new LogMark.Value(mark().sequence(), 12, 0, LogMark.NO_TRUNCATION), mark());
        assertEquals(List.of(), segments());
    }

    /** Ratis counts what it finds as flushed, so the mark must name exactly that. */
    @Test
    void theLogRefusesToOpenWithAnotherMark() throws Exception {
        for (Runnable mark : List.<Runnable>of(() -> mark(13, 3, LogMark.NO_TRUNCATION), () -> mark(14, 3, 11),
                () -> delete(raft.resolve(LogMark.FILE_NAME)))) {
            mark.run();
            try (var storage = RaftLogTruncationTest.storage(raft)) {
                assertThrows(IOException.class, () -> RaftLogTruncationTest.log(storage,
                        new org.apache.ratis.statemachine.impl.BaseStateMachine()).close());
            }
        }
    }

    private RatisLogRecovery.Accepted accept() throws IOException {
        return accept(null);
    }

    private RatisLogRecovery.Accepted accept(PointRecoveryWitness.Position base) throws IOException {
        RatisLogRecovery.cutTornTail(raft.getParent(), RaftLogTruncationTest.GROUP, MAX_ENTRY);
        return RatisLogRecovery.verify(raft.getParent(), RaftLogTruncationTest.GROUP, RaftLogTruncationTest.INCARNATION,
                null, MAX_ENTRY, List.of(), base, base == null ? List.of() : List.of(base), null);
    }

    private void write(RatisLogRecovery.Accepted accepted) throws IOException {
        RatisLogRecovery.settle(raft.getParent(), RaftLogTruncationTest.GROUP, accepted);
    }

    private void mark(long index, long term, long low) {
        try (var mark = LogMark.open(raft)) {
            mark.write(index, term, low);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static void delete(Path file) {
        try {
            Files.delete(file);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private LogMark.Value mark() throws IOException {
        var copies = LogMark.read(raft);
        assertTrue(copies.equal(), copies.toString());
        return copies.first();
    }

    private List<Path> segments() throws IOException {
        var segments = new ArrayList<Path>();
        try (var files = Files.newDirectoryStream(raft.resolve("current"), "log_*")) {
            files.forEach(segments::add);
        }
        return segments;
    }

    /** Where the entry starts in the open segment. */
    private static long offset(long entry) {
        long offset = SegmentedRaftLogFormat.getHeaderLength();
        for (long index = 10; index < entry; index++) {
            int size = RaftLogTruncationTest.entry(index, 3).getSerializedSize();
            offset += CodedOutputStream.computeUInt32SizeNoTag(size) + size + Integer.BYTES;
        }
        return offset;
    }

    private static PointRecoveryWitness.Position position(long term, long index) {
        return new PointRecoveryWitness.Position(term, index);
    }
}
