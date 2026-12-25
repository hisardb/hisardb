package io.github.hisardb.point;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.raftlog.segmented.LogSegment;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.util.SizeInBytes;

/** Does for a test that opens a bare Ratis log what the start of a voter does: it accepts the log as it is (M1-51). */
final class LogMarks {
    private LogMarks() {}

    /** Writes the mark for the last entry in the group's directory, or for the snapshot if that reaches the log's end. */
    static void accept(Path groupDirectory, long snapshot) throws IOException {
        if (Files.notExists(groupDirectory.resolve(LogMark.FILE_NAME))) {
            LogMark.create(groupDirectory);
        }
        var last = lastEntry(groupDirectory);
        try (var mark = LogMark.open(groupDirectory)) {
            if (last != null && last.getIndex() >= snapshot) {
                mark.write(last.getIndex(), last.getTerm(), LogMark.NO_TRUNCATION);
            } else {
                mark.write(snapshot, 0, LogMark.NO_TRUNCATION);
            }
        }
    }

    /** The bytes that the header and the first {@code entries} entries of an open segment take, or all of its entries. */
    static long end(Path openSegment, int entries) throws IOException {
        var sizes = new java.util.ArrayList<Integer>();
        LogSegment.readSegmentFile(openSegment.toFile(), LogSegmentPath.matchLogSegment(openSegment).getStartEnd(),
                SizeInBytes.valueOf("8MB"), CorruptionPolicy.EXCEPTION, null, entry -> sizes.add(entry.getSerializedSize()));
        long end = org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat.getHeaderLength();
        for (int size : sizes.subList(0, Math.min(entries, sizes.size()))) {
            end += org.apache.ratis.thirdparty.com.google.protobuf.CodedOutputStream.computeUInt32SizeNoTag(size) + size
                    + Integer.BYTES;
        }
        return end;
    }

    static TermIndex lastEntry(Path groupDirectory) throws IOException {
        var last = new AtomicReference<TermIndex>();
        try (var files = Files.list(groupDirectory.resolve("current"))) {
            for (Path file : files.toList()) {
                var segment = LogSegmentPath.matchLogSegment(file);
                if (segment != null) {
                    LogSegment.readSegmentFile(file.toFile(), segment.getStartEnd(), SizeInBytes.valueOf("8MB"),
                            CorruptionPolicy.EXCEPTION, null, entry -> last.accumulateAndGet(position(entry),
                                    (a, b) -> a == null || b.getIndex() > a.getIndex() ? b : a));
                }
            }
        }
        return last.get();
    }

    private static TermIndex position(LogEntryProto entry) {
        return TermIndex.valueOf(entry);
    }
}
