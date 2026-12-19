package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.TreeMap;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M1-21 characterization: which segment file changes of Ratis 3.2.1 survive a power loss. Ratis creates, renames,
 * truncates and deletes segment files without a sync of the directory, and truncates without a sync of the file; it
 * syncs only the data it appends, with {@code fdatasync}. POSIX does not make those metadata changes durable, so each
 * scenario below repeats one Ratis step on a device whose writeback is held, then cuts power and prints what is left.
 *
 * <p>Two controls change metadata and sync nothing. If either change survives the cut, the cut did not lose
 * unsynced metadata and the other observations prove nothing, so the test asserts the controls only.
 */
class RaftLogMetadataDiskFaultIT {
    private static final int KIB = 1024;

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(strings = {"ext4", "ext4-fast_commit", "xfs"})
    @Timeout(600)
    void observeSegmentFileChangesAcrossAPowerLoss(String filesystem) throws Exception {
        DiskFaultDevice.requireAvailable();
        Assumptions.assumeTrue(DiskFaultDevice.canMake(filesystem), "mkfs." + filesystem + " is not installed");
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 512, filesystem)) {
            // Control: a file created and written, nothing synced (no Ratis step does this alone).
            Path a = mount.resolve("a");
            try (var hold = device.holdWriteback()) {
                write(a, 64 * KIB, (byte) 'A', false);
                cut(device, filesystem, "control: create and write, no sync");
            }
            report(filesystem, "control create", a);
            assertEquals("absent", describe(a), "the cut keeps a file whose creation nothing synced");

            // Control: a synced file truncated and renamed, nothing synced after (a truncation with no append after).
            Path g = mount.resolve("g");
            Path gTruncated = mount.resolve("g.truncated");
            write(g, 1024 * KIB, (byte) 'G', true);
            device.sync();
            try (var hold = device.holdWriteback()) {
                truncate(g, 256 * KIB);
                Files.move(g, gTruncated);
                cut(device, filesystem, "control: truncate and rename, no sync");
            }
            report(filesystem, "control truncate, old name", g);
            report(filesystem, "control truncate, new name", gTruncated);
            assertEquals("absent", describe(gTruncated), "the cut keeps a rename nothing synced");

            // StartLogSegment, then WriteLog: a new file, its data synced with fdatasync, the directory never synced.
            Path b = mount.resolve("b");
            try (var hold = device.holdWriteback()) {
                write(b, 64 * KIB, (byte) 'B', true);
                cut(device, filesystem, "new segment: create, write, fdatasync");
            }
            report(filesystem, "new segment after fdatasync", b);

            // FinalizeLogSegment (rename), then the next segment's first WriteLog.
            Path c = mount.resolve("c");
            Path cClosed = mount.resolve("c.closed");
            Path d = mount.resolve("d");
            write(c, 64 * KIB, (byte) 'C', true);
            device.sync();
            try (var hold = device.holdWriteback()) {
                Files.move(c, cClosed);
                write(d, 64 * KIB, (byte) 'D', true);
                cut(device, filesystem, "roll: rename, then a new segment synced");
            }
            report(filesystem, "roll, old name", c);
            report(filesystem, "roll, closed name", cClosed);
            report(filesystem, "roll, next segment", d);

            // TruncateLog (truncate, rename), then StartLogSegment and the first WriteLog after it.
            Path e = mount.resolve("e");
            Path eTruncated = mount.resolve("e.truncated");
            Path f = mount.resolve("f");
            write(e, 1024 * KIB, (byte) 'E', true);
            device.sync();
            try (var hold = device.holdWriteback()) {
                truncate(e, 256 * KIB);
                Files.move(e, eTruncated);
                write(f, 64 * KIB, (byte) 'F', true);
                cut(device, filesystem, "truncation: truncate, rename, then a new segment synced");
            }
            report(filesystem, "truncation, old name", e);
            report(filesystem, "truncation, new name", eTruncated);
            report(filesystem, "truncation, next segment", f);

            // TruncateLog deleting the open segment, then StartLogSegment at the same start index: the same name.
            Path h = mount.resolve("h");
            write(h, 64 * KIB, (byte) 'H', true);
            device.sync();
            try (var hold = device.holdWriteback()) {
                Files.delete(h);
                write(h, 32 * KIB, (byte) 'N', true);
                cut(device, filesystem, "deleted open segment: delete, then the same name created and synced");
            }
            report(filesystem, "same name recreated", h);

            // RaftStorageMetadataFileImpl.persist (term and vote) through AtomicFileOutputStream: write a temporary
            // file, sync it at close, rename it over the old file; the directory is never synced. Ratis replies to a
            // vote request right after it.
            Path meta = mount.resolve("raft-meta");
            write(meta, 4 * KIB, (byte) 'O', true);
            device.sync();
            try (var hold = device.holdWriteback()) {
                replace(meta, (byte) 'V', false);
                cut(device, filesystem, "vote: temporary file synced, renamed over the old one");
            }
            report(filesystem, "vote persisted without a directory sync", meta);
            report(filesystem, "vote's temporary file", mount.resolve("raft-meta.tmp"));

            // The same, then an append into preallocated space of another file, synced with fdatasync, as the next
            // WriteLog does: whether that sync commits the rename.
            Path segment = mount.resolve("segment");
            write(segment, 1024 * KIB, (byte) 0, true);
            device.sync();
            try (var hold = device.holdWriteback()) {
                replace(meta, (byte) 'W', false);
                try (var channel = FileChannel.open(segment, StandardOpenOption.WRITE)) {
                    byte[] entry = new byte[4 * KIB];
                    Arrays.fill(entry, (byte) 'S');
                    channel.write(ByteBuffer.wrap(entry), 0);
                    channel.force(false);
                }
                cut(device, filesystem, "vote, then a log append into preallocated space synced");
            }
            report(filesystem, "vote followed by a preallocated append", meta);

            // With the directory synced after the rename (the proposed patch).
            try (var hold = device.holdWriteback()) {
                replace(meta, (byte) 'X', true);
                cut(device, filesystem, "vote: renamed, then the directory synced");
            }
            report(filesystem, "vote persisted with a directory sync", meta);
        }
    }

    /** What AtomicFileOutputStream does: write and sync a temporary file, rename it over {@code file}. */
    private static void replace(Path file, byte value, boolean syncDirectory) throws IOException {
        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        // A temporary file an earlier cut left behind is replaced, as Ratis's stream truncates it.
        Files.deleteIfExists(temporary);
        byte[] bytes = new byte[4 * KIB];
        Arrays.fill(bytes, value);
        try (var channel = FileChannel.open(temporary, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(bytes));
            channel.force(true);
        }
        Files.move(temporary, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        if (syncDirectory) {
            try (var directory = FileChannel.open(file.getParent(), StandardOpenOption.READ)) {
                directory.force(true);
            }
        }
    }

    private static void cut(DiskFaultDevice device, String filesystem, String scenario)
            throws IOException, InterruptedException {
        var cut = device.cut();
        System.out.printf("M1-21 %s | cut after %s: %d sectors dropped%n", filesystem, scenario, cut.droppedSectors());
    }

    private static void report(String filesystem, String what, Path file) throws IOException {
        System.out.printf("M1-21 %s | %s | %s%n", filesystem, what, describe(file));
    }

    /** Creates {@code file}, writes {@code size} bytes of {@code value} and, if asked, syncs its data only. */
    private static void write(Path file, int size, byte value, boolean fdatasync) throws IOException {
        byte[] bytes = new byte[size];
        Arrays.fill(bytes, value);
        try (var channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            var buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            if (fdatasync) {
                channel.force(false);
            }
        }
    }

    /** What Ratis's {@code FileUtils.truncateFile} does: truncate, no sync. */
    private static void truncate(Path file, long length) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(length);
        }
    }

    /** "absent", or the size and a count of each byte value, for example "65536 bytes: B x65536". */
    private static String describe(Path file) throws IOException {
        if (!Files.exists(file)) {
            return "absent";
        }
        byte[] bytes = Files.readAllBytes(file);
        var counts = new TreeMap<Integer, Integer>();
        for (byte b : bytes) {
            counts.merge(b & 0xff, 1, Integer::sum);
        }
        var text = new StringBuilder(bytes.length + " bytes:");
        counts.forEach((value, count) -> text.append(' ')
                .append(value >= 32 && value < 127 ? String.valueOf((char) (int) value) : Integer.toString(value))
                .append(" x").append(count));
        return text.toString();
    }
}
