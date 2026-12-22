package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.nio.file.ExtendedOpenOption;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * M1-20 characterization of the Linux kernel on the disk fault runner: what a file holds, in the page cache and on
 * the device, after a sync failed with EIO and the device became healthy again without a remount, which is what a
 * container restarted on the same node sees. The decision on how a restart learns what the device holds rests on
 * these observations; the test prints every one of them and asserts only the failed sync it sets up.
 *
 * <p>Each file is laid out like a Ratis segment: zeros written and synced ahead (Ratis preallocates by writing
 * zeros), then entries written over them. The new data goes over the zeros while writes fail, and the sync fails.
 */
class FailedSyncPageCacheDiskFaultIT {
    private static final int MIB = 1 << 20;
    private static final int SEGMENT = 8 * MIB;
    private static final int CHUNK = 256 * 1024;

    @TempDir
    Path directory;

    @Test
    @Timeout(300)
    void observeAFailedSyncOnTheSameKernel() throws Exception {
        DiskFaultDevice.requireAvailable();
        Path mount = Files.createDirectory(directory.resolve("disk"));
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), mount, 256)) {
            Path plain = mount.resolve("plain");
            Path rewritten = mount.resolve("rewritten");
            Path appended = mount.resolve("appended");
            // The new data makes these longer (M1-31): the blocks are allocated by the writeback that fails.
            Path appendedRewritten = mount.resolve("appended-rewritten");
            Path appendedCopied = mount.resolve("appended-copied");
            Path[] files = {plain, rewritten, appended, appendedRewritten, appendedCopied};
            for (Path file : new Path[] {plain, rewritten}) {
                try (var channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                    writeFully(channel, pattern(SEGMENT, (byte) 0), 0);
                    writeFully(channel, pattern(MIB, (byte) 'A'), 0);
                    channel.force(true);
                }
            }
            for (Path file : new Path[] {appended, appendedRewritten, appendedCopied}) {
                try (var channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                    writeFully(channel, pattern(MIB, (byte) 'A'), 0);
                    channel.force(true);
                }
            }
            device.sync();

            device.failWrites();
            for (Path file : files) {
                try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                    writeFully(channel, pattern(CHUNK, (byte) 'B'), MIB);
                    var failed = assertThrows(IOException.class, () -> channel.force(true),
                            "the sync of " + file.getFileName() + " fails while writes fail");
                    report(file, "first sync while writes fail", failed.toString());
                }
            }
            device.healWrites();

            for (Path file : files) {
                report(file, "size after healing", Long.toString(Files.size(file)));
                report(file, "cached read of the new range", describe(readCached(file, MIB, CHUNK)));
                report(file, "direct read of the new range", describe(readDirect(file, MIB, CHUNK)));
                report(file, "sync on a new descriptor", syncOutcome(file));
                report(file, "second sync on a new descriptor", syncOutcome(file));
            }

            // The remedy under test: rewrite the range through the page cache, which marks it dirty again, then sync.
            byte[] cached = readCached(rewritten, 0, SEGMENT);
            try (var channel = FileChannel.open(rewritten, StandardOpenOption.WRITE)) {
                writeFully(channel, ByteBuffer.wrap(cached), 0);
                channel.force(true);
            }
            report(rewritten, "direct read after the rewrite and sync", describe(readDirect(rewritten, MIB, CHUNK)));

            byte[] longer = readCached(appendedRewritten, 0, MIB + CHUNK);
            try (var channel = FileChannel.open(appendedRewritten, StandardOpenOption.WRITE)) {
                writeFully(channel, ByteBuffer.wrap(longer), 0);
                channel.force(true);
            }
            report(appendedRewritten, "direct read after the rewrite and sync",
                    describe(readDirect(appendedRewritten, MIB, CHUNK)));
            Path copy = mount.resolve("copy");
            try (var channel = FileChannel.open(copy, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                writeFully(channel, ByteBuffer.wrap(readCached(appendedCopied, 0, MIB + CHUNK)), 0);
                channel.force(true);
            }
            Files.move(copy, appendedCopied, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            try (var channel = FileChannel.open(mount, StandardOpenOption.READ)) {
                channel.force(true);
            }
            report(appendedCopied, "direct read after the copy and rename",
                    describe(readDirect(appendedCopied, MIB, CHUNK)));

            var cut = device.cut();
            System.out.printf("M1-20 power-loss cut: %d sectors dropped, %d ms%n", cut.droppedSectors(), cut.millis());
            for (Path file : files) {
                report(file, "size after the cut", Long.toString(Files.size(file)));
                report(file, "read of the new range after the cut",
                        describe(readCached(file, MIB, (int) Math.min(CHUNK, Math.max(0, Files.size(file) - MIB)))));
            }
        }
    }

    private static void report(Path file, String what, String observed) {
        System.out.printf("M1-20 %s | %s | %s%n", file.getFileName(), what, observed);
    }

    private static String syncOutcome(Path file) {
        try (var channel = FileChannel.open(file, StandardOpenOption.READ)) {
            channel.force(true);
            return "succeeded";
        } catch (IOException failed) {
            return "failed: " + failed;
        }
    }

    private static ByteBuffer pattern(int size, byte value) {
        byte[] bytes = new byte[size];
        Arrays.fill(bytes, value);
        return ByteBuffer.wrap(bytes);
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long at = position;
        while (buffer.hasRemaining()) {
            at += channel.write(buffer, at);
        }
    }

    private static byte[] readCached(Path file, long position, int length) throws IOException {
        var buffer = ByteBuffer.allocate(length);
        try (var channel = FileChannel.open(file, StandardOpenOption.READ)) {
            while (buffer.hasRemaining() && channel.read(buffer, position + buffer.position()) > 0) {
                // Keep reading until the range or the file ends.
            }
        }
        return Arrays.copyOf(buffer.array(), buffer.position());
    }

    /** Reads with O_DIRECT, which bypasses the page cache for the read: what the device holds. */
    private static byte[] readDirect(Path file, long position, int length) throws IOException {
        int block = Math.toIntExact(Files.getFileStore(file).getBlockSize());
        var buffer = ByteBuffer.allocateDirect(length + block).alignedSlice(block);
        buffer.limit(length);
        try (var channel = FileChannel.open(file, StandardOpenOption.READ, ExtendedOpenOption.DIRECT)) {
            while (buffer.hasRemaining() && channel.read(buffer, position + buffer.position()) > 0) {
                // Keep reading until the range or the file ends.
            }
        }
        byte[] bytes = new byte[buffer.position()];
        buffer.flip().get(bytes);
        return bytes;
    }

    /** Counts each byte value in a range, for example "B x262144" or "0 x131072, B x131072". */
    private static String describe(byte[] bytes) {
        if (bytes.length == 0) {
            return "empty";
        }
        var counts = new java.util.TreeMap<Integer, Integer>();
        for (byte b : bytes) {
            counts.merge(b & 0xff, 1, Integer::sum);
        }
        var text = new StringBuilder();
        counts.forEach((value, count) -> text.append(text.isEmpty() ? "" : ", ")
                .append(value >= 32 && value < 127 ? String.valueOf((char) (int) value) : Integer.toString(value))
                .append(" x").append(count));
        return text.toString();
    }
}
