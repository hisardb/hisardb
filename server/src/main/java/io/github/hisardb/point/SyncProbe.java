package io.github.hisardb.point;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * Measures how long a voter's volume takes to make a term and a vote durable. Ratis writes both to a new file, forces
 * it, renames it and forces the directory before the voter answers a vote request, and a candidate starts over when
 * the votes take longer than its election timeout (M1-15). The probe does the same steps on a file of its own in the
 * voter's directory, which lies on the volume of the Raft log.
 */
final class SyncProbe {
    static final String FILE = "sync-probe";
    /** One write can miss a disk that is slow only now and then. */
    private static final int ROUNDS = 3;

    private final Path directory;

    SyncProbe(Path directory) {
        this.directory = directory;
    }

    /** The longest of a few durable writes, in nanoseconds. Removes its file. */
    synchronized long longestNanos() throws IOException {
        Path staged = directory.resolve(FILE + ".tmp");
        Path file = directory.resolve(FILE);
        long longest = 0;
        try {
            for (int round = 0; round < ROUNDS; round++) {
                long started = System.nanoTime();
                try (var channel = FileChannel.open(staged, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING)) {
                    var content = ByteBuffer.allocate(64);
                    while (content.hasRemaining()) {
                        channel.write(content);
                    }
                    channel.force(true);
                }
                Files.move(staged, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                StoreGenerations.syncDirectory(directory);
                longest = Math.max(longest, System.nanoTime() - started);
            }
        } finally {
            Files.deleteIfExists(staged);
            Files.deleteIfExists(file);
        }
        return longest;
    }
}
