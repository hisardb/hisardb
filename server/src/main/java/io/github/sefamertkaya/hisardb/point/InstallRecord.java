package io.github.sefamertkaya.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * The durable statement that a follower install is about to publish a base at one position. It is written before the
 * publication starts, so a published base beyond the retained log is explained by it after any stop. Restart accepts
 * such a base only when this record names exactly that position. A torn or damaged record counts as absent, which
 * keeps restart at its stricter rule.
 */
final class InstallRecord {
    static final String FILE = "install-base";
    private static final String TEMP = "install-base.tmp";
    private static final int MAGIC = 0x48534942;
    private static final int BYTES = Integer.BYTES + 2 * Long.BYTES + Integer.BYTES;

    private InstallRecord() {}

    static void write(Path voterRoot, long term, long index) throws IOException {
        var body = ByteBuffer.allocate(BYTES).putInt(MAGIC).putLong(term).putLong(index);
        var crc = new CRC32C();
        crc.update(body.array(), 0, BYTES - Integer.BYTES);
        body.putInt((int) crc.getValue()).flip();
        Path temp = voterRoot.resolve(TEMP);
        Files.deleteIfExists(temp);
        try (var out = FileChannel.open(temp, CREATE_NEW, WRITE)) {
            while (body.hasRemaining()) {
                out.write(body);
            }
            out.force(true);
        }
        Files.move(temp, voterRoot.resolve(FILE), ATOMIC_MOVE, REPLACE_EXISTING);
        force(voterRoot);
    }

    static Optional<PointRecoveryWitness.Position> read(Path voterRoot) throws IOException {
        Path file = voterRoot.resolve(FILE);
        if (!Files.isRegularFile(file, NOFOLLOW_LINKS) || Files.size(file) != BYTES) {
            return Optional.empty();
        }
        var body = ByteBuffer.wrap(Files.readAllBytes(file));
        var crc = new CRC32C();
        crc.update(body.array(), 0, BYTES - Integer.BYTES);
        int magic = body.getInt();
        long term = body.getLong();
        long index = body.getLong();
        if (magic != MAGIC || body.getInt() != (int) crc.getValue() || term <= 0 || index < 0) {
            return Optional.empty();
        }
        return Optional.of(new PointRecoveryWitness.Position(term, index));
    }

    static void delete(Path voterRoot) throws IOException {
        boolean removed = Files.deleteIfExists(voterRoot.resolve(FILE));
        removed |= Files.deleteIfExists(voterRoot.resolve(TEMP));
        if (removed) {
            force(voterRoot);
        }
    }

    private static void force(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }
}
