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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * The durable statement that follower installs are about to publish bases at some positions. A position is added
 * before its publication starts, so a published base beyond the retained log is explained by it after any stop.
 * Restart accepts such a base only when the record names exactly that position. A position is retired once the log
 * durably holds an entry after it. More than one position can be outstanding: a second install may start before the
 * log passed the first base. A torn or damaged record counts as empty, which keeps restart at its stricter rule.
 * Writes and retirements are serialized by the class lock.
 */
final class InstallRecord {
    static final String FILE = "install-base";
    private static final String TEMP = "install-base.tmp";
    private static final int MAGIC = 0x48534943;
    static final int MAX_POSITIONS = 16;
    private static final int HEADER_BYTES = 2 * Integer.BYTES;
    private static final int POSITION_BYTES = 2 * Long.BYTES;

    private InstallRecord() {}

    /** Adds a position, keeping the outstanding ones. */
    static synchronized void write(Path voterRoot, long term, long index) throws IOException {
        var positions = new ArrayList<>(read(voterRoot));
        positions.removeIf(position -> position.index() == index);
        positions.add(new PointRecoveryWitness.Position(term, index));
        if (positions.size() > MAX_POSITIONS) {
            throw new StorageErrors.CheckFailed("Too many outstanding install positions");
        }
        store(voterRoot, positions);
    }

    /**
     * Replaces every position with exactly this one. A rebuild from a peer uses it before it publishes into a new root
     * (ADR 0011 decision 5): no published base remains that an older position could explain, and adding instead could
     * exhaust the limit across repeated interrupted rebuilds.
     */
    static synchronized void replace(Path voterRoot, long term, long index) throws IOException {
        store(voterRoot, List.of(new PointRecoveryWitness.Position(term, index)));
    }

    /**
     * Removes the positions below {@code bound}, an index that the log durably holds and the store applied, and
     * returns the lowest remaining index or -1. Deletes the file when nothing remains.
     */
    static synchronized long retireBelow(Path voterRoot, long bound) throws IOException {
        var positions = new ArrayList<>(read(voterRoot));
        if (positions.removeIf(position -> position.index() < bound)) {
            if (positions.isEmpty()) {
                delete(voterRoot);
            } else {
                store(voterRoot, positions);
            }
        }
        return positions.stream().mapToLong(PointRecoveryWitness.Position::index).min().orElse(-1);
    }

    static synchronized List<PointRecoveryWitness.Position> read(Path voterRoot) throws IOException {
        Path file = voterRoot.resolve(FILE);
        if (!Files.isRegularFile(file, NOFOLLOW_LINKS)) {
            return List.of();
        }
        long size = Files.size(file);
        long count = (size - HEADER_BYTES - Integer.BYTES) / POSITION_BYTES;
        if (count < 1 || count > MAX_POSITIONS || size != HEADER_BYTES + count * POSITION_BYTES + Integer.BYTES) {
            return List.of();
        }
        var body = ByteBuffer.wrap(Files.readAllBytes(file));
        var crc = new CRC32C();
        crc.update(body.array(), 0, body.capacity() - Integer.BYTES);
        if (body.getInt() != MAGIC || body.getInt() != count
                || body.getInt(body.capacity() - Integer.BYTES) != (int) crc.getValue()) {
            return List.of();
        }
        var positions = new ArrayList<PointRecoveryWitness.Position>();
        for (int i = 0; i < count; i++) {
            long term = body.getLong();
            long index = body.getLong();
            if (term <= 0 || index < 0) {
                return List.of();
            }
            positions.add(new PointRecoveryWitness.Position(term, index));
        }
        return List.copyOf(positions);
    }

    static synchronized void delete(Path voterRoot) throws IOException {
        boolean removed = Files.deleteIfExists(voterRoot.resolve(FILE));
        removed |= Files.deleteIfExists(voterRoot.resolve(TEMP));
        if (removed) {
            force(voterRoot);
        }
    }

    private static void store(Path voterRoot, List<PointRecoveryWitness.Position> positions) throws IOException {
        var sorted = new ArrayList<>(positions);
        sorted.sort(Comparator.comparingLong(PointRecoveryWitness.Position::index));
        var body = ByteBuffer.allocate(HEADER_BYTES + sorted.size() * POSITION_BYTES + Integer.BYTES)
                .putInt(MAGIC).putInt(sorted.size());
        for (var position : sorted) {
            body.putLong(position.term()).putLong(position.index());
        }
        var crc = new CRC32C();
        crc.update(body.array(), 0, body.capacity() - Integer.BYTES);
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

    private static void force(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }
}
