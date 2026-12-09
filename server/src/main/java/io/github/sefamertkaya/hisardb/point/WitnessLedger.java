package io.github.sefamertkaya.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * The voter's applied-position witnesses, kept in one small file instead of in old store generations (ADR 0006
 * decision 1). A restart reads it with the generations, has the retained log verified against all of them, writes the
 * positions the log matched together with the highest witness and the base, and only then retires the generations.
 *
 * <p>The file holds a magic number, a format version, the cluster incarnation, the positions in index order and a
 * SHA-256 of everything before it. It is replaced as a whole: temporary file, fsync, rename, directory fsync. A file
 * that is present but cannot be read, or whose digest, incarnation or positions do not check, refuses the start: unlike
 * the install record, losing it would silently weaken the check.
 */
final class WitnessLedger {
    static final String FILE = "point-witnesses";
    static final String TEMP = "point-witnesses.tmp";
    private static final int MAGIC = 0x48535757;
    private static final int VERSION = 1;
    private static final int DIGEST_BYTES = 32;
    private static final int HEADER_BYTES = 3 * Integer.BYTES + PointCommand.IDENTITY_BYTES;
    private static final int POSITION_BYTES = 2 * Long.BYTES;

    /**
     * At most this many positions are kept, the highest ones. The ledger grows by about one position per restart until
     * a checkpoint lets the log purge, so the bound is reached only after thousands of restarts without one. Keeping the
     * highest positions loses no strength: the retained log is contiguous, and holding the highest position at its term
     * means holding the entry that every lower position was applied before.
     */
    static final int MAX_POSITIONS = 4096;

    private WitnessLedger() {}

    /** The positions of the ledger, or empty if the voter directory holds none. */
    static Optional<List<PointRecoveryWitness.Position>> read(Path voterRoot, ByteString incarnation)
            throws IOException {
        Path file = voterRoot.resolve(FILE);
        if (Files.notExists(file, NOFOLLOW_LINKS)) {
            return Optional.empty();
        }
        if (!Files.isRegularFile(file, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("The witness ledger is not a regular file");
        }
        long size = Files.size(file);
        long count = (size - HEADER_BYTES - DIGEST_BYTES) / POSITION_BYTES;
        if (count < 0 || count > MAX_POSITIONS || size != HEADER_BYTES + count * POSITION_BYTES + DIGEST_BYTES) {
            throw new StorageErrors.CheckFailed("The witness ledger has an invalid length");
        }
        var body = ByteBuffer.wrap(Files.readAllBytes(file));
        if (body.capacity() != size) {
            throw new StorageErrors.CheckFailed("The witness ledger changed while it was read");
        }
        byte[] digest = digest(body.array(), body.capacity() - DIGEST_BYTES);
        if (!MessageDigest.isEqual(digest, java.util.Arrays.copyOfRange(body.array(), body.capacity() - DIGEST_BYTES,
                body.capacity()))) {
            throw new StorageErrors.CheckFailed("The witness ledger is damaged");
        }
        if (body.getInt() != MAGIC || body.getInt() != VERSION) {
            throw new StorageErrors.CheckFailed("The witness ledger has an unknown format");
        }
        byte[] identity = new byte[PointCommand.IDENTITY_BYTES];
        body.get(identity);
        if (!incarnation.equals(ByteString.copyFrom(identity))) {
            throw new StorageErrors.CheckFailed("The witness ledger belongs to a different incarnation");
        }
        if (body.getInt() != count) {
            throw new StorageErrors.CheckFailed("The witness ledger has an invalid position count");
        }
        var positions = new ArrayList<PointRecoveryWitness.Position>();
        long previous = -1;
        for (long i = 0; i < count; i++) {
            long term = body.getLong();
            long index = body.getLong();
            if (term <= 0 || index <= previous) {
                throw new StorageErrors.CheckFailed("The witness ledger has invalid positions");
            }
            previous = index;
            positions.add(new PointRecoveryWitness.Position(term, index));
        }
        return Optional.of(List.copyOf(positions));
    }

    /** Replaces the ledger with {@code positions}, deduplicated and in index order. */
    static void write(Path voterRoot, ByteString incarnation, List<PointRecoveryWitness.Position> positions)
            throws IOException {
        var sorted = new ArrayList<>(positions.stream().distinct()
                .sorted(Comparator.comparingLong(PointRecoveryWitness.Position::index)).toList());
        for (int i = 1; i < sorted.size(); i++) {
            if (sorted.get(i).index() == sorted.get(i - 1).index()) {
                throw new StorageErrors.CheckFailed("Witnesses with one index and two terms cannot be recorded");
            }
        }
        if (sorted.size() > MAX_POSITIONS) {
            sorted = new ArrayList<>(sorted.subList(sorted.size() - MAX_POSITIONS, sorted.size()));
        }
        var body = ByteBuffer.allocate(HEADER_BYTES + sorted.size() * POSITION_BYTES + DIGEST_BYTES)
                .putInt(MAGIC).putInt(VERSION).put(incarnation.toByteArray()).putInt(sorted.size());
        for (var position : sorted) {
            body.putLong(position.term()).putLong(position.index());
        }
        body.put(digest(body.array(), body.position())).flip();
        Path temp = voterRoot.resolve(TEMP);
        Files.deleteIfExists(temp);
        try (var out = FileChannel.open(temp, CREATE_NEW, WRITE)) {
            while (body.hasRemaining()) {
                out.write(body);
            }
            out.force(true);
        }
        Files.move(temp, voterRoot.resolve(FILE), ATOMIC_MOVE, REPLACE_EXISTING);
        StoreGenerations.syncDirectory(voterRoot);
    }

    private static byte[] digest(byte[] bytes, int length) {
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            sha.update(bytes, 0, length);
            return sha.digest();
        } catch (NoSuchAlgorithmException missing) {
            throw new IllegalStateException("SHA-256 is required", missing);
        }
    }
}
