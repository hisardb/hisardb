package io.github.hisardb.point;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/**
 * Says that this voter met a committed command that does not fit the definition of its collection (ADR 0016 decision 6).
 * It lies in the directory of the range and not in that of a group, so that it also holds when the range goes on.
 *
 * @param number of the group whose log has the command
 * @param version of the software that refused it. The voter does not start again with the same one
 * @param reason for the operator
 */
record MismatchMark(long number, long term, long index, String version, String reason) {
    static final String FILE = "voter-mismatch";
    private static final int MAGIC = 0x4853524d; // HSRM
    private static final int FORMAT = 1;
    static final int MAX_VERSION_BYTES = 256;
    private static final int MAX_REASON_BYTES = 1_024;
    private static final int MAX_BYTES = 4 * Integer.BYTES + 3 * Long.BYTES + MAX_VERSION_BYTES + MAX_REASON_BYTES
            + Integer.BYTES;

    MismatchMark {
        Objects.requireNonNull(reason, "reason");
        if (number < 1 || term < 0 || index < 0 || version.isEmpty()
                || version.getBytes(StandardCharsets.UTF_8).length > MAX_VERSION_BYTES) {
            throw new IllegalArgumentException("Invalid mark of a mismatch");
        }
    }

    /** Durable once this returns, and whole or not there after a stop. */
    void write(Path root) throws IOException {
        byte[] by = version.getBytes(StandardCharsets.UTF_8);
        byte[] why = reason.getBytes(StandardCharsets.UTF_8);
        int length = Math.min(why.length, MAX_REASON_BYTES);
        RangeDirectory.store(root, FILE, RangeDirectory.seal(ByteBuffer.allocate(5 * Integer.BYTES + 3 * Long.BYTES
                + by.length + length).putInt(MAGIC).putInt(FORMAT).putLong(number).putLong(term).putLong(index)
                .putInt(by.length).put(by).putInt(length).put(why, 0, length)));
    }

    /**
     * The mark, or null if there is none.
     *
     * @throws StorageErrors.CheckFailed if it is damaged
     */
    static MismatchMark read(Path root) throws IOException {
        Path file = root.resolve(FILE);
        if (!RangeDirectory.exists(file)) {
            return null;
        }
        String damaged = "The mark that says why the voter stopped is damaged";
        var body = RangeDirectory.unseal(file, MAX_BYTES, damaged);
        try {
            if (body.getInt() != MAGIC || body.getInt() != FORMAT) {
                throw new StorageErrors.CheckFailed("The mark that says why the voter stopped has another format: " + file);
            }
            var mark = new MismatchMark(body.getLong(), body.getLong(), body.getLong(), text(body), text(body));
            if (body.hasRemaining()) {
                throw new StorageErrors.CheckFailed(damaged + ": " + file);
            }
            return mark;
        } catch (BufferUnderflowException | IllegalArgumentException | IndexOutOfBoundsException malformed) {
            throw new StorageErrors.CheckFailed(damaged + ": " + file, malformed);
        }
    }

    static void remove(Path root) throws IOException {
        // It may be gone already, if an operator removed it.
        Files.deleteIfExists(root.resolve(FILE));
        StoreGenerations.syncDirectory(root);
    }

    private static String text(ByteBuffer body) {
        byte[] bytes = new byte[Objects.checkIndex(body.getInt(), body.remaining() + 1)];
        body.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** Whether an image that ends at {@code index} of the group with this number holds what the command did. */
    boolean isCoveredBy(long inGroup, long end) {
        return inGroup > number || inGroup == number && end >= index;
    }

    /** What an operator reads. */
    String told() {
        return "It met a committed command that does not fit the definition of its collection, in the entry " + index
                + " of the group " + number + ", with the version " + version + " of HisarDB. It starts again only with"
                + " another version, or it is replaced. " + reason;
    }
}
