package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * Versioned internal log format. Integers are big-endian. An entry begins with ASCII HSDB,
 * then a version byte and an operation byte.
 *
 * <p>In v2, Bootstrap (0) carries a 16-byte incarnation, an eight-byte clock sample and a one-byte cluster profile
 * (ADR 0003 decision 8). v1 is v2 without the profile byte; a v1 bootstrap decodes with the legacy profile, both
 * switches off, which is how builds before v2 ran outside tests.
 * Get (1) carries a length-prefixed key. Put (2) and Delete (3) carry a length-prefixed key,
 * 16-byte incarnation, 16-byte mutation ID, and eight-byte clock sample. Put ends with
 * a length-prefixed value. ScanMarker (4) carries a 16-byte scan ID. Lengths are four bytes.
 *
 * <p>v3 is v2 with the stamp of an {@link Ownership} after the operation byte: map epoch, map digest and range ID. A group
 * of a cluster with a keyspace map writes and accepts only v3, and every other group only the versions before it.
 * Succeed (5), only in v3, carries a {@link Succession} in its own form. The stamp names the range, whatever Raft group of
 * the range the command goes to. Define (6), only in v3 and only in a map for collections, carries the digest of the
 * deletions, 32 bytes, and a length-prefixed definition.
 */
final class PointCommandCodec {
    private static final int MAGIC = 0x48534442;
    /** More than the longest {@link Succession} takes. */
    private static final int MAX_SUCCESSION_BYTES = 1_024;
    static final int VERSION = 2;
    static final int VERSION_WITH_OWNERSHIP = 3;
    static final int VERSION_WITHOUT_PROFILE = 1;
    private static final int BOOTSTRAP = 0;
    private static final int GET = 1;
    private static final int PUT = 2;
    private static final int DELETE = 3;
    private static final int SCAN_MARKER = 4;
    private static final int SUCCEED = 5;
    private static final int DEFINE = 6;
    private static final int DIGEST_BYTES = 32;

    private PointCommandCodec() {}

    /** The format that a group writes. */
    static int version(Ownership ownership) {
        return ownership == null ? VERSION : VERSION_WITH_OWNERSHIP;
    }

    /** For a group without a keyspace map. */
    static ByteString encode(PointCommand command) {
        return encode(command, null);
    }

    /** {@code ownership} is null for a group without a keyspace map. */
    static ByteString encode(PointCommand command, Ownership ownership) {
        Objects.requireNonNull(command, "command");
        var bytes = ByteString.newOutput();
        try (var output = new DataOutputStream(bytes)) {
            output.writeInt(MAGIC);
            output.writeByte(version(ownership));
            output.writeByte(operation(command));
            if (ownership != null) {
                ownership.stamp().writeTo(output);
            }
            switch (command) {
                case PointCommand.Bootstrap bootstrap -> {
                    bootstrap.incarnation().writeTo(output);
                    output.writeLong(bootstrap.sampleMillis());
                    output.writeByte(bootstrap.profile().encode());
                }
                case PointCommand.Get get -> {
                    writeField(output, get.key());
                }
                case PointCommand.Put put -> {
                    writeMutation(output, put);
                    writeField(output, put.value());
                }
                case PointCommand.Delete delete -> {
                    writeMutation(output, delete);
                }
                case PointCommand.ScanMarker marker -> {
                    marker.scanId().writeTo(output);
                }
                case PointCommand.Succeed succeed -> {
                    if (ownership == null) {
                        throw new IllegalArgumentException("A group without a keyspace map has no successor");
                    }
                    writeField(output, succeed.succession().encode());
                }
                case PointCommand.Define define -> {
                    if (ownership == null || !ownership.numbered()) {
                        throw new IllegalArgumentException("The keyspace map is not one for collections");
                    }
                    define.deletions().writeTo(output);
                    writeField(output, define.definition().encode());
                }
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode point command", failure);
        }
        return bytes.toByteString();
    }

    private static int operation(PointCommand command) {
        return switch (command) {
            case PointCommand.Bootstrap _ -> BOOTSTRAP;
            case PointCommand.Get _ -> GET;
            case PointCommand.Put _ -> PUT;
            case PointCommand.Delete _ -> DELETE;
            case PointCommand.ScanMarker _ -> SCAN_MARKER;
            case PointCommand.Succeed _ -> SUCCEED;
            case PointCommand.Define _ -> DEFINE;
        };
    }

    /** The bytes that {@link #isFor} reads at most. */
    static final int HEAD_BYTES = Integer.BYTES + 2 + Ownership.STAMP_BYTES;

    /**
     * Whether a command that begins with {@code bytes} is written in the format, for the map and for the range of
     * {@code ownership}. {@link #decode} compares the key as well.
     */
    static boolean isFor(ByteString bytes, Ownership ownership) {
        int head = Integer.BYTES + 2;
        if (bytes.size() < head || bytes.substring(0, Integer.BYTES).asReadOnlyByteBuffer().getInt() != MAGIC) {
            return false;
        }
        int version = bytes.byteAt(Integer.BYTES);
        if (ownership == null) {
            return version == VERSION || version == VERSION_WITHOUT_PROFILE;
        }
        return version == VERSION_WITH_OWNERSHIP && bytes.size() >= head + Ownership.STAMP_BYTES
                && bytes.substring(head, head + Ownership.STAMP_BYTES).equals(ownership.stamp());
    }

    /** For a group without a keyspace map. */
    static PointCommand decode(ByteString bytes) {
        return decode(bytes, null);
    }

    /**
     * Decodes a command and refuses it if it is not one for {@code ownership}: another map, another range, a key outside
     * the range, or a command with a map in a group without one ({@code null}) and the reverse.
     */
    static PointCommand decode(ByteString bytes, Ownership ownership) {
        if (bytes == null || bytes.size() > PointCommand.MAX_MESSAGE_BYTES) {
            throw new IllegalArgumentException("Invalid point command size");
        }
        try (var input = new DataInputStream(bytes.newInput())) {
            if (input.readInt() != MAGIC) {
                throw new IllegalArgumentException("Invalid point command header");
            }
            int version = input.readUnsignedByte();
            if (version != version(ownership) && (ownership != null || version != VERSION_WITHOUT_PROFILE)) {
                throw new IllegalArgumentException("Unsupported point command version " + version + " in a group "
                        + (ownership == null ? "without" : "with") + " a keyspace map");
            }
            int operation = input.readUnsignedByte();
            if (ownership != null && !readBytes(input, Ownership.STAMP_BYTES).equals(ownership.stamp())) {
                throw new IllegalArgumentException("The point command belongs to another keyspace map or range");
            }
            PointCommand command = switch (operation) {
                case BOOTSTRAP -> new PointCommand.Bootstrap(readBytes(input, PointCommand.IDENTITY_BYTES),
                        input.readLong(), version == VERSION_WITHOUT_PROFILE ? ClusterProfile.LEGACY
                                : ClusterProfile.decode(input.readUnsignedByte()));
                case GET -> new PointCommand.Get(readKey(input));
                case PUT, DELETE -> readMutation(input, operation);
                case SCAN_MARKER -> new PointCommand.ScanMarker(readBytes(input, PointCommand.IDENTITY_BYTES));
                case SUCCEED -> {
                    if (ownership == null) {
                        throw new IllegalArgumentException("A group without a keyspace map has no successor");
                    }
                    yield new PointCommand.Succeed(Succession.decode(readField(input, 1, MAX_SUCCESSION_BYTES)));
                }
                case DEFINE -> {
                    var deletions = readBytes(input, DIGEST_BYTES);
                    yield new PointCommand.Define(CollectionDefinition.decode(
                            readField(input, 1, CollectionDefinition.MAX_ENCODED_BYTES)), deletions);
                }
                default -> throw new IllegalArgumentException("Unknown point operation " + operation);
            };
            if (input.read() != -1) {
                throw new IllegalArgumentException("Trailing bytes in point command");
            }
            if (ownership != null && !ownership.holds(command)) {
                throw new IllegalArgumentException("The key of the point command lies outside the group's range");
            }
            return command;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Malformed point command", failure);
        }
    }

    private static void writeMutation(DataOutputStream output, PointCommand.Mutation mutation) throws IOException {
        writeField(output, mutation.key());
        mutation.incarnation().writeTo(output);
        mutation.mutationId().writeTo(output);
        output.writeLong(mutation.sampleMillis());
    }

    private static PointCommand readMutation(DataInputStream input, int operation) throws IOException {
        var key = readKey(input);
        var incarnation = readBytes(input, PointCommand.IDENTITY_BYTES);
        var mutationId = readBytes(input, PointCommand.IDENTITY_BYTES);
        long sample = input.readLong();
        if (operation == PUT) {
            var value = readField(input, 0, PointCommand.MAX_VALUE_BYTES);
            return new PointCommand.Put(key, value, incarnation, mutationId, sample);
        }
        return new PointCommand.Delete(key, incarnation, mutationId, sample);
    }

    private static void writeField(DataOutputStream output, ByteString bytes) throws IOException {
        output.writeInt(bytes.size());
        bytes.writeTo(output);
    }

    private static ByteString readKey(DataInputStream input) throws IOException {
        return readField(input, 1, PointCommand.MAX_STORED_KEY_BYTES);
    }

    private static ByteString readField(DataInputStream input, int minimum, int maximum) throws IOException {
        int length = input.readInt();
        if (length < minimum || length > maximum) {
            throw new IllegalArgumentException("Invalid point command field length");
        }
        return readBytes(input, length);
    }

    private static ByteString readBytes(DataInputStream input, int length) throws IOException {
        if (length > input.available()) {
            throw new IllegalArgumentException("Truncated point command field");
        }
        byte[] bytes = new byte[length];
        input.readFully(bytes);
        return ByteString.copyFrom(bytes);
    }
}
