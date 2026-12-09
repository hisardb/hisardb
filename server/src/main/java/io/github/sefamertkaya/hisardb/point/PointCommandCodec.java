package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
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
 */
final class PointCommandCodec {
    private static final int MAGIC = 0x48534442;
    static final int VERSION = 2;
    static final int VERSION_WITHOUT_PROFILE = 1;
    private static final int BOOTSTRAP = 0;
    private static final int GET = 1;
    private static final int PUT = 2;
    private static final int DELETE = 3;
    private static final int SCAN_MARKER = 4;

    private PointCommandCodec() {}

    static ByteString encode(PointCommand command) {
        Objects.requireNonNull(command, "command");
        var bytes = ByteString.newOutput();
        try (var output = new DataOutputStream(bytes)) {
            output.writeInt(MAGIC);
            output.writeByte(VERSION);
            switch (command) {
                case PointCommand.Bootstrap bootstrap -> {
                    output.writeByte(BOOTSTRAP);
                    bootstrap.incarnation().writeTo(output);
                    output.writeLong(bootstrap.sampleMillis());
                    output.writeByte(bootstrap.profile().encode());
                }
                case PointCommand.Get get -> {
                    output.writeByte(GET);
                    writeField(output, get.key());
                }
                case PointCommand.Put put -> {
                    output.writeByte(PUT);
                    writeMutation(output, put);
                    writeField(output, put.value());
                }
                case PointCommand.Delete delete -> {
                    output.writeByte(DELETE);
                    writeMutation(output, delete);
                }
                case PointCommand.ScanMarker marker -> {
                    output.writeByte(SCAN_MARKER);
                    marker.scanId().writeTo(output);
                }
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode point command", failure);
        }
        return bytes.toByteString();
    }

    static PointCommand decode(ByteString bytes) {
        if (bytes == null || bytes.size() > PointCommand.MAX_MESSAGE_BYTES) {
            throw new IllegalArgumentException("Invalid point command size");
        }
        try (var input = new DataInputStream(bytes.newInput())) {
            if (input.readInt() != MAGIC) {
                throw new IllegalArgumentException("Invalid point command header");
            }
            int version = input.readUnsignedByte();
            if (version != VERSION && version != VERSION_WITHOUT_PROFILE) {
                throw new IllegalArgumentException("Unsupported point command version " + version);
            }
            int operation = input.readUnsignedByte();
            PointCommand command = switch (operation) {
                case BOOTSTRAP -> new PointCommand.Bootstrap(readBytes(input, PointCommand.IDENTITY_BYTES),
                        input.readLong(), version == VERSION_WITHOUT_PROFILE ? ClusterProfile.LEGACY
                                : ClusterProfile.decode(input.readUnsignedByte()));
                case GET -> new PointCommand.Get(readKey(input));
                case PUT, DELETE -> readMutation(input, operation);
                case SCAN_MARKER -> new PointCommand.ScanMarker(readBytes(input, PointCommand.IDENTITY_BYTES));
                default -> throw new IllegalArgumentException("Unknown point operation " + operation);
            };
            if (input.read() != -1) {
                throw new IllegalArgumentException("Trailing bytes in point command");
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
        return readField(input, 1, PointCommand.MAX_KEY_BYTES);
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
