package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Canonical description of an immutable point checkpoint. Integers are big-endian. The final 32 bytes are the
 * SHA-256 digest of every preceding byte, so a truncated or edited manifest is rejected before use.
 */
record CheckpointManifest(Identity identity, int stateFormat, int commandVersion, String comparator,
        long term, long index, List<FileEntry> files, long configurationIndex) {
    static final String BYTEWISE_COMPARATOR = "bytewise-unsigned";
    static final int MAX_FILES = 4_096;
    static final int DIGEST_BYTES = 32;
    static final long FIXED_CONFIGURATION_INDEX = 0;
    /** Upper bound on the summed file lengths of any manifest, so reservations cannot overflow. */
    static final long MAX_TOTAL_BYTES = 1L << 40;

    private static final int MAGIC = 0x48534350;
    private static final int LEGACY_VERSION = 1;
    private static final int VERSION = 2;
    private static final long NO_CONFIGURATION_INDEX = -1;
    private static final int GROUP_BYTES = 16;
    private static final int MAX_NAME_BYTES = 128;
    private static final int MAX_COMPARATOR_BYTES = 64;
    private static final Pattern FILE_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");

    /** What a stage must belong to: the Raft group, cluster incarnation and fixed voter configuration. */
    record Identity(ByteString groupId, ByteString incarnation, ByteString voterDigest) {
        Identity {
            if (groupId == null || groupId.size() != GROUP_BYTES
                    || incarnation == null || incarnation.size() != PointCommand.IDENTITY_BYTES
                    || voterDigest == null || voterDigest.size() != DIGEST_BYTES) {
                throw new IllegalArgumentException("Invalid checkpoint identity");
            }
        }
    }

    record FileEntry(String name, long length, ByteString sha256) {
        FileEntry {
            if (name == null || !FILE_NAME.matcher(name).matches()
                    || name.getBytes(StandardCharsets.US_ASCII).length > MAX_NAME_BYTES
                    || length < 0 || sha256 == null || sha256.size() != DIGEST_BYTES) {
                throw new IllegalArgumentException("Invalid checkpoint file entry");
            }
        }
    }

    CheckpointManifest {
        if (identity == null || comparator == null || files == null || term < 0 || index < 0
                || stateFormat < 0 || commandVersion < 0
                || configurationIndex < NO_CONFIGURATION_INDEX || configurationIndex > index
                || files.isEmpty() || files.size() > MAX_FILES
                || comparator.length() > MAX_COMPARATOR_BYTES || !comparator.chars().allMatch(c -> c > 0x20 && c < 0x7f)) {
            throw new IllegalArgumentException("Invalid checkpoint manifest");
        }
        files = List.copyOf(files);
        long total = 0;
        for (FileEntry file : files) {
            if (file.length() > MAX_TOTAL_BYTES - total) {
                throw new IllegalArgumentException("Checkpoint exceeds the maximum total size");
            }
            total += file.length();
        }
        for (int i = 1; i < files.size(); i++) {
            // Strictly ascending names give one canonical encoding and rule out duplicates.
            if (files.get(i - 1).name().compareTo(files.get(i).name()) >= 0) {
                throw new IllegalArgumentException("Checkpoint files must be unique and sorted by name");
            }
        }
    }

    CheckpointManifest(Identity identity, int stateFormat, int commandVersion, String comparator,
            long term, long index, List<FileEntry> files) {
        this(identity, stateFormat, commandVersion, comparator, term, index, files, FIXED_CONFIGURATION_INDEX);
    }

    static CheckpointManifest current(Identity identity, long term, long index, List<FileEntry> files) {
        return new CheckpointManifest(identity, RocksPointStore.FORMAT_VERSION, PointCommandCodec.VERSION,
                BYTEWISE_COMPARATOR, term, index, files);
    }

    long totalBytes() {
        return files.stream().mapToLong(FileEntry::length).sum();
    }

    boolean isLegacy() {
        return configurationIndex == NO_CONFIGURATION_INDEX;
    }

    byte[] encode() {
        byte[] comparatorBytes = comparator.getBytes(StandardCharsets.US_ASCII);
        long size = 4L + 4 + 3 * 4 + 2 + comparatorBytes.length + GROUP_BYTES + PointCommand.IDENTITY_BYTES
                + DIGEST_BYTES + 2 * 8 + 4 + DIGEST_BYTES;
        for (FileEntry file : files) {
            size += 2 + file.name().length() + 8 + DIGEST_BYTES;
        }
        if (!isLegacy()) {
            size += Long.BYTES;
        }
        ByteBuffer out = ByteBuffer.allocate(Math.toIntExact(size));
        out.putInt(MAGIC).putInt(isLegacy() ? LEGACY_VERSION : VERSION).putInt(stateFormat).putInt(commandVersion);
        out.putShort((short) comparatorBytes.length).put(comparatorBytes);
        out.put(identity.groupId().toByteArray()).put(identity.incarnation().toByteArray())
                .put(identity.voterDigest().toByteArray());
        out.putLong(term).putLong(index).putInt(files.size());
        for (FileEntry file : files) {
            byte[] name = file.name().getBytes(StandardCharsets.US_ASCII);
            out.putShort((short) name.length).put(name).putLong(file.length()).put(file.sha256().toByteArray());
        }
        if (!isLegacy()) {
            out.putLong(configurationIndex);
        }
        byte[] body = new byte[out.position()];
        out.flip().get(body);
        return ByteBuffer.allocate(body.length + DIGEST_BYTES).put(body).put(sha256(body)).array();
    }

    static CheckpointManifest decode(byte[] encoded) throws IOException {
        if (encoded.length <= DIGEST_BYTES) {
            throw new StorageErrors.CheckFailed("Truncated checkpoint manifest");
        }
        int bodyLength = encoded.length - DIGEST_BYTES;
        byte[] body = java.util.Arrays.copyOf(encoded, bodyLength);
        if (!MessageDigest.isEqual(sha256(body), java.util.Arrays.copyOfRange(encoded, bodyLength, encoded.length))) {
            throw new StorageErrors.CheckFailed("Checkpoint manifest digest mismatch");
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(body);
            if (in.getInt() != MAGIC) {
                throw new StorageErrors.CheckFailed("Unsupported checkpoint manifest");
            }
            int version = in.getInt();
            if (version != LEGACY_VERSION && version != VERSION) {
                throw new StorageErrors.CheckFailed("Unsupported checkpoint manifest");
            }
            int stateFormat = in.getInt();
            int commandVersion = in.getInt();
            int comparatorLength = Short.toUnsignedInt(in.getShort());
            if (comparatorLength > MAX_COMPARATOR_BYTES) {
                throw new StorageErrors.CheckFailed("Invalid checkpoint comparator name");
            }
            String comparator = new String(take(in, comparatorLength), StandardCharsets.US_ASCII);
            var identity = new Identity(ByteString.copyFrom(take(in, GROUP_BYTES)),
                    ByteString.copyFrom(take(in, PointCommand.IDENTITY_BYTES)),
                    ByteString.copyFrom(take(in, DIGEST_BYTES)));
            long term = in.getLong();
            long index = in.getLong();
            int count = in.getInt();
            if (count < 1 || count > MAX_FILES) {
                throw new StorageErrors.CheckFailed("Invalid checkpoint file count");
            }
            var files = new ArrayList<FileEntry>(count);
            for (int i = 0; i < count; i++) {
                int nameLength = Short.toUnsignedInt(in.getShort());
                if (nameLength == 0 || nameLength > MAX_NAME_BYTES) {
                    throw new StorageErrors.CheckFailed("Invalid checkpoint file name length");
                }
                String name = new String(take(in, nameLength), StandardCharsets.US_ASCII);
                long length = in.getLong();
                files.add(new FileEntry(name, length, ByteString.copyFrom(take(in, DIGEST_BYTES))));
            }
            long configurationIndex = NO_CONFIGURATION_INDEX;
            if (version == VERSION) {
                configurationIndex = in.getLong();
                if (configurationIndex < 0) {
                    throw new StorageErrors.CheckFailed("Invalid checkpoint configuration index");
                }
            }
            if (in.hasRemaining()) {
                throw new StorageErrors.CheckFailed("Trailing bytes in checkpoint manifest");
            }
            return new CheckpointManifest(identity, stateFormat, commandVersion, comparator, term, index, files,
                    configurationIndex);
        } catch (BufferUnderflowException | IllegalArgumentException e) {
            throw new StorageErrors.CheckFailed("Malformed checkpoint manifest", e);
        }
    }

    private static byte[] take(ByteBuffer in, int length) {
        if (length > in.remaining()) {
            throw new BufferUnderflowException();
        }
        byte[] bytes = new byte[length];
        in.get(bytes);
        return bytes;
    }

    static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", e);
        }
    }
}
