package io.github.sefamertkaya.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Reads, without RocksDB, the synced size of each WAL file that a store generation's MANIFEST records (ADR 0010
 * decision 4). With {@code track_and_verify_wals_in_manifest}, RocksDB 9.10.0 records a closed WAL file's size when it
 * syncs it: at a {@code SyncWAL} and when a flush syncs the closed files first, which it does with more than one
 * column family ({@code DBImpl::MarkLogsSynced}, {@code FlushMemTableToOutputFile}). It never records the size of the
 * active WAL file.
 *
 * <p>The MANIFEST uses the WAL's record framing ({@link WalFraming}); each record holds one encoded {@code VersionEdit}
 * ({@code db/version_edit.cc} and {@code db/wal_edit.cc} of RocksDB 9.10.0). Reading stops at the first record that is
 * not intact: RocksDB syncs the MANIFEST after each edit, so only the last edit can be torn, and an edit left out only
 * lowers a synced size, which weakens the check without refusing a legal state. A tag this class does not know, other
 * than a forward-compatible one, fails the read, so a format change fails closed. The reader is tied to the pinned
 * RocksDB release, as {@link WalFraming} is.
 */
final class ManifestWals {
    private static final Pattern MANIFEST_POINTER = Pattern.compile("MANIFEST-[0-9]+\n");
    private static final int SAFE_IGNORE_MASK = 1 << 13;
    private static final int WAL_ADDITION = SAFE_IGNORE_MASK + 4;
    private static final int WAL_DELETION = SAFE_IGNORE_MASK + 5;
    private static final int WAL_ADDITION_2 = SAFE_IGNORE_MASK + 7;
    private static final int WAL_DELETION_2 = SAFE_IGNORE_MASK + 8;

    private ManifestWals() {}

    /** The synced size of each WAL file of {@code generation} that its current MANIFEST records, by file number. */
    static Map<Long, Long> syncedSizes(Path generation) throws IOException {
        Path current = generation.resolve("CURRENT");
        if (!Files.isRegularFile(current, NOFOLLOW_LINKS)) {
            throw new IOException("The generation has no CURRENT file");
        }
        String pointer = Files.readString(current, StandardCharsets.US_ASCII);
        if (!MANIFEST_POINTER.matcher(pointer).matches()) {
            throw new IOException("The generation's CURRENT file does not name a MANIFEST");
        }
        Path manifest = generation.resolve(pointer.strip());
        if (!Files.isRegularFile(manifest, NOFOLLOW_LINKS)) {
            throw new IOException("The generation's MANIFEST is missing: " + manifest.getFileName());
        }
        return syncedSizes(Files.readAllBytes(manifest));
    }

    static Map<Long, Long> syncedSizes(byte[] manifest) throws IOException {
        var sizes = new TreeMap<Long, Long>();
        var keep = new long[1]; // WalSet::min_wal_number_to_keep_
        var edit = new ByteArrayOutputStream();
        boolean fragmented = false;
        int offset = 0;
        while (offset < manifest.length) {
            int blockEnd = (int) Math.min((long) (offset / WalFraming.BLOCK_BYTES + 1) * WalFraming.BLOCK_BYTES,
                    manifest.length);
            if (blockEnd - offset < 7) {
                offset = blockEnd; // a block trailer, or a header cut short at the end
                continue;
            }
            int length = WalFraming.intactRecord(manifest, offset, blockEnd);
            if (length < 0) {
                break; // the torn tail of the last edit
            }
            int type = manifest[offset + 6] & 0xff;
            int header = type >= 5 && type <= 8 || type == 11 ? 11 : 7;
            int payload = offset + header;
            int payloadLength = length - header;
            switch (type) {
                case 1, 5 -> { // a full record
                    if (fragmented) {
                        return sizes;
                    }
                    apply(sizes, keep, manifest, payload, payloadLength);
                }
                case 2, 6 -> { // a first fragment
                    if (fragmented) {
                        return sizes;
                    }
                    edit.reset();
                    edit.write(manifest, payload, payloadLength);
                    fragmented = true;
                }
                case 3, 7 -> { // a middle fragment
                    if (!fragmented) {
                        return sizes;
                    }
                    edit.write(manifest, payload, payloadLength);
                }
                case 4, 8 -> { // a last fragment
                    if (!fragmented) {
                        return sizes;
                    }
                    edit.write(manifest, payload, payloadLength);
                    byte[] whole = edit.toByteArray();
                    apply(sizes, keep, whole, 0, whole.length);
                    fragmented = false;
                }
                default -> {
                    // A metadata record (compression type, timestamp sizes) carries no edit.
                }
            }
            offset += length;
        }
        return sizes;
    }

    /** Applies one encoded {@code VersionEdit} to {@code sizes}, as {@code WalSet} applies its WAL edits. */
    private static void apply(Map<Long, Long> sizes, long[] keep, byte[] data, int from, int length)
            throws IOException {
        var in = new Input(data, from, from + length);
        while (in.more()) {
            int tag = in.varint32();
            switch (tag) {
                case 1 -> in.skipPrefixed(); // comparator
                case 2, 3, 4, 9, 10 -> in.varint64(); // log, next file, last sequence, previous log, min log to keep
                case 5 -> { // compact cursor: level, internal key
                    in.varint32();
                    in.skipPrefixed();
                }
                case 6 -> { // deleted file: level, number
                    in.varint32();
                    in.varint64();
                }
                case 7 -> newFile(in, false, false); // level, number, size, smallest, largest
                case 100 -> newFile(in, false, true); // the same with smallest and largest sequence
                case 102 -> newFile(in, true, true); // the same with a path ID
                case 103 -> { // NewFile4: as 100, then custom fields up to a terminator
                    newFile(in, false, true);
                    while (true) {
                        int custom = in.varint32();
                        if (custom == 1) {
                            break;
                        }
                        in.skipPrefixed();
                    }
                }
                case 200, 203, 300 -> in.varint32(); // column family, max column family, atomic group
                case 201 -> in.skipPrefixed(); // column family add: its name
                case 202 -> { } // column family drop
                case WAL_ADDITION -> walAddition(sizes, keep[0], in);
                case WAL_ADDITION_2 -> walAddition(sizes, keep[0], in.prefixed());
                case WAL_DELETION -> deleteBefore(sizes, keep, in.varint64());
                case WAL_DELETION_2 -> deleteBefore(sizes, keep, in.prefixed().varint64());
                default -> {
                    if ((tag & SAFE_IGNORE_MASK) == 0) {
                        throw new IOException("The MANIFEST holds an unknown edit tag " + tag);
                    }
                    in.skipPrefixed();
                }
            }
        }
    }

    private static void newFile(Input in, boolean pathId, boolean sequences) throws IOException {
        in.varint32(); // level
        in.varint64(); // number
        if (pathId) {
            in.varint32();
        }
        in.varint64(); // size
        in.skipPrefixed(); // smallest key
        in.skipPrefixed(); // largest key
        if (sequences) {
            in.varint64();
            in.varint64();
        }
    }

    private static void walAddition(Map<Long, Long> sizes, long keep, Input in) throws IOException {
        long number = in.varint64();
        long synced = -1;
        while (true) {
            int tag = in.varint32();
            if (tag == 1) {
                break;
            }
            if (tag != 2) {
                throw new IOException("The MANIFEST holds an unknown WAL addition tag " + tag);
            }
            synced = in.varint64();
        }
        // WalSet::AddWal ignores a file below the deletion watermark (RocksDB 9.10.0 wal_edit.cc).
        if (synced >= 0 && number >= keep) {
            sizes.merge(number, synced, Math::max);
        }
    }

    private static void deleteBefore(Map<Long, Long> sizes, long[] keep, long number) {
        keep[0] = Math.max(keep[0], number);
        sizes.keySet().removeIf(wal -> wal < number);
    }

    /** RocksDB's varint and length-prefixed encodings over a slice of bytes. */
    private static final class Input {
        private final byte[] data;
        private int at;
        private final int end;

        Input(byte[] data, int from, int end) {
            this.data = data;
            this.at = from;
            this.end = end;
        }

        boolean more() {
            return at < end;
        }

        long varint64() throws IOException {
            long value = 0;
            for (int shift = 0; shift < 64; shift += 7) {
                if (at >= end) {
                    throw new IOException("A MANIFEST edit ends inside a number");
                }
                int b = data[at++] & 0xff;
                value |= (long) (b & 0x7f) << shift;
                if ((b & 0x80) == 0) {
                    return value;
                }
            }
            throw new IOException("A MANIFEST edit holds a number that is too long");
        }

        int varint32() throws IOException {
            long value = varint64();
            if (value < 0 || value > 0xffff_ffffL) {
                throw new IOException("A MANIFEST edit holds a 32-bit number that is too large");
            }
            return (int) value;
        }

        Input prefixed() throws IOException {
            long length = varint32() & 0xffff_ffffL;
            if (length > end - at) {
                throw new IOException("A MANIFEST edit field runs past its edit");
            }
            var field = new Input(data, at, at + (int) length);
            at += (int) length;
            return field;
        }

        void skipPrefixed() throws IOException {
            prefixed();
        }
    }
}
