package io.github.hisardb.placement;

import com.google.protobuf.ByteString;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * What a collection is, and where its keys lie (ADR 0016). It never changes. The stored keys are
 *
 * <pre>{@code
 * ordered = group, 2 bytes | collection, 4 bytes | key
 * hashed  = group, 2 bytes | collection, 4 bytes | hash, 2 bytes | length of partition, 2 bytes | partition | sort
 * }</pre>
 *
 * <p>All integers are big-endian. The hash is the first two bytes of the SHA-256 of the partition key. A group holds at
 * most one interval of a collection.
 *
 * @param number unique in the cluster, and never used again
 * @param identity random; tells this collection from every other one, also from one of another history of the cluster
 * @param bounds only for {@code ORDERED}: where the second and each later range begins
 * @param groups the numbers of the groups that hold the ranges, in key order. For {@code HASHED} all groups of the cluster
 */
public record CollectionDefinition(int number, ByteString identity, String name, Strategy strategy, List<ByteString> bounds,
        List<Integer> groups) {
    public static final int IDENTITY_BYTES = 16;
    /** Of the parts of a key that the application gives, together. */
    public static final int MAX_KEY_BYTES = 1_024;
    /** This limit, those above and the form of a name decide what a committed command does, see {@code Definitions}. */
    public static final int MAX_ENCODED_BYTES = 64 * 1024;
    /** Before the key of an ordered collection, and before the hash. */
    public static final int PREFIX_BYTES = KeyspaceMap.NUMBER_BYTES + Integer.BYTES;
    private static final int HASH_BYTES = 2;
    private static final int LENGTH_BYTES = 2;
    public static final int MAX_STORED_KEY_BYTES = PREFIX_BYTES + HASH_BYTES + LENGTH_BYTES + MAX_KEY_BYTES;

    private static final int HASHES = 1 << 16;
    private static final int VERSION = 1;
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final Comparator<ByteString> ORDER = ByteString.unsignedLexicographicalComparator();

    public enum Strategy {
        ORDERED(1), HASHED(2);

        private final byte code;

        Strategy(int code) {
            this.code = (byte) code;
        }
    }

    /** Stored keys from {@code lower}, included, to {@code upper}, excluded. */
    public record Interval(ByteString lower, ByteString upper) {
        public boolean contains(ByteString stored) {
            return ORDER.compare(lower, stored) <= 0 && ORDER.compare(stored, upper) < 0;
        }
    }

    public CollectionDefinition {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(strategy, "strategy");
        bounds = List.copyOf(bounds);
        groups = List.copyOf(groups);
        if (number < 1 || number == Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid number of a collection: " + number);
        }
        if (identity == null || identity.size() != IDENTITY_BYTES) {
            throw new IllegalArgumentException("The identity of a collection needs " + IDENTITY_BYTES + " bytes");
        }
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("The name of a collection has 1 to 128 letters, digits, dots, underscores"
                    + " and hyphens, and begins with a letter or a digit");
        }
        if (groups.isEmpty() || groups.size() > KeyspaceMap.MAX_GROUPS || new HashSet<>(groups).size() != groups.size()
                || groups.stream().anyMatch(group -> group < 0 || group >= KeyspaceMap.MAX_GROUPS)) {
            throw new IllegalArgumentException("A collection needs a group for each range, and no group twice");
        }
        if (strategy == Strategy.HASHED) {
            for (int i = 0; i < groups.size(); i++) {
                if (groups.get(i) != i) {
                    throw new IllegalArgumentException("A hashed collection lies in all groups, in their order");
                }
            }
        }
        if (bounds.size() != (strategy == Strategy.ORDERED ? groups.size() - 1 : 0)) {
            throw new IllegalArgumentException("An ordered collection needs one bound between two ranges, a hashed one"
                    + " none");
        }
        for (int i = 0; i < bounds.size(); i++) {
            var bound = bounds.get(i);
            if (bound.isEmpty() || bound.size() > MAX_KEY_BYTES || i > 0 && ORDER.compare(bounds.get(i - 1), bound) >= 0) {
                throw new IllegalArgumentException("The bounds of a collection have 1 to 1,024 bytes and ascend");
            }
        }
        long bytes = 64 + name.length() + (strategy == Strategy.ORDERED ? 2L * groups.size() : 0) + bounds.stream().mapToLong(bound -> 2L + bound.size()).sum();
        if (bytes > MAX_ENCODED_BYTES) {
            throw new IllegalArgumentException("The definition of a collection has more than " + MAX_ENCODED_BYTES
                    + " bytes");
        }
    }

    /** One whose partitions lie in all {@code count} groups of the cluster. */
    public static CollectionDefinition hashed(int number, ByteString identity, String name, int count) {
        if (count < 1 || count > KeyspaceMap.MAX_GROUPS) {
            throw new IllegalArgumentException("Invalid number of groups: " + count);
        }
        return new CollectionDefinition(number, identity, name, Strategy.HASHED, List.of(),
                java.util.stream.IntStream.range(0, count).boxed().toList());
    }

    /** The stored key of an ordered collection. */
    public ByteString stored(ByteString key) {
        requireStrategy(Strategy.ORDERED);
        requireLength(key.size(), 0);
        int range = 0;
        while (range < bounds.size() && ORDER.compare(bounds.get(range), key) <= 0) {
            range++;
        }
        return prefix(groups.get(range)).concat(key);
    }

    /** The stored key of a hashed collection. */
    public ByteString stored(ByteString partition, ByteString sort) {
        requireStrategy(Strategy.HASHED);
        requireLength(partition.size(), sort.size());
        int hash = hash(partition);
        return prefix(groupOf(hash)).concat(twoBytes(hash)).concat(twoBytes(partition.size())).concat(partition)
                .concat(sort);
    }

    /** The stored keys that the group may have, or null if it has no part of the collection. */
    public Interval interval(int group) {
        int range = groups.indexOf(group);
        if (range < 0) {
            return null;
        }
        var all = prefix(group);
        // The next number: the end of everything with this one.
        var end = KeyspaceMap.numberBytes(group).concat(fourBytes(number + 1));
        boolean last = range == groups.size() - 1;
        if (strategy == Strategy.ORDERED) {
            return new Interval(range == 0 ? all : all.concat(bounds.get(range - 1)),
                    last ? end : all.concat(bounds.get(range)));
        }
        return new Interval(all.concat(twoBytes(firstHash(range))), last ? end : all.concat(twoBytes(firstHash(range + 1))));
    }

    /** Whether {@code stored} is a key of this collection and lies in the group that it names. */
    public boolean holds(ByteString stored) {
        if (stored.size() <= PREFIX_BYTES || stored.size() > MAX_STORED_KEY_BYTES || number(stored) != number) {
            return false;
        }
        var interval = interval(group(stored));
        if (interval == null || !interval.contains(stored)) {
            return false;
        }
        if (strategy == Strategy.ORDERED) {
            return stored.size() - PREFIX_BYTES <= MAX_KEY_BYTES;
        }
        int start = PREFIX_BYTES + HASH_BYTES + LENGTH_BYTES;
        if (stored.size() <= start) {
            return false;
        }
        int length = twoBytes(stored, PREFIX_BYTES + HASH_BYTES);
        return length > 0 && length <= stored.size() - start
                && hash(stored.substring(start, start + length)) == twoBytes(stored, PREFIX_BYTES);
    }

    /** The group that a stored key names. */
    public static int group(ByteString stored) {
        return twoBytes(stored, 0);
    }

    /** The number of the collection that a stored key names. */
    public static int number(ByteString stored) {
        return twoBytes(stored, KeyspaceMap.NUMBER_BYTES) << Short.SIZE | twoBytes(stored, KeyspaceMap.NUMBER_BYTES + 2);
    }

    /** The first two bytes of the SHA-256. */
    static int hash(ByteString partition) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(partition.toByteArray());
            return Byte.toUnsignedInt(digest[0]) << Byte.SIZE | Byte.toUnsignedInt(digest[1]);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", e);
        }
    }

    private int firstHash(int group) {
        return (int) ((long) HASHES * group / groups.size());
    }

    private int groupOf(int hash) {
        int group = (int) ((long) hash * groups.size() / HASHES);
        // The bounds are rounded down.
        return group + 1 < groups.size() && firstHash(group + 1) <= hash ? group + 1 : group;
    }

    /** What every stored key of the collection in the group begins with. */
    private ByteString prefix(int group) {
        return KeyspaceMap.numberBytes(group).concat(fourBytes(number));
    }

    private void requireStrategy(Strategy expected) {
        if (strategy != expected) {
            throw new IllegalArgumentException("The collection " + name + " is " + strategy.name().toLowerCase(java.util.Locale.ROOT)
                    + (expected == Strategy.HASHED ? " and has no partition keys" : " and needs a partition key"));
        }
    }

    private static void requireLength(int first, int rest) {
        if (first < 1 || first + rest > MAX_KEY_BYTES) {
            throw new IllegalArgumentException("A key has 1 to 1,024 bytes, with its partition key, which is not empty");
        }
    }

    private static ByteString twoBytes(int value) {
        return ByteString.copyFrom(new byte[] {(byte) (value >>> Byte.SIZE), (byte) value});
    }

    private static int twoBytes(ByteString bytes, int at) {
        return Byte.toUnsignedInt(bytes.byteAt(at)) << Byte.SIZE | Byte.toUnsignedInt(bytes.byteAt(at + 1));
    }

    private static ByteString fourBytes(int value) {
        return ByteString.copyFrom(ByteBuffer.allocate(Integer.BYTES).putInt(value).flip());
    }

    /** The only form of this definition. A hashed collection has only the number of the groups. */
    public ByteString encode() {
        byte[] text = name.getBytes(StandardCharsets.US_ASCII);
        var listed = strategy == Strategy.ORDERED ? groups : List.<Integer>of();
        var out = ByteBuffer.allocate(1 + Integer.BYTES + IDENTITY_BYTES + 1 + text.length + 1 + Short.BYTES
                + Short.BYTES * listed.size() + bounds.stream().mapToInt(bound -> Short.BYTES + bound.size()).sum());
        out.put((byte) VERSION).putInt(number).put(identity.toByteArray()).put((byte) text.length).put(text)
                .put(strategy.code).putShort((short) (groups.size() - 1));
        listed.forEach(group -> out.putShort(group.shortValue()));
        bounds.forEach(bound -> out.putShort((short) bound.size()).put(bound.toByteArray()));
        return ByteString.copyFrom(out.flip());
    }

    /** @throws IllegalArgumentException if the bytes are not exactly one definition */
    public static CollectionDefinition decode(ByteString bytes) {
        try {
            var in = bytes.asReadOnlyByteBuffer();
            int version = in.get();
            if (version != VERSION) {
                throw new IllegalArgumentException("Unsupported version of a collection's definition: " + version);
            }
            int number = in.getInt();
            var identity = take(in, IDENTITY_BYTES);
            var name = take(in, Byte.toUnsignedInt(in.get())).toString(StandardCharsets.US_ASCII);
            byte code = in.get();
            var strategy = java.util.Arrays.stream(Strategy.values()).filter(known -> known.code == code).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("Unknown strategy of a collection: " + code));
            // One less, so that all possible numbers of groups fit.
            int count = Short.toUnsignedInt(in.getShort()) + 1;
            var groups = new ArrayList<Integer>();
            for (int i = 0; i < count; i++) {
                groups.add(strategy == Strategy.ORDERED ? Short.toUnsignedInt(in.getShort()) : i);
            }
            var bounds = new ArrayList<ByteString>();
            for (int i = 1; strategy == Strategy.ORDERED && i < count; i++) {
                bounds.add(take(in, Short.toUnsignedInt(in.getShort())));
            }
            var definition = new CollectionDefinition(number, identity, name, strategy, bounds, groups);
            if (in.hasRemaining()) {
                throw new IllegalArgumentException("Trailing bytes in a collection's definition");
            }
            return definition;
        } catch (BufferUnderflowException cut) {
            throw new IllegalArgumentException("Truncated definition of a collection", cut);
        }
    }

    private static ByteString take(ByteBuffer in, int length) {
        byte[] bytes = new byte[length];
        in.get(bytes);
        return ByteString.copyFrom(bytes);
    }

    @Override
    public String toString() {
        return "collection " + name + " (number " + number + ")";
    }
}
