package io.github.hisardb.placement;

import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Which group holds which keys, and which nodes hold the voters of each group (ADR 0012). The ranges are half-open
 * intervals in unsigned byte order. They cover all keys without a gap or an overlap.
 *
 * <p>The map does not change during the life of a cluster. Its {@link #digest} is a SHA-256 over one canonical form, so
 * two nodes with the same digest agree on the owner of every key. The addresses of the nodes are not part of the map.
 *
 * <p>A {@link #numbered} map is for collections (ADR 0016): its groups have the numbers 0, 1 and so on, which stand in front
 * of every stored key, and so its bounds are these numbers.
 */
public final class KeyspaceMap {
    /** A node refuses to hold more voters (ADR 0012 decision 2). */
    public static final int MAX_VOTERS_PER_NODE = 48;
    public static final int VOTERS_PER_GROUP = 3;
    public static final int DIGEST_BYTES = 32;
    public static final int INCARNATION_BYTES = 16;
    public static final int MAX_BOUND_BYTES = 1_024;
    /** The number of a group in front of a stored key. */
    public static final int NUMBER_BYTES = 2;
    public static final int MAX_GROUPS = 1 << 16;

    private static final int MAGIC = 0x48534b4d; // HSKM
    private static final int VERSION = 1;
    private static final int VERSION_NUMBERED = 2;
    private static final String COMPARATOR = "bytewise-unsigned";
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,62}");
    private static final Comparator<ByteString> ORDER = ByteString.unsignedLexicographicalComparator();

    private final ByteString incarnation;
    private final long epoch;
    private final List<Range> ranges;
    private final boolean numbered;
    private final ByteString digest;

    /**
     * The keys from {@code lower}, included, to {@code upper}, excluded, and the group that holds them.
     *
     * @param lower empty for the first range: no key is empty, so it stands for "from the first key"
     * @param upper null for the last range
     * @param groupId the ID of the range, for ever. Its first Raft group has the same one (ADR 0014)
     * @param voters the IDs of the nodes that hold a voter of the first group, in the order of the IDs
     */
    public record Range(ByteString lower, ByteString upper, UUID groupId, List<String> voters, String preferredLeader) {
        public Range {
            Objects.requireNonNull(lower, "lower");
            Objects.requireNonNull(groupId, "groupId");
            Objects.requireNonNull(preferredLeader, "preferredLeader");
            if (lower.size() > MAX_BOUND_BYTES || (upper != null && upper.size() > MAX_BOUND_BYTES)) {
                throw new IllegalArgumentException("A bound has more than " + MAX_BOUND_BYTES + " bytes");
            }
            if (upper != null && ORDER.compare(lower, upper) >= 0) {
                throw new IllegalArgumentException("The range of group " + groupId + " is empty or reversed");
            }
            if (groupId.getMostSignificantBits() == 0 && groupId.getLeastSignificantBits() == 0) {
                throw new IllegalArgumentException("The group ID of a range is zero");
            }
            voters = voters.stream().sorted().toList();
            for (String voter : voters) {
                if (!isNodeId(voter)) {
                    throw new IllegalArgumentException("Invalid node ID '" + voter + "'");
                }
            }
            if (voters.size() != VOTERS_PER_GROUP || new HashSet<>(voters).size() != VOTERS_PER_GROUP) {
                throw new IllegalArgumentException("Group " + groupId + " needs voters on " + VOTERS_PER_GROUP
                        + " different nodes, not on " + voters);
            }
            if (!voters.contains(preferredLeader)) {
                throw new IllegalArgumentException("The preferred leader " + preferredLeader + " of group " + groupId
                        + " is not one of its voters");
            }
        }

        public boolean contains(ByteString key) {
            return ORDER.compare(lower, key) <= 0 && (upper == null || ORDER.compare(key, upper) < 0);
        }
    }

    /** A group of a {@link #numbered} map. */
    public record Group(UUID id, List<String> voters, String preferredLeader) {}

    public KeyspaceMap(ByteString incarnation, long epoch, List<Range> ranges) {
        this(incarnation, epoch, ranges, false);
    }

    /** A {@link #numbered} map. The first group has the number 0. */
    public static KeyspaceMap ofGroups(ByteString incarnation, long epoch, List<Group> groups) {
        if (groups.isEmpty() || groups.size() > MAX_GROUPS) {
            throw new IllegalArgumentException("A map has 1 to " + MAX_GROUPS + " groups");
        }
        var ranges = new java.util.ArrayList<Range>();
        for (int number = 0; number < groups.size(); number++) {
            var group = groups.get(number);
            ranges.add(new Range(number == 0 ? ByteString.EMPTY : numberBytes(number),
                    number == groups.size() - 1 ? null : numberBytes(number + 1), group.id(), group.voters(),
                    group.preferredLeader()));
        }
        return new KeyspaceMap(incarnation, epoch, ranges, true);
    }

    static ByteString numberBytes(int number) {
        return ByteString.copyFrom(new byte[] {(byte) (number >>> Byte.SIZE), (byte) number});
    }

    private KeyspaceMap(ByteString incarnation, long epoch, List<Range> ranges, boolean numbered) {
        this.incarnation = Objects.requireNonNull(incarnation, "incarnation");
        this.epoch = epoch;
        this.ranges = List.copyOf(ranges);
        this.numbered = numbered;
        if (incarnation.size() != INCARNATION_BYTES) {
            throw new IllegalArgumentException("The cluster incarnation needs " + INCARNATION_BYTES + " bytes");
        }
        if (epoch < 1) {
            throw new IllegalArgumentException("The epoch of a map starts at 1");
        }
        requireCover(this.ranges);
        requireGroupsAndNodes(this.ranges);
        digest = ByteString.copyFrom(sha256(encode()));
    }

    private static void requireCover(List<Range> ranges) {
        if (ranges.isEmpty() || !ranges.getFirst().lower().isEmpty()) {
            throw new IllegalArgumentException("The first range must start at the first key");
        }
        if (ranges.getLast().upper() != null) {
            throw new IllegalArgumentException("The last range must have no end");
        }
        for (int i = 1; i < ranges.size(); i++) {
            ByteString end = ranges.get(i - 1).upper();
            if (!ranges.get(i).lower().equals(end)) {
                throw new IllegalArgumentException("The range of group " + ranges.get(i).groupId()
                        + " does not start where the one of group " + ranges.get(i - 1).groupId() + " ends");
            }
        }
    }

    private static void requireGroupsAndNodes(List<Range> ranges) {
        var groups = new HashSet<UUID>();
        var names = new HashSet<Long>();
        var votersOf = new HashMap<String, Integer>();
        for (Range range : ranges) {
            if (!groups.add(range.groupId())) {
                throw new IllegalArgumentException("Group " + range.groupId() + " has more than one range");
            }
            // Ratis names the threads of a voter after these digits, and a node keeps its voters apart by them.
            if (!names.add(range.groupId().getLeastSignificantBits() & 0xffff_ffff_ffffL)) {
                throw new IllegalArgumentException("The ID of group " + range.groupId()
                        + " ends with the same 12 digits as the one of another group");
            }
            for (String node : range.voters()) {
                if (votersOf.merge(node, 1, Integer::sum) > MAX_VOTERS_PER_NODE) {
                    throw new IllegalArgumentException("Node " + node + " has more than " + MAX_VOTERS_PER_NODE
                            + " voters");
                }
            }
        }
    }

    /** Whether {@code text} can be the ID of a node. */
    public static boolean isNodeId(String text) {
        return text != null && NODE_ID.matcher(text).matches();
    }

    public ByteString incarnation() {
        return incarnation;
    }

    public long epoch() {
        return epoch;
    }

    /** The ranges in key order. */
    public List<Range> ranges() {
        return ranges;
    }

    /** Whether the map is one for collections. */
    public boolean numbered() {
        return numbered;
    }

    /** The number of a group in a {@link #numbered} map. */
    public int number(UUID groupId) {
        if (!numbered) {
            throw new IllegalStateException("The groups of this map have no numbers");
        }
        return ranges.indexOf(range(groupId));
    }

    public ByteString digest() {
        return digest;
    }

    /** The range of a group. */
    public Range range(UUID groupId) {
        return ranges.stream().filter(range -> range.groupId().equals(groupId)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("The keyspace map has no group " + groupId));
    }

    /** How many voters the node holds. */
    public int votersOn(String node) {
        return (int) ranges.stream().filter(range -> range.voters().contains(node)).count();
    }

    /** The range that holds {@code key}. */
    public Range owner(ByteString key) {
        if (key.isEmpty()) {
            throw new IllegalArgumentException("A key is not empty");
        }
        int low = 0;
        int high = ranges.size() - 1;
        while (low < high) {
            int middle = (low + high + 1) >>> 1;
            if (ORDER.compare(ranges.get(middle).lower(), key) <= 0) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        return ranges.get(low);
    }

    /** The canonical form. All integers are big-endian; the length -1 stands for the missing end of the last range. */
    private byte[] encode() {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(MAGIC);
            out.writeInt(numbered ? VERSION_NUMBERED : VERSION);
            writeText(out, COMPARATOR);
            incarnation.writeTo(out);
            out.writeLong(epoch);
            out.writeInt(ranges.size());
            for (Range range : ranges) {
                writeBytes(out, range.lower());
                if (range.upper() == null) {
                    out.writeInt(-1);
                } else {
                    writeBytes(out, range.upper());
                }
                out.writeLong(range.groupId().getMostSignificantBits());
                out.writeLong(range.groupId().getLeastSignificantBits());
                out.writeInt(range.voters().size());
                for (String voter : range.voters()) {
                    writeText(out, voter);
                }
                writeText(out, range.preferredLeader());
            }
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
        return bytes.toByteArray();
    }

    private static void writeText(DataOutputStream out, String text) throws IOException {
        writeBytes(out, ByteString.copyFrom(text, StandardCharsets.UTF_8));
    }

    private static void writeBytes(DataOutputStream out, ByteString bytes) throws IOException {
        out.writeInt(bytes.size());
        bytes.writeTo(out);
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", e);
        }
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof KeyspaceMap map && digest.equals(map.digest);
    }

    @Override
    public int hashCode() {
        return digest.hashCode();
    }
}
