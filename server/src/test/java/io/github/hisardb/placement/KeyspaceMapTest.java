package io.github.hisardb.placement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap.Range;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class KeyspaceMapTest {
    private static final ByteString INCARNATION = hex("00112233445566778899aabbccddeeff");
    private static final List<String> NODES = List.of("a", "b", "c");

    @Test
    void aRangeStartsAtItsLowerBoundAndEndsBeforeItsUpper() {
        // The order cases of the specification: shorter prefixes first, bytes unsigned.
        var map = map(hex("00ff"), hex("80"), hex("ff"));
        assertEquals(0, owner(map, "00"));
        assertEquals(0, owner(map, "00fe"));
        assertEquals(0, owner(map, "00feff"));
        assertEquals(1, owner(map, "00ff"));
        assertEquals(1, owner(map, "00ff00"));
        assertEquals(1, owner(map, "7f"));
        assertEquals(1, owner(map, "7fffff"));
        assertEquals(2, owner(map, "80"));
        assertEquals(2, owner(map, "feff"));
        assertEquals(3, owner(map, "ff"));
        assertEquals(3, owner(map, "ff00"));
        assertThrows(IllegalArgumentException.class, () -> map.owner(ByteString.EMPTY));
    }

    @Test
    void everyKeyHasExactlyOneOwner() {
        long seed = new Random().nextLong();
        var random = new Random(seed);
        for (int round = 0; round < 200; round++) {
            var bounds = new TreeSet<>(ByteString.unsignedLexicographicalComparator());
            for (int i = random.nextInt(KeyspaceMap.MAX_VOTERS_PER_NODE); i > 0; i--) {
                bounds.add(key(random));
            }
            var map = map(bounds.toArray(ByteString[]::new));
            var keys = new ArrayList<>(bounds);
            for (ByteString bound : bounds) {
                keys.add(bound.concat(ByteString.copyFrom(new byte[1]))); // the very next key
            }
            for (int i = 0; i < 100; i++) {
                keys.add(key(random));
            }
            for (ByteString key : keys) {
                var owners = map.ranges().stream().filter(range -> range.contains(key)).toList();
                assertEquals(List.of(map.owner(key)), owners, () -> "seed " + seed + " key " + key);
                byte[] bytes = key.toByteArray();
                long below = bounds.stream().filter(bound -> Arrays.compareUnsigned(bound.toByteArray(), bytes) <= 0)
                        .count();
                assertEquals(map.ranges().get((int) below), owners.getFirst(), () -> "seed " + seed);
            }
        }
    }

    /** ADR 0016 decision 2: the same bounds without the mark are another map, and no such map can be made by hand. */
    @Test
    void aMapForCollectionsHasItsOwnDigest() {
        var groups = java.util.stream.IntStream.range(0, 3).mapToObj(i -> new KeyspaceMap.Group(new UUID(0, i + 1), NODES,
                "a")).toList();
        var numbered = KeyspaceMap.ofGroups(INCARNATION, 1, groups);
        var plain = map(hex("0001"), hex("0002"));
        assertTrue(numbered.numbered());
        assertTrue(!plain.numbered());
        assertEquals(plain.ranges().stream().map(KeyspaceMap.Range::lower).toList(),
                numbered.ranges().stream().map(KeyspaceMap.Range::lower).toList());
        assertTrue(!plain.digest().equals(numbered.digest()));
        assertTrue(!plain.equals(numbered));
        assertEquals(numbered, KeyspaceMap.ofGroups(INCARNATION, 1, groups));
        for (int number = 0; number < 3; number++) {
            var group = numbered.ranges().get(number);
            assertEquals(number, numbered.number(group.groupId()));
            assertEquals(group, numbered.owner(KeyspaceMap.numberBytes(number).concat(hex("00000001ff"))));
        }
        assertThrows(IllegalStateException.class, () -> plain.number(new UUID(0, 1)));
        assertThrows(IllegalArgumentException.class, () -> KeyspaceMap.ofGroups(INCARNATION, 1, List.of()));
    }

    @Test
    void refusesWhatIsNotACompleteDivision() {
        refused("must start at the first key", List.of());
        refused("must start at the first key", List.of(range(1, hex("01"), null)));
        refused("must have no end", List.of(range(1, ByteString.EMPTY, hex("01"))));
        refused("does not start where", List.of(range(1, ByteString.EMPTY, hex("01")), range(2, hex("02"), null)));
        refused("does not start where", List.of(range(1, ByteString.EMPTY, hex("02")), range(2, hex("01"), null)));
        refused("does not start where", List.of(range(1, ByteString.EMPTY, null), range(2, hex("01"), null)));
        refused("does not start where", List.of(range(1, ByteString.EMPTY, hex("01")), range(3, hex("02"), hex("03")),
                range(2, hex("01"), hex("02")), range(4, hex("03"), null)));
        refused("more than one range", List.of(range(1, ByteString.EMPTY, hex("01")), range(1, hex("01"), null)));
        // The last 12 digits name a voter in a process.
        refused("the same 12 digits", List.of(new Range(ByteString.EMPTY, hex("01"), new UUID(1, 7), NODES, "a"),
                new Range(hex("01"), null, new UUID(2, 7 | 5L << 48), NODES, "a")));
        assertThrows(IllegalArgumentException.class, () -> range(1, hex("01"), hex("01")));
        assertThrows(IllegalArgumentException.class, () -> range(1, hex("02"), hex("01")));
        assertThrows(IllegalArgumentException.class, () -> range(0, ByteString.EMPTY, null));
        assertThrows(IllegalArgumentException.class,
                () -> range(1, ByteString.copyFrom(new byte[KeyspaceMap.MAX_BOUND_BYTES + 1]), null));
    }

    @Test
    void refusesVotersThatDoNotMakeAGroup() {
        for (var voters : List.of(List.of("a", "b"), List.of("a", "b", "c", "d"), List.of("a", "b", "b"),
                List.of("a", "b", ""), List.of("a", "b", "c/d"), List.of("a", "b", "x".repeat(64)))) {
            assertThrows(IllegalArgumentException.class,
                    () -> new Range(ByteString.EMPTY, null, new UUID(0, 1), voters, "a"), voters::toString);
        }
        assertThrows(IllegalArgumentException.class,
                () -> new Range(ByteString.EMPTY, null, new UUID(0, 1), NODES, "d"));
    }

    @Test
    void refusesMoreVotersOnANodeThanTheLimit() {
        assertEquals(48, map(bounds(47)).ranges().size());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> map(bounds(48))).getMessage()
                .contains("more than 48 voters"));
    }

    @Test
    void theDigestChangesWithEverythingInTheMapAndOnlyWithThat() {
        var map = map(hex("10"), hex("20"));
        assertEquals(map, map(hex("10"), hex("20")));
        // Fixed for good: every voter of a cluster stores this value, so the canonical form must never change.
        assertEquals("ca58324409462988fd49669a998cd80dcff6227f0a9076de2418cf2499b1a3fd",
                HexFormat.of().formatHex(map.digest().toByteArray()));

        var others = new ArrayList<KeyspaceMap>();
        others.add(new KeyspaceMap(INCARNATION, 2, map.ranges()));
        others.add(new KeyspaceMap(hex("00112233445566778899aabbccddeefe"), 1, map.ranges()));
        others.add(map(hex("10"), hex("21")));
        others.add(map(hex("10")));
        others.add(replaceLast(map, 9, NODES, "a"));
        others.add(replaceLast(map, 3, List.of("a", "b", "d"), "a"));
        others.add(replaceLast(map, 3, NODES, "b"));
        others.forEach(other -> assertNotEquals(map.digest(), other.digest()));
        assertEquals(others.size(), others.stream().map(KeyspaceMap::digest).distinct().count());

        assertEquals(map, replaceLast(map, 3, List.of("c", "a", "b"), "a"), "the order of the voters says nothing");
    }

    private static KeyspaceMap replaceLast(KeyspaceMap map, long group, List<String> voters, String leader) {
        var ranges = new ArrayList<>(map.ranges());
        var last = ranges.removeLast();
        ranges.add(new Range(last.lower(), null, new UUID(0, group), voters, leader));
        return new KeyspaceMap(INCARNATION, 1, ranges);
    }

    private static void refused(String reason, List<Range> ranges) {
        var refusal = assertThrows(IllegalArgumentException.class, () -> new KeyspaceMap(INCARNATION, 1, ranges));
        assertTrue(refusal.getMessage().contains(reason), refusal.getMessage());
    }

    private static int owner(KeyspaceMap map, String key) {
        return map.ranges().indexOf(map.owner(hex(key)));
    }

    private static ByteString[] bounds(int count) {
        var bounds = new ByteString[count];
        for (int i = 0; i < count; i++) {
            bounds[i] = ByteString.copyFrom(new byte[] {(byte) (i + 1)});
        }
        return bounds;
    }

    private static ByteString key(Random random) {
        byte[] key = new byte[1 + random.nextInt(4)];
        for (int i = 0; i < key.length; i++) {
            // Few values, so that prefixes and equal keys are common.
            key[i] = (byte) new int[] {0, 1, 0x7f, 0x80, 0xff}[random.nextInt(5)];
        }
        return ByteString.copyFrom(key);
    }

    private static KeyspaceMap map(ByteString... bounds) {
        var ranges = new ArrayList<Range>();
        for (int i = 0; i <= bounds.length; i++) {
            ranges.add(range(i + 1, i == 0 ? ByteString.EMPTY : bounds[i - 1], i == bounds.length ? null : bounds[i]));
        }
        return new KeyspaceMap(INCARNATION, 1, ranges);
    }

    private static Range range(long group, ByteString lower, ByteString upper) {
        return new Range(lower, upper, new UUID(0, group), NODES, "a");
    }

    private static ByteString hex(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
