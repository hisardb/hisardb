package io.github.hisardb.placement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class CollectionDefinitionTest {
    private static final java.util.Comparator<ByteString> ORDER = ByteString.unsignedLexicographicalComparator();
    private static final ByteString IDENTITY = hex("000102030405060708090a0b0c0d0e0f");
    private static final CollectionDefinition ORDERED = new CollectionDefinition(7, IDENTITY, "orders", Strategy.ORDERED,
            List.of(text("g"), text("p")), List.of(3, 0, 65_535));

    /** scripts/research/partition_keys.py vectors, with the group and the collection in front. */
    @Test
    void theStoredKeyOfAHashedCollectionIsAFixedFormat() {
        var users = CollectionDefinition.hashed(258, IDENTITY, "users", 12);
        assertEquals("000900000102c6c20006757365722d31", hex(users.stored(text("user-1"), ByteString.EMPTY)));
        assertEquals("000900000102c6c20006757365722d31323032362d31322d3331",
                hex(users.stored(text("user-1"), text("2026-12-31"))));
        assertEquals("000b00000102f742000300ff80ff00", hex(users.stored(hex("00ff80"), hex("ff00"))));
        assertEquals("000700000102a61100096dc3bcc59f7465726931",
                hex(users.stored(text("müşteri"), text("1"))));
        assertThrows(IllegalArgumentException.class, () -> users.stored(text("a")));
        assertThrows(IllegalArgumentException.class, () -> users.stored(ByteString.EMPTY, text("a")));
        assertThrows(IllegalArgumentException.class, () -> users.stored(zeros(1_000), zeros(25)));
        assertEquals(CollectionDefinition.MAX_STORED_KEY_BYTES, users.stored(zeros(1_000), zeros(24)).size());
    }

    /** The same file as for the client and for Python. */
    @Test
    void theGroupAgreesWithTheVectorsOfAllLanguages() throws java.io.IOException {
        final List<String> lines;
        try (var in = getClass().getResourceAsStream("/io/github/hisardb/v1/group-vectors.tsv")) {
            lines = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.US_ASCII).lines().toList();
        }
        var names = lines.get(1).split("\t");
        assertEquals(17, lines.size());
        for (var line : lines.subList(2, lines.size())) {
            var values = line.split("\t");
            assertEquals(names.length, values.length, line);
            for (int i = 2; i < names.length; i++) {
                var definition = CollectionDefinition.hashed(9, IDENTITY, "c", Integer.parseInt(names[i].split(" ")[1]));
                var stored = definition.stored(hex(values[0]), ByteString.EMPTY);
                assertEquals(Integer.parseInt(values[i]), CollectionDefinition.group(stored), names[i] + " " + line);
                assertEquals(values[1], hex(stored.substring(6, 8)), line);
            }
        }
    }

    @Test
    void theStoredKeyOfAnOrderedCollectionNamesTheGroupOfItsRange() {
        assertEquals("000300000007" + "66ffff", hex(ORDERED.stored(hex("66ffff"))));
        assertEquals("000000000007" + "67", hex(ORDERED.stored(text("g"))), "a bound begins the later range");
        assertEquals("ffff00000007" + "70", hex(ORDERED.stored(text("p"))));
        assertThrows(IllegalArgumentException.class, () -> ORDERED.stored(ByteString.EMPTY));
        assertThrows(IllegalArgumentException.class, () -> ORDERED.stored(zeros(1_025)));
        assertThrows(IllegalArgumentException.class, () -> ORDERED.stored(text("a"), text("b")));
    }

    /** For each number of groups: every hash has one group, and the shares differ by one hash at most. */
    @Test
    void everyKeyLiesInTheIntervalOfItsGroupOnly() {
        var random = new Random(16);
        for (int groups : new int[] {1, 2, 3, 7, 12, 1_000, 65_535, 65_536}) {
            var definition = CollectionDefinition.hashed(9, IDENTITY, "c", groups);
            for (int i = 0; i < 200; i++) {
                byte[] partition = new byte[1 + random.nextInt(8)];
                random.nextBytes(partition);
                var stored = definition.stored(ByteString.copyFrom(partition), ByteString.EMPTY);
                int group = CollectionDefinition.group(stored);
                assertTrue(definition.holds(stored));
                assertTrue(definition.interval(group).contains(stored));
                if (group + 1 < groups) {
                    assertFalse(definition.interval(group + 1).contains(stored));
                    var moved = KeyspaceMap.numberBytes(group + 1).concat(stored.substring(2));
                    assertFalse(definition.holds(moved), "the hash belongs to another group");
                }
            }
        }
        for (var key : List.of("a", "g", "gz", "p", "zz")) {
            var stored = ORDERED.stored(text(key));
            assertTrue(ORDERED.holds(stored));
            assertEquals(1, ORDERED.groups().stream().filter(group -> ORDERED.interval(group).contains(stored)).count());
        }
        assertNull(ORDERED.interval(1));
    }

    /** Against a plain filter, with short random keys, so that prefixes and equal bounds happen often. */
    @Test
    void aScanReadsExactlyItsKeys() {
        var random = new Random(26);
        for (int round = 0; round < 3_000; round++) {
            var hashed = CollectionDefinition.hashed(9, IDENTITY, "c", 1 + random.nextInt(5));
            var partition = random(random, 1);
            var from = random.nextInt(4) == 0 ? null : random(random, 0);
            var to = random.nextInt(4) == 0 ? null : random(random, 0);
            if (from != null && to != null && ORDER.compare(from, to) > 0) {
                continue;
            }
            var inPartition = hashed.intervals(partition, from, to);
            var other = random.nextInt(3) > 0 ? partition : random(random, 1);
            var sort = random(random, 0);
            assertEquals(other.equals(partition) && isIn(sort, from, to), holds(inPartition, hashed.stored(other, sort)),
                    () -> hex(other) + " " + hex(sort));
            assertTrue(holds(hashed.intervals(null, null, null), hashed.stored(other, sort)));

            var key = random(random, 1);
            assertEquals(isIn(key, from, to), holds(ORDERED.intervals(null, from, to), ORDERED.stored(key)), () -> hex(key));
        }
        assertEquals(List.of(3, 0, 65_535), ORDERED.intervals(null, null, null).stream()
                .map(interval -> CollectionDefinition.group(interval.lower())).toList());
        assertEquals(List.of(), ORDERED.intervals(null, text("h"), text("h")));
    }

    private static boolean isIn(ByteString key, ByteString from, ByteString to) {
        return (from == null || ORDER.compare(key, from) >= 0) && (to == null || ORDER.compare(key, to) < 0);
    }

    private static boolean holds(List<CollectionDefinition.Interval> intervals, ByteString stored) {
        long holding = intervals.stream().filter(interval -> interval.contains(stored)).count();
        assertTrue(holding < 2, "two parts have the same key");
        return holding == 1;
    }

    private static ByteString random(Random random, int least) {
        byte[] bytes = new byte[least + random.nextInt(3)];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = new byte[] {0, 1, 'g', 'p', (byte) 0xfe, (byte) 0xff}[random.nextInt(6)];
        }
        return ByteString.copyFrom(bytes);
    }

    @Test
    void refusesStoredKeysOfAnotherForm() {
        var hashed = CollectionDefinition.hashed(7, IDENTITY, "c", 1);
        var good = hashed.stored(text("user-1"), text("x"));
        assertTrue(hashed.holds(good));
        for (int length = 0; length < good.size() - 1; length++) {
            assertFalse(hashed.holds(good.substring(0, length)), "cut at " + length);
        }
        assertFalse(hashed.holds(hex("000000000007" + "c6c3" + "0006757365722d31")), "another hash");
        assertFalse(hashed.holds(hex("000000000007" + "c6c2" + "0000757365722d31")), "no partition key");
        assertFalse(hashed.holds(hex("000000000007" + "c6c2" + "0007757365722d31")), "a longer partition key");
        assertFalse(hashed.holds(hex("000000000008" + "c6c2" + "0006757365722d31")), "another collection");

        assertFalse(ORDERED.holds(hex("000300000007" + "67")), "a key of the next range");
        assertFalse(ORDERED.holds(hex("000300000007")), "no key");
        assertFalse(ORDERED.holds(hex("000100000007" + "61")), "a group without a part");
        assertTrue(ORDERED.holds(hex("000300000007").concat(zeros(1_024))));
        assertFalse(ORDERED.holds(hex("000300000007").concat(zeros(1_025))));
    }

    @Test
    void theEncodingIsFixedAndCanonical() {
        assertEquals("01" + "00000007" + "000102030405060708090a0b0c0d0e0f" + "06" + "6f7264657273" + "01" + "0002"
                + "00030000ffff" + "000167" + "000170", hex(ORDERED.encode()));
        var hashed = CollectionDefinition.hashed(1, IDENTITY, "u", 2);
        assertEquals("01" + "00000001" + "000102030405060708090a0b0c0d0e0f" + "01" + "75" + "02" + "0001",
                hex(hashed.encode()));
        for (var definition : List.of(ORDERED, hashed, CollectionDefinition.hashed(1, IDENTITY, "u", 65_536))) {
            var encoded = definition.encode();
            assertEquals(definition, CollectionDefinition.decode(encoded));
            assertThrows(IllegalArgumentException.class, () -> CollectionDefinition.decode(encoded.concat(hex("00"))));
            for (int length = 0; length < Math.min(encoded.size(), 100); length++) {
                var cut = encoded.substring(0, length);
                assertThrows(IllegalArgumentException.class, () -> CollectionDefinition.decode(cut));
            }
        }
        assertThrows(IllegalArgumentException.class, () -> CollectionDefinition.decode(hex("02").concat(
                ORDERED.encode().substring(1))));
    }

    @Test
    void refusesWhatIsNoCollection() {
        refused(0, IDENTITY, "a", Strategy.ORDERED, List.of(), List.of(0));
        refused(Integer.MAX_VALUE, IDENTITY, "a", Strategy.ORDERED, List.of(), List.of(0));
        refused(1, IDENTITY.substring(1), "a", Strategy.ORDERED, List.of(), List.of(0));
        for (String name : new String[] {"", "-a", "a b", "ä", "a/b", "a".repeat(129)}) {
            refused(1, IDENTITY, name, Strategy.ORDERED, List.of(), List.of(0));
        }
        refused(1, IDENTITY, "a", Strategy.ORDERED, List.of(), List.of());
        refused(1, IDENTITY, "a", Strategy.ORDERED, List.of(), List.of(65_536));
        refused(1, IDENTITY, "a", Strategy.ORDERED, List.of(), List.of(0, 1));
        refused(1, IDENTITY, "a", Strategy.ORDERED, List.of(text("b")), List.of(0, 0));
        refused(1, IDENTITY, "a", Strategy.ORDERED, List.of(text("b"), text("b")), List.of(0, 1, 2));
        refused(1, IDENTITY, "a", Strategy.ORDERED, List.of(ByteString.EMPTY), List.of(0, 1));
        refused(1, IDENTITY, "a", Strategy.HASHED, List.of(), List.of(1, 0));
        refused(1, IDENTITY, "a", Strategy.HASHED, List.of(text("b")), List.of(0, 1));
        var bounds = IntStream.range(0, 70).mapToObj(i -> hex("%02x".formatted(i)).concat(zeros(1_000))).toList();
        refused(1, IDENTITY, "a", Strategy.ORDERED, bounds, IntStream.range(0, 71).boxed().toList());
    }

    private static void refused(int number, ByteString identity, String name, Strategy strategy, List<ByteString> bounds,
            List<Integer> groups) {
        assertThrows(IllegalArgumentException.class,
                () -> new CollectionDefinition(number, identity, name, strategy, bounds, groups));
    }

    private static ByteString zeros(int length) {
        return ByteString.copyFrom(new byte[length]);
    }

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    private static ByteString hex(String text) {
        return ByteString.copyFrom(HexFormat.of().parseHex(text));
    }

    private static String hex(ByteString bytes) {
        return HexFormat.of().formatHex(bytes.toByteArray());
    }
}
