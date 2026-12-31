package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/** The client and the nodes compute the group of a key apart from each other, so they must agree. */
class GroupsTest {
    private static final ByteString IDENTITY = ByteString.copyFrom(new byte[16]);

    @Test
    void aPartitionHasTheSameGroupAsOnTheNodes() {
        var random = new Random(14);
        for (int count : new int[] {1, 2, 3, 7, 12, 48, 1_000, 65_535, 65_536}) {
            var definition = CollectionDefinition.hashed(1, IDENTITY, "c", count);
            var collection = hashed(count);
            for (int i = 0; i < 300; i++) {
                byte[] partition = new byte[1 + random.nextInt(40)];
                random.nextBytes(partition);
                assertEquals(CollectionDefinition.group(definition.stored(ByteString.copyFrom(partition), ByteString.EMPTY)),
                        Groups.of(collection, Key.of(Bytes.of(partition), Bytes.EMPTY)), "of " + count);
            }
            // At and around each bound, for every group that has one.
            for (int group = 0; group < count; group += Math.max(1, count / 500)) {
                int first = (int) (65_536L * group / count);
                assertEquals(group, Groups.ofHash(first, count));
                if (first > 0) {
                    assertEquals(group - 1, Groups.ofHash(first - 1, count));
                }
            }
            assertEquals(count - 1, Groups.ofHash(65_535, count));
        }
    }

    @Test
    void anOrderedKeyHasTheSameGroupAsOnTheNodes() {
        var random = new Random(15);
        for (int ranges : new int[] {1, 2, 3, 8, 40}) {
            var bounds = new TreeSet<ByteString>(ByteString.unsignedLexicographicalComparator());
            while (bounds.size() < ranges - 1) {
                bounds.add(key(random));
            }
            var groups = new java.util.ArrayList<>(java.util.stream.IntStream.range(0, 50).boxed().toList());
            java.util.Collections.shuffle(groups, random);
            var definition = new CollectionDefinition(1, IDENTITY, "c", Strategy.ORDERED, List.copyOf(bounds),
                    groups.subList(0, ranges));
            var collection = ordered(definition);
            var keys = new java.util.ArrayList<>(bounds);
            for (int i = 0; i < 500; i++) {
                keys.add(key(random));
            }
            for (var key : keys) {
                assertEquals(CollectionDefinition.group(definition.stored(key)), Groups.of(collection, Key.of(bytes(key))));
            }
        }
    }

    /** A scan of one group goes to it, and only that needs no snapshot of several. */
    @Test
    void aScanGoesToTheGroupThatHasAllOfIt() {
        var random = new Random(16);
        for (int ranges : new int[] {1, 2, 5}) {
            var bounds = new TreeSet<ByteString>(ByteString.unsignedLexicographicalComparator());
            while (bounds.size() < ranges - 1) {
                bounds.add(key(random));
            }
            var definition = new CollectionDefinition(1, IDENTITY, "c", Strategy.ORDERED, List.copyOf(bounds),
                    List.of(7, 3, 9, 0, 1).subList(0, ranges));
            var ends = new java.util.ArrayList<>(bounds);
            ends.add(null);
            for (int i = 0; i < 20; i++) {
                ends.add(key(random));
            }
            for (var from : ends) {
                for (var to : ends) {
                    if (from != null && to != null && ByteString.unsignedLexicographicalComparator().compare(from, to) >= 0) {
                        continue;
                    }
                    var range = ScanRange.all();
                    range = from == null ? range : range.from(bytes(from));
                    range = to == null ? range : range.to(bytes(to));
                    var parts = definition.intervals(null, from, to);
                    assertEquals(parts.size() > 1 ? -1 : CollectionDefinition.group(parts.getFirst().lower()),
                            Groups.of(ordered(definition), range), range::toString);
                }
            }
        }
        var definition = CollectionDefinition.hashed(1, IDENTITY, "c", 12);
        for (int i = 0; i < 100; i++) {
            var partition = key(random);
            assertEquals(CollectionDefinition.group(definition.intervals(partition, null, null).getFirst().lower()),
                    Groups.of(hashed(12), ScanRange.partition(bytes(partition)).from(bytes(partition))));
        }
        assertEquals(-1, Groups.of(hashed(12), ScanRange.all()));
        assertEquals(0, Groups.of(hashed(1), ScanRange.all()));
        assertThrows(IllegalArgumentException.class, () -> Groups.of(hashed(12), ScanRange.all().from(Bytes.utf8("a"))));
        assertThrows(IllegalArgumentException.class,
                () -> Groups.of(ordered(1), ScanRange.partition(Bytes.utf8("a"))));
    }

    private static Description hashed(int groups) {
        return new Description(Bytes.of(new byte[16]), "c", true, List.of(),
                java.util.stream.IntStream.range(0, groups).boxed().toList());
    }

    private static Description ordered(CollectionDefinition definition) {
        return new Description(Bytes.of(new byte[16]), "c", false, definition.bounds().stream().map(GroupsTest::bytes).toList(),
                definition.groups());
    }

    private static Description ordered(int group) {
        return new Description(Bytes.of(new byte[16]), "c", false, List.of(), List.of(group));
    }

    private static Bytes bytes(ByteString bytes) {
        return Bytes.of(bytes.toByteArray());
    }

    private static ByteString key(Random random) {
        byte[] key = new byte[1 + random.nextInt(3)];
        random.nextBytes(key);
        return ByteString.copyFrom(key);
    }

    @Test
    void aKeyOfTheWrongKindIsRefused() {
        var key = Bytes.utf8("k");
        assertThrows(IllegalArgumentException.class, () -> Groups.of(hashed(3), Key.of(key)));
        assertThrows(IllegalArgumentException.class, () -> Groups.of(ordered(0), Key.of(key, key)));
    }
}
