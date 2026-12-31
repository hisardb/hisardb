package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import io.github.hisardb.v1.Collection;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.OrderedRanges;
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
            var collection = Collection.newBuilder().setHashed(HashedPartitions.newBuilder().setGroups(count)).build();
            for (int i = 0; i < 300; i++) {
                byte[] partition = new byte[1 + random.nextInt(40)];
                random.nextBytes(partition);
                var key = Key.of(ByteString.copyFrom(partition), ByteString.copyFromUtf8("s"));
                assertEquals(CollectionDefinition.group(definition.stored(key.partition(), key.key())),
                        Groups.of(collection, key), "of " + count);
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
            var collection = Collection.newBuilder().setOrdered(OrderedRanges.newBuilder().addAllBounds(bounds)
                    .addAllGroups(groups.subList(0, ranges))).build();
            var keys = new java.util.ArrayList<>(bounds);
            for (int i = 0; i < 500; i++) {
                keys.add(key(random));
            }
            for (var key : keys) {
                assertEquals(CollectionDefinition.group(definition.stored(key)), Groups.of(collection, Key.of(key)));
            }
        }
    }

    private static ByteString key(Random random) {
        byte[] key = new byte[1 + random.nextInt(3)];
        random.nextBytes(key);
        return ByteString.copyFrom(key);
    }

    @Test
    void aKeyOfTheWrongKindIsRefused() {
        var hashed = Collection.newBuilder().setHashed(HashedPartitions.newBuilder().setGroups(3)).build();
        var ordered = Collection.newBuilder().setOrdered(OrderedRanges.newBuilder().addGroups(0)).build();
        var key = ByteString.copyFromUtf8("k");
        assertThrows(IllegalArgumentException.class, () -> Groups.of(hashed, Key.of(key)));
        assertThrows(IllegalArgumentException.class, () -> Groups.of(ordered, Key.of(key, key)));
        assertThrows(IllegalArgumentException.class, () -> Groups.of(Collection.getDefaultInstance(), Key.of(key)));
    }
}
