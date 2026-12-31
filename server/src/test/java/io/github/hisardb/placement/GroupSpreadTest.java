package io.github.hisardb.placement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class GroupSpreadTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);

    /** Every number of groups that so many nodes can have. */
    @Test
    void votersAndLeadersAreSpreadEvenly() {
        for (int nodes = 3; nodes <= 9; nodes++) {
            for (int groups = 1; groups <= 16 * nodes; groups++) {
                assertEven(nodes, groups);
            }
        }
    }

    /** It took minutes before the search for a node with fewer leaders ended early. */
    @Test
    void aThousandNodesTakeNoMinutes() {
        for (int groups : new int[] {1_001, 4_000, 16_000}) {
            assertTimeoutPreemptively(Duration.ofSeconds(30), () -> assertEven(1_000, groups));
        }
    }

    private static void assertEven(int nodes, int groups) {
        String which = groups + " groups on " + nodes + " nodes";
        var names = names(nodes);
        // The map checks that a group has three different voters, that one of them leads, and the room of a node.
        var map = KeyspaceMap.ofGroups(INCARNATION, 1, GroupSpread.of(names, groups, UUID::randomUUID));
        assertEquals(groups, map.ranges().size());
        var voters = new HashMap<String, Integer>();
        var leaders = new HashMap<String, Integer>();
        for (var range : map.ranges()) {
            range.voters().forEach(node -> voters.merge(node, 1, Integer::sum));
            leaders.merge(range.preferredLeader(), 1, Integer::sum);
        }
        assertTrue(spread(names, voters) <= 1, "voters of " + which);
        assertTrue(spread(names, leaders) <= 1, "leaders of " + which);
    }

    /** With few partners the death of one node would put all its load on the same two others. */
    @Test
    void aNodeSharesItsGroupsWithAllOthers() {
        for (int nodes = 3; nodes <= 9; nodes++) {
            var names = names(nodes);
            var groups = GroupSpread.of(names, 4 * nodes, UUID::randomUUID);
            for (var one : names) {
                for (var other : names) {
                    assertTrue(groups.stream().anyMatch(group -> group.voters().contains(one) && group.voters().contains(other)),
                            one + " and " + other + " of " + nodes);
                }
            }
        }
    }

    @Test
    void impossibleRequestsAreRefused() {
        assertRefused("only 2 are given", List.of("a", "b"), 1);
        assertRefused("given twice", List.of("a", "b", "c", "a"), 1);
        assertRefused("Invalid node ID ''", List.of("a", "b", "c", ""), 1);
        assertRefused("Invalid node ID ' b'", List.of("a", " b", "c"), 1);
        assertRefused("1 to 48 groups", names(3), 49);
        assertRefused("1 to 64 groups", names(4), 65);
        assertRefused("1 to 48 groups", names(3), 0);
        assertEquals(48, GroupSpread.of(names(3), 48, UUID::randomUUID).size());
        assertRefused("1 to 65536 groups", names(5_000), 65_537);
    }

    private static void assertRefused(String why, List<String> nodes, int groups) {
        String said = assertThrows(IllegalArgumentException.class, () -> GroupSpread.of(nodes, groups, UUID::randomUUID))
                .getMessage();
        assertTrue(said.contains(why), said);
    }

    private static List<String> names(int count) {
        return IntStream.range(0, count).mapToObj(i -> "node-" + i).toList();
    }

    private static int spread(List<String> names, Map<String, Integer> counts) {
        var all = names.stream().mapToInt(name -> counts.getOrDefault(name, 0)).summaryStatistics();
        return all.getMax() - all.getMin();
    }
}
