package io.github.hisardb.placement;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Places the voters of a new cluster. The numbers of voters on two nodes differ by one at most, and so do the numbers of
 * groups that they lead if all nodes are up. Where that leaves a choice, a node shares its groups with many others and not
 * always with the same two, so that its load goes to many nodes when it dies. Apart from the IDs, equal arguments give an
 * equal result.
 */
public final class GroupSpread {
    private final int nodes;
    private final int[] voters;
    private final int[] leads;
    private final int[][] shared;

    private GroupSpread(int nodes) {
        this.nodes = nodes;
        voters = new int[nodes];
        leads = new int[nodes];
        shared = new int[nodes][nodes];
    }

    /**
     * @param ids a new ID for each group
     * @throws IllegalArgumentException if the nodes are too few, not different or have no room for so many groups
     */
    public static List<KeyspaceMap.Group> of(List<String> nodes, int groups, Supplier<UUID> ids) {
        if (nodes.size() < KeyspaceMap.VOTERS_PER_GROUP) {
            throw new IllegalArgumentException("A group has voters on " + KeyspaceMap.VOTERS_PER_GROUP
                    + " nodes, and only " + nodes.size() + " are given");
        }
        for (int i = 0; i < nodes.size(); i++) {
            if (!KeyspaceMap.isNodeId(nodes.get(i))) {
                throw new IllegalArgumentException("Invalid node ID '" + nodes.get(i) + "'");
            }
            if (nodes.indexOf(nodes.get(i)) < i) {
                throw new IllegalArgumentException("The node " + nodes.get(i) + " is given twice");
            }
        }
        long most = Math.min(KeyspaceMap.MAX_GROUPS,
                (long) nodes.size() * KeyspaceMap.MAX_VOTERS_PER_NODE / KeyspaceMap.VOTERS_PER_GROUP);
        if (groups < 1 || groups > most) {
            throw new IllegalArgumentException(nodes.size() + " nodes can have 1 to " + most + " groups, because a node has "
                    + KeyspaceMap.MAX_VOTERS_PER_NODE + " voters at most");
        }
        var spread = new GroupSpread(nodes.size());
        var placed = new ArrayList<int[]>();
        for (int group = 0; group < groups; group++) {
            placed.add(spread.place());
        }
        spread.balanceLeaders(placed);
        return placed.stream().map(at -> new KeyspaceMap.Group(ids.get(), Arrays.stream(at).mapToObj(nodes::get).toList(),
                nodes.get(at[0]))).toList();
    }

    /** The next group, its leader first. */
    private int[] place() {
        var chosen = new int[KeyspaceMap.VOTERS_PER_GROUP];
        for (int count = 0; count < chosen.length; count++) {
            int best = -1;
            for (int node = 0; node < nodes; node++) {
                if (!contains(chosen, count, node) && (best < 0 || voters[node] < voters[best]
                        || voters[node] == voters[best] && sharedWith(chosen, count, node) < sharedWith(chosen, count, best))) {
                    best = node;
                }
            }
            chosen[count] = best;
        }
        int leader = 0;
        for (int i = 0; i < chosen.length; i++) {
            voters[chosen[i]]++;
            for (int j = 0; j < chosen.length; j++) {
                shared[chosen[i]][chosen[j]]++;
            }
            leader = leads[chosen[i]] < leads[chosen[leader]] ? i : leader;
        }
        lead(chosen, chosen[leader]);
        leads[chosen[0]]++;
        return chosen;
    }

    private static boolean contains(int[] chosen, int count, int node) {
        for (int i = 0; i < count; i++) {
            if (chosen[i] == node) {
                return true;
            }
        }
        return false;
    }

    private int sharedWith(int[] chosen, int count, int node) {
        int sum = 0;
        for (int i = 0; i < count; i++) {
            sum += shared[chosen[i]][node];
        }
        return sum;
    }

    /** Puts {@code node}, one of the voters, in the first place. */
    private static void lead(int[] voters, int node) {
        for (int i = 0; i < voters.length; i++) {
            if (voters[i] == node) {
                voters[i] = voters[0];
                voters[0] = node;
            }
        }
    }

    /**
     * Hands groups on from node to node, as long as that brings a leader from one node to another that leads at least two
     * fewer. No difference above one is left then: every node could lead a third of its groups, and whole numbers next to
     * that are possible whenever fractions are.
     */
    private void balanceLeaders(List<int[]> groups) {
        boolean again = true;
        while (again) {
            again = false;
            for (int from = 0; from < nodes; from++) {
                while (handOn(groups, from)) {
                    // The nodes before it can have more than others again.
                    again = true;
                }
            }
        }
    }

    private boolean handOn(List<int[]> groups, int from) {
        if (Arrays.stream(leads).min().orElseThrow() + 2 > leads[from]) {
            return false;
        }
        var led = new ArrayList<List<int[]>>();
        for (int node = 0; node < nodes; node++) {
            led.add(new ArrayList<>());
        }
        groups.forEach(group -> led.get(group[0]).add(group));
        var by = new int[nodes][];
        var next = new ArrayDeque<>(List.of(from));
        while (!next.isEmpty()) {
            int node = next.remove();
            if (leads[node] + 2 <= leads[from]) {
                leads[node]++;
                leads[from]--;
                for (int at = node; at != from;) {
                    var group = by[at];
                    int before = group[0];
                    lead(group, at);
                    at = before;
                }
                return true;
            }
            for (var group : led.get(node)) {
                for (int i = 1; i < group.length; i++) {
                    if (group[i] != from && by[group[i]] == null) {
                        by[group[i]] = group;
                        next.add(group[i]);
                    }
                }
            }
        }
        return false;
    }
}
