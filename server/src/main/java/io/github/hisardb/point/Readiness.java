package io.github.hisardb.point;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/**
 * Whether a node has caught up since it started, so that another one may be stopped (ADR 0015 decision 8). It is, once
 *
 * <ul>
 * <li>two voters of each range have said that they serve in the newest group that this node knows. Otherwise a node that
 * lost its disk would not know what it lacks, if only a later group names it;
 * <li>each range that names this node has a voter here that serves in that group and has applied what the leader had
 * committed when it was asked first after the start of that voter.
 * </ul>
 *
 * <p>Both stay true once they were. A range that loses its leader, or a voter that is a little behind later, does not make
 * the nodes unready: that would take away more of them when one is missing. A voter that starts again within the process
 * has to catch up again.
 *
 * <p>Not thread-safe.
 */
final class Readiness {
    /**
     * @param group 0 while the voter is in no group
     * @param committed what the voter knows to be committed. If it leads, it is the index of the group
     * @param state one or two fixed words. The health endpoint shows them to everybody who reaches it
     * @param detail for operators only, such as the text of a failure, or empty
     */
    record Voter(UUID range, long group, boolean serving, boolean leads, long committed, long applied, String state,
            String detail) {}

    /** A voter of this node. {@code instance} is another object after each start of the voter. */
    record Own(Voter voter, Object instance) {}

    /** What a voter has to apply before it counts. */
    private record Target(Object instance, long index) {}

    private final String node;
    private final List<UUID> ranges;
    private final Function<UUID, RangePlaces.Place> places;
    /** The ranges of which two voters have said where they are now. */
    private final Set<UUID> known = new HashSet<>();
    private final Map<UUID, Target> targets = new HashMap<>();
    /** The instances that have caught up. */
    private final Map<UUID, Object> caughtUp = new HashMap<>();

    /** @param places where a range is now, as far as this node knows */
    Readiness(String node, Collection<UUID> ranges, Function<UUID, RangePlaces.Place> places) {
        this.node = node;
        this.ranges = List.copyOf(ranges);
        this.places = places;
    }

    /** Whether the answer of another node could change something. */
    boolean mustAsk(Collection<Own> own) {
        var here = byRange(own);
        for (UUID range : ranges) {
            var voter = here.get(range);
            if (!known.contains(range) || voter != null && voter.voter().serving()
                    && caughtUp.get(range) != voter.instance() && target(range, voter) == null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Takes what the nodes say of their voters.
     *
     * @param own the voters of this node as they were before the others were asked
     * @param others by node
     */
    void hear(Collection<Own> own, Map<String, ? extends Collection<Voter>> others) {
        var here = byRange(own);
        for (UUID range : ranges) {
            var place = places.apply(range);
            var mine = here.get(range);
            int voters = mine != null && place.nodes().contains(node) && servesIn(mine.voter(), place) ? 1 : 0;
            boolean led = false;
            long committed = 0;
            for (var other : others.entrySet()) {
                if (other.getKey().equals(node) || !place.nodes().contains(other.getKey())) {
                    continue;
                }
                for (var voter : other.getValue()) {
                    if (!voter.range().equals(range) || !servesIn(voter, place)) {
                        continue;
                    }
                    voters++;
                    led |= voter.leads();
                    // Not only of the leader: one that was cut off still says that it leads, and knows less than others.
                    committed = Math.max(committed, voter.committed());
                    break;
                }
            }
            if (led && mine != null && mine.voter().group() == place.number() && target(range, mine) == null) {
                targets.put(range, new Target(mine.instance(), committed));
            }
            if (voters >= 2) {
                known.add(range);
            }
        }
    }

    /** Why the node is not ready, one reason for each range. Empty if it is. */
    List<String> missing(Collection<Own> own) {
        var here = byRange(own);
        var missing = new ArrayList<String>();
        for (UUID range : ranges) {
            String reason = missing(range, here.get(range));
            if (reason != null) {
                missing.add("range " + range + ": " + reason);
            }
        }
        return missing;
    }

    private String missing(UUID range, Own mine) {
        var place = places.apply(range);
        if (place.nodes().contains(node)) {
            if (mine == null) {
                return "this node has no voter of it";
            }
            if (!servesIn(mine.voter(), place)) {
                return "the voter does not serve in group " + place.number() + ": " + mine.voter().state();
            }
            if (!hasCaughtUp(range, mine)) {
                var target = target(range, mine);
                return target == null ? "no leader has said what is committed"
                        : "the voter has applied " + mine.voter().applied() + " of " + target.index();
            }
        }
        return known.contains(range) ? null : "fewer than two voters have said where it is now";
    }

    private boolean hasCaughtUp(UUID range, Own mine) {
        if (caughtUp.get(range) == mine.instance()) {
            return true;
        }
        var target = target(range, mine);
        // A leader that is ready has applied all that was committed before its term.
        if (mine.voter().leads() || target != null && mine.voter().applied() >= target.index()) {
            caughtUp.put(range, mine.instance());
            return true;
        }
        return false;
    }

    private Target target(UUID range, Own mine) {
        var target = targets.get(range);
        return target == null || target.instance() != mine.instance() ? null : target;
    }

    private static boolean servesIn(Voter voter, RangePlaces.Place place) {
        return voter.serving() && voter.group() == place.number();
    }

    private static Map<UUID, Own> byRange(Collection<Own> own) {
        var byRange = new HashMap<UUID, Own>();
        own.forEach(voter -> byRange.put(voter.voter().range(), voter));
        return byRange;
    }
}
