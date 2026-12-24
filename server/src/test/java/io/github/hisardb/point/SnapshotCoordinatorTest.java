package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The coordinators of snapshots in virtual time, with the cases of ADR 0013 decision 4. */
@Timeout(120)
class SnapshotCoordinatorTest {
    private static final int RUNS = 6;
    private static final int SECONDS = 15;
    /** Every node takes itself for the coordinator, as in a network that is cut between them. */
    private static final IntFunction<List<Integer>> EACH_ITSELF = List::of;

    private record Result(double complete, double median, double p99, double longest, int scans) {}

    /** Scans at every node of {@code askers}, about {@code rate} a second at each, over 4 neighbors or all 12 groups. */
    private static Result load(String name, int askers, double rate, int width, Consumer<SnapshotSimulation> setup) {
        var times = new ArrayList<Double>();
        int scans = 0;
        for (int seed = 0; seed < RUNS; seed++) {
            var simulation = new SnapshotSimulation(3, 12, seed);
            setup.accept(simulation);
            for (int node = 0; node < askers; node++) {
                double at = 0;
                while ((at += -Math.log(1 - simulation.random.nextDouble()) * 1000 / rate) < SECONDS * 1000) {
                    simulation.scan(at, node, simulation.range(width == 12 ? 0 : simulation.random.nextInt(13 - width), width));
                }
            }
            simulation.run(SECONDS * 1000 + 8_000);
            for (var scan : simulation.asked) {
                assertTrue(scan.taken >= 0 || scan.failure != null, "every scan ends");
                scans++;
                if (scan.taken >= 0) {
                    times.add(scan.took());
                }
            }
            nothingLeft(simulation);
            for (var group : simulation.groups) {
                assertTrue(group.heldFor <= 0.25 * SECONDS * 1000 + 250, name + ": group " + group.number + " held for "
                        + group.heldFor);
            }
        }
        times.sort(null);
        var result = new Result((double) times.size() / scans, times.get(times.size() / 2),
                times.get((int) (times.size() * 0.99)), times.getLast(), scans);
        System.out.printf("SNAPSHOT COORDINATOR %s: %d scans, %.2f%% complete, median %.0f p99 %.0f longest %.0f ms%n", name,
                scans, 100 * result.complete, result.median, result.p99, result.longest);
        return result;
    }

    private static void nothingLeft(SnapshotSimulation simulation) {
        for (var node : simulation.nodes) {
            assertTrue(node.dead || node.coordinator.idle(), "node " + node.number + " has work left");
        }
        for (var group : simulation.groups) {
            assertTrue(group.free(), "group " + group.number + " still holds");
        }
    }

    @Test
    void oneCoordinatorServesAllNodes() {
        var one = load("scans from one node", 1, 60, 4, simulation -> {});
        var three = load("scans from three nodes", 3, 20, 4, simulation -> {});
        assertEquals(1, one.complete);
        assertEquals(1, three.complete);
        assertTrue(three.p99 <= 500, "p99 " + three.p99);
        assertTrue(three.median <= 1.5 * one.median && three.p99 <= 1.5 * one.p99, "scans of several nodes collide");
        assertEquals(1, load("all groups", 3, 20, 12, simulation -> {}).complete);
    }

    @Test
    void twoCoordinatorsDoNotKeepEachOtherFromFinishing() {
        var wide = load("two coordinators, all groups", 2, 20, 12, simulation -> simulation.coordinators = EACH_ITSELF);
        assertTrue(wide.complete >= 0.999 && wide.p99 <= 1_000, wide.toString());
        var narrow = load("two coordinators, 4 of 12", 2, 20, 4, simulation -> simulation.coordinators = EACH_ITSELF);
        assertTrue(narrow.complete >= 0.999 && narrow.p99 <= 1_000, narrow.toString());
        var slow = load("two coordinators, one group commits in 100 ms", 2, 20, 12, simulation -> {
            simulation.coordinators = EACH_ITSELF;
            simulation.groups[11].commit = 100;
            simulation.jitter = 0.1;
        });
        assertTrue(slow.complete >= 0.99, slow.toString());
    }

    @Test
    void aCoordinatorThatDiesOrCannotReachAGroupIsReplaced() {
        var dies = load("the coordinator dies", 3, 20, 4, simulation -> {
            // Node 0 asks nobody any more, so its own scans are not counted.
            simulation.at(7_000, () -> {
                simulation.nodes[0].dies();
                for (int group = 0; group < 12; group += 3) {
                    simulation.groups[group].moves(1);
                }
                simulation.asked.removeIf(scan -> scan.taken < 0 && scan.failure == null && scan.node == 0);
            });
        });
        assertTrue(dies.complete >= 0.999, dies.toString());
        var cut = load("the coordinator does not reach one group", 3, 20, 4,
                simulation -> simulation.cutGroups.add(List.of(0, 5)));
        assertTrue(cut.complete >= 0.999, cut.toString());
        var silent = load("one node does not reach the coordinator", 3, 20, 4,
                simulation -> simulation.cutNodes.add(List.of(2, 0)));
        assertTrue(silent.complete >= 0.999, silent.toString());
    }

    @Test
    void aGroupThatStandsStillDoesNotStopTheOthers() {
        var simulation = new SnapshotSimulation(3, 12, 1);
        simulation.groups[11].frozenUntil = 6_000;
        for (int i = 0; i < 100; i++) {
            simulation.scan(1_000 + 20 * i, i % 3, simulation.range(i % 8, 3));
            simulation.scan(1_000 + 20 * i, i % 3, simulation.range(9, 3));
        }
        simulation.run(12_000);
        double longest = 0;
        for (var scan : simulation.asked) {
            if (!scan.groups.contains(simulation.map.get(11))) {
                assertTrue(scan.taken >= 0, "a scan of the other groups");
                longest = Math.max(longest, scan.took());
            } else {
                assertTrue(scan.taken >= 0 || simulation.map.get(11).equals(((SnapshotRouter.SnapshotUnavailable) scan.failure).group()),
                        "the failure names the group: " + scan.failure);
            }
        }
        assertTrue(longest <= 600, "one wait for the slow group and not one for each attempt: " + longest);
        // Its scans succeed as soon as it answers in time again.
        assertTrue(simulation.asked.stream().anyMatch(scan -> scan.groups.contains(simulation.map.get(11))
                && scan.taken > 6_000 && scan.taken < 6_400));
        nothingLeft(simulation);
    }

    @Test
    void scansGoOnAfterAGroupChangesItsLeader() {
        var moves = load("leaders change all the time", 3, 20, 4, simulation -> {
            for (int change = 1; change < 70; change++) {
                int group = simulation.random.nextInt(12);
                simulation.at(200 * change, () -> simulation.groups[group].moves((simulation.groups[group].leader + 1) % 3));
            }
        });
        assertTrue(moves.complete >= 0.999, moves.toString());
    }
}
