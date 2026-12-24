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
    private static final int RUNS = Integer.getInteger("hisardb.test.snapshot.seeds", 6);
    private static final int SECONDS = 15;
    /** Every node takes itself for the coordinator, as in a network that is cut between them. */
    private static final IntFunction<List<Integer>> EACH_ITSELF = List::of;

    private record Result(double complete, double median, double p99, double longest, int scans, long rounds) {}

    /** Scans at every node of {@code askers}, about {@code rate} a second at each, over 4 neighbors or all 12 groups. */
    private static Result load(String name, int askers, double rate, int width, Consumer<SnapshotSimulation> setup) {
        var times = new ArrayList<Double>();
        int scans = 0;
        long holds = 0;
        long needed = 0;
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
            for (var node : simulation.nodes) {
                needed += node.coordinator.counters().rounds();
            }
            for (var group : simulation.groups) {
                holds += group.counters().holds();
                assertTrue(group.heldFor <= 0.25 * SECONDS * 1000 + 250, name + ": group " + group.number + " held for "
                        + group.heldFor);
            }
        }
        times.sort(null);
        var result = new Result((double) times.size() / scans, times.get(times.size() / 2),
                times.get((int) (times.size() * 0.99)), times.getLast(), scans, needed);
        System.out.printf("SNAPSHOT COORDINATOR %s: %d scans, %.2f%% complete, median %.0f p99 %.0f longest %.0f ms, %d rounds, %d holds%n", name,
                scans, 100 * result.complete, result.median, result.p99, result.longest, needed, holds);
        return result;
    }

    private static void nothingLeft(SnapshotSimulation simulation) {
        assertEquals(List.of(), simulation.wrong);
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
        // More if a group that answered in time is taken for a slow one.
        assertTrue(narrow.complete >= 0.999 && narrow.p99 <= 500, narrow.toString());
        assertTrue(narrow.rounds <= 550L * RUNS, "a round that failed asks before it holds the groups again: " + narrow);
        var slow = load("two coordinators, one group commits in 100 ms", 2, 20, 12, simulation -> {
            simulation.coordinators = EACH_ITSELF;
            simulation.groups[11].commit = 100;
            simulation.jitter = 0.1;
        });
        assertTrue(slow.complete >= 0.99, slow.toString());
    }

    /** Two scans that need each other's groups start at two coordinators, up to 200 ms apart, in 2,000 orders. */
    @Test
    void twoCoordinatorsFinishWhateverTheOrderOfTheirSteps() {
        double longest = 0;
        for (int seed = 0; seed < 2_000; seed++) {
            var simulation = new SnapshotSimulation(2, 3, seed);
            simulation.coordinators = EACH_ITSELF;
            // Each one is near to a group of its own, and the third group is slow in half of the runs.
            simulation.groups[2].commit = seed % 2 == 0 ? 12 : 100;
            // Not more for the slow one: a commit of 150 ms is over the limit for a snapshot.
            simulation.jitter = 0.1 + (seed % 2 == 0 ? 0.8 : 0.1) * simulation.random.nextDouble();
            for (int scan = 0; scan < 4; scan++) {
                simulation.scan(200 * simulation.random.nextDouble(), scan % 2, simulation.range(0, 3));
            }
            simulation.run(10_000);
            for (var scan : simulation.asked) {
                assertTrue(scan.taken >= 0, "seed " + seed + ": " + scan.failure);
                longest = Math.max(longest, scan.took());
            }
            nothingLeft(simulation);
        }
        System.out.printf("SNAPSHOT COORDINATOR every order: longest %.0f ms%n", longest);
        assertTrue(longest <= 3_000, "longest " + longest);
    }

    /** A node gave its scan to a second coordinator while the first one goes on: both rounds have the same number. */
    @Test
    void theSameScanAtTwoCoordinatorsEndsAtBoth() {
        for (int seed = 0; seed < 500; seed++) {
            var simulation = new SnapshotSimulation(2, 2, seed);
            simulation.coordinators = EACH_ITSELF;
            int run = seed;
            var taken = new double[2];
            for (int node = 0; node < 2; node++) {
                int at = node;
                simulation.at(30 * simulation.random.nextDouble(), () -> simulation.nodes[at].coordinator.arrives(
                        simulation.range(0, 2), 7, "n0", SnapshotRouter.LONGEST, false, answer -> {
                            assertTrue(!answer.hasGaveUp() && !answer.hasUnreachable(), "seed " + run + ": " + answer);
                            taken[at] = answer.hasTaken() ? simulation.now() : taken[at];
                        }));
            }
            simulation.run(8_000);
            assertTrue(taken[0] > 0 && taken[1] > 0, "seed " + seed + " " + taken[0] + " " + taken[1]);
            assertTrue(Math.max(taken[0], taken[1]) <= 1_500, "seed " + seed + " " + taken[0] + " " + taken[1]);
            nothingLeft(simulation);
        }
    }

    /** A coordinator that starts again knows nothing of the rounds and numbers from before. */
    @Test
    void aCoordinatorThatStartsAgainServesItsScans() {
        var again = load("the coordinator starts again", 3, 20, 4, simulation -> {
            for (int start = 1; start <= 5; start++) {
                simulation.at(2_500 * start, () -> simulation.nodes[0].startsAgain());
            }
            simulation.at(15_000, () -> simulation.asked.removeIf(scan -> scan.taken < 0 && scan.failure == null
                    && scan.node == 0));
        });
        assertTrue(again.complete >= 0.999, again.toString());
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

    /** The simulation checks every snapshot. Here messages come after the end of a hold and after a change of the term. */
    @Test
    void aSnapshotIsOfOneMomentWhateverIsLate() {
        for (boolean each : new boolean[] {false, true}) {
            var late = load("late messages and changing leaders" + (each ? ", three coordinators" : ""), 3, 20, 4,
                    simulation -> {
                        simulation.late = 0.02;
                        simulation.coordinators = each ? EACH_ITSELF : null;
                        for (int change = 1; change < 140; change++) {
                            int group = simulation.random.nextInt(12);
                            simulation.at(100 * change, () -> simulation.groups[group].moves(
                                    simulation.random.nextInt(3)));
                        }
                    });
            assertTrue(late.complete >= 0.8, late.toString());
        }
    }

    @Test
    void scansGoOnAfterAGroupChangesItsLeader() {
        var moves = load("leaders change all the time", 3, 20, 4, simulation -> {
            for (int change = 1; change < 70; change++) {
                int group = simulation.random.nextInt(12);
                simulation.at(200 * change, () -> simulation.groups[group].moves((simulation.groups[group].leader + 1) % 3));
            }
        });
        assertTrue(moves.complete >= 0.999 && moves.p99 <= 800, moves.toString());
    }
}
