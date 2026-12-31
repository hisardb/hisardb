package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotAcquireAnswer;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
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

    private record Result(double complete, double median, double p99, double longest, int scans, long rounds,
            long orphans) {}

    /** Scans at every node of {@code askers}, about {@code rate} a second at each, over 4 neighbors or all 12 groups. */
    private static Result load(String name, int askers, double rate, int width, Consumer<SnapshotSimulation> setup) {
        var times = new ArrayList<Double>();
        int scans = 0;
        long holds = 0;
        long needed = 0;
        long orphans = 0;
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
            orphans += simulation.orphans();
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
                times.get((int) (times.size() * 0.99)), times.getLast(), scans, needed, orphans);
        System.out.printf("SNAPSHOT COORDINATOR %s: %d scans, %.2f%% complete, median %.0f p99 %.0f longest %.0f ms, %d rounds, %d holds, %d orphans%n", name,
                scans, 100 * result.complete, result.median, result.p99, result.longest, needed, holds, orphans);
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
        assertEquals(0, one.orphans + three.orphans, "a view that no scan got is given back");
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
        assertEquals(0, wide.orphans + narrow.orphans + slow.orphans, "a view that no scan got is given back");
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
                        simulation.whole(0, 2), 7, "n0", SnapshotRouter.LONGEST, false, answer -> {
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

    /**
     * The process of the coordinator stops after the first pin. It waits for the pins from the last one that it sent, so
     * its own wait does not see that the first hold is over. Only the leader knows, and refuses the release.
     */
    @Test
    void aCoordinatorThatStopsBetweenItsPinsTakesNoWrongSnapshot() {
        for (int stop : new int[] {100, 200, 300, 500}) {
            for (int seed = 0; seed < 100; seed++) {
                var simulation = new SnapshotSimulation(3, 3, seed);
                simulation.nodes[0].stopsInPins = stop;
                simulation.scan(10, 0, simulation.range(0, 2));
                simulation.run(10_000);
                assertEquals(List.of(), simulation.wrong, stop + " ms, seed " + seed);
                assertTrue(simulation.asked.getFirst().taken >= 0, "a later round succeeds, seed " + seed);
                nothingLeft(simulation);
            }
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

    /** The leader dies after it received a probe, and no connection tells of it. */
    @Test
    void aLeaderThatVanishesDuringAProbeIsReplaced() {
        for (double vanishes : new double[] {250, 400, 700}) {
            var simulation = new SnapshotSimulation(3, 3, 1);
            simulation.groups[1].frozenUntil = 1_000;
            simulation.at(vanishes, () -> simulation.groups[1].vanishes(2));
            for (int i = 0; i < 100; i++) {
                simulation.scan(100 * i, 0, simulation.range(0, 3));
            }
            simulation.run(20_000);
            for (var scan : simulation.asked) {
                assertTrue(scan.taken >= 0, "the scan at " + scan.at + ": " + scan.failure);
                assertTrue(scan.at < 2_000 || scan.took() <= 500, "the scan at " + scan.at + " took " + scan.took());
            }
            nothingLeft(simulation);
        }
    }

    @Test
    void aGroupWithoutRoomForAViewCostsTheOthersLittle() {
        long[] holds = new long[2];
        for (int run = 0; run < 2; run++) {
            var simulation = new SnapshotSimulation(3, 12, 1);
            simulation.groups[11].full = run == 1;
            for (int i = 0; i < 100; i++) {
                simulation.scan(100 * i, i % 3, simulation.range(0, 3));
                simulation.scan(100 * i, i % 3, simulation.range(run == 0 ? 3 : 9, 3));
            }
            simulation.at(10_000, () -> simulation.groups[11].full = false);
            simulation.run(20_000);
            for (var scan : simulation.asked) {
                boolean reads = scan.groups.contains(simulation.map.get(11));
                if (reads && scan.taken < 0) {
                    assertEquals(simulation.map.get(11), ((SnapshotRouter.SnapshotUnavailable) scan.failure).group());
                } else {
                    assertTrue(reads || scan.took() <= 400, "a scan of other groups took " + scan.took());
                    assertTrue(!reads || scan.taken <= 10_800, "taken at " + scan.taken + " once there is room");
                }
            }
            assertTrue(run == 0 || simulation.asked.stream().anyMatch(scan -> scan.taken > 10_000
                    && scan.groups.contains(simulation.map.get(11))));
            holds[run] = simulation.groups[9].counters().holds();
            long rounds = simulation.nodes[0].coordinator.counters().rounds();
            assertTrue(rounds <= 300, "a full group is asked again only after its wait: " + rounds);
            nothingLeft(simulation);
        }
        assertTrue(holds[1] <= 25, "the neighbors hold when there is room and not for each try: " + holds[1]);
    }

    @Test
    void aFailureNamesTheGroupThatIsLateAndNotOneThatWasFull() {
        var simulation = new SnapshotSimulation(1, 2, 1);
        simulation.groups[0].full = true;
        simulation.scan(0, 0, simulation.range(0, 1));
        simulation.at(6_000, () -> {
            simulation.groups[0].full = false;
            simulation.groups[1].frozenUntil = 60_000;
        });
        simulation.scan(6_000, 0, simulation.range(1, 1));
        var both = simulation.scan(6_500, 0, simulation.range(0, 2));
        simulation.run(80_000);
        assertEquals(simulation.map.get(1), ((SnapshotRouter.SnapshotUnavailable) both.failure).group());
    }

    @Test
    void groupsAreFreeAsSoonAsNoScanNeedsThem() {
        var simulation = new SnapshotSimulation(1, 2, 1);
        simulation.groups[1].commit = 100;
        simulation.jitter = 0;
        var scan = new SnapshotCoordinator.Scan[1];
        simulation.at(0, () -> scan[0] = simulation.nodes[0].coordinator.arrives(simulation.whole(0, 2), 0, "",
                SnapshotRouter.LONGEST, false, answer -> {}));
        simulation.run(40);
        assertTrue(!simulation.groups[0].free(), "the first group waits for the other");
        simulation.nodes[0].coordinator.cancel(scan[0]);
        simulation.run(41);
        assertTrue(simulation.groups[0].free());
    }

    @Test
    void twoLateGroupsCostOneWait() {
        var simulation = new SnapshotSimulation(2, 2, 1);
        // The first coordinator reaches neither group, so nobody answers its cancellations. The second one takes over.
        simulation.cutGroups.addAll(List.of(List.of(0, 0), List.of(0, 1)));
        var scan = simulation.scan(0, 1, simulation.range(0, 2));
        simulation.run(8_000);
        assertTrue(scan.taken >= 0 && scan.took() <= 480, "took " + scan.took());
    }

    /**
     * Clients that close nothing ask for twice the views that a group has room for. The group goes on with as many scans
     * as fit, the oldest first, and the others wait or end. Scans that do not read the group notice nothing.
     */
    @Test
    void aGroupWithoutRoomForAllViewsOfARoundServesTheOldest() {
        var simulation = new SnapshotSimulation(3, 6, 1);
        simulation.groups[1].maxViews = 400;
        simulation.groups[1].lease = 4_000;
        for (int i = 0; i < 4_000; i++) {
            simulation.scan(i * 5, i % 3, simulation.range(0, 3));
        }
        var others = new ArrayList<SnapshotSimulation.Asked>();
        for (int i = 0; i < 100; i++) {
            others.add(simulation.scan(i * 200, i % 3, simulation.range(2, 2)));
        }
        simulation.run(30_000);
        var taken = new int[5];
        for (var scan : simulation.asked) {
            if (scan.taken >= 0 && !others.contains(scan)) {
                taken[(int) Math.min(4, scan.taken / 4_000)]++;
            } else if (scan.taken < 0) {
                assertEquals(simulation.map.get(1), ((SnapshotRouter.SnapshotUnavailable) scan.failure).group(),
                        "the failure names the group that is full");
            }
        }
        System.out.println("SNAPSHOT COORDINATOR views taken in each lease: " + java.util.Arrays.toString(taken));
        for (int count : taken) {
            assertTrue(count >= 300, () -> "scans in each lease: " + java.util.Arrays.toString(taken));
        }
        double longest = others.stream().mapToDouble(SnapshotSimulation.Asked::took).max().orElseThrow();
        assertTrue(others.stream().allMatch(scan -> scan.taken >= 0) && longest < 500, () -> "longest " + longest);
        nothingLeft(simulation);
    }

    /**
     * Two full groups say so at different times. Scans of only one of them must not take its room each time before the
     * older scans of both find both with room.
     */
    @Test
    void aScanOfTwoFullGroupsIsNotPassedForEver() {
        for (int nodes : new int[] {1, 3}) {
            var simulation = new SnapshotSimulation(nodes, 6, nodes);
            for (int group : new int[] {1, 2}) {
                simulation.groups[group].maxViews = 400;
                simulation.groups[group].lease = 4_000;
            }
            for (int i = 0; i < 3_300; i++) {
                double at = i * 1_000 / 110.0;
                simulation.scan(at, i % nodes, simulation.range(0, 2));
                simulation.scan(at + 3, i % nodes, simulation.range(2, 2));
            }
            var wide = new ArrayList<SnapshotSimulation.Asked>();
            for (int i = 50; i < 150; i++) {
                wide.add(simulation.scan(i * 200 + 7, i % nodes, simulation.range(1, 2)));
            }
            simulation.run(40_000);
            long taken = wide.stream().filter(scan -> scan.taken >= 0).count();
            System.out.println("SNAPSHOT COORDINATOR scans of two full groups taken: " + taken + " of 100");
            assertTrue(taken >= 20, () -> taken + " of 100 scans of both groups");
            nothingLeft(simulation);
        }
    }

    /** What a fault of another node sends must not stop the scans after it. */
    @Test
    void aNumberWithoutASuccessorIsNotFollowed() {
        var simulation = new SnapshotSimulation(2, 2, 1);
        for (long number : new long[] {Long.MAX_VALUE, RoundMessages.LARGEST_NUMBER + 1, -1}) {
            simulation.nodes[0].coordinator.answer(simulation.map.get(0), "n0", SnapshotRoundAnswer.newBuilder()
                    .setPinned(SnapshotRoundAnswer.Pinned.newBuilder().setHighestNumber(number)).build());
        }
        var after = simulation.scan(600, 1, simulation.range(0, 2));
        simulation.run(10_000);
        assertTrue(after.taken >= 0, () -> "" + after.failure);
    }

    /** An answer to an attempt that is over must not count for the next one. */
    @Test
    void anAnswerToAnEarlierAttemptIsNotUsed() {
        var simulation = new SnapshotSimulation(1, 2, 1);
        var sent = new ArrayList<SnapshotRoundRequest>();
        var coordinator = alone(simulation, sent);
        coordinator.arrives(simulation.whole(0, 2), 0, "", SnapshotRouter.LONGEST, false, answer -> {});
        simulation.run(1);
        var first = sent.stream().filter(SnapshotRoundRequest::hasPin).toList();
        assertEquals(2, first.size());
        coordinator.answer(simulation.map.get(0), "n0", SnapshotRoundAnswer.newBuilder().setRefused(SnapshotRoundAnswer
                .Refused.newBuilder().setAttempt(first.get(0).getPin().getAttempt())).build());
        coordinator.answer(simulation.map.get(1), "n0", ended(first.get(1)));
        coordinator.answer(simulation.map.get(0), "n0", ended(first.get(0)));
        simulation.run(2);
        for (var question : List.copyOf(sent)) {
            if (question.hasAsk()) {
                coordinator.answer(SnapshotRouter.uuid(question.getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                        .setStanding(SnapshotRoundAnswer.Standing.newBuilder().setQuestion(question.getAsk()
                                .getQuestion())).build());
            }
        }
        var second = sent.stream().filter(SnapshotRoundRequest::hasPin).skip(2).toList();
        assertEquals(2, second.size(), "the next attempt has begun: " + sent);
        sent.clear();
        coordinator.answer(simulation.map.get(0), "n0", pinned(second.get(0)));
        coordinator.answer(simulation.map.get(1), "n0", pinned(first.get(1)));
        assertEquals(List.of(), sent, "no group is released");
        coordinator.answer(simulation.map.get(1), "n0", pinned(second.get(1)));
        assertEquals(2, sent.stream().filter(SnapshotRoundRequest::hasRelease).count());
    }

    /** A coordinator whose messages only go to {@code sent}. */
    private static SnapshotCoordinator alone(SnapshotSimulation simulation, List<SnapshotRoundRequest> sent) {
        return alone(simulation, sent, sent, () -> "n0");
    }

    /** {@code last} gets what goes to the node that pinned a group, whoever leads it now. */
    private static SnapshotCoordinator alone(SnapshotSimulation simulation, List<SnapshotRoundRequest> sent,
            List<SnapshotRoundRequest> last, java.util.function.Supplier<String> leader) {
        var ids = new java.util.concurrent.atomic.AtomicInteger();
        return new SnapshotCoordinator("n0", 1, simulation.map, new SnapshotCoordinator.Groups() {
            @Override
            public void send(java.util.UUID group, SnapshotRoundRequest.Builder message) {
                sent.add(message.setGroupId(HostRpcService.bytes(group)).build());
            }

            @Override
            public void sendLast(java.util.UUID group, String node, List<SnapshotRoundRequest.Builder> messages) {
                assertEquals("n0", node, "the node that pinned the group");
                messages.forEach(message -> last.add(message.setGroupId(HostRpcService.bytes(group)).build()));
            }

            @Override
            public String leader(java.util.UUID group) {
                return leader.get();
            }

            @Override
            public void unreachable(java.util.UUID group) {}
        }, simulation.nodes[0], () -> ByteString.copyFromUtf8("attempt " + ids.incrementAndGet()));
    }

    /** ADR 0013 decision 6: the views of a scan that does not get them end at once and not with their lease. */
    @Test
    void theViewsOfAScanThatDoesNotGetThemEnd() {
        for (var end : List.of("canceled after the result", "no answer to the release", "the connection is lost",
                "no token for each view",
                "not confirmed")) {
            var simulation = new SnapshotSimulation(1, 1, 1);
            var group = simulation.map.getFirst();
            var sent = new ArrayList<SnapshotRoundRequest>();
            var answers = new ArrayList<SnapshotAcquireAnswer>();
            var coordinator = alone(simulation, sent);
            var scan = coordinator.arrives(simulation.whole(0, 1), 0, "", SnapshotRouter.LONGEST, false, answers::add);
            simulation.run(1);
            coordinator.answer(group, "n0", pinned(sent.getLast()));
            var release = sent.getLast().getRelease();
            assertEquals(1, release.getViewsCount());
            var confirmed = SnapshotRoundAnswer.Ended.newBuilder().setAttempt(release.getAttempt()).setConfirmed(true);
            switch (end) {
                case "canceled after the result" -> {
                    coordinator.answer(group, "n0", SnapshotRoundAnswer.newBuilder().setEnded(confirmed
                            .addTokens(ByteString.copyFromUtf8("token"))).build());
                    assertEquals("token", answers.getLast().getTaken().getParts(0).getToken().toStringUtf8());
                    assertTrue(sent.stream().noneMatch(SnapshotRoundRequest::hasEndViews));
                    coordinator.cancel(scan);
                    coordinator.cancel(scan);
                }
                case "no answer to the release" -> simulation.run(1_000);
                case "the connection is lost" -> {
                    coordinator.lost(group, true);
                    // In this order: views that open after their end would stay.
                    var steps = sent.stream().map(SnapshotRoundRequest::getStepCase).toList();
                    int canceled = steps.indexOf(SnapshotRoundRequest.StepCase.CANCEL);
                    assertTrue(canceled >= 0 && canceled < steps.indexOf(SnapshotRoundRequest.StepCase.END_VIEWS),
                            steps.toString());
                    assertEquals(release.getAttempt(), sent.get(canceled).getCancel().getAttempt());
                }
                case "not confirmed" -> coordinator.answer(group, "n0", SnapshotRoundAnswer.newBuilder().setEnded(
                        confirmed.setConfirmed(false).addTokens(ByteString.copyFromUtf8("token"))).build());
                default -> coordinator.answer(group, "n0", SnapshotRoundAnswer.newBuilder().setEnded(confirmed).build());
            }
            assertTrue(end.startsWith("canceled") || answers.stream().noneMatch(SnapshotAcquireAnswer::hasTaken), end);
            if (List.of("canceled after the result", "no answer to the release", "the connection is lost").contains(end)) {
                assertEquals(List.of(release.getViews(0).getId()), sent.stream()
                        .filter(SnapshotRoundRequest::hasEndViews).flatMap(any -> any.getEndViews().getIdsList().stream())
                        .toList(), end);
            }
        }
    }

    /** After a connection broke, this node can believe in another leader, although the views are still at the first. */
    @Test
    void viewsEndAtTheNodeThatHasThem() {
        for (var end : List.of("canceled after the result", "no answer to the release", "another group did not confirm")) {
            var simulation = new SnapshotSimulation(1, 2, 1);
            var sent = new ArrayList<SnapshotRoundRequest>();
            var last = new ArrayList<SnapshotRoundRequest>();
            var leader = new java.util.concurrent.atomic.AtomicReference<>("n0");
            var coordinator = alone(simulation, sent, last, leader::get);
            var scan = coordinator.arrives(simulation.whole(0, 2), 0, "", SnapshotRouter.LONGEST, false, answer -> {});
            simulation.run(1);
            for (var pin : List.copyOf(sent)) {
                coordinator.answer(SnapshotRouter.uuid(pin.getGroupId()), "n0", pinned(pin));
            }
            var releases = sent.stream().filter(SnapshotRoundRequest::hasRelease).toList();
            assertEquals(2, releases.size());
            int confirmed = end.startsWith("canceled") ? 2 : end.startsWith("another") ? 1 : 0;
            for (var release : releases.subList(0, confirmed)) {
                coordinator.answer(SnapshotRouter.uuid(release.getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                        .setEnded(SnapshotRoundAnswer.Ended.newBuilder().setAttempt(release.getRelease().getAttempt())
                                .setConfirmed(true).addTokens(ByteString.copyFromUtf8("token"))).build());
            }
            leader.set("n1");
            sent.clear();
            if (confirmed == 2) {
                coordinator.cancel(scan);
            } else {
                simulation.run(1_000);
            }
            assertEquals(releases.stream().map(release -> release.getRelease().getViews(0).getId())
                    .collect(java.util.stream.Collectors.toSet()), last.stream().filter(SnapshotRoundRequest::hasEndViews)
                    .flatMap(any -> any.getEndViews().getIdsList().stream()).collect(java.util.stream.Collectors.toSet()),
                    end);
            assertTrue(sent.stream().noneMatch(SnapshotRoundRequest::hasEndViews), end);
        }
    }

    /** A group with too little room gives the oldest scan its view and none to the other, which ends the rest of it. */
    @Test
    void aScanWithoutAViewWaitsAndTheOthersOfItsRoundGoOn() {
        var simulation = new SnapshotSimulation(1, 2, 1);
        var sent = new ArrayList<SnapshotRoundRequest>();
        var oldest = new ArrayList<SnapshotAcquireAnswer>();
        var second = new ArrayList<SnapshotAcquireAnswer>();
        var coordinator = alone(simulation, sent);
        // It arrives last, but another coordinator numbered it before.
        coordinator.arrives(simulation.whole(0, 2), 5, "n0", SnapshotRouter.LONGEST, false, second::add);
        coordinator.arrives(simulation.whole(0, 2), 4, "n0", SnapshotRouter.LONGEST, false, oldest::add);
        simulation.run(1);
        for (var pin : List.copyOf(sent)) {
            coordinator.answer(SnapshotRouter.uuid(pin.getGroupId()), "n0", pinned(pin));
        }
        var releases = sent.stream().filter(SnapshotRoundRequest::hasRelease).toList();
        assertEquals(2, releases.size());
        var ended = SnapshotRoundAnswer.Ended.newBuilder().setConfirmed(true);
        coordinator.answer(SnapshotRouter.uuid(releases.get(0).getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                .setEnded(ended.setAttempt(releases.get(0).getRelease().getAttempt()).clearTokens()
                        .addTokens(ByteString.copyFromUtf8("oldest")).addTokens(ByteString.copyFromUtf8("second"))).build());
        // A second answer to the same release changes nothing.
        coordinator.answer(SnapshotRouter.uuid(releases.get(0).getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                .setEnded(ended.clone().clearTokens().addTokens(ByteString.copyFromUtf8("later"))
                        .addTokens(ByteString.copyFromUtf8("later"))).build());
        coordinator.answer(SnapshotRouter.uuid(releases.get(1).getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                .setEnded(ended.setAttempt(releases.get(1).getRelease().getAttempt()).clearTokens()
                        .addTokens(ByteString.copyFromUtf8("oldest")).addTokens(ByteString.EMPTY)).build());
        assertEquals(List.of("oldest", "oldest"), oldest.getLast().getTaken().getPartsList().stream()
                .map(part -> part.getToken().toStringUtf8()).toList());
        assertTrue(second.stream().noneMatch(SnapshotAcquireAnswer::hasTaken));
        assertEquals(List.of(releases.get(0).getRelease().getViews(1).getId()), sent.stream()
                .filter(SnapshotRoundRequest::hasEndViews).flatMap(any -> any.getEndViews().getIdsList().stream())
                .toList(), "the view that the second scan has in the other group");
        sent.clear();
        simulation.run(200);
        assertTrue(sent.stream().noneMatch(any -> any.hasAsk() || any.hasPin()), "the group is full for a while");
        simulation.run(300);
        assertEquals(2, sent.stream().filter(SnapshotRoundRequest::hasAsk).count(), () -> "" + sent);
    }

    @Test
    void aResultForASearchThatIsOverIsGivenBack() {
        for (boolean over : new boolean[] {false, true}) {
            var simulation = new SnapshotSimulation(1, 1, 1);
            var group = simulation.map.getFirst();
            var results = new ArrayList<Consumer<SnapshotAcquireAnswer>>();
            var back = new ArrayList<SnapshotRouter.Part>();
            var canceled = new java.util.concurrent.atomic.AtomicInteger();
            var router = new SnapshotRouter(simulation.map, new SnapshotRouter.Coordinators() {
                @Override
                public String leader(java.util.UUID any) {
                    return "n0";
                }

                @Override
                public Runnable ask(String node, SnapshotAcquireRequest.Builder request,
                        Consumer<SnapshotAcquireAnswer> answers, Consumer<Boolean> lost) {
                    results.add(answers);
                    return canceled::incrementAndGet;
                }

                @Override
                public void silent(String node) {}

                @Override
                public void giveBack(List<SnapshotRouter.Part> parts) {
                    back.addAll(parts);
                }
            }, simulation.nodes[0]);
            var search = router.acquire(simulation.range(0, 1), WholeScan.of(new ScanQuery(null, null, 1)),
                    SnapshotRouter.LONGEST);
            simulation.run(1);
            if (over) {
                search.cancel(false);
                simulation.run(2);
            }
            results.getFirst().accept(SnapshotAcquireAnswer.newBuilder().setTaken(SnapshotAcquireAnswer.Taken.newBuilder()
                    .addParts(SnapshotAcquireAnswer.Part.newBuilder().setGroupId(HostRpcService.bytes(group))
                            .setNode("n0"))).build());
            simulation.run(3);
            var part = List.of(new SnapshotRouter.Part(group, "n0", ByteString.EMPTY));
            assertEquals(over ? part : List.of(), back);
            assertEquals(over ? 1 : 0, canceled.get(), "a result that arrived does not cancel its call");
            assertEquals(over ? null : part, over ? null : search.join());
        }
    }

    /** A group would tell the new round to wait for the old place, and each scan that ends in that wait costs another. */
    @Test
    void aRoundGivesItsPlaceBackBeforeTheNextOneAsks() {
        var simulation = new SnapshotSimulation(1, 2, 1);
        var sent = new ArrayList<SnapshotRoundRequest>();
        var coordinator = alone(simulation, sent);
        var oldest = coordinator.arrives(simulation.whole(0, 2), 0, "", SnapshotRouter.LONGEST, false, answer -> {});
        coordinator.arrives(simulation.whole(0, 2), 0, "", SnapshotRouter.LONGEST, false, answer -> {});
        simulation.run(1);
        for (var pin : sent.stream().filter(SnapshotRoundRequest::hasPin).toList()) {
            coordinator.answer(SnapshotRouter.uuid(pin.getGroupId()), "n0", SnapshotRoundAnswer.newBuilder().setRefused(
                    SnapshotRoundAnswer.Refused.newBuilder().setAttempt(pin.getPin().getAttempt())).build());
            coordinator.answer(SnapshotRouter.uuid(pin.getGroupId()), "n0", ended(pin));
        }
        simulation.run(2);
        var asked = sent.stream().filter(SnapshotRoundRequest::hasAsk).toList();
        assertEquals(2, asked.size(), () -> "" + sent);
        sent.clear();
        // The same round asks again and keeps its places.
        for (var question : asked) {
            coordinator.answer(SnapshotRouter.uuid(question.getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                    .setStanding(SnapshotRoundAnswer.Standing.newBuilder().setQuestion(question.getAsk().getQuestion()))
                    .build());
        }
        for (var pin : sent.stream().filter(SnapshotRoundRequest::hasPin).toList()) {
            coordinator.answer(SnapshotRouter.uuid(pin.getGroupId()), "n0", SnapshotRoundAnswer.newBuilder().setRefused(
                    SnapshotRoundAnswer.Refused.newBuilder().setAttempt(pin.getPin().getAttempt())).build());
            coordinator.answer(SnapshotRouter.uuid(pin.getGroupId()), "n0", ended(pin));
        }
        simulation.run(3);
        assertTrue(sent.stream().noneMatch(SnapshotRoundRequest::hasGiveBack), () -> "" + sent);
        asked = sent.stream().filter(SnapshotRoundRequest::hasAsk).toList();
        assertEquals(2, asked.size(), () -> "" + sent);
        sent.clear();
        coordinator.cancel(oldest);
        for (var question : asked) {
            coordinator.answer(SnapshotRouter.uuid(question.getGroupId()), "n0", SnapshotRoundAnswer.newBuilder()
                    .setStanding(SnapshotRoundAnswer.Standing.newBuilder().setQuestion(question.getAsk().getQuestion())
                            .setWait(SnapshotRoundAnswer.Wait.newBuilder().setNanos(10_000_000))).build());
        }
        simulation.run(100);
        for (var question : asked) {
            var steps = sent.stream().filter(message -> message.getGroupId().equals(question.getGroupId())).toList();
            assertEquals(question.getAsk().getOrder(), steps.getFirst().getGiveBack().getOrder(), () -> "" + sent);
            assertTrue(steps.get(1).hasAsk() && !steps.get(1).getAsk().getOrder().equals(question.getAsk().getOrder()),
                    () -> "" + sent);
            assertEquals(1, steps.stream().filter(step -> step.getGiveBack().getOrder().equals(question.getAsk()
                    .getOrder())).count(), () -> "" + sent);
        }
    }

    private static SnapshotRoundAnswer ended(SnapshotRoundRequest pin) {
        return SnapshotRoundAnswer.newBuilder().setEnded(SnapshotRoundAnswer.Ended.newBuilder()
                .setAttempt(pin.getPin().getAttempt())).build();
    }

    private static SnapshotRoundAnswer pinned(SnapshotRoundRequest pin) {
        return SnapshotRoundAnswer.newBuilder().setPinned(SnapshotRoundAnswer.Pinned.newBuilder()
                .setAttempt(pin.getPin().getAttempt()).setHighestNumber(1)).build();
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
            // A few stay because the message about them was lost too.
            assertTrue(late.orphans <= 2 * RUNS, late.toString());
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
        assertEquals(0, moves.orphans, moves.toString());
    }

    /** The leader stays and keeps its views, so only the coordinator can end those whose answer was lost. */
    @Test
    void aConnectionThatBreaksLeavesHardlyAView() {
        var broken = load("connections break all the time", 3, 20, 4, simulation -> {
            for (int cut = 1; cut < 700; cut++) {
                int group = simulation.random.nextInt(12);
                simulation.at(20 * cut, () -> simulation.groups[group].breaks());
            }
        });
        assertTrue(broken.complete >= 0.9, broken.toString());
        // A few stay because the message that ends them was lost too. Without that message it is six times as many.
        assertTrue(broken.orphans <= 5 * RUNS, broken.toString());
    }
}
