package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The steps of the model of ADR 0013 (scripts/research/cross_group_hold_model.py) against the real {@link ScanRegistry}
 * and {@link AnswerHold} of each group: every order of the steps on small cases. A history is wrong if no single order
 * of all writes and scans keeps the apply order of each group, agrees with what each completed scan saw, and puts an
 * operation that had ended before another one began in front of it. Each rule of the ADR, taken out alone, must give a
 * wrong history, or the test proves nothing.
 *
 * <p>Snapshots are real ones of one store that never changes. What a scan saw is the number of writes that its group had
 * applied. The Raft log, the coordinator and the clients are played by the test.
 */
class AnswerHoldModelTest {
    private enum Rule { ONE_HOLD_AT_A_TIME, WAIT_FOR_ALL_PINS, SECOND_MARKER, JOIN_BEFORE_THE_PIN, LATE_RELEASE_FAILS }

    /** Scans of one round share its pins. {@code after[w]} is the write whose answer the client of w waits for, or -1. */
    private record Case(int groups, int[] roundOfScan, int[][] groupsOfScan, int[] writes, int[] after, int leaderChange,
            boolean limits) {}

    private enum Cases {
        TWO_ROUNDS(new Case(2, new int[] {0, 1}, new int[][] {{0, 1}, {0, 1}}, new int[] {0, 1},
                new int[] {-1, -1}, -1, false)),
        TWO_ROUNDS_AND_A_CLIENT_OF_BOTH_GROUPS(new Case(2, new int[] {0, 1}, new int[][] {{0, 1}, {0, 1}},
                new int[] {0, 1}, new int[] {-1, 0}, -1, false)),
        A_LIMIT(new Case(2, new int[] {0}, new int[][] {{0, 1}}, new int[] {0, 1}, new int[] {-1, 0}, -1, true)),
        A_LEADER_CHANGE(new Case(2, new int[] {0}, new int[][] {{0, 1}}, new int[] {0, 1, 0},
                new int[] {-1, 0, -1}, 0, false)),
        A_SHARED_ROUND(new Case(3, new int[] {0, 0}, new int[][] {{0, 1}, {1, 2}}, new int[] {0, 1, 2},
                new int[] {-1, -1, -1}, -1, false)),
        TWO_ROUNDS_AND_A_LIMIT(new Case(2, new int[] {0, 1}, new int[][] {{0, 1}, {0, 1}}, new int[] {0, 1},
                new int[] {-1, 0}, -1, true)),
        TWO_ROUNDS_AND_A_LEADER_CHANGE(new Case(2, new int[] {0, 1}, new int[][] {{0, 1}, {0, 1}}, new int[] {0, 1},
                new int[] {-1, 0}, 0, false));

        final Case value;

        Cases(Case value) {
            this.value = value;
        }
    }

    @TempDir
    static Path directory;

    private static RocksPointStore store;

    @org.junit.jupiter.api.BeforeAll
    static void open() throws Exception {
        store = RocksPointStore.create(directory.resolve("points"), ByteString.copyFrom(new byte[16]));
    }

    @org.junit.jupiter.api.AfterAll
    static void close() throws Exception {
        store.close();
    }

    @ParameterizedTest
    @EnumSource(Cases.class)
    @Timeout(300)
    void everyOrderOfTheStepsIsLinearizable(Cases name) {
        var search = new Search(name.value, EnumSet.noneOf(Rule.class));
        assertFalse(search.findsAFault(), search.fault);
        assertTrue(search.completed > 0, "some scans complete");
        System.out.println("ANSWER HOLD MODEL " + name + ": " + search.states + " states");
    }

    @ParameterizedTest
    @EnumSource(Rule.class)
    @Timeout(300)
    void everyRuleIsNeeded(Rule without) {
        var found = switch (without) {
            case ONE_HOLD_AT_A_TIME -> Cases.TWO_ROUNDS;
            case WAIT_FOR_ALL_PINS, LATE_RELEASE_FAILS -> Cases.A_LIMIT;
            case SECOND_MARKER -> Cases.A_LEADER_CHANGE;
            case JOIN_BEFORE_THE_PIN -> Cases.A_SHARED_ROUND;
        };
        assertTrue(new Search(found.value, EnumSet.of(without)).findsAFault(), "without " + without);
    }

    /** Every order of the steps. A history is played again from its start, since the real classes cannot be copied. */
    private static final class Search {
        final Case small;
        final Set<Rule> without;
        long states;
        long completed;
        String fault;

        Search(Case small, Set<Rule> without) {
            this.small = small;
            this.without = without;
        }

        boolean findsAFault() {
            var seen = new HashSet<String>();
            var open = new ArrayDeque<int[]>();
            open.push(new int[0]);
            while (!open.isEmpty()) {
                int[] path = open.pop();
                try (var world = new World(small, without)) {
                    for (int choice : path) {
                        world.steps().get(choice).run();
                    }
                    if (!seen.add(world.state())) {
                        continue;
                    }
                    states++;
                    if (world.contradiction()) {
                        fault = world.state();
                        return true;
                    }
                    var next = world.steps();
                    if (next.isEmpty()) {
                        completed += Arrays.stream(world.scanEnded).filter(end -> end == 1).count();
                    }
                    for (int i = 0; i < next.size(); i++) {
                        int[] longer = Arrays.copyOf(path, path.length + 1);
                        longer[path.length] = i;
                        open.push(longer);
                    }
                }
            }
            return false;
        }
    }

    /** One group at one leader. */
    private static final class Leader {
        long now;
        final List<AnswerHold.Hold> holds = new ArrayList<>();
        final AnswerHold hold = new AnswerHold(() -> now, new HeldBytes(1 << 20), holds::add);
        final ScanRegistry registry = new ScanRegistry(() -> now, 8, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD, hold);

        /** What the thread of a hold does once the hold has ended. */
        void deliverEnded() {
            for (var held : List.copyOf(holds)) {
                if (held.expire()) {
                    holds.remove(held);
                    held.deliver();
                }
            }
            // The pause after a hold only delays the next round, which is not what this test is about.
            now += 3 * AnswerHold.LIMIT.toNanos();
        }
    }

    private static final class World implements AutoCloseable {
        final Case small;
        final Set<Rule> without;
        final int rounds;
        final Leader[] leaders;
        /** The leader of a group before the change, which does not know of it at first. */
        final Leader[] former;
        final List<List<Integer>> applied = new ArrayList<>();
        final int[] term;
        final boolean[] started;
        /** 0 open, 1 completed, 2 failed. */
        final int[] scanEnded;
        /** Per round and group: the writes before the pin, or -1 if there is none. */
        final Map<List<Integer>, Integer> pins = new HashMap<>();
        final Map<List<Integer>, Integer> pinTerm = new HashMap<>();
        final Set<List<Integer>> released = new HashSet<>();
        final Set<List<Integer>> confirmed = new HashSet<>();
        /** Holds that the round of another marker ended, in the variant that allows it. */
        final Set<List<Integer>> stolen = new HashSet<>();
        /** 0 not sent, 1 sent, 2 applied, 3 answered. */
        final int[] writes;
        final boolean[] mayAnswer;
        /** The index of a write, and the leader whose answer to it is on its way to the hold. */
        final long[] index;
        final Leader[] at;
        final Set<List<Integer>> before = new HashSet<>();

        World(Case small, Set<Rule> without) {
            this.small = small;
            this.without = without;
            rounds = Arrays.stream(small.roundOfScan).max().orElseThrow() + 1;
            leaders = new Leader[small.groups];
            former = new Leader[small.groups];
            for (int g = 0; g < small.groups; g++) {
                leaders[g] = new Leader();
                applied.add(new ArrayList<>());
            }
            term = new int[small.groups];
            started = new boolean[small.roundOfScan.length];
            scanEnded = new int[started.length];
            writes = new int[small.writes.length];
            mayAnswer = new boolean[writes.length];
            index = new long[writes.length];
            at = new Leader[writes.length];
        }

        List<Runnable> steps() {
            var steps = new ArrayList<Runnable>();
            for (int s = 0; s < started.length; s++) {
                int scan = s;
                int round = small.roundOfScan[s];
                if (!started[s] && (without.contains(Rule.JOIN_BEFORE_THE_PIN)
                        || pins.keySet().stream().noneMatch(pin -> pin.getFirst() == round))) {
                    steps.add(() -> {
                        started[scan] = true;
                        beginsAfterTheEnded(writes.length + scan);
                    });
                }
                if (started[s] && scanEnded[s] == 0
                        && all(small.groupsOfScan[s], g -> released.contains(List.of(round, g)))) {
                    if (!all(small.groupsOfScan[s], g -> pins.get(List.of(round, g)) >= 0)) {
                        steps.add(() -> scanEnded[scan] = 2);
                    } else if (without.contains(Rule.SECOND_MARKER)
                            || all(small.groupsOfScan[s], g -> confirmed.contains(List.of(round, g)))) {
                        steps.add(() -> scanEnded[scan] = 1);
                    }
                }
            }
            for (int r = 0; r < rounds; r++) {
                for (int g = 0; g < small.groups; g++) {
                    roundSteps(r, g, steps);
                }
            }
            for (int g = 0; g < small.groups; g++) {
                int group = g;
                if (small.limits && leaders[g].hold.holds()) {
                    steps.add(() -> {
                        leaders[group].now += AnswerHold.LIMIT.toNanos();
                        leaders[group].deliverEnded();
                    });
                }
                if (small.leaderChange == g && term[g] == 0) {
                    steps.add(() -> {
                        term[group] = 1;
                        former[group] = leaders[group];
                        leaders[group] = new Leader();
                        // The clients ask the new leader, which holds nothing and answers whatever was applied.
                        for (int w : applied.get(group)) {
                            mayAnswer[w] = true;
                        }
                    });
                }
                if (former[g] != null && former[g].registry.size() > 0) {
                    steps.add(() -> {
                        former[group].registry.releaseAll();
                        former[group].deliverEnded();
                    });
                }
            }
            for (int w = 0; w < writes.length; w++) {
                int write = w;
                if (writes[w] == 0 && (small.after[w] < 0 || writes[small.after[w]] == 3)) {
                    steps.add(() -> {
                        writes[write] = 1;
                        beginsAfterTheEnded(write);
                    });
                } else if (writes[w] == 1) {
                    steps.add(() -> {
                        writes[write] = 2;
                        int group = small.writes[write];
                        applied.get(group).add(write);
                        index[write] = nextIndex(group);
                        at[write] = leaders[group];
                    });
                } else if (writes[w] == 2 && at[w] != null && !mayAnswer[w]) {
                    steps.add(() -> {
                        var leader = at[write];
                        at[write] = null;
                        leader.hold.answer(index[write], 1, () -> {}, () -> mayAnswer[write] = true);
                    });
                } else if (writes[w] == 2 && mayAnswer[w]) {
                    steps.add(() -> writes[write] = 3);
                }
            }
            return steps;
        }

        private void roundSteps(int r, int g, List<Runnable> steps) {
            var live = new ArrayList<Integer>();
            for (int s = 0; s < started.length; s++) {
                if (started[s] && small.roundOfScan[s] == r) {
                    live.add(s);
                }
            }
            var pin = List.of(r, g);
            if (live.stream().noneMatch(s -> reads(s, g))) {
                return;
            }
            if (!pins.containsKey(pin)) {
                steps.add(() -> pin(r, g));
            } else if (!released.contains(pin)) {
                // All pins of every scan that reads this group are known, or the scan has failed.
                BooleanSupplier ready = () -> live.stream().filter(s -> reads(s, g)).allMatch(s ->
                        !all(small.groupsOfScan[s], h -> pins.getOrDefault(List.of(r, h), 0) >= 0)
                                || all(small.groupsOfScan[s], h -> pins.containsKey(List.of(r, h))));
                if (without.contains(Rule.WAIT_FOR_ALL_PINS) || ready.getAsBoolean()) {
                    steps.add(() -> release(r, g));
                }
            } else if (!confirmed.contains(pin) && pins.get(pin) >= 0 && pinTerm.get(pin) == term[g]) {
                steps.add(() -> confirmed.add(pin));
            }
        }

        /** The marker of the round applies, at the index after the writes and markers before it. */
        private void pin(int r, int g) {
            var pin = List.of(r, g);
            var leader = leaders[g];
            if (without.contains(Rule.ONE_HOLD_AT_A_TIME)) {
                for (int other = 0; other < rounds; other++) {
                    if (other != r && leader.hold.release(attempt(other, g), false)) {
                        stolen.add(List.of(other, g));
                        leader.deliverEnded();
                    }
                }
            }
            try {
                var order = new RoundOrder(r + 1, "n", "n", 1);
                leader.registry.reserveRound(attempt(r, g), order, term[g], store.generation());
                leader.hold.ask(order);
                boolean pinned = leader.registry.capture(attempt(r, g), term[g], nextIndex(g), true, store.generation(),
                        store.pins());
                pins.put(pin, pinned ? applied.get(g).size() : -1);
            } catch (java.io.IOException impossible) {
                throw new java.io.UncheckedIOException(impossible);
            }
            pinTerm.put(pin, term[g]);
        }

        private void release(int r, int g) {
            var pin = List.of(r, g);
            released.add(pin);
            // The coordinator does not know of a new leader: it asks the one that pinned.
            var leader = pinTerm.get(pin) == term[g] ? leaders[g] : former[g];
            if (pins.get(pin) < 0) {
                leader.registry.cancelRound(attempt(r, g));
                leader.deliverEnded();
                return;
            }
            boolean inTime = leader.registry.releaseRound(attempt(r, g)).isPresent();
            leader.deliverEnded();
            if (!inTime && !stolen.contains(pin) && !without.contains(Rule.LATE_RELEASE_FAILS)) {
                pins.put(pin, -1);
            }
        }

        private boolean reads(int scan, int group) {
            return Arrays.stream(small.groupsOfScan[scan]).anyMatch(g -> g == group);
        }

        private static boolean all(int[] groups, java.util.function.IntPredicate condition) {
            return Arrays.stream(groups).allMatch(condition);
        }

        /** Grows with every write and marker of the group. */
        private long nextIndex(int g) {
            return applied.get(g).size() * 10L + pins.keySet().stream().filter(pin -> pin.get(1) == g).count();
        }

        private static ByteString attempt(int r, int g) {
            var id = new byte[PointCommand.IDENTITY_BYTES];
            id[0] = (byte) r;
            id[1] = (byte) g;
            return ByteString.copyFrom(id);
        }

        private void beginsAfterTheEnded(int operation) {
            for (int w = 0; w < writes.length; w++) {
                if (writes[w] == 3) {
                    before.add(List.of(w, operation));
                }
            }
            for (int s = 0; s < scanEnded.length; s++) {
                if (scanEnded[s] == 1) {
                    before.add(List.of(writes.length + s, operation));
                }
            }
        }

        /** Whether what the clients saw allows no single order. */
        boolean contradiction() {
            if (Arrays.stream(scanEnded).noneMatch(end -> end == 1)) {
                return false;
            }
            int size = writes.length + scanEnded.length;
            var edge = new boolean[size][size];
            before.forEach(pair -> edge[pair.get(0)][pair.get(1)] = true);
            for (var writesOfGroup : applied) {
                for (int i = 1; i < writesOfGroup.size(); i++) {
                    edge[writesOfGroup.get(i - 1)][writesOfGroup.get(i)] = true;
                }
            }
            for (int s = 0; s < scanEnded.length; s++) {
                if (scanEnded[s] != 1) {
                    continue;
                }
                for (int g : small.groupsOfScan[s]) {
                    int seen = pins.get(List.of(small.roundOfScan[s], g));
                    for (int i = 0; i < applied.get(g).size(); i++) {
                        int w = applied.get(g).get(i);
                        if (i < seen) {
                            edge[w][writes.length + s] = true;
                        } else {
                            edge[writes.length + s][w] = true;
                        }
                    }
                }
            }
            for (int via = 0; via < size; via++) {
                for (int from = 0; from < size; from++) {
                    for (int to = 0; to < size; to++) {
                        edge[from][to] |= edge[from][via] && edge[via][to];
                    }
                }
            }
            return java.util.stream.IntStream.range(0, size).anyMatch(i -> edge[i][i]);
        }

        String state() {
            var holds = new StringBuilder();
            for (int g = 0; g < small.groups; g++) {
                holds.append(leaders[g].hold.holds()).append(leaders[g].registry.size())
                        .append(former[g] == null ? "" : former[g].hold.holds() + "" + former[g].registry.size()).append(' ');
            }
            // Maps and sets of small lists print in the order of their hashes, which is the same for equal content only
            // if they grew alike, so they are sorted.
            for (int w = 0; w < writes.length; w++) {
                holds.append(at[w] == null ? '-' : 'a');
            }
            return holds + " " + applied + Arrays.toString(term) + Arrays.toString(started) + Arrays.toString(scanEnded)
                    + Arrays.toString(writes) + Arrays.toString(mayAnswer) + sorted(pins.entrySet())
                    + sorted(pinTerm.entrySet()) + sorted(released) + sorted(confirmed) + sorted(stolen) + sorted(before);
        }

        private static String sorted(java.util.Collection<?> items) {
            return items.stream().map(Object::toString).sorted().toList().toString();
        }

        @Override
        public void close() {
            for (int g = 0; g < small.groups; g++) {
                leaders[g].registry.close();
                if (former[g] != null) {
                    former[g].registry.close();
                }
            }
        }
    }
}
