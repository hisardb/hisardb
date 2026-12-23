package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * M1-38: leader changes, slow syncs, purges and restarts at random while a voter installs a base. M1-32, M1-35, M1-36
 * and M1-37 all came from such combinations, and reviews, not tests, found the last two.
 *
 * <p>Each round cuts one voter off, lets the others write and purge past it, heals it so that it has to install, and
 * then runs the round's faults, one after the other or overlapping. In most rounds the install is held at one of its
 * steps meanwhile and for a while longer, so that the faults and what they lead to meet it. In the end every
 * acknowledged write must be there and the three voters, each a process of its own, must hold the same state; no term
 * may have had two leaders. No voter may stop by itself, except to drop uncommitted entries that contradict the base
 * it installed, which is part of the design.
 *
 * <p>The seed fixes the schedule of the planned rounds: who is cut off, how much is written, where the install is held and which faults
 * follow after which delay. Voters are named by role, since who leads depends on timing. The timing itself is not
 * repeated, and so neither are the extra rounds, which repeat the kinds of fault that met no install. Every run prints its seeds and schedules; {@code -Dhisardb.storm.seeds=1,2} runs given ones and
 * {@code -Dhisardb.storm.rounds=n} changes the length.
 */
class PointInstallStormIT {
    private static final String SEEDS = "hisardb.storm.seeds";
    private static final int ROUNDS = Integer.getInteger("hisardb.storm.rounds", 6);
    /** Rounds that repeat a kind of fault that has not met an install yet, until it has. */
    private static final int EXTRA_ROUNDS = 12;
    private static final int VALUE_BYTES = 512;
    private static final Duration LIMIT = Duration.ofSeconds(90);

    @TempDir
    Path directory;

    enum Role {
        LEADER,
        /** The voter that installs. */
        INSTALLING,
        THIRD
    }

    enum Kind {
        /** Cuts the leader off for a while, so that another voter leads. */
        LEADER_CUT_OFF,
        SLOW_SYNC,
        /**
         * Writes, and a checkpoint of the leader, which then purges beyond the base under installation. With the role
         * INSTALLING, that voter is cut off meanwhile, so that it needs a newer base as soon as it is back.
         */
        PURGE,
        RESTART
    }

    /** One fault: {@code millis} is how long it lasts and {@code syncMillis} how much longer a sync takes. */
    record Fault(Kind kind, Role role, int delayMillis, int millis, int syncMillis) {
        @Override
        public String toString() {
            return "+" + delayMillis + "ms " + kind + (kind == Kind.LEADER_CUT_OFF ? "" : " " + role)
                    + (kind == Kind.PURGE ? "" : " " + millis + "ms")
                    + (kind == Kind.SLOW_SYNC ? " by " + syncMillis + "ms" : "");
        }
    }

    /**
     * {@code tail} writes go to the voter that is cut off, if it led, and stay uncommitted. {@code traffic} writes on
     * during the faults. A null {@code hold} does not hold the install; otherwise it is held for
     * {@code lingerMillis} after the faults. {@code overlapping} faults do not wait for the one before to end.
     */
    record Round(Role cutOff, int tail, int writes, boolean bothPurge, FollowerInstall.Step hold, int lingerMillis,
            boolean traffic, boolean overlapping, List<Fault> faults) {}

    static LongStream seeds() {
        String given = System.getProperty(SEEDS);
        return given != null && !given.isBlank()
                ? Arrays.stream(given.split(",")).mapToLong(seed -> Long.parseLong(seed.strip()))
                : new Random().longs(3, 0, 1_000_000_000L);
    }

    /** Depends on {@code random} alone. Each kind of fault comes up in four rounds that hold the install. */
    static Round plan(Random random, List<Kind> due) {
        if (due.isEmpty()) {
            due.addAll(List.of(Kind.values()));
            Collections.shuffle(due, random);
        }
        var faults = new ArrayList<Fault>();
        boolean held = random.nextInt(4) != 0;
        int count = 1 + random.nextInt(4);
        for (int i = 0; i < count; i++) {
            Kind kind = i == 0 && held ? due.removeLast() : Kind.values()[random.nextInt(Kind.values().length)];
            Role role = kind == Kind.LEADER_CUT_OFF ? Role.LEADER : Role.values()[random.nextInt(3)];
            if (kind == Kind.SLOW_SYNC && i == 0 && role == Role.INSTALLING) {
                // It refuses appends while it is held, so it would sync nothing.
                role = Role.THIRD;
            }
            faults.add(new Fault(kind, role, random.nextInt(400), 100 + random.nextInt(2_400),
                    20 + random.nextInt(random.nextBoolean() ? 100 : 1_500)));
        }
        Collections.shuffle(faults, random);
        boolean led = random.nextBoolean();
        var steps = FollowerInstall.Step.values();
        return new Round(led ? Role.LEADER : Role.THIRD, led ? random.nextInt(150) : 0, 30 + random.nextInt(60),
                random.nextInt(4) != 0, held ? steps[random.nextInt(steps.length)] : null,
                random.nextInt(1_500), random.nextBoolean(), random.nextBoolean(), List.copyOf(faults));
    }

    /** A round in which a fault of {@code kind} meets an install for sure, unless the install is over too soon. */
    static Round extra(Random random, Kind kind) {
        var steps = FollowerInstall.Step.values();
        Role role = kind == Kind.RESTART ? Role.INSTALLING : Role.LEADER;
        return new Round(Role.THIRD, 0, 60, true, steps[random.nextInt(steps.length)], random.nextInt(1_500), false,
                false, List.of(new Fault(kind, role, random.nextInt(200), 2_500, 50)));
    }

    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.normal(directory);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    @Timeout(900)
    void theVotersAgreeAfterRandomFaultsDuringInstalls(long seed) throws Exception {
        System.out.println("STORM seed=" + seed + " rounds=" + ROUNDS);
        var random = new Random(seed);
        var due = new ArrayList<Kind>();
        var met = new EnumMap<Kind, Integer>(Kind.class);
        for (var kind : Kind.values()) {
            met.put(kind, 0);
        }
        try (var cluster = new VoterProcesses(directory, disks(directory), PointVoterProcess.Options.INSTALLING,
                List.of("-D" + PointVoterProcess.WATCHDOG_PROPERTY + "=900"))) {
            cluster.start();
            var storm = new Storm(cluster, met);
            try {
                for (int round = 1; round <= ROUNDS || round <= ROUNDS + EXTRA_ROUNDS && met.containsValue(0); round++) {
                    var plan = round <= ROUNDS ? plan(random, due) : extra(random, met.entrySet().stream()
                            .filter(kind -> kind.getValue() == 0).findFirst().orElseThrow().getKey());
                    System.out.println("STORM seed=" + seed + " round=" + round + " " + plan);
                    storm.run(plan);
                    System.out.println("STORM seed=" + seed + " round=" + round + " done: installs=" + storm.installs
                            + " met an install=" + met + " leader changes=" + storm.leaderChanges + " slowed syncs="
                            + storm.slowedSyncs + " dropped tails=" + cluster.droppedTails()
                            + " acknowledged=" + cluster.acknowledgedWrites());
                }
                assertTrue(storm.installs > 0 && !met.containsValue(0),
                        "every kind of fault met an install: " + met + ", installs " + storm.installs);
                cluster.stopAndCompare();
                cluster.assertOneLeaderPerTerm();
            } catch (Exception | AssertionError failure) {
                cluster.keepConsoles("storm-" + seed);
                throw new AssertionError("Seed " + seed + " failed: " + failure.getMessage(), failure);
            }
        }
    }

    private static final class Storm {
        private final VoterProcesses cluster;
        private final Map<Kind, Integer> met;
        private final List<Writer> writers = new CopyOnWriteArrayList<>();
        /** The driver writes its checkpoint requests to one file for each voter. */
        private final Object purges = new Object();
        private int installs;
        private int leaderChanges;
        private final AtomicLong slowedSyncs = new AtomicLong();
        /** The newest base that this round's checkpoints published before the install. */
        private long base;
        private final AtomicInteger writerIds = new AtomicInteger();
        private int keys;
        private int cutOff;
        /** The process that installs in this round and how many install steps it had passed before. */
        private PointVoterProcess installing;
        private int stepsBefore;

        Storm(VoterProcesses cluster, Map<Kind, Integer> met) {
            this.cluster = cluster;
            this.met = met;
        }

        void run(Round round) throws Exception {
            int leader = cluster.awaitLeader(LIMIT);
            long term = cluster.voter(leader).progress().term();
            cutOff = round.cutOff() == Role.LEADER ? leader : (leader + 1) % cluster.size();
            cluster.isolate(cutOff);
            for (int i = 0; i < round.tail(); i++) {
                cluster.sendWithoutWaiting(cutOff, cluster.nextPut("tail-" + keys++, VALUE_BYTES));
            }
            write(round.writes());
            base = -1;
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != cutOff && (round.bothPurge() || slot == cluster.lastLeader())) {
                    base = Math.max(base, checkpoint(slot));
                }
            }
            installing = cluster.voter(cutOff);
            stepsBefore = installing.installSteps().size();
            installing.rearmInstallStep(round.hold());
            cluster.healAll();
            if (round.hold() != null) {
                awaitHeldOrCaughtUp();
            }
            var traffic = round.traffic() ? new Writer() : null;
            var running = new ArrayList<FutureTask<Void>>();
            try {
                runFaults(round, running);
            } catch (Exception | Error failure) {
                // The other faults may still start voters, which the cluster's close would miss.
                for (var task : running) {
                    try {
                        task.get(3, TimeUnit.MINUTES);
                    } catch (Exception alsoFailed) {
                        if (alsoFailed != failure) {
                            failure.addSuppressed(alsoFailed);
                        }
                    }
                }
                throw failure;
            }
            if (round.hold() != null) {
                // What the faults lead to can meet the install as well: a leader notifies again after a purge.
                TimeUnit.MILLISECONDS.sleep(round.lingerMillis());
            }
            if (traffic != null) {
                traffic.end();
            }
            if (installing.isAlive()) {
                installing.releaseInstallStep();
            }
            // A writer's last write may need the quorum that comes back only now.
            for (var writer : writers) {
                writer.join();
            }
            writers.clear();
            writerIds.set(0);
            cluster.supervise();
            write(5);
            cluster.awaitCaughtUp(LIMIT);
            cluster.supervise();
            var now = cluster.voter(cutOff);
            if (now.installSteps().stream().skip(now == installing ? stepsBefore : 0)
                    .anyMatch(FollowerInstall.Step.REOPENED.name()::equals)) {
                installs++;
            }
            if (cluster.voter(cluster.awaitLeader(LIMIT)).progress().term() > term) {
                leaderChanges++;
            }
        }

        private void runFaults(Round round, List<FutureTask<Void>> running) throws Exception {
            for (var fault : round.faults()) {
                TimeUnit.MILLISECONDS.sleep(fault.delayMillis());
                var task = new FutureTask<Void>(() -> {
                    cluster.supervise();
                    boolean during = installUnderWay();
                    if (apply(fault) && during) {
                        synchronized (met) {
                            met.merge(fault.kind(), 1, Integer::sum);
                        }
                    }
                    return null;
                });
                running.add(task);
                Thread.ofPlatform().daemon().name("storm-fault").start(task);
                if (!round.overlapping()) {
                    task.get();
                }
            }
            for (var task : running) {
                task.get();
            }
        }

        /** Whether the install has published its base and not yet ended, as far as the test can see. */
        private boolean installUnderWay() throws Exception {
            var steps = installing.installSteps();
            return installing.isAlive() && steps.size() > stepsBefore
                    && (installing.heldAtInstallStep() || !steps.getLast().equals(FollowerInstall.Step.REOPENED.name()));
        }

        /** The install may not come: a leader that did not purge still holds every entry that the voter needs. */
        private void awaitHeldOrCaughtUp() throws Exception {
            long until = System.nanoTime() + LIMIT.toNanos();
            while (System.nanoTime() < until) {
                cluster.supervise();
                int leader = cluster.claimedLeader();
                // Its process may be a new one: it restarts to drop entries that contradict the base.
                if (installing.heldAtInstallStep() || leader >= 0 && leader != cutOff
                        && cluster.voter(cutOff).progress().applied() >= cluster.voter(leader).progress().committed()) {
                    return;
                }
                TimeUnit.MILLISECONDS.sleep(10);
            }
            throw new AssertionError("The voter neither installed nor caught up" + cluster.describe());
        }

        /** Returns whether the fault took effect. */
        private boolean apply(Fault fault) throws Exception {
            int slot = slot(fault.role());
            switch (fault.kind()) {
                case LEADER_CUT_OFF -> {
                    int leader = cluster.claimedLeader();
                    if (leader < 0) {
                        return false;
                    }
                    long term = term(leader);
                    cluster.isolate(leader);
                    TimeUnit.MILLISECONDS.sleep(fault.millis());
                    int next = cluster.claimedLeader();
                    boolean changed = next >= 0 && next != leader && term(next) > term;
                    cluster.healAll();
                    return changed;
                }
                case SLOW_SYNC -> {
                    var voter = cluster.voter(slot);
                    long before = voter.slowedSyncs();
                    var writes = new Writer();
                    voter.slowSyncs(Duration.ofMillis(fault.syncMillis()));
                    TimeUnit.MILLISECONDS.sleep(fault.millis());
                    voter.endSlowSyncs();
                    writes.end();
                    long slowed = voter.slowedSyncs() - before;
                    slowedSyncs.addAndGet(slowed);
                    return slowed > 0;
                }
                case PURGE -> {
                    if (fault.role() == Role.INSTALLING) {
                        cluster.isolate(cutOff);
                    }
                    var burst = new Writer();
                    long before = cluster.acknowledgedWrites();
                    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (cluster.acknowledgedWrites() - before < 40 && System.nanoTime() < until) {
                        TimeUnit.MILLISECONDS.sleep(5);
                    }
                    boolean wrote = cluster.acknowledgedWrites() - before >= 20;
                    int leader = cluster.claimedLeader();
                    // The leader purges up to what it published.
                    boolean purged = leader >= 0 && published(cluster.voter(leader)) > base;
                    burst.end();
                    if (fault.role() == Role.INSTALLING) {
                        cluster.healAll();
                    }
                    return wrote && purged;
                }
                case RESTART -> {
                    cluster.restart(slot, fault.millis() / 4);
                    return true;
                }
            }
            throw new AssertionError(fault);
        }

        /** The index of the checkpoint that {@code voter} publishes now, or -1. Another fault may kill it meanwhile. */
        private long published(PointVoterProcess voter) throws Exception {
            synchronized (purges) {
                try {
                    voter.requestCheckpoint();
                    String result = voter.awaitCheckpointResult(Duration.ofSeconds(60));
                    return result.startsWith("OK ") ? Long.parseLong(result.substring(3)) : -1;
                } catch (IOException failure) {
                    if (voter.isAlive()) {
                        throw failure;
                    }
                    return -1;
                }
            }
        }

        private long term(int slot) {
            try {
                return cluster.voter(slot).progress().term();
            } catch (IOException | RuntimeException starting) {
                return -1;
            }
        }

        private int slot(Role role) {
            int claimed = cluster.claimedLeader();
            // The installing voter does not lead unless the install is over.
            int leader = claimed >= 0 && claimed != cutOff ? claimed : (cutOff + 1) % cluster.size();
            return switch (role) {
                case INSTALLING -> cutOff;
                case LEADER -> leader;
                case THIRD -> cluster.size() - cutOff - leader;
            };
        }

        private void write(int count) throws Exception {
            for (int i = 0; i < count; i++) {
                cluster.put(cluster.nextPut("key-" + i % 12, VALUE_BYTES), LIMIT);
            }
        }

        private long checkpoint(int slot) throws Exception {
            long index = published(cluster.voter(slot));
            assertTrue(index >= 0, "voter " + slot + " published a checkpoint" + cluster.describe());
            return index;
        }

        /** Writes one after the other until told to end. Each write is sent until it is acknowledged. */
        private final class Writer {
            private final AtomicBoolean ended = new AtomicBoolean();
            private final AtomicReference<Throwable> failure = new AtomicReference<>();
            private final Thread thread;

            Writer() {
                // One writer for each key at a time.
                String keys = "writer-" + writerIds.getAndIncrement() + "-";
                thread = Thread.ofPlatform().daemon().name("storm-writer").start(() -> {
                    try {
                        for (int i = 0; !ended.get(); i++) {
                            cluster.put(cluster.nextPut(keys + i % 12, VALUE_BYTES), LIMIT);
                        }
                    } catch (Exception | AssertionError failed) {
                        failure.set(failed);
                    }
                });
                writers.add(this);
            }

            void end() {
                ended.set(true);
            }

            void join() throws Exception {
                end();
                thread.join();
                if (failure.get() != null) {
                    throw new AssertionError("A writer failed", failure.get());
                }
            }
        }
    }
}
