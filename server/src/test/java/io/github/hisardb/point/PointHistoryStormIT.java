package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.LinearizableHistory.Kind;
import io.github.hisardb.point.LinearizableHistory.Operation;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.PutRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * M2-03: clients read, write and delete the same keys while voters are cut off, paused, slowed down and killed at
 * random. {@link LinearizableHistory} then decides whether one order explains everything that the clients saw. In the end
 * the three voters, each a process of its own, hold the same state, which is what the clients read last, and no term had
 * two leaders.
 *
 * <p>Clients give up on mutations whose outcome they then do not know, and send acknowledged mutations again much
 * later. Every voter, whether it leads or not, is asked all the time for the key that was written last: a voter that led
 * before and answers without its majority gives an old value away. So an old read, a lost write and a write that is
 * applied twice all show in the history; each was put into the server on purpose to see that.
 *
 * <p>A lost write shows only if somebody would have read it. So each client also has keys of its own, which it reads
 * before every write, and every key is read in the end. The clocks of the voters run and differ, so that retry outcomes
 * expire; some acknowledged mutations are sent again at about that time.
 *
 * <p>The seed fixes the schedule of the faults and what each client intends to do. The timing is not repeated.
 * {@code -Dhisardb.histories.seeds=1,2} runs given seeds and {@code -Dhisardb.histories.seconds=n} sets how long the
 * faults go on. A failure keeps the history and the consoles in {@code target/child-consoles}.
 */
class PointHistoryStormIT {
    private static final String SEEDS = "hisardb.histories.seeds";
    private static final int SECONDS = Integer.getInteger("hisardb.histories.seconds", 60);
    /** From here on a run must also have met what a short one may miss. */
    private static final int LONG_SECONDS = 600;
    private static final int CLIENTS = 6;
    private static final int KEYS = 4;
    /** Clients move to new keys after this time, which bounds the history of each key. */
    private static final long KEY_LIFE_NANOS = TimeUnit.SECONDS.toNanos(6);
    /**
     * How often a voter is asked for the key that was written last. No question waits for the one before. The newest
     * leader is asked less often: it syncs an entry for each Get, and would do little else.
     */
    private static final int PROBE_MILLIS = 20;
    private static final int LEADER_PROBE_MILLIS = 250;
    /** How often a fault that took no effect is tried again at the end, for longer than an election takes. */
    private static final int EXTRA_STEPS = 12;
    private static final int MAX_PROBES = 200;
    /** From this age on a voter may refuse a mutation as expired: retention, less the clocks and the sending. */
    private static final long EXPIRING_MILLIS = 60_000 - 10_000;
    private static final Duration LIMIT = Duration.ofSeconds(90);

    @TempDir
    Path directory;

    enum Fault {
        /** The leader reaches nobody and nobody reaches it. Clients still do. */
        LEADER_CUT_OFF,
        FOLLOWER_CUT_OFF,
        /** Nobody hears the leader, but it still hears the others: a partition in one direction. */
        LEADER_MUTE,
        /** The leader's process stops and goes on later, unaware of the time that passed. */
        LEADER_PAUSED,
        SLOW_SYNC,
        /** A checkpoint of the leader, which then purges, so that a voter that was away installs. */
        PURGE,
        LEADER_KILLED,
        FOLLOWER_KILLED,
        /** All three at once. */
        ALL_KILLED
    }

    /** {@code follower} chooses one of the two that do not lead. An overlapping fault starts before this one ends. */
    record Step(int gapMillis, Fault fault, int follower, int millis, int syncMillis, boolean overlaps) {
        @Override
        public String toString() {
            return "+" + gapMillis + "ms " + fault + " " + millis + "ms"
                    + (fault == Fault.SLOW_SYNC ? " by " + syncMillis + "ms" : "") + (overlaps ? " overlapping" : "");
        }
    }

    /** Depends on {@code random} alone. Every kind comes up once before one comes up again. */
    static Step step(Random random, List<Fault> due) {
        if (due.isEmpty()) {
            due.addAll(List.of(Fault.values()));
            Collections.shuffle(due, random);
        }
        // Mostly short, so that an old leader meets its successor; some longer than an election and its retries.
        int millis = random.nextInt(3) == 0 ? 1_500 + random.nextInt(2_000) : 100 + random.nextInt(1_400);
        return new Step(random.nextInt(1_200), due.removeLast(), random.nextInt(2), millis,
                20 + random.nextInt(1_200), random.nextInt(3) == 0);
    }

    static LongStream seeds() {
        String given = System.getProperty(SEEDS);
        return given != null && !given.isBlank()
                ? Arrays.stream(given.split(",")).mapToLong(seed -> Long.parseLong(seed.strip()))
                : new Random().longs(2, 0, 1_000_000_000L);
    }

    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.normal(directory);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    @Timeout(value = 4, unit = TimeUnit.HOURS)
    void whatClientsSeeHasOneOrder(long seed) throws Exception {
        // For how long a leader keeps log for a voter that is silent (M2-11): mostly as in production. After a second
        // most voters that were away need an image, and with 0 all of them do.
        long[] silences = {600_000, 1_000, 600_000, 0};
        long silence = silences[(int) (seed % silences.length)];
        System.out.println("HISTORY seed=" + seed + " seconds=" + SECONDS + " log kept for ms=" + silence);
        long origin = System.currentTimeMillis();
        try (var cluster = new VoterProcesses(directory, disks(directory),
                PointVoterProcess.Options.INSTALLING.with(RatisPointNode.KEPT_LOG_SILENCE_KEY, silence),
                List.of("-D" + PointVoterProcess.WATCHDOG_PROPERTY + "=" + (SECONDS + 900),
                        "-D" + PointVoterProcess.CLOCK_ORIGIN_PROPERTY + "=" + origin))) {
            cluster.start();
            var run = new Run(cluster, seed, origin, silence);
            try {
                run.go();
            } catch (Exception | AssertionError failure) {
                cluster.keepConsoles("history-" + seed);
                throw new AssertionError("Seed " + seed + " failed; the history is in " + run.keepHistory() + ": "
                        + failure.getMessage(), failure);
            }
        }
    }

    private static final class Run {
        private final VoterProcesses cluster;
        private final long seed;
        private final Random random;
        private final ConcurrentLinkedQueue<Operation> history = new ConcurrentLinkedQueue<>();
        private final Map<Fault, Integer> met = Collections.synchronizedMap(new EnumMap<>(Fault.class));
        private final AtomicInteger mutations = new AtomicInteger();
        private final long began = System.nanoTime();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final long clockOrigin;
        private final long silence;
        private final LongAdder expired = new LongAdder();
        private volatile long endedAt;
        private volatile boolean ended;
        private volatile String lastWritten;
        private final LongAdder resent = new LongAdder();
        /** What voters answered that did not lead when they were asked, as far as the test knows. */
        private final LongAdder refused = new LongAdder();

        Run(VoterProcesses cluster, long seed, long clockOrigin, long silence) {
            this.silence = silence;
            this.clockOrigin = clockOrigin;
            this.cluster = cluster;
            this.seed = seed;
            random = new Random(seed);
            for (var fault : Fault.values()) {
                met.put(fault, 0);
            }
        }

        void go() throws Exception {
            long firstTerm = cluster.voter(cluster.lastLeader()).progress().term();
            var clients = new ArrayList<Thread>();
            for (int i = 0; i < CLIENTS; i++) {
                var client = new Client("c" + i, new Random(random.nextLong()));
                clients.add(Thread.ofPlatform().daemon().name("history-client-" + i).start(client));
            }
            for (int slot = 0; slot < cluster.size(); slot++) {
                int asked = slot;
                clients.add(Thread.ofPlatform().daemon().name("history-probe-" + slot).start(() -> probe(asked)));
            }
            try {
                faults();
            } finally {
                endedAt = now();
                ended = true;
                for (var client : clients) {
                    client.join();
                }
            }
            throwFailure();
            cluster.healAll();
            cluster.supervise();
            readEveryKey();
            cluster.awaitCaughtUp(LIMIT);
            long lastTerm = cluster.voter(cluster.awaitLeader(LIMIT)).progress().term();
            var operations = List.copyOf(history);
            long unknown = operations.stream().filter(operation -> !operation.known()).count();
            long reads = operations.stream().filter(operation -> operation.kind() == Kind.GET).count();
            long checking = System.nanoTime();
            var violation = LinearizableHistory.check(operations);
            System.out.println("HISTORY seed=" + seed + " operations=" + operations.size() + " reads=" + reads
                    + " unknown outcomes=" + unknown + " acknowledged and sent again=" + resent + " refused as expired=" + expired
                    + " refused=" + refused
                    + " terms=" + firstTerm + ".." + lastTerm + " faults=" + met + " installs="
                    + cluster.installs() + " dropped tails="
                    + cluster.droppedTails() + " longest pauses=" + pauses(operations) + " checked in "
                    + millis(System.nanoTime() - checking) + "ms");
            assertTrue(violation.isEmpty(), () -> violation.orElseThrow().toString());
            cluster.assertOneLeaderPerTerm();
            var expected = new TreeMap<String, String>();
            operations.stream().filter(operation -> operation.client().equals("last") && operation.value() != null)
                    .forEach(operation -> expected.put(operation.key(), operation.value()));
            var stored = cluster.stopAndReadValues();
            assertEquals(expected, stored, "the voters hold what the clients read last");
            // Two thirds of a short run, so that a group which stops to write early does not pass.
            long pause = Math.min(LIMIT.toSeconds(), Math.max(40, SECONDS * 2L / 3));
            assertTrue(pauses(operations).getFirst().nanos() < TimeUnit.SECONDS.toNanos(pause),
                    "mutations went on to the end, without a pause of " + pause + " s");
            assertTrue(!met.containsValue(0), "every kind of fault took effect: " + met);
            assertTrue(unknown > 0 && resent.sum() > 0 && lastTerm > firstTerm, "outcomes were unknown, mutations were"
                    + " sent again and the leader changed");
            assertTrue(SECONDS < LONG_SECONDS || (silence == 600_000 || cluster.installs() > 0)
                            && expired.sum() > 0,
                    "a long run also installs a checkpoint, if log is not kept for long, and sends a mutation after its outcome expired");
        }

        private void faults() throws Exception {
            var due = new ArrayList<Fault>();
            var running = new ArrayList<FutureTask<Void>>();
            long until = began + TimeUnit.SECONDS.toNanos(SECONDS);
            int extra = 0;
            try {
                while (System.nanoTime() < until || met.containsValue(0) && extra++ < EXTRA_STEPS) {
                    var step = extra == 0 ? step(random, due) : new Step(random.nextInt(1_200), met.entrySet().stream()
                            .filter(kind -> kind.getValue() == 0).findFirst().orElseThrow().getKey(), 0, 4_000, 200, false);
                    System.out.println("HISTORY seed=" + seed + " at "
                            + millis(now()) + "ms " + step);
                    TimeUnit.MILLISECONDS.sleep(step.gapMillis());
                    cluster.supervise();
                    throwFailure();
                    var task = new FutureTask<Void>(() -> {
                        long from = now();
                        boolean took = apply(step);
                        if (took) {
                            met.merge(step.fault(), 1, Integer::sum);
                        }
                        System.out.println("HISTORY seed=" + seed + "   " + step.fault() + " from " + millis(from)
                                + "ms to " + millis(now()) + "ms" + (took ? "" : " without effect"));
                        return null;
                    });
                    running.add(task);
                    Thread.ofPlatform().daemon().name("history-fault").start(task);
                    if (!step.overlaps()) {
                        for (var each : running) {
                            each.get(5, TimeUnit.MINUTES);
                        }
                        running.clear();
                        // Without an answer now and then the clients would only add mutations without an outcome.
                        cluster.awaitLeader(LIMIT);
                    }
                }
            } finally {
                for (var each : running) {
                    each.get(5, TimeUnit.MINUTES);
                }
            }
        }

        /** Returns whether the fault took effect. */
        private boolean apply(Step step) throws Exception {
            int leader = cluster.claimedLeader();
            if (leader < 0) {
                leader = cluster.lastLeader();
            }
            int follower = (leader + 1 + step.follower()) % cluster.size();
            switch (step.fault()) {
                case LEADER_CUT_OFF, LEADER_MUTE, LEADER_PAUSED -> {
                    var voter = cluster.voter(leader);
                    long term = term(leader);
                    if (step.fault() == Fault.LEADER_CUT_OFF) {
                        cluster.isolate(leader);
                    } else if (step.fault() == Fault.LEADER_MUTE) {
                        for (int other = 0; other < cluster.size(); other++) {
                            if (other != leader) {
                                cluster.voter(other).blockSender(cluster.id(leader));
                            }
                        }
                    } else if (!signal(voter, true)) {
                        return false;
                    }
                    boolean changed = false;
                    try {
                        long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(step.millis());
                        while (System.nanoTime() < until) {
                            TimeUnit.MILLISECONDS.sleep(10);
                            int next = cluster.claimedLeader();
                            changed |= next >= 0 && next != leader && term(next) > term;
                        }
                    } finally {
                        if (step.fault() == Fault.LEADER_PAUSED) {
                            signal(voter, false);
                        } else {
                            cluster.healAll();
                        }
                    }
                    return changed;
                }
                case FOLLOWER_CUT_OFF -> {
                    var voter = cluster.voter(follower);
                    voter.refusedMessage();
                    int before = history.size();
                    cluster.isolate(follower);
                    TimeUnit.MILLISECONDS.sleep(step.millis());
                    cluster.healAll();
                    // Its log may still grow meanwhile, by what it had received before.
                    return voter.refusedMessage() && history.size() > before;
                }
                case SLOW_SYNC -> {
                    var voter = cluster.voter(step.follower() == 0 ? leader : follower);
                    long before = voter.slowedSyncs();
                    voter.slowSyncs(Duration.ofMillis(step.syncMillis()));
                    TimeUnit.MILLISECONDS.sleep(step.millis());
                    voter.endSlowSyncs();
                    return voter.slowedSyncs() > before;
                }
                case PURGE -> {
                    var voter = cluster.voter(leader);
                    try {
                        voter.requestCheckpoint();
                        return voter.awaitCheckpointResult(Duration.ofSeconds(60)).startsWith("OK ");
                    } catch (IOException killed) {
                        if (voter.isAlive()) {
                            throw killed;
                        }
                        return false;
                    }
                }
                case LEADER_KILLED -> cluster.restart(leader, step.millis() / 4);
                case FOLLOWER_KILLED -> cluster.restart(follower, step.millis() / 2);
                case ALL_KILLED -> cluster.restartAll(step.millis() / 4);
            }
            return true;
        }

        /** Another fault may kill the voter meanwhile. */
        private static boolean signal(PointVoterProcess voter, boolean pause) throws Exception {
            try {
                if (pause) {
                    voter.pause();
                } else {
                    voter.resume();
                }
                return true;
            } catch (IOException failed) {
                if (voter.isAlive()) {
                    throw failed;
                }
                return false;
            }
        }

        private long term(int slot) {
            try {
                return cluster.voter(slot).progress().term();
            } catch (IOException | RuntimeException starting) {
                return -1;
            }
        }

        private void throwFailure() {
            if (failure.get() != null) {
                throw new AssertionError("A client failed: " + failure.get(), failure.get());
            }
        }

        private void readEveryKey() throws Exception {
            for (String key : new java.util.TreeSet<>(history.stream().map(Operation::key).toList())) {
                long until = System.nanoTime() + LIMIT.toNanos();
                while (!read("last", key, cluster.awaitLeader(LIMIT))) {
                    assertTrue(System.nanoTime() < until, () -> "Key " + key + " is not readable" + cluster.describe());
                }
            }
        }

        private static long millis(long nanos) {
            return TimeUnit.NANOSECONDS.toMillis(nanos);
        }

        /** The longest times in which no mutation was acknowledged: where the group stood still. */
        private List<Pause> pauses(List<Operation> operations) {
            // The start and the end of the run count as well: a group that stops acknowledging for good must show.
            var ends = LongStream.concat(LongStream.of(0, endedAt), operations.stream()
                    .filter(operation -> operation.kind() != Kind.GET && operation.known()).mapToLong(Operation::end)
                    .filter(end -> end < endedAt)).sorted().toArray();
            return java.util.stream.IntStream.range(1, ends.length)
                    .mapToObj(i -> new Pause(ends[i - 1], ends[i] - ends[i - 1]))
                    .sorted(Comparator.comparingLong(Pause::nanos).reversed()).limit(3).toList();
        }

        private record Pause(long at, long nanos) {
            @Override
            public String toString() {
                return millis(nanos) + "ms at " + millis(at) + "ms";
            }
        }

        private long now() {
            return System.nanoTime() - began;
        }

        /** What the clock of a voter without skew shows now. Mutation IDs carry it. */
        private long clockMillis() {
            return PointFaultCluster.NOW + System.currentTimeMillis() - clockOrigin;
        }

        /**
         * Fails unless {@code voter} may answer so. A voter that does not lead, stops or restarts is unavailable, or a
         * request outlasts its deadline. Any other answer is a fault, unless the voter dies: then the connection may
         * end in any way.
         */
        private void requireUsual(PointVoterProcess voter, StatusRuntimeException answer, long ageMillis) {
            refused.increment();
            var code = answer.getStatus().getCode();
            if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                return;
            }
            if (code == Status.Code.FAILED_PRECONDITION && ageMillis > EXPIRING_MILLIS) {
                expired.increment();
                return;
            }
            for (int i = 0; i < 100 && voter.isAlive(); i++) {
                try {
                    TimeUnit.MILLISECONDS.sleep(30);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            if (voter.isAlive()) {
                throw new AssertionError("A running voter answered " + answer.getStatus() + " " + answer.getTrailers()
                        + " to a request of age " + ageMillis + "ms at " + millis(now()) + "ms", answer);
            }
        }

        private boolean read(String client, String key, int slot) {
            long start = now();
            var voter = cluster.voter(slot);
            try {
                var answer = voter.stub().withDeadlineAfter(2, TimeUnit.SECONDS)
                        .get(PointFaultCluster.get(ByteString.copyFromUtf8(key)));
                history.add(new Operation(key, Kind.GET, answer.hasValue() ? answer.getValue().toStringUtf8() : null,
                        start, now(), client));
                return true;
            } catch (StatusRuntimeException unanswered) {
                requireUsual(voter, unanswered, 0);
                return false;
            } catch (IllegalStateException starting) {
                refused.increment();
                return false;
            }
        }

        /** Asks {@code slot} for the last written key. The write had ended before, so an older value is wrong. */
        private void probe(int slot) {
            var open = new Semaphore(MAX_PROBES);
            try {
                while (!ended) {
                    TimeUnit.MILLISECONDS.sleep(cluster.claimedLeader() == slot ? LEADER_PROBE_MILLIS : PROBE_MILLIS);
                    String key = lastWritten;
                    if (key == null || !open.tryAcquire()) {
                        continue;
                    }
                    long start = now();
                    var voter = cluster.voter(slot);
                    try {
                        var answer = voter.futureStub().withDeadlineAfter(2, TimeUnit.SECONDS)
                                .get(PointFaultCluster.get(ByteString.copyFromUtf8(key)));
                        answer.addListener(() -> {
                            if (answer.state() == Future.State.SUCCESS) {
                                var found = answer.resultNow();
                                history.add(new Operation(key, Kind.GET, found.hasValue()
                                        ? found.getValue().toStringUtf8() : null, start, now(), "p" + slot));
                                open.release();
                                return;
                            }
                            // Not on this thread, which belongs to gRPC.
                            Thread.ofVirtual().start(() -> {
                                try {
                                    requireUsual(voter, Status.fromThrowable(answer.exceptionNow())
                                            .asRuntimeException(), 0);
                                } catch (Throwable failed) {
                                    failure.compareAndSet(null, failed);
                                } finally {
                                    open.release();
                                }
                            });
                        }, Runnable::run);
                    } catch (IllegalStateException starting) {
                        refused.increment();
                        open.release();
                    }
                }
                // Each ends by its deadline at the latest.
                assertTrue(open.tryAcquire(MAX_PROBES, 60, TimeUnit.SECONDS), "every probe ended");
            } catch (Throwable failed) {
                failure.compareAndSet(null, failed);
            }
        }

        private record Mutation(PutRequest put, DeleteRequest delete, long madeAt) {}

        /** To be sent again around the time at which its outcome expires. */
        private record Aging(Mutation mutation, long againAtMillis) {}

        private boolean send(Mutation mutation, int slot) {
            var voter = cluster.voter(slot);
            try {
                var stub = voter.stub().withDeadlineAfter(2, TimeUnit.SECONDS);
                if (mutation.put() != null) {
                    stub.put(mutation.put());
                } else {
                    stub.delete(mutation.delete());
                }
                return true;
            } catch (StatusRuntimeException unanswered) {
                requireUsual(voter, unanswered, millis(now() - mutation.madeAt()));
                return false;
            } catch (IllegalStateException starting) {
                refused.increment();
                return false;
            }
        }

        private final class Client implements Runnable {
            private final String name;
            private final Random random;
            private int asked;
            private final ArrayDeque<Mutation> acknowledged = new ArrayDeque<>();
            /** Acknowledged mutations that wait until their outcome is about to expire. */
            private final ArrayDeque<Aging> aging = new ArrayDeque<>();

            Client(String name, Random random) {
                this.name = name;
                this.random = random;
                asked = random.nextInt(cluster.size());
            }

            @Override
            public void run() {
                try {
                    while (!ended) {
                        String key = "h" + now() / KEY_LIFE_NANOS + "-" + random.nextInt(KEYS);
                        int choice = random.nextInt(130);
                        if (choice >= 100) {
                            // Nobody else writes this key, and no value of it is replaced before it was read.
                            String own = "own-" + name + "-" + now() / KEY_LIFE_NANOS / 10;
                            boolean seen = read(name, own, asked);
                            while (!seen && !ended) {
                                another();
                                seen = read(name, own, asked);
                            }
                            if (seen) {
                                mutate(own, choice >= 127);
                            }
                        } else if (choice < 45) {
                            // One in three goes to any voter: one that led before may still believe that it leads.
                            int slot = random.nextInt(3) == 0 ? random.nextInt(cluster.size()) : asked;
                            if (!read(name, key, slot) && slot == asked) {
                                another();
                            }
                        } else {
                            mutate(key, choice >= 90);
                        }
                        if (!aging.isEmpty() && millis(now()) > aging.getFirst().againAtMillis()
                                && send(aging.removeFirst().mutation(), asked)) {
                            resent.increment();
                        }
                        if (acknowledged.size() > 5 && random.nextInt(4) == 0) {
                            // The answer does not matter: it was acknowledged long ago and must not take effect again.
                            if (send(acknowledged.removeFirst(), asked)) {
                                resent.increment();
                            }
                        }
                    }
                } catch (Throwable failed) {
                    failure.compareAndSet(null, failed);
                }
            }

            private void mutate(String key, boolean delete) throws InterruptedException {
                int id = mutations.incrementAndGet();
                var bytes = ByteString.copyFromUtf8(key);
                long start = now();
                var mutationId = PointFaultCluster.uuidV7(clockMillis(), id);
                String value = delete ? null : name + "-" + id;
                var mutation = delete ? new Mutation(null, DeleteRequest.newBuilder().setKey(bytes)
                        .setClusterIncarnation(cluster.incarnation()).setMutationId(mutationId).build(), start)
                        : new Mutation(PutRequest.newBuilder().setKey(bytes).setValue(ByteString.copyFromUtf8(value))
                                .setClusterIncarnation(cluster.incarnation()).setMutationId(mutationId).build(), null, start);
                int attempts = random.nextInt(4) == 0 ? 1 : 40;
                long end = LinearizableHistory.UNKNOWN;
                for (int i = 0; i < attempts && end == LinearizableHistory.UNKNOWN; i++) {
                    if (send(mutation, asked)) {
                        end = now();
                        lastWritten = key;
                        if (random.nextInt(20) == 0) {
                            aging.add(new Aging(mutation, millis(start) + 57_000 + random.nextInt(8_000)));
                        } else {
                            acknowledged.add(mutation);
                        }
                    } else {
                        another();
                    }
                }
                history.add(new Operation(key, delete ? Kind.DELETE : Kind.PUT, value, start, end, name));
            }

            private void another() throws InterruptedException {
                int claimed = random.nextInt(4) == 0 ? -1 : cluster.claimedLeader();
                asked = claimed >= 0 ? claimed : random.nextInt(cluster.size());
                TimeUnit.MILLISECONDS.sleep(5 + random.nextInt(40));
            }
        }

        Path keepHistory() throws IOException {
            Path kept = Files.createDirectories(Path.of(System.getProperty("basedir", ".")).resolve("target")
                    .resolve("child-consoles")).resolve("history-" + seed + ".txt");
            Files.write(kept, history.stream().sorted(Comparator.comparingLong(Operation::start))
                    .map(Operation::toString).toList(), StandardCharsets.UTF_8);
            return kept.toAbsolutePath();
        }
    }
}
