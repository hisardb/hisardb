package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotAcquireAnswer;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Takes snapshots over several groups for the scans of all nodes (ADR 0013 decisions 1, 4 and 5). Normally the node that
 * leads the first group of the map does this for the whole cluster, but the result is correct with any number of
 * coordinators. This class decides only who waits for whom. What makes a snapshot correct is one rule here, that a
 * group is released only after every pin of the scans that read it is known, and the rules of {@link AnswerHold}.
 *
 * <p>Scans that need common groups go in one <em>round</em>, and a group is in one round at a time. A round pins its
 * groups. A group whose scans all have their pins, or can no longer get them, is released. A scan is over once all of its
 * groups have confirmed. A scan that failed waits for the next round and keeps its number, and that round asks its groups
 * first, without a hold, until all of them are free and keep its place.
 *
 * <p>Every method runs on the one thread of the {@link Loop}. Nothing waits here.
 */
final class SnapshotCoordinator {
    /** How long a round waits for its pins, or for the answers to a question. */
    static final Duration WAIT = AnswerHold.PIN_WAIT;
    /** How long a round waits for a group to confirm a release. The second marker needs a commit. */
    static final Duration CONFIRM = Duration.ofMillis(250);
    /** The longest pause between two questions of a round. */
    static final Duration ASK_AT_LEAST = Duration.ofMillis(250);
    /** A slow group comes back after {@link #GOOD_PROBES} probes in a row that took at most this. */
    static final Duration GOOD = Duration.ofMillis(120);
    static final int GOOD_PROBES = 3;
    /** A probe that was received and has no result after this time is followed by the next one. */
    static final Duration PROBE_DONE = Duration.ofSeconds(1);
    /** The pause after a probe that failed at once. */
    static final Duration PROBE_AGAIN = Duration.ofMillis(50);
    /** How long a group that could not be reached is not tried again. */
    static final Duration UNREACHABLE = Duration.ofMillis(250);
    /** How often a scan hears that its coordinator still works. */
    static final Duration ALIVE = Duration.ofMillis(100);
    /** The scans that wait at most. */
    static final int MAX_SCANS = 4_096;

    /** The one thread of the coordinator, with a clock. */
    interface Loop {
        long nanoTime();

        void after(Duration delay, Runnable event);
    }

    /** The way to the leaders of the groups. Answers come to {@link #answer} and {@link #lost}. */
    interface Groups {
        /** Sends in order. If nothing can be sent, {@link #lost} follows, not from inside this call. */
        void send(UUID group, SnapshotRoundRequest.Builder message);

        /**
         * Sends in order to a node whose connection for the group has ended, over one only for these messages. Whether
         * the node still leads the group does not matter, and nobody hears if they do not arrive.
         */
        void sendLast(UUID group, String node, List<SnapshotRoundRequest.Builder> messages);

        /** The node that leads the group as far as this node knows, or null. */
        String leader(UUID group);

        /** The group's node did not answer: the next message starts a new connection. */
        void unreachable(UUID group);
    }

    private static final Comparator<Scan> OLDEST_FIRST =
            Comparator.comparingLong((Scan scan) -> scan.number).thenComparing(scan -> scan.numberedBy);

    /** What happened so far. {@code mostAttempts} is that of the scan that needed the most here. */
    record Counters(long rounds, long attempts, long taken, long gaveUp, long sentOn, long unreachable,
            long mostAttempts) {}

    /** One scan that waits for a snapshot. */
    static final class Scan {
        /** What the scan reads of each group, in the order of the map. */
        private final Map<UUID, ScanQuery> parts;
        private final Set<UUID> groups;
        private final long until;
        private final Consumer<SnapshotAcquireAnswer> asker;
        private long number;
        private String numberedBy;
        private boolean maySendOn;
        private int attempts;
        private boolean over;
        /** The coordinator that works on the same groups and comes first. */
        private String elsewhere;
        private UUID failedLast;
        /** The view of each group in the result that was sent, or null. */
        private Map<UUID, ByteString> given;

        private Scan(Map<UUID, ScanQuery> parts, long until, Consumer<SnapshotAcquireAnswer> asker) {
            this.parts = parts;
            this.groups = parts.keySet();
            this.until = until;
            this.asker = asker;
        }

        int attempts() {
            return attempts;
        }
    }

    /** One round and its only attempt. What an attempt knows stays here: its scans can be in the next round soon. */
    private static final class Round {
        final List<Scan> scans;
        /** In the order of the map. */
        final List<UUID> groups;
        final RoundOrder order;
        /** The question that waits for answers, or 0. */
        long question;
        final Map<UUID, Long> standings = new HashMap<>();
        /** The attempt that runs, by group. Empty while the round asks. */
        final Map<UUID, Lane> lanes = new LinkedHashMap<>();
        /** Whether a scan got all its pins. A scan that is missing here is open. */
        final Map<Scan, Boolean> pinned = new HashMap<>();
        final Set<Scan> served = new HashSet<>();
        boolean closed;

        Round(List<Scan> scans, List<UUID> groups, RoundOrder order) {
            this.scans = scans;
            this.groups = groups;
            this.order = order;
        }
    }

    /** One group in one attempt. */
    private static final class Lane {
        final UUID group;
        final ByteString attempt;
        /** Null until the group answered or the time ran out. */
        Boolean pinned;
        /** The node that pinned it. */
        String node;
        /** The group did not answer in time. Nobody waits for its answer to the cancellation. */
        boolean late;
        /** The release or the cancellation is sent. */
        boolean letGo;
        boolean released;
        /** Null until the group answered this. */
        Boolean confirmed;
        /** The view of each scan that the release makes, and its first token once the group confirmed. */
        final Map<Scan, ByteString> views = new LinkedHashMap<>();
        final Map<Scan, ByteString> tokens = new HashMap<>();

        Lane(UUID group, ByteString attempt) {
            this.group = group;
            this.attempt = attempt;
        }
    }

    /** What this coordinator knows about a group. */
    private static final class Health {
        boolean slow;
        long unreachableUntil;
        boolean unreachable;
        /** The probe under way, or 0. */
        long probe;
        boolean received;
        long sentAt;
        int good;
        /** The pause after the last hold ends then. */
        boolean pauses;
        long freeAt;
        /** The group had no room for a view when it last said so. It stays out of the rounds until then. */
        boolean full;
        long fullUntil;
    }

    private static final System.Logger LOG = System.getLogger(SnapshotCoordinator.class.getName());

    private final String node;
    private final long start;
    private final List<UUID> map;
    private final Groups groups;
    private final Loop loop;
    private final Supplier<ByteString> attemptIds;
    private final Map<UUID, Health> health = new HashMap<>();
    private final Map<UUID, Round> busy = new HashMap<>();
    /** What a round that is just over keeps in its groups, until the next round takes it over or it is given back. */
    private final Map<UUID, RoundOrder> places = new HashMap<>();
    /** In the order of their arrival. */
    private final Set<Scan> waiting = new LinkedHashSet<>();
    private int scans;
    private long highest;
    private long lastQuestion;
    private boolean planned;
    private long rounds;
    private long attempts;
    private long taken;
    private long gaveUp;
    private long sentOn;
    private long unreachable;
    private long mostAttempts;

    /**
     * @param map the groups in the order of the map
     * @param start tells two starts of this node apart
     * @param attemptIds for attempts and views, never the same ID twice
     */
    SnapshotCoordinator(String node, long start, List<UUID> map, Groups groups, Loop loop,
            Supplier<ByteString> attemptIds) {
        this.node = Objects.requireNonNull(node, "node");
        this.start = start;
        this.map = List.copyOf(map);
        this.groups = Objects.requireNonNull(groups, "groups");
        this.loop = Objects.requireNonNull(loop, "loop");
        this.attemptIds = Objects.requireNonNull(attemptIds, "attemptIds");
        map.forEach(group -> health.put(group, new Health()));
    }

    Counters counters() {
        return new Counters(rounds, attempts, taken, gaveUp, sentOn, unreachable, mostAttempts);
    }

    /** For the diagnosis of a coordinator that does not come to rest. */
    String describe() {
        long now = loop.nanoTime();
        var text = new StringBuilder("scans " + scans + " waiting " + waiting.size() + " planned " + planned + " places "
                + places.size());
        for (var round : new HashSet<>(busy.values())) {
            text.append(" ROUND closed ").append(round.closed).append(" question ").append(round.question).append(" groups ")
                    .append(round.groups.size()).append(" standings ").append(round.standings.size()).append(" scans ")
                    .append(round.scans.stream().map(scan -> scan.number + "/" + scan.over + "/" + scan.attempts).toList());
            round.lanes.values().forEach(lane -> text.append(" LANE ").append(lane.group.toString(), 0, 8).append(" pinned ")
                    .append(lane.pinned).append(" late ").append(lane.late).append(" letGo ").append(lane.letGo)
                    .append(" released ").append(lane.released).append(" confirmed ").append(lane.confirmed));
        }
        for (var group : map) {
            var state = health.get(group);
            text.append(" GROUP ").append(group.toString(), 0, 8).append(" busy ").append(busy.containsKey(group))
                    .append(" slow ").append(state.slow).append(" probe ").append(state.probe).append(" received ")
                    .append(state.received).append(" good ").append(state.good).append(" sent ")
                    .append((now - state.sentAt) / 1_000_000).append("ms full ").append(state.full);
        }
        return text.toString();
    }

    /** Whether no scan waits and no round runs. */
    boolean idle() {
        return scans == 0 && busy.isEmpty();
    }

    /**
     * Takes a scan. {@code asker} hears at once that it was received, then regularly that it goes on, and at last one
     * result. {@code number} is what an earlier coordinator gave it, or 0.
     */
    Scan arrives(Map<UUID, ScanQuery> wanted, long number, String numberedBy, Duration wait, boolean wasSentOn,
            Consumer<SnapshotAcquireAnswer> asker) {
        if (wanted.isEmpty() || !health.keySet().containsAll(wanted.keySet())) {
            throw new IllegalArgumentException("A scan reads groups of the map");
        }
        var scan = new Scan(inMapOrder(wanted), loop.nanoTime() + wait.toNanos(), asker);
        if (scans >= MAX_SCANS) {
            scan.over = true;
            tell(scan, SnapshotAcquireAnswer.newBuilder().setGaveUp(SnapshotAcquireAnswer.GaveUp.newBuilder()
                    .setFull(true)));
            return scan;
        }
        scans++;
        if (number > 0) {
            hear(number);
            scan.number = number;
            scan.numberedBy = numberedBy;
        } else {
            scan.number = ++highest;
            scan.numberedBy = node;
        }
        scan.maySendOn = !wasSentOn;
        tell(scan, SnapshotAcquireAnswer.newBuilder().setReceived(SnapshotAcquireAnswer.Received.newBuilder()
                .setNumber(scan.number).setNumberedBy(scan.numberedBy)));
        waiting.add(scan);
        loop.after(wait, () -> giveUp(scan));
        loop.after(ALIVE, () -> alive(scan));
        planSoon();
        return scan;
    }

    private Map<UUID, ScanQuery> inMapOrder(Map<UUID, ScanQuery> wanted) {
        var parts = new LinkedHashMap<UUID, ScanQuery>();
        inOrder(wanted.keySet()).forEach(group -> parts.put(group, wanted.get(group)));
        return parts;
    }

    private Set<UUID> inOrder(Set<UUID> wanted) {
        return map.stream().filter(wanted::contains).collect(Collectors.toCollection(LinkedHashSet::new));
    }

    /**
     * The node that asked does not want the snapshot any more. If the result was on its way, that node did not get it,
     * and nobody else knows its views.
     */
    void cancel(Scan scan) {
        if (scan.given != null) {
            scan.given.forEach((group, view) -> groups.send(group, end(List.of(view))));
            scan.given = null;
        }
        if (!scan.over) {
            over(scan);
            waiting.remove(scan);
            leaves(scan);
        }
    }

    /** Lets go at once of the groups that a round holds only for a scan that is over. */
    private void leaves(Scan scan) {
        scan.groups.stream().map(busy::get).filter(round -> round != null && round.scans.contains(scan)
                && !round.lanes.isEmpty()).findFirst().ifPresent(this::decide);
    }

    /** An answer that cannot be sent must not stop the round that it belongs to. */
    private void tell(Scan scan, SnapshotAcquireAnswer.Builder answer) {
        try {
            scan.asker.accept(answer.build());
        } catch (RuntimeException gone) {
            LOG.log(System.Logger.Level.WARNING, node + ": an answer about a snapshot could not be sent", gone);
        }
    }

    /** Learns a number. One that is too large is a fault of the other node and is not followed. */
    private void hear(long number) {
        if (number <= RoundMessages.LARGEST_NUMBER) {
            highest = Math.max(highest, number);
        }
    }

    private void alive(Scan scan) {
        if (!scan.over) {
            var alive = SnapshotAcquireAnswer.Alive.newBuilder();
            var failed = failedLast(scan);
            if (failed != null) {
                alive.setGroupId(HostRpcService.bytes(failed));
            }
            tell(scan, SnapshotAcquireAnswer.newBuilder().setAlive(alive));
            loop.after(ALIVE, () -> alive(scan));
        }
    }

    /** The group that keeps a scan waiting, or null. A scan that got into no round waits for one that is out of them. */
    private UUID failedLast(Scan scan) {
        return scan.failedLast != null ? scan.failedLast
                : scan.groups.stream().filter(group -> health.get(group).slow || hasNoRoom(health.get(group)))
                        .findFirst().orElse(null);
    }

    private boolean hasNoRoom(Health state) {
        return state.full && state.fullUntil - loop.nanoTime() > 0;
    }

    /**
     * Whether the group is full or was a moment ago. Two such groups say so at different times, and newer scans of one
     * would take its room each time before an older scan of both finds both with room. A group that has room is not
     * kept, so nobody waits for a group that he does not read.
     */
    private boolean wasFull(Health state) {
        return state.full && state.fullUntil + AnswerHold.LIMIT.toNanos() - loop.nanoTime() > 0;
    }

    private void giveUp(Scan scan) {
        if (scan.over) {
            return;
        }
        gaveUp++;
        waiting.remove(scan);
        var result = SnapshotAcquireAnswer.GaveUp.newBuilder();
        var failed = failedLast(scan);
        if (failed != null) {
            result.setGroupId(HostRpcService.bytes(failed));
        }
        finish(scan, SnapshotAcquireAnswer.newBuilder().setGaveUp(result));
        leaves(scan);
    }

    private void finish(Scan scan, SnapshotAcquireAnswer.Builder result) {
        over(scan);
        tell(scan, result);
    }

    private void over(Scan scan) {
        scan.over = true;
        scans--;
    }

    // Rounds

    private void planSoon() {
        if (!planned) {
            planned = true;
            loop.after(Duration.ZERO, () -> {
                planned = false;
                plan();
            });
        }
    }

    /**
     * Starts a round for each set of waiting scans that are connected through common groups, if none of their groups is
     * in a round. A scan that arrives later and needs one of these groups joins the set, so no newer round takes a
     * group that an older scan waits for.
     */
    private void plan() {
        var ready = new ArrayList<Scan>();
        // Groups that an older scan needs and that are not full just now. It waits for another one that is.
        var kept = new HashSet<UUID>();
        for (var scan : waiting.stream().sorted(OLDEST_FIRST).toList()) {
            if (canStart(scan)) {
                if (scan.groups.stream().noneMatch(kept::contains)) {
                    ready.add(scan);
                }
            } else if (!scan.over && scan.groups.stream().anyMatch(group -> hasNoRoom(health.get(group)))) {
                scan.groups.stream().filter(group -> wasFull(health.get(group))).forEach(kept::add);
            }
        }
        while (!ready.isEmpty()) {
            var together = new ArrayList<Scan>();
            var needed = new LinkedHashSet<UUID>();
            var next = List.of(ready.getFirst());
            while (!next.isEmpty()) {
                together.addAll(next);
                ready.removeAll(next);
                next.forEach(scan -> needed.addAll(scan.groups));
                next = ready.stream().filter(scan -> scan.groups.stream().anyMatch(needed::contains)).toList();
            }
            if (needed.stream().noneMatch(busy::containsKey) && !pauses(together, needed)) {
                begin(together, needed);
            }
        }
    }

    /** Whether all groups of a waiting scan are well. Starts what brings the others back. */
    private boolean canStart(Scan scan) {
        boolean well = true;
        for (var group : scan.groups) {
            var state = health.get(group);
            if (state.unreachable && loop.nanoTime() - state.unreachableUntil < 0) {
                waiting.remove(scan);
                unreachable++;
                finish(scan, SnapshotAcquireAnswer.newBuilder().setUnreachable(SnapshotAcquireAnswer.Unreachable
                        .newBuilder().setGroupId(HostRpcService.bytes(group))));
                return false;
            }
            well &= !hasNoRoom(state);
            if (state.slow) {
                well = false;
                if (state.probe == 0) {
                    probe(group);
                }
            }
        }
        return well;
    }

    /**
     * Whether new scans should wait for the pause after a hold. A round of scans that failed before does not wait here:
     * it asks its groups and so keeps its places.
     */
    private boolean pauses(List<Scan> together, Set<UUID> needed) {
        if (together.stream().anyMatch(scan -> scan.attempts > 0)) {
            return false;
        }
        long left = 0;
        for (var group : needed) {
            var state = health.get(group);
            state.pauses = state.pauses && state.freeAt - loop.nanoTime() > 0;
            if (state.pauses) {
                left = Math.max(left, state.freeAt - loop.nanoTime());
            }
        }
        if (left > 0) {
            loop.after(Duration.ofNanos(left), this::planSoon);
        }
        return left > 0;
    }

    private void begin(List<Scan> together, Set<UUID> needed) {
        var first = together.stream().min(OLDEST_FIRST).orElseThrow();
        var round = new Round(together, List.copyOf(inOrder(needed)), new RoundOrder(first.number, first.numberedBy, node, start));
        rounds++;
        together.forEach(waiting::remove);
        round.groups.forEach(group -> busy.put(group, round));
        round.groups.forEach(group -> giveBackPlace(group, round.order));
        if (together.stream().anyMatch(scan -> scan.attempts > 0)) {
            ask(round);
        } else {
            pin(round);
        }
    }

    /** Asks until every group is free and keeps the place of this round. */
    private void ask(Round round) {
        if (round.closed) {
            return;
        }
        if (round.scans.stream().anyMatch(scan -> scan.over)) {
            // The others may need fewer groups and may have another number.
            close(round);
            return;
        }
        long question = ++lastQuestion;
        round.question = question;
        round.standings.clear();
        for (var group : round.groups) {
            groups.send(group, SnapshotRoundRequest.newBuilder().setAsk(SnapshotRoundRequest.Ask.newBuilder()
                    .setQuestion(question).setOrder(RoundMessages.encode(round.order))));
        }
        loop.after(WAIT, () -> {
            if (round.question == question && !round.closed) {
                // A question needs no commit, so these groups cannot be reached.
                round.groups.stream().filter(group -> !round.standings.containsKey(group)).forEach(this::isUnreachable);
                close(round);
            }
        });
    }

    private void stands(UUID group, SnapshotRoundAnswer.Standing standing) {
        var round = busy.get(group);
        if (round == null || round.question != standing.getQuestion()) {
            return;
        }
        round.standings.put(group, standing.getWait().getNanos());
        if (standing.getWait().getFull()) {
            isFull(group, round.scans, standing.getWait().getNanos());
        } else {
            health.get(group).full = false;
        }
        meets(round, group, standing.getWait());
        if (round.standings.size() < round.groups.size()) {
            return;
        }
        round.question = 0;
        long wait = round.standings.values().stream().mapToLong(Long::longValue).max().orElseThrow();
        if (round.scans.stream().allMatch(scan -> scan.elsewhere != null || scan.over)
                || round.groups.stream().anyMatch(any -> health.get(any).full)) {
            close(round);
        } else if (wait > 0) {
            loop.after(Duration.ofNanos(Math.min(wait, ASK_AT_LEAST.toNanos())), () -> ask(round));
        } else {
            pin(round);
        }
    }

    /** Keeps a group without room out of the rounds for a while. Scans that do not read it go on without it. */
    private void isFull(UUID group, List<Scan> without, long nanos) {
        var state = health.get(group);
        state.full = true;
        state.fullUntil = loop.nanoTime() + nanos;
        without.stream().filter(scan -> scan.groups.contains(group)).forEach(scan -> scan.failedLast = group);
        loop.after(Duration.ofNanos(nanos), this::planSoon);
    }

    /** Learns from a group that is kept for another round. */
    private void meets(Round round, UUID group, SnapshotRoundAnswer.Wait wait) {
        hear(wait.getHighestNumber());
        if (!wait.hasKeptFor()) {
            return;
        }
        String other = wait.getKeptFor().getCoordinator();
        if (!other.equals(node) && rank(other) < rank(node)) {
            // One coordinator is enough, and both agree which one: the one that leads the earlier group.
            round.scans.stream().filter(scan -> scan.maySendOn && scan.groups.contains(group))
                    .forEach(scan -> scan.elsewhere = other);
        }
    }

    private int rank(String coordinator) {
        for (int at = 0; at < map.size(); at++) {
            if (coordinator.equals(groups.leader(map.get(at)))) {
                return at;
            }
        }
        return map.size();
    }

    private void pin(Round round) {
        attempts++;
        for (var scan : round.scans) {
            scan.attempts++;
            mostAttempts = Math.max(mostAttempts, scan.attempts);
        }
        for (var group : round.groups) {
            var lane = new Lane(group, attemptIds.get());
            round.lanes.put(group, lane);
        }
        for (var lane : round.lanes.values()) {
            groups.send(lane.group, SnapshotRoundRequest.newBuilder().setPin(SnapshotRoundRequest.Pin.newBuilder()
                    .setAttempt(lane.attempt).setOrder(RoundMessages.encode(round.order))));
        }
        var lanes = List.copyOf(round.lanes.values());
        loop.after(WAIT, () -> {
            // Not one that was canceled before its answer: its round can be over.
            var late = lanes.stream().filter(lane -> lane.pinned == null && !lane.letGo).toList();
            // All of them first, because the failure of one can let the others go.
            late.forEach(lane -> {
                lane.late = true;
                isSlow(lane.group);
            });
            late.stream().filter(lane -> lane.pinned == null).forEach(lane -> failed(round, lane));
        });
    }

    private Lane lane(UUID group, ByteString attempt) {
        var round = busy.get(group);
        var lane = round == null ? null : round.lanes.get(group);
        return lane != null && lane.attempt.equals(attempt) ? lane : null;
    }

    private void failed(Round round, Lane lane) {
        lane.pinned = false;
        for (var scan : round.scans) {
            if (scan.groups.contains(lane.group)) {
                scan.failedLast = lane.group;
            }
        }
        decide(round);
    }

    /**
     * Lets go of every group whose scans are all decided. This is the rule that the correctness of a snapshot rests on:
     * no group of a scan is released before all of its pins are known.
     */
    private void decide(Round round) {
        for (var scan : round.scans) {
            if (!round.pinned.containsKey(scan)) {
                var pins = scan.groups.stream().map(group -> round.lanes.get(group).pinned).toList();
                if (scan.over || pins.contains(Boolean.FALSE)) {
                    round.pinned.put(scan, false);
                } else if (!pins.contains(null)) {
                    round.pinned.put(scan, true);
                }
            }
        }
        for (var lane : round.lanes.values()) {
            var readers = round.scans.stream().filter(scan -> scan.groups.contains(lane.group)).toList();
            if (!lane.letGo && readers.stream().allMatch(round.pinned::containsKey)) {
                lane.letGo = true;
                lane.released = readers.stream().anyMatch(round.pinned::get);
                if (lane.released) {
                    var release = SnapshotRoundRequest.Release.newBuilder().setAttempt(lane.attempt);
                    // The oldest first, because the group may not have room for all.
                    readers.stream().filter(round.pinned::get).sorted(OLDEST_FIRST).forEach(scan -> {
                        var view = attemptIds.get();
                        lane.views.put(scan, view);
                        release.addViews(RoundMessages.encode(view, scan.parts.get(lane.group)));
                    });
                    groups.send(lane.group, SnapshotRoundRequest.newBuilder().setRelease(release));
                } else {
                    groups.send(lane.group, cancel(lane.attempt));
                }
                loop.after(CONFIRM, () -> {
                    if (lane.confirmed == null) {
                        // A view that it confirms later is for nobody.
                        if (lane.released) {
                            groups.send(lane.group, cancel(lane.attempt));
                            groups.send(lane.group, end(lane.views.values()));
                        }
                        isSlow(lane.group);
                        confirmed(round, lane, false);
                    }
                });
            }
        }
        // Last, because this can end the round.
        for (var lane : List.copyOf(round.lanes.values())) {
            if (lane.late && lane.letGo) {
                confirmed(round, lane, false);
            }
        }
    }

    private static SnapshotRoundRequest.Builder cancel(ByteString attempt) {
        return SnapshotRoundRequest.newBuilder().setCancel(SnapshotRoundRequest.Cancel.newBuilder().setAttempt(attempt));
    }

    private static SnapshotRoundRequest.Builder end(java.util.Collection<ByteString> views) {
        return SnapshotRoundRequest.newBuilder()
                .setEndViews(SnapshotRoundRequest.EndViews.newBuilder().addAllIds(views));
    }

    private void confirmed(Round round, Lane lane, boolean confirmed) {
        if (lane.confirmed != null) {
            return;
        }
        lane.confirmed = confirmed;
        if (lane.released && !confirmed) {
            round.scans.stream().filter(scan -> scan.groups.contains(lane.group))
                    .forEach(scan -> scan.failedLast = lane.group);
        }
        for (var scan : round.scans) {
            if (!scan.over && Boolean.TRUE.equals(round.pinned.get(scan)) && scan.groups.stream()
                    .allMatch(group -> Boolean.TRUE.equals(round.lanes.get(group).confirmed)
                            && round.lanes.get(group).tokens.containsKey(scan))) {
                taken++;
                scan.given = new LinkedHashMap<>();
                scan.groups.forEach(group -> scan.given.put(group, round.lanes.get(group).views.get(scan)));
                finish(scan, SnapshotAcquireAnswer.newBuilder().setTaken(parts(round, scan)));
                round.served.add(scan);
            }
        }
        if (round.lanes.values().stream().allMatch(any -> any.confirmed != null)) {
            for (var any : round.lanes.values()) {
                var unused = any.tokens.keySet().stream().filter(scan -> !round.served.contains(scan))
                        .map(any.views::get).toList();
                if (any.confirmed && !unused.isEmpty()) {
                    groups.send(any.group, end(unused));
                }
            }
            close(round);
        }
    }

    private SnapshotAcquireAnswer.Taken.Builder parts(Round round, Scan scan) {
        var result = SnapshotAcquireAnswer.Taken.newBuilder();
        for (var group : map) {
            if (scan.groups.contains(group)) {
                result.addParts(SnapshotAcquireAnswer.Part.newBuilder().setGroupId(HostRpcService.bytes(group))
                        .setNode(round.lanes.get(group).node).setToken(round.lanes.get(group).tokens.get(scan)));
            }
        }
        return result;
    }

    /** The round is over. Its scans that have no snapshot wait again, and places that nobody needs are given back. */
    private void close(Round round) {
        round.closed = true;
        round.question = 0;
        round.groups.forEach(busy::remove);
        for (var scan : round.scans) {
            if (scan.over) {
                continue;
            }
            if (scan.elsewhere != null) {
                sentOn++;
                finish(scan, SnapshotAcquireAnswer.newBuilder().setElsewhere(SnapshotAcquireAnswer.Elsewhere.newBuilder()
                        .setNode(scan.elsewhere)));
            } else {
                waiting.add(scan);
            }
        }
        round.groups.forEach(group -> places.put(group, round.order));
        plan();
        round.groups.forEach(group -> giveBackPlace(group, null));
    }

    /**
     * Gives back what a round that is over may keep in a group, unless {@code next} has the same order and goes on with
     * it. A round with another order does this before its first message. Otherwise the group would tell it to wait for
     * the old place, and when that wait outlives its oldest scan, the round after it meets the same.
     */
    private void giveBackPlace(UUID group, RoundOrder next) {
        var order = places.remove(group);
        if (order != null && !order.equals(next)) {
            groups.send(group, SnapshotRoundRequest.newBuilder().setGiveBack(SnapshotRoundRequest.GiveBack.newBuilder()
                    .setOrder(RoundMessages.encode(order))));
        }
    }

    // Groups that are slow or cannot be reached

    /** Keeps a group out of the rounds until it answered three probes in a row in time. */
    private void isSlow(UUID group) {
        var state = health.get(group);
        if (!state.slow) {
            LOG.log(System.Logger.Level.INFO, node + ": group " + group + " takes no part in snapshots of several groups until it"
                    + " answers in time again");
        }
        state.slow = true;
        state.good = 0;
    }

    private void isUnreachable(UUID group) {
        isSlow(group);
        var state = health.get(group);
        state.probe = 0;
        state.unreachable = true;
        state.unreachableUntil = loop.nanoTime() + UNREACHABLE.toNanos();
        groups.unreachable(group);
        planSoon();
    }

    private void probe(UUID group) {
        var state = health.get(group);
        long probe = ++lastQuestion;
        state.probe = probe;
        state.received = false;
        state.unreachable = false;
        state.sentAt = loop.nanoTime();
        groups.send(group, SnapshotRoundRequest.newBuilder().setProbe(SnapshotRoundRequest.Probe.newBuilder()
                .setProbe(probe)));
        loop.after(WAIT, () -> {
            if (state.probe == probe && !state.received) {
                isUnreachable(group);
            }
        });
        // A leader can vanish after the receipt without the end of its connection. The next probe finds that out.
        loop.after(PROBE_DONE, () -> {
            if (state.probe == probe) {
                state.good = 0;
                probeIfNeeded(group);
            }
        });
    }

    private void probed(UUID group, SnapshotRoundAnswer.ProbeDone done) {
        var state = health.get(group);
        if (state.probe != done.getProbe()) {
            return;
        }
        boolean good = done.getCommitted() && loop.nanoTime() - state.sentAt <= GOOD.toNanos();
        state.good = good ? state.good + 1 : 0;
        if (state.good == GOOD_PROBES) {
            state.probe = 0;
            state.slow = false;
            LOG.log(System.Logger.Level.INFO, node + ": group " + group + " takes part in snapshots again");
            planSoon();
        } else if (done.getCommitted()) {
            probeIfNeeded(group);
        } else {
            probeLater(group);
        }
    }

    private void probeLater(UUID group) {
        long probe = ++lastQuestion;
        health.get(group).probe = probe;
        loop.after(PROBE_AGAIN, () -> {
            if (health.get(group).probe == probe) {
                probeIfNeeded(group);
            }
        });
    }

    private void probeIfNeeded(UUID group) {
        if (waiting.stream().anyMatch(scan -> scan.groups.contains(group))) {
            probe(group);
        } else {
            health.get(group).probe = 0;
        }
    }

    // Answers

    /** {@code from} is the node that sent it. Another one can lead the group by now, but the view is there. */
    void answer(UUID group, String from, SnapshotRoundAnswer answer) {
        switch (answer.getAnswerCase()) {
            case PINNED -> {
                hear(answer.getPinned().getHighestNumber());
                health.get(group).full = false;
                var lane = lane(group, answer.getPinned().getAttempt());
                if (lane != null && lane.pinned == null) {
                    lane.pinned = true;
                    lane.node = from;
                    decide(busy.get(group));
                }
            }
            case REFUSED -> {
                var lane = lane(group, answer.getRefused().getAttempt());
                hear(answer.getRefused().getWait().getHighestNumber());
                if (lane != null && lane.pinned == null) {
                    if (answer.getRefused().getWait().getFull()) {
                        isFull(group, busy.get(group).scans, answer.getRefused().getWait().getNanos());
                    }
                    meets(busy.get(group), group, answer.getRefused().getWait());
                    failed(busy.get(group), lane);
                }
            }
            case FAILED -> {
                var lane = lane(group, answer.getFailed().getAttempt());
                if (lane != null && lane.pinned == null) {
                    isSlow(group);
                    failed(busy.get(group), lane);
                }
            }
            case ENDED -> {
                var ended = answer.getEnded();
                var state = health.get(group);
                state.pauses = ended.getPauseNanos() > 0;
                state.freeAt = loop.nanoTime() + ended.getPauseNanos();
                var lane = lane(group, ended.getAttempt());
                if (lane != null && lane.letGo && lane.confirmed == null) {
                    // One token for each view, or the answer is not one to this release.
                    boolean complete = ended.getTokensCount() == lane.views.size();
                    int next = 0;
                    for (var scan : complete ? lane.views.keySet() : Set.<Scan>of()) {
                        var token = ended.getTokens(next++);
                        if (!token.isEmpty()) {
                            lane.tokens.put(scan, token);
                        } else {
                            // The group confirmed, but it has no room for the view of this scan.
                            isFull(group, List.of(scan), AnswerHold.LIMIT.toNanos());
                        }
                    }
                    confirmed(busy.get(group), lane, lane.released && ended.getConfirmed() && complete);
                }
            }
            case STANDING -> stands(group, answer.getStanding());
            case PROBE_RECEIVED -> {
                var state = health.get(group);
                state.received |= state.probe == answer.getProbeReceived().getProbe();
            }
            case PROBE_DONE -> probed(group, answer.getProbeDone());
            case ANSWER_NOT_SET -> throw new IllegalArgumentException("An answer to a round without content");
        }
    }

    /**
     * The connection to the leader of a group ended, and with it everything that this coordinator has begun there.
     * {@code reached} says that the node answered, usually because it does not lead the group any more.
     */
    void lost(UUID group, boolean reached) {
        var state = health.get(group);
        if (state.probe != 0) {
            if (reached || state.received) {
                state.good = 0;
                probeLater(group);
            } else {
                isUnreachable(group);
            }
        }
        var round = busy.get(group);
        if (round == null) {
            return;
        }
        if (round.question != 0) {
            if (!round.standings.containsKey(group)) {
                if (reached) {
                    isSlow(group);
                } else {
                    isUnreachable(group);
                }
                close(round);
            }
            return;
        }
        var lane = round.lanes.get(group);
        if (lane == null) {
            return;
        }
        if (!lane.letGo) {
            // A pin that was known is gone too.
            isSlow(group);
            failed(round, lane);
        }
        if (lane.letGo && lane.confirmed == null) {
            isSlow(group);
            if (lane.released) {
                // The group may have opened the views, and only its answer is lost. The cancellation comes first, because
                // the release can also still be under way there. Not to the leader that this node believes in now: after
                // a connection that broke it can be another one, although the views are still there.
                groups.sendLast(group, lane.node, List.of(cancel(lane.attempt), end(lane.views.values())));
            }
            confirmed(round, lane, false);
        }
    }
}
