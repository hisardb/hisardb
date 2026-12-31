package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotAcquireAnswer;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * A cluster in virtual time for the coordinators of snapshots (ADR 0013 decision 4): the real {@link SnapshotRouter},
 * {@link SnapshotCoordinator}, {@link RoundSession} and {@link AnswerHold}, with a network and commits whose times come
 * from a seed. It checks every snapshot that is taken: there must be a moment at which all of its groups held.
 */
final class SnapshotSimulation {
    private static final ScanQuery WHOLE = new ScanQuery(null, null, 10);
    private int queries;

    private record Event(double at, long order, Runnable run) {}

    final Random random;
    final Node[] nodes;
    final Group[] groups;
    final List<UUID> map = new ArrayList<>();
    final List<Asked> asked = new ArrayList<>();
    /** The part by which times vary in both directions. */
    double jitter = 0.3;
    double oneWay = 5;
    /** The share of messages between two nodes that take up to 400 ms more, longer than any hold. */
    double late;
    /** Snapshots that are wrong. A future would swallow the error of a check. */
    final List<String> wrong = new ArrayList<>();
    /** What a coordinator believes about who coordinates: null for the truth. */
    java.util.function.IntFunction<List<Integer>> coordinators;
    /** Node and group between which no message passes. */
    final Set<List<Integer>> cutGroups = new HashSet<>();
    /** Pairs of nodes between which no scan is handed over. */
    final Set<List<Integer>> cutNodes = new HashSet<>();
    private final PriorityQueue<Event> queue =
            new PriorityQueue<>(Comparator.comparingDouble(Event::at).thenComparingLong(Event::order));
    private double now;
    private long events;
    private long ids;

    /** One scan and what became of it. */
    static final class Asked {
        /** Another one for each scan, to tell their views apart. */
        int limit;
        final double at;
        final int node;
        final Set<UUID> groups;
        double taken = -1;
        Throwable failure;

        Asked(double at, int node, Set<UUID> groups) {
            this.at = at;
            this.node = node;
            this.groups = groups;
        }

        double took() {
            return taken - at;
        }
    }

    SnapshotSimulation(int nodeCount, int groupCount, long seed) {
        random = new Random(seed);
        nodes = new Node[nodeCount];
        groups = new Group[groupCount];
        for (int g = 0; g < groupCount; g++) {
            map.add(new UUID(7, g));
            groups[g] = new Group(g, g % nodeCount);
        }
        for (int n = 0; n < nodeCount; n++) {
            nodes[n] = new Node(n);
        }
    }

    double now() {
        return now;
    }

    void at(double delay, Runnable run) {
        queue.add(new Event(now + Math.max(0, delay), events++, run));
    }

    double vary(double time) {
        return time * (1 - jitter + 2 * jitter * random.nextDouble());
    }

    void run(double until) {
        while (!queue.isEmpty() && queue.peek().at <= until) {
            var event = queue.remove();
            now = event.at;
            event.run.run();
        }
        now = until;
    }

    /** A scan that starts {@code delay} from now. */
    Asked scan(double delay, int node, Set<UUID> wanted) {
        var scan = new Asked(now + delay, node, wanted);
        asked.add(scan);
        scan.limit = 1 + queries++ % ScanQuery.MAX_ROWS;
        var longest = SnapshotRouter.LONGEST;
        var query = new ScanQuery(null, null, scan.limit);
        at(delay, () -> nodes[node].router.acquire(wanted, WholeScan.of(query), longest).whenComplete((parts, failure) -> {
            scan.taken = failure == null ? now : -1;
            scan.failure = failure;
            if (failure == null) {
                try {
                    check(scan, parts);
                } catch (AssertionError found) {
                    wrong.add(found.getMessage());
                }
            }
        }));
        return scan;
    }

    Map<UUID, ScanQuery> whole(int from, int count) {
        return range(from, count).stream().collect(java.util.stream.Collectors.toMap(group -> group, group -> WHOLE));
    }

    Set<UUID> range(int from, int count) {
        return Set.copyOf(map.subList(from, from + count));
    }

    /** All groups held at the moment of the last pin, and that moment lies after the start of the scan. */
    private void check(Asked scan, List<SnapshotRouter.Part> parts) {
        var found = new HashSet<UUID>();
        double lastPin = 0;
        double firstEnd = Double.MAX_VALUE;
        for (var part : parts) {
            found.add(part.group());
            var group = groups[map.indexOf(part.group())];
            var view = group.views.get(part.token());
            var pin = view == null || view.ended ? null : view.pin;
            if (pin != null && view.limit != scan.limit) {
                throw new AssertionError("A scan got the view of another query: " + part);
            }
            if (pin != null && view.got) {
                throw new AssertionError("Two scans have the same view: " + part);
            }
            if (pin != null) {
                view.got = true;
            }
            if (pin == null || !part.node().equals(name(group.leader)) && group.changes == 0) {
                throw new AssertionError("A part names a view that does not exist: " + part);
            }
            if (!pin.confirmed) {
                throw new AssertionError("No proof that the hold and the term of a part lasted: " + part);
            }
            if (pin.at < scan.at) {
                throw new AssertionError("The snapshot is older than its scan");
            }
            lastPin = Math.max(lastPin, pin.at);
            firstEnd = Math.min(firstEnd, pin.ended);
        }
        if (!found.equals(scan.groups)) {
            throw new AssertionError("The snapshot has other groups than its scan");
        }
        if (lastPin > firstEnd) {
            throw new AssertionError("No moment at which all groups held: last pin " + lastPin + ", first end " + firstEnd
                    + ": " + parts.stream().map(part -> {
                        var pin = groups[map.indexOf(part.group())].views.get(part.token()).pin;
                        return part.group() + " on " + part.node() + " " + pin.at + "-" + pin.ended;
                    }).toList());
        }
    }

    /** Snapshots that only views without a scan keep and that nobody gave back. They stay until the lease ends. */
    long orphans() {
        return java.util.Arrays.stream(groups).mapToLong(group -> group.pins.values().stream()
                .filter(pin -> pin.confirmed && !pin.settled).count() + group.views.values().stream()
                        .filter(view -> !view.got && !view.ended && !view.gone).map(view -> view.pin).distinct().count()).sum();
    }

    static String name(int node) {
        return "n" + node;
    }

    private static final class Pin {
        final double at;
        double ended = Double.MAX_VALUE;
        /** The release came in time and its marker committed in the term of the pin. */
        boolean confirmed;
        /** Given back, or replaced by the views of its scans. */
        boolean settled;

        Pin(double at) {
            this.at = at;
        }
    }

    /** The view of one scan. Its ID is its token here. */
    private static final class View {
        final Pin pin;
        final int limit;
        boolean got;
        boolean ended;
        /** With the leadership of the node that had it. */
        boolean gone;

        View(Pin pin, int limit) {
            this.pin = pin;
            this.limit = limit;
        }
    }

    /** The leader of one group, with the real hold. The registry and the log are only their times. */
    final class Group implements RoundGroup {
        final int number;
        int leader;
        int changes;
        double commit = 12;
        /** Nothing commits until then. */
        double frozenUntil;
        final Map<ByteString, Pin> pins = new HashMap<>();
        final Map<ByteString, View> views = new HashMap<>();
        /** Attempts between their request and their pin, with the time of the request. */
        private final Map<ByteString, Double> reserved = new HashMap<>();
        private final Set<ByteString> over = new HashSet<>();
        private ByteString holding;
        private AnswerHold hold = hold();
        double heldFor;
        private long index;
        /** No view fits in. */
        boolean full;
        /** At most so many views, each for {@code lease} milliseconds because no client closes one. */
        int maxViews = Integer.MAX_VALUE;
        double lease = 30_000;
        private final java.util.ArrayDeque<Double> leases = new java.util.ArrayDeque<>();

        Group(int number, int leader) {
            this.number = number;
            this.leader = leader;
        }

        private AnswerHold hold() {
            return new AnswerHold(() -> (long) (now * 1e6), new HeldBytes(1 << 20),
                    begun -> at(AnswerHold.LIMIT.toMillis(), begun::expire));
        }

        /** The hold of an attempt ended now, unless it had ended before. */
        private void ends(ByteString attempt) {
            var pin = attempt == null ? null : pins.get(attempt);
            if (pin != null && pin.ended == Double.MAX_VALUE) {
                pin.ended = now;
                heldFor += now - pin.at;
            }
        }

        AnswerHold.Counters counters() {
            return hold.counters();
        }

        /** Another node leads: the old leader ends its hold, and the new one has none. */
        void moves(int next) {
            takesOver(next);
            for (var node : nodes) {
                node.closed(number, true);
            }
        }

        /** The connections of all coordinators to the group end, and its leader stays. */
        void breaks() {
            for (var node : nodes) {
                node.closed(number, false);
            }
        }

        /** The machine of the leader is gone, but its connections do not end. The next leader is well. */
        void vanishes(int next) {
            for (var node : nodes) {
                node.hangs(number);
            }
            frozenUntil = 0;
            takesOver(next);
        }

        private void takesOver(int next) {
            changes++;
            if (holding != null) {
                hold.release(holding, false);
                ends(holding);
            }
            reserved.clear();
            pins.values().forEach(pin -> pin.ended = Math.min(pin.ended, now));
            // As the server does when a leader changes. A scan can still get such a view, whose next page fails then.
            views.values().forEach(view -> view.gone = true);
            pins.values().forEach(pin -> pin.settled = true);
            hold = hold();
            holding = null;
            leader = next;
        }

        private double commit() {
            return Math.max(frozenUntil - now, 0) + vary(commit);
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundPin> pinRound(ByteString attempt, RoundOrder order) {
            if (over.contains(attempt)) {
                return CompletableFuture.failedFuture(new RatisPointNode.ScanRestartRequired("over"));
            }
            if (full) {
                return CompletableFuture.failedFuture(new ScanRegistry.CapacityExhausted());
            }
            reserved.put(attempt, now);
            hold.ask(order);
            var result = new CompletableFuture<RatisPointNode.RoundPin>();
            int term = changes;
            at(commit(), () -> {
                if (term != changes) {
                    result.completeExceptionally(new RatisPointNode.UnavailableException("lost the leadership"));
                    return;
                }
                var received = reserved.remove(attempt);
                boolean pinned = received != null
                        && hold.begin(attempt, order, (long) (received * 1e6), ++index);
                if (pinned) {
                    holding = attempt;
                    pins.put(attempt, new Pin(now));
                    at(AnswerHold.LIMIT.toMillis(), () -> ends(attempt));
                }
                result.complete(new RatisPointNode.RoundPin(pinned, hold.standing(order)));
            });
            return result;
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundEnd> releaseRound(ByteString attempt) {
            if (!hold.release(attempt, true)) {
                cancelRound(attempt);
                return CompletableFuture.failedFuture(new RatisPointNode.ScanRestartRequired("too late"));
            }
            ends(attempt);
            var result = new CompletableFuture<RatisPointNode.RoundEnd>();
            int term = changes;
            at(commit(), () -> {
                if (term != changes || over.contains(attempt)) {
                    result.completeExceptionally(new RatisPointNode.ScanRestartRequired("the term changed"));
                } else {
                    pins.get(attempt).confirmed = true;
                    result.complete(new RatisPointNode.RoundEnd(null, hold.pauseNanos()));
                }
            });
            return result;
        }

        @Override
        public long cancelRound(ByteString attempt) {
            over.add(attempt);
            if (pins.containsKey(attempt)) {
                pins.get(attempt).settled = true;
            }
            reserved.remove(attempt);
            if (hold.release(attempt, false)) {
                ends(attempt);
            }
            return hold.pauseNanos();
        }

        @Override
        public AnswerHold.Standing askRound(RoundOrder order) {
            return hold.ask(order);
        }

        @Override
        public void giveBackRound(RoundOrder order) {
            hold.giveBack(order);
        }

        @Override
        public CompletableFuture<Void> probeRound() {
            var result = new CompletableFuture<Void>();
            at(commit(), () -> result.complete(null));
            return result;
        }

        @Override
        public List<ByteString> openViews(ByteString attempt, List<ScanRegistry.Part> parts) throws IOException {
            var pin = pins.get(attempt);
            if (pin == null || !pin.confirmed || over.contains(attempt)) {
                throw new RatisPointNode.ScanRestartRequired("The view of the round has ended");
            }
            pin.settled = true;
            over.add(attempt);
            var tokens = new ArrayList<ByteString>();
            for (var part : parts) {
                if (hasRoom()) {
                    views.put(part.id(), new View(pin, part.query().limit()));
                    leases.add(now + lease);
                    tokens.add(part.id());
                } else {
                    tokens.add(ByteString.EMPTY);
                }
            }
            return tokens;
        }

        @Override
        public void endViews(List<ByteString> ids) {
            ids.stream().map(views::get).filter(view -> view != null).forEach(view -> {
                if (view.got) {
                    wrong.add("A view ended that its scan had just got");
                }
                view.ended = true;
            });
        }

        @Override
        public boolean hasRoom() {
            while (!leases.isEmpty() && leases.peek() <= now) {
                leases.remove();
            }
            return !full && leases.size() < maxViews;
        }

        @Override
        public boolean servesRounds() {
            return true;
        }

        @Override
        public String knownLeader() {
            return name(leader);
        }

        /** Whether no hold runs. */
        boolean free() {
            return !hold.holds();
        }
    }

    /** A node with a coordinator and a router, and its ordered ways to the groups. */
    final class Node implements SnapshotCoordinator.Loop, SnapshotCoordinator.Groups, SnapshotRouter.Coordinators {
        final int number;
        boolean dead;
        /** The timers of an earlier start do nothing. */
        private int starts;
        SnapshotCoordinator coordinator;
        SnapshotRouter router;
        /** The process stops for this long after it has sent the first pin of its first round. */
        double stopsInPins;
        private int pinsSent;
        private double stoppedUntil;
        private final Map<Integer, Stream> streams = new HashMap<>();
        private final Map<Integer, List<Consumer<Boolean>>> calls = new HashMap<>();

        /** Messages of one stream stay in order, whatever their times are. */
        private final class Stream implements RoundSession.Out {
            final int group;
            final int leader;
            final RoundSession session;
            double sent;
            double answered;
            boolean over;
            /** Nothing passes, and nobody is told. */
            boolean hangs;

            Stream(int group) {
                this.group = group;
                this.leader = groups[group].leader;
                this.session = new RoundSession(groups[group], this, Runnable::run);
            }

            @Override
            public void answer(SnapshotRoundAnswer answer) {
                if (hangs) {
                    return;
                }
                answered = Math.max(Math.max(answered, now + way(leader)), stoppedUntil);
                at(answered - now, () -> {
                    if (!over && !dead && !cutGroups.contains(List.of(number, group))) {
                        coordinator.answer(map.get(group), name(leader), answer);
                    }
                });
            }

            @Override
            public void notServing(String leader) {
                throw new AssertionError("The simulation ends the streams of a former leader itself");
            }
        }

        Node(int number) {
            this.number = number;
            startsAgain();
        }

        /** The node loses its scans and rounds. Everybody notices when the connections end. */
        void startsAgain() {
            if (starts++ > 0) {
                dies();
                dead = false;
            }
            coordinator = new SnapshotCoordinator(name(number), 100L * starts + number, map, this, this, () -> ByteString.copyFrom(
                    ByteBuffer.allocate(16).putLong(0).putLong(++ids).array()));
            router = new SnapshotRouter(map, this, this);
        }

        double way(int other) {
            return other == number ? vary(0.1) : vary(oneWay) + (random.nextDouble() < late ? 400 * random.nextDouble() : 0);
        }

        /** The moment at which what the node does now happens: the present, or the end of its stop. */
        private double moment() {
            return Math.max(now, stoppedUntil);
        }

        @Override
        public long nanoTime() {
            return (long) (moment() * 1e6);
        }

        @Override
        public void after(Duration delay, Runnable event) {
            int start = starts;
            at(moment() - now + delay.toNanos() / 1e6, () -> {
                if (!dead && start == starts) {
                    event.run();
                }
            });
        }

        void hangs(int group) {
            var stream = streams.get(group);
            if (stream != null) {
                stream.hangs = true;
                stream.session.end();
            }
        }

        /** The way to a group ends. */
        void closed(int group, boolean reached) {
            var stream = streams.remove(group);
            if (stream != null) {
                stream.over = true;
                stream.session.end();
                at(way(stream.leader), () -> {
                    if (!dead) {
                        coordinator.lost(map.get(group), reached);
                    }
                });
            }
        }

        void dies() {
            dead = true;
            for (int g = 0; g < groups.length; g++) {
                var stream = streams.remove(g);
                if (stream != null) {
                    stream.over = true;
                    at(way(stream.leader), stream.session::end);
                }
            }
            calls.values().forEach(open -> open.forEach(lost -> at(vary(oneWay), () -> lost.accept(false))));
            calls.clear();
        }

        @Override
        public void send(UUID id, SnapshotRoundRequest.Builder message) {
            int group = map.indexOf(id);
            var old = streams.get(group);
            if (old != null && old.leader != groups[group].leader) {
                // As SnapshotPeers does when it hears of another leader: this message is lost.
                streams.remove(group);
                old.over = true;
                at(0, () -> coordinator.lost(id, true));
                return;
            }
            var stream = streams.computeIfAbsent(group, Stream::new);
            if (message.hasPin() && ++pinsSent == 2) {
                stoppedUntil = now + stopsInPins;
            }
            stream.sent = Math.max(stream.sent, moment() + way(stream.leader));
            var built = message.build();
            at(stream.sent - now, () -> {
                if (!stream.over && !stream.hangs && !cutGroups.contains(List.of(number, group))) {
                    stream.session.take(built);
                }
            });
        }

        @Override
        public void sendLast(UUID id, String node, List<SnapshotRoundRequest.Builder> messages) {
            int group = map.indexOf(id);
            var built = messages.stream().map(SnapshotRoundRequest.Builder::build).toList();
            at(moment() - now + way(groups[group].leader), () -> {
                if (name(groups[group].leader).equals(node) && !cutGroups.contains(List.of(number, group))) {
                    for (var message : built) {
                        if (message.hasCancel()) {
                            groups[group].cancelRound(message.getCancel().getAttempt());
                        } else {
                            groups[group].endViews(message.getEndViews().getIdsList());
                        }
                    }
                }
            });
        }

        @Override
        public String leader(UUID group) {
            int at = map.indexOf(group);
            if (coordinators != null) {
                var order = coordinators.apply(number);
                return name(order.get(Math.min(at, order.size() - 1)));
            }
            return name(groups[at].leader);
        }

        @Override
        public void unreachable(UUID group) {
            closed(map.indexOf(group), false);
        }

        @Override
        public void silent(String node) {}

        @Override
        public void giveBack(List<SnapshotRouter.Part> parts) {
            parts.forEach(part -> send(part.group(), SnapshotRoundRequest.newBuilder().setEndViews(
                    SnapshotRoundRequest.EndViews.newBuilder().addIds(part.token()))));
        }

        @Override
        public Runnable ask(String target, SnapshotAcquireRequest.Builder request,
                Consumer<SnapshotAcquireAnswer> toAnswers, Consumer<Boolean> toLost) {
            int start = starts;
            Consumer<SnapshotAcquireAnswer> answers = answer -> {
                if (start == starts) {
                    toAnswers.accept(answer);
                }
            };
            Consumer<Boolean> lost = reached -> {
                if (start == starts) {
                    toLost.accept(reached);
                }
            };
            var other = nodes[Integer.parseInt(target.substring(1))];
            var scan = new SnapshotCoordinator.Scan[1];
            var canceled = new boolean[1];
            var asked = new SnapshotCoordinator[1];
            var sent = new double[1];
            if (cutNodes.contains(List.of(number, other.number))) {
                return () -> {};
            }
            other.calls.computeIfAbsent(number, any -> new ArrayList<>()).add(lost);
            at(way(other.number), () -> {
                if (other.dead) {
                    at(way(other.number), () -> lost.accept(false));
                } else if (!canceled[0]) {
                    var wanted = new HashMap<UUID, ScanQuery>();
                    request.getGroupsList().forEach(id -> wanted.put(SnapshotRouter.uuid(id),
                            new ScanQuery(null, null, request.getLimit())));
                    asked[0] = other.coordinator;
                    scan[0] = asked[0].arrives(wanted, request.getNumber(), request.getNumberedBy(),
                            Duration.ofNanos(request.getWaitNanos()), request.getSentOn(), answer -> {
                                sent[0] = Math.max(sent[0], now + way(other.number));
                                at(sent[0] - now, () -> answers.accept(answer));
                            });
                }
            });
            return () -> {
                canceled[0] = true;
                at(way(other.number), () -> {
                    if (scan[0] != null && !other.dead) {
                        asked[0].cancel(scan[0]);
                    }
                });
            };
        }
    }
}
