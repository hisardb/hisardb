package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Real connections between three nodes whose groups are slow, change their leader and have no room, all at random.
 * Afterwards no coordinator has work left, and every view was given to a scan or has ended.
 */
class SnapshotPeersStormTest {
    private static final int NODES = 3;
    private static final int GROUPS = 6;

    /** The group of each view that is open. Those of a leader end with its leadership. */
    private final Map<ByteString, Integer> views = new ConcurrentHashMap<>();
    private final AtomicReference<String>[] leaders = leaders();
    private final long seed = Long.getLong("hisardb.test.seed", new Random().nextLong());
    private final Random random = new Random(seed);
    /** The views that a message has ended, whether or not they were open. */
    private final Set<ByteString> ended = ConcurrentHashMap.newKeySet();
    private volatile boolean calm;

    @SuppressWarnings("unchecked")
    private static AtomicReference<String>[] leaders() {
        return new AtomicReference[GROUPS];
    }

    @Test
    @Timeout(180)
    void nothingIsLeftAfterAStorm() throws Exception {
        System.out.println("SEED " + seed);
        var names = List.of("n0", "n1", "n2");
        var ranges = new ArrayList<KeyspaceMap.Range>();
        for (int g = 0; g < GROUPS; g++) {
            leaders[g] = new AtomicReference<>(names.get(g % NODES));
            ranges.add(new KeyspaceMap.Range(g == 0 ? ByteString.EMPTY : letter(g), g == GROUPS - 1 ? null : letter(g + 1),
                    UUID.randomUUID(), names, names.get(g % NODES)));
        }
        var map = new KeyspaceMap(PointFaultCluster.newIncarnation(), 1, ranges);
        var failures = new ConcurrentLinkedQueue<String>();
        var watch = new Handler() {
            @Override
            public void publish(LogRecord event) {
                if (event.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    var text = new java.io.StringWriter();
                    if (event.getThrown() != null) {
                        event.getThrown().printStackTrace(new java.io.PrintWriter(text));
                    }
                    failures.add(event.getMessage() + " " + text);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        var logger = Logger.getLogger(SnapshotPeers.class.getName());
        logger.addHandler(watch);
        var servers = new ArrayList<Server>();
        var peers = new ArrayList<AtomicReference<SnapshotPeers>>();
        try {
            var addresses = new HashMap<String, String>();
            for (var name : names) {
                var own = new AtomicReference<SnapshotPeers>();
                peers.add(own);
                var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .addService(SnapshotPeers.definition(own::get)).build().start();
                servers.add(server);
                addresses.put(name, "127.0.0.1:" + server.getPort());
            }
            for (int n = 0; n < NODES; n++) {
                var voters = new HashMap<UUID, Voter>();
                for (int g = 0; g < GROUPS; g++) {
                    voters.put(ranges.get(g).groupId(), new Voter(names.get(n), g));
                }
                peers.get(n).set(new SnapshotPeers(map, names.get(n), group -> Optional.of(voters.get(group)), addresses));
            }
            var given = ConcurrentHashMap.<ByteString>newKeySet();
            var open = new AtomicInteger();
            var taken = new AtomicInteger();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(Long.getLong("hisardb.test.storm.seconds", 15));
            while (System.nanoTime() < until) {
                if (random.nextInt(40) == 0) {
                    int moved = random.nextInt(GROUPS);
                    lead(moved, random.nextInt(5) == 0 ? null : names.get(random.nextInt(NODES)));
                }
                if (random.nextInt(60) == 0) {
                    // The node stands still, as in a long collection of its garbage.
                    var still = peers.get(random.nextInt(NODES)).get();
                    int millis = random.nextInt(600);
                    Thread.ofVirtual().start(() -> {
                        try {
                            still.ask(coordinator -> {
                                java.util.concurrent.locks.LockSupport.parkNanos(millis * 1_000_000L);
                                return null;
                            });
                        } catch (Exception late) {
                            // It stood still long enough.
                        }
                    });
                }
                int from = random.nextInt(GROUPS);
                int to = from + 1 + random.nextInt(GROUPS - from);
                var query = new ScanQuery(from == 0 ? null : letter(from), to == GROUPS ? null : letter(to), 10);
                open.incrementAndGet();
                var search = peers.get(random.nextInt(NODES)).get().acquire(WholeScan.of(query),
                        Duration.ofMillis(500 + random.nextInt(4_500)));
                search.whenComplete((parts, failure) -> {
                    open.decrementAndGet();
                    if (parts != null) {
                        taken.incrementAndGet();
                        parts.forEach(part -> given.add(id(part.token())));
                    }
                });
                if (random.nextInt(20) == 0) {
                    CompletableFuture.delayedExecutor(random.nextInt(300), TimeUnit.MILLISECONDS)
                            .execute(() -> search.cancel(false));
                }
                Thread.sleep(random.nextInt(12));
            }
            calm = true;
            for (int g = 0; g < GROUPS; g++) {
                lead(g, names.get(g % NODES));
            }
            until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            boolean idle = false;
            while (!(idle && open.get() == 0 && given.containsAll(views.keySet())) && System.nanoTime() < until) {
                Thread.sleep(50);
                idle = true;
                for (var own : peers) {
                    idle &= own.get().ask(SnapshotCoordinator::idle);
                }
            }
            var unread = new ArrayList<>(views.keySet());
            unread.removeAll(given);
            // A receipt that is lost with its connection looks to the coordinator like a snapshot that did not arrive.
            long lost = given.stream().filter(ended::contains).count();
            System.out.println("STORM given views " + given.size() + ", ended by others " + lost);
            System.out.println("STORM taken " + taken + ", unread views " + unread.size() + ", idle " + idle + ", open " + open);
            assertEquals(List.of(), List.copyOf(failures).stream().limit(2).toList());
            assertTrue(idle, "a coordinator still has work, seed " + seed);
            assertEquals(0, open.get(), "searches without an end, seed " + seed);
            assertTrue(taken.get() > 100, "only " + taken + " snapshots, seed " + seed);
            assertEquals(0, unread.size(), "views that nobody reads, seed " + seed);
            assertTrue(lost <= given.size() / 50, lost + " of " + given.size() + " views ended although a scan has them, seed "
                    + seed);
        } finally {
            logger.removeHandler(watch);
            peers.stream().map(AtomicReference::get).filter(java.util.Objects::nonNull).forEach(SnapshotPeers::close);
            servers.forEach(Server::shutdownNow);
        }
    }

    private void lead(int group, String leader) {
        synchronized (views) {
            if (!java.util.Objects.equals(leaders[group].getAndSet(leader), leader)) {
                views.values().removeIf(of -> of == group);
            }
        }
    }

    private static ByteString id(ByteString token) {
        try {
            return ScanToken.decode(token).scanId();
        } catch (ScanToken.Invalid impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static ByteString letter(int group) {
        return ByteString.copyFromUtf8(String.valueOf((char) ('a' + group)));
    }

    /** Commits after a random time while it leads. It has no hold of its own. */
    private final class Voter implements RoundGroup {
        private final String name;
        private final int group;
        private final Set<ByteString> over = ConcurrentHashMap.newKeySet();
        private final Map<ByteString, Boolean> pinned = new ConcurrentHashMap<>();

        Voter(String name, int group) {
            this.name = name;
            this.group = group;
        }

        private <T> CompletableFuture<T> later(java.util.function.Supplier<T> result) {
            int kind;
            int millis;
            synchronized (random) {
                kind = random.nextInt(100);
                millis = kind < 90 ? random.nextInt(20) : random.nextInt(700);
            }
            var done = new CompletableFuture<T>();
            CompletableFuture.delayedExecutor(calm ? 0 : millis, TimeUnit.MILLISECONDS).execute(() -> {
                try {
                    if (!servesRounds() || !calm && kind == 50) {
                        throw new java.io.IOException("not committed");
                    }
                    done.complete(result.get());
                } catch (Exception failed) {
                    done.completeExceptionally(failed);
                }
            });
            return done;
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundPin> pinRound(ByteString attempt, RoundOrder order) {
            return later(() -> {
                if (!over.contains(attempt)) {
                    pinned.put(attempt, true);
                }
                return new RatisPointNode.RoundPin(pinned.containsKey(attempt), standing(order));
            });
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundEnd> releaseRound(ByteString attempt) {
            return later(() -> new RatisPointNode.RoundEnd(null, calm ? 0 : 5_000_000));
        }

        @Override
        public long cancelRound(ByteString attempt) {
            over.add(attempt);
            pinned.remove(attempt);
            return 0;
        }

        @Override
        public List<ByteString> openViews(ByteString attempt, List<ScanRegistry.Part> parts) throws java.io.IOException {
            synchronized (views) {
                if (pinned.remove(attempt) == null || !servesRounds()) {
                    throw new java.io.IOException("The view of the round has ended");
                }
                parts.forEach(part -> views.put(part.id(), group));
            }
            return parts.stream().map(part -> new ScanToken(ScanToken.VERSION, part.id(), ByteString.EMPTY,
                    ByteString.copyFrom(new byte[ScanToken.MAC_BYTES])).encode()).toList();
        }

        @Override
        public void endViews(List<ByteString> ids) {
            ended.addAll(ids);
            ids.forEach(views::remove);
        }

        private AnswerHold.Standing standing(RoundOrder order) {
            synchronized (random) {
                return new AnswerHold.Standing(calm || random.nextInt(4) > 0 ? 0 : random.nextInt(60_000_000), null,
                        order.number());
            }
        }

        @Override
        public AnswerHold.Standing askRound(RoundOrder order) throws java.io.IOException {
            if (!servesRounds()) {
                throw new java.io.IOException("not the leader");
            }
            return standing(order);
        }

        @Override
        public void giveBackRound(RoundOrder order) {}

        @Override
        public boolean hasRoom() {
            synchronized (random) {
                return calm || random.nextInt(50) > 0;
            }
        }

        @Override
        public CompletableFuture<Void> probeRound() {
            return later(() -> null);
        }

        @Override
        public boolean servesRounds() {
            return name.equals(leaders[group].get());
        }

        @Override
        public String knownLeader() {
            return leaders[group].get();
        }
    }
}
