package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import io.github.hisardb.placement.KeyspaceMap;
import io.grpc.Status;
import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.IntStream;

/**
 * Creates collections, and gives a group the definition of one with its first request for it (ADR 0016 decision 4).
 *
 * <p><b>The first group decides which collections exist.</b> It takes a definition only from {@link #create} and never from
 * another copy. So the next number there is always the highest one and one more, and a definition with that number is
 * committed only if nothing was added since its creator looked: the group refuses a number that it knows. That is what makes
 * the names unique, also with two creators at once or with one that has lost its leadership.
 */
final class CollectionCatalog implements AutoCloseable {
    /** The number of the first group. */
    static final int FIRST = 0;

    /** From the first group: there is no such collection. From another node it is a hint, and the first group knows. */
    static final String COLLECTION_UNKNOWN = "COLLECTION_UNKNOWN";
    /** The name belongs to a collection with another definition. */
    static final String COLLECTION_EXISTS = "COLLECTION_EXISTS";
    /** No more collections, or no room for the definition of this one. */
    static final String COLLECTION_LIMIT_REACHED = "COLLECTION_LIMIT_REACHED";
    /** The group knows another collection under the number of this one. Only a wrong restore of the first group does that. */
    static final String COLLECTION_REFUSED = "COLLECTION_REFUSED";
    /** Nobody who can be reached has the definition, and too few said so. */
    static final String COLLECTION_NOT_REACHED = "COLLECTION_NOT_REACHED";
    /** Too many collections are looked for at once. */
    static final String COLLECTION_LOOKUPS_BUSY = "COLLECTION_LOOKUPS_BUSY";

    /** Of one question to the other nodes. */
    static final Duration FIND_DEADLINE = Duration.ofSeconds(1);
    /** How long a creation waits for those before it, and the first request for a collection for others. */
    private static final Duration TURN = Duration.ofSeconds(5);
    /** Questions to the other nodes at once. Each ends in a short time, whatever the groups do. */
    private static final int LOOKUPS = 64;
    /** Collections that one group learns at once. A group that hangs keeps them, and the others have their own. */
    private static final int LESSONS = 16;

    /** An answer without the request. Nothing was proposed for it, or only the definition of the collection. */
    static final class Refused extends IOException {
        private final transient Status status;
        private final String reason;

        Refused(Status status, String reason, String message) {
            super(message);
            this.status = status.withDescription(message);
            this.reason = reason;
        }

        Status status() {
            return status;
        }

        String reason() {
            return reason;
        }
    }

    /** Which group is to learn which collection. Without a group only this node is to know it. */
    private record Lesson(UUID range, ByteString identity) {}

    private final KeyspaceMap map;
    private final RangePlaces places;
    private final KnownCollection copies;
    private final ConcurrentMap<Lesson, CompletableFuture<CollectionDefinition>> lessons = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, Semaphore> atOnce = new ConcurrentHashMap<>();
    private final Semaphore lookups = new Semaphore(LOOKUPS);
    private final ReentrantLock creating = new ReentrantLock();
    private final SecureRandom random = new SecureRandom();

    CollectionCatalog(KeyspaceMap map, RangePlaces places, KnownCollection copies) {
        this.map = map;
        this.places = places;
        this.copies = copies;
    }

    KnownCollection copies() {
        return copies;
    }

    /**
     * Lets the group learn the collection, if {@code node} leads it. All that wait for the same one share the work, which
     * goes on if they leave. The future fails as a request does, or with {@link Refused}.
     */
    CompletableFuture<CollectionDefinition> learn(UUID range, RatisPointNode node, ByteString identity) {
        return share(new Lesson(range, identity), () -> inTurn(atOnce.computeIfAbsent(range, any -> new Semaphore(LESSONS)),
                () -> learnNow(map.number(range), node, identity)));
    }

    /**
     * The definition of the collection, for a scan over several groups. No group learns it: one that does not know it has no
     * keys of it. The future fails with {@link Refused}, and {@link #COLLECTION_UNKNOWN} is only a hint.
     */
    CompletableFuture<CollectionDefinition> find(ByteString identity) {
        return share(new Lesson(null, identity), () -> findNow(identity));
    }

    private CompletableFuture<CollectionDefinition> share(Lesson lesson, java.util.concurrent.Callable<CollectionDefinition> work) {
        var mine = new CompletableFuture<CollectionDefinition>();
        var running = lessons.putIfAbsent(lesson, mine);
        if (running != null) {
            return running;
        }
        try {
            Thread.ofVirtual().name("hisardb-learn-collection").start(() -> {
                CollectionDefinition learned = null;
                Throwable failure = null;
                try {
                    learned = work.call();
                } catch (Throwable failed) {
                    failure = failed instanceof ExecutionException wrapped ? wrapped.getCause() : failed;
                }
                end(lesson, mine, learned, failure);
            });
        } catch (Throwable noThread) {
            end(lesson, mine, null, noThread);
        }
        return mine;
    }

    private void end(Lesson lesson, CompletableFuture<CollectionDefinition> mine, CollectionDefinition learned,
            Throwable failure) {
        // Whoever comes from now on finds the definition in the group, or tries again.
        lessons.remove(lesson, mine);
        if (failure == null) {
            mine.complete(learned);
        } else {
            mine.completeExceptionally(failure);
        }
    }

    private static <T> T inTurn(Semaphore places, java.util.concurrent.Callable<T> work) throws Exception {
        if (!places.tryAcquire(TURN.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new Refused(Status.RESOURCE_EXHAUSTED, COLLECTION_LOOKUPS_BUSY,
                    "Too many collections are looked for at once; nothing was proposed");
        }
        try {
            return work.call();
        } finally {
            places.release();
        }
    }

    private CollectionDefinition learnNow(int group, RatisPointNode node, ByteString identity)
            throws Exception {
        // Fails on a voter that does not lead. One that leads has applied all that was committed before.
        node.confirm().get();
        var known = node.definitions().get(identity);
        if (known != null) {
            return known;
        }
        if (group == FIRST) {
            throw unknown();
        }
        var definition = findNow(identity);
        if (definition.interval(group) == null) {
            throw new Ownership.NotOwned("The " + definition + " has no keys in group " + group);
        }
        if (node.submit(new PointCommand.Define(definition)).get() instanceof PointResult.NotDefined refused) {
            throw new Refused(Status.FAILED_PRECONDITION, COLLECTION_REFUSED, "Group " + group + " cannot take the "
                    + definition + ": " + refused + ". The request was not proposed");
        }
        return definition;
    }

    /** From any copy, because a definition never changes. */
    private CollectionDefinition findNow(ByteString identity) throws Exception {
        final KnownCollection.Found found;
        try {
            found = inTurn(lookups, () -> copies.find(identity).get(2 * FIND_DEADLINE.toMillis(), TimeUnit.MILLISECONDS));
        } catch (TimeoutException late) {
            throw notReached();
        }
        var definition = found.definition();
        if (definition == null) {
            var voters = places.at(map.ranges().getFirst().groupId()).nodes();
            if (voters.stream().filter(found.firstGroup()::contains).count() > voters.size() / 2) {
                throw unknown();
            }
            throw notReached();
        }
        try {
            requireFit(definition);
        } catch (IllegalArgumentException misfit) {
            throw new Refused(Status.FAILED_PRECONDITION, COLLECTION_REFUSED, misfit.getMessage()
                    + ". The request was not proposed");
        }
        return definition;
    }

    private static Refused notReached() {
        return new Refused(Status.UNAVAILABLE, COLLECTION_NOT_REACHED, "The collection is not known here yet, and no copy of"
                + " its definition can be reached; nothing was proposed");
    }

    static Refused unknown() {
        return new Refused(Status.NOT_FOUND, COLLECTION_UNKNOWN, "No such collection is known here; nothing was proposed");
    }

    /** A group does not know how many there are, so this is looked at before a definition is proposed. */
    private void requireFit(CollectionDefinition definition) {
        int count = map.ranges().size();
        if (definition.strategy() == Strategy.HASHED ? definition.groups().size() != count
                : definition.groups().stream().anyMatch(group -> group >= count)) {
            throw new IllegalArgumentException("The " + definition + " does not fit the " + count + " groups of this cluster");
        }
    }

    /**
     * Creates the collection or returns the one that has this name and this definition. After a failure the outcome may be
     * unknown, and the same request may come again. Waits.
     *
     * @param node the voter of the first group
     * @param groups those of the ranges in key order, or empty if the cluster is to choose. Of a hashed one always empty
     * @throws IllegalArgumentException if there cannot be such a collection
     */
    CollectionDefinition create(RatisPointNode node, String name, Strategy strategy, List<ByteString> bounds,
            List<Integer> groups) throws IOException, InterruptedException, ExecutionException {
        int count = map.ranges().size();
        if (strategy == Strategy.ORDERED && groups.isEmpty() && bounds.size() >= count) {
            throw new IllegalArgumentException("The cluster has " + count + " groups, and each holds one range at most");
        }
        // Before anything is asked: is it one at all?
        requireFit(define(1, ByteString.copyFrom(new byte[CollectionDefinition.IDENTITY_BYTES]), name, strategy, bounds,
                groups, Definitions.NONE));
        if (!creating.tryLock(TURN.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new Refused(Status.RESOURCE_EXHAUSTED, COLLECTION_LOOKUPS_BUSY,
                    "Other collections are created at the moment; nothing was proposed");
        }
        try {
            while (true) {
                node.confirm().get();
                // One look for the name and for the number.
                var known = node.definitions();
                for (var other : known.all()) {
                    if (other.name().equals(name)) {
                        if (other.strategy() == strategy && other.bounds().equals(bounds)
                                && (strategy == Strategy.HASHED || groups.isEmpty() || other.groups().equals(groups))) {
                            return other;
                        }
                        throw new Refused(Status.ALREADY_EXISTS, COLLECTION_EXISTS,
                                "A collection with this name exists and has another definition");
                    }
                }
                byte[] identity = new byte[CollectionDefinition.IDENTITY_BYTES];
                random.nextBytes(identity);
                var definition = define(known.highest() + 1, ByteString.copyFrom(identity), name, strategy, bounds, groups,
                        known);
                var refused = known.refusal(definition);
                if (refused == null) {
                    refused = node.submit(new PointCommand.Define(definition)).get() instanceof PointResult.NotDefined late
                            ? late : null;
                }
                if (refused == null) {
                    return definition;
                }
                if (refused != PointResult.NotDefined.OTHER_COLLECTION) {
                    throw new Refused(Status.RESOURCE_EXHAUSTED, COLLECTION_LIMIT_REACHED, "The cluster has no room for this"
                            + " collection: " + refused);
                }
                // Something was added since the look, by a leader before or after this one. It may have the name.
            }
        } finally {
            creating.unlock();
        }
    }

    private CollectionDefinition define(int number, ByteString identity, String name, Strategy strategy,
            List<ByteString> bounds, List<Integer> groups, Definitions known) {
        if (strategy == Strategy.HASHED) {
            return CollectionDefinition.hashed(number, identity, name, map.ranges().size());
        }
        return new CollectionDefinition(number, identity, name, strategy, bounds,
                groups.isEmpty() ? leastUsed(bounds.size() + 1, known) : groups);
    }

    /** The groups with the fewest ranges of ordered collections, so that small collections do not all lie in one. */
    private List<Integer> leastUsed(int ranges, Definitions known) {
        int[] used = new int[map.ranges().size()];
        for (var other : known.all()) {
            if (other.strategy() == Strategy.ORDERED) {
                other.groups().forEach(group -> used[group]++);
            }
        }
        return IntStream.range(0, used.length).boxed()
                .sorted(java.util.Comparator.<Integer>comparingInt(group -> used[group]).thenComparing(group -> group))
                .limit(ranges).toList();
    }

    /** The collections that exist at some moment of the call. {@code node} is the voter of the first group. */
    CompletableFuture<Definitions> all(RatisPointNode node) {
        return node.confirm().thenApply(leads -> node.definitions());
    }

    @Override
    public void close() {
        copies.close();
    }
}
