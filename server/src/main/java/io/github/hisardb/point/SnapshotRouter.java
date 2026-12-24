package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotAcquireAnswer;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Finds a coordinator for the scans over several groups that start on this node (ADR 0013 decision 4): the node that
 * leads the first group of the map, then the one that leads the second, and so on. A scan keeps the number that its
 * first coordinator gave it.
 *
 * <p>It changes the coordinator if that one does not confirm the receipt, is silent, or cannot reach a group of the
 * scan. A scan that only takes long never changes it. Every method runs on the thread of the
 * {@link SnapshotCoordinator.Loop}.
 */
final class SnapshotRouter {
    /** How long a coordinator may take to confirm that it has a scan. */
    static final Duration RECEIPT = Duration.ofMillis(200);
    /** How long it may be silent afterwards. */
    static final Duration SILENCE = Duration.ofMillis(300);
    /** How long a coordinator that did not answer is asked last. */
    static final Duration AVOID = Duration.ofSeconds(5);
    /** The pause before all coordinators are asked again, or before a new leader is looked for. */
    static final Duration AGAIN = Duration.ofMillis(50);
    /** How long a scan waits for its snapshot. */
    static final Duration LONGEST = Duration.ofSeconds(5);

    /** The way to the coordinators. */
    interface Coordinators {
        /** The node that leads the group as far as this node knows, or null. */
        String leader(UUID group);

        /**
         * Sends a scan to {@code node}. {@code lost} runs if the call ends without a result, and says whether the node
         * answered. The result ends the call when it runs.
         */
        Runnable ask(String node, SnapshotAcquireRequest.Builder request, Consumer<SnapshotAcquireAnswer> answers,
                Consumer<Boolean> lost);

        /** The node did not answer in time: the next call starts a new connection if this one is dead. */
        void silent(String node);

        /** Ends the views of a snapshot that nobody will read. What this does not reach ends with its lease. */
        void giveBack(List<Part> parts);
    }

    /** One group of a snapshot: {@code token} reads the scan's view on {@code node} from its first row. */
    record Part(UUID group, String node, ByteString token) {}

    /** No snapshot of these groups could be taken in time. Nothing is pinned for the scan. */
    static final class SnapshotUnavailable extends IOException implements StorageErrors.Classified {
        private final transient UUID group;

        SnapshotUnavailable(String message) {
            this(message, null);
        }

        SnapshotUnavailable(String message, UUID group) {
            super(message);
            this.group = group;
        }

        /** The group that failed last, or null if none is known. */
        UUID group() {
            return group;
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.STATE;
        }
    }

    private final class Search {
        final Set<UUID> groups;
        final ScanQuery query;
        final long until;
        final CompletableFuture<List<Part>> result;
        /** The coordinators that this scan has given up in this turn. */
        final Set<String> left = new HashSet<>();
        long number;
        String numberedBy = "";
        boolean sentOn;
        /** The coordinator to ask next, whatever the order says. */
        String next;
        /** Counts the calls: an answer to an earlier one is not used. */
        long call;
        Runnable cancel = () -> {};
        long heard;
        boolean received;
        String reason = "no coordinator answered";
        /** The group that failed last, or null. It says more than what happened to a coordinator later. */
        UUID failedLast;

        Search(Set<UUID> groups, ScanQuery query, long until, CompletableFuture<List<Part>> result) {
            this.groups = groups;
            this.query = query;
            this.until = until;
            this.result = result;
        }
    }

    private final List<UUID> map;
    private final Coordinators coordinators;
    private final SnapshotCoordinator.Loop loop;
    /** Coordinators that did not answer, and until when they are asked last. */
    private final Map<String, Long> silent = new HashMap<>();
    private long changes;

    SnapshotRouter(List<UUID> map, Coordinators coordinators, SnapshotCoordinator.Loop loop) {
        this.map = List.copyOf(map);
        this.coordinators = Objects.requireNonNull(coordinators, "coordinators");
        this.loop = Objects.requireNonNull(loop, "loop");
    }

    /** How often a scan left a coordinator that did not answer or could not reach a group. */
    long changes() {
        return changes;
    }

    /**
     * Completes with one pinned view of the scan's interval for each group that it touches, all of the same moment and
     * in the order of the map. The views last as long as every view. To cancel the future ends the search.
     */
    CompletableFuture<List<Part>> acquire(Set<UUID> groups, ScanQuery query, Duration longest) {
        var search = new Search(Set.copyOf(groups), query, loop.nanoTime() + longest.toNanos(),
                new CompletableFuture<>());
        search.result.whenComplete((parts, failure) -> loop.after(Duration.ZERO, () -> over(search)));
        loop.after(longest, () -> fail(search));
        ask(search);
        return search.result;
    }

    /** The caller of {@link #acquire} does not want the result any more. */
    private boolean over(Search search) {
        if (search.result.isDone()) {
            search.cancel.run();
            search.cancel = () -> {};
            return true;
        }
        return false;
    }

    private void fail(Search search) {
        if (!over(search)) {
            search.cancel.run();
            search.result.completeExceptionally(new SnapshotUnavailable("No common snapshot in time: "
                    + (search.failedLast == null ? search.reason : "group " + search.failedLast + " did not take part"),
                    search.failedLast));
        }
    }

    private void ask(Search search) {
        if (over(search)) {
            return;
        }
        String node = next(search);
        if (node == null) {
            // Every coordinator was asked, or no leader is known.
            search.left.clear();
            loop.after(AGAIN, () -> ask(search));
            return;
        }
        var group = map.stream().filter(any -> node.equals(coordinators.leader(any))).findFirst().orElse(null);
        if (group == null) {
            loop.after(AGAIN, () -> ask(search));
            return;
        }
        long call = ++search.call;
        search.received = false;
        search.heard = loop.nanoTime();
        var request = SnapshotAcquireRequest.newBuilder().setGroupId(HostRpcService.bytes(group)).setNumber(search.number)
                .setNumberedBy(search.numberedBy).setWaitNanos(search.until - loop.nanoTime()).setSentOn(search.sentOn)
                .setLimit(search.query.limit());
        if (search.query.lower() != null) {
            request.setLower(search.query.lower());
        }
        if (search.query.upper() != null) {
            request.setUpper(search.query.upper());
        }
        search.groups.forEach(wanted -> request.addGroups(HostRpcService.bytes(wanted)));
        search.cancel = coordinators.ask(node, request, answer -> {
            if (search.call == call && !over(search)) {
                answer(search, node, answer);
            } else if (answer.hasTaken()) {
                // The search ended or went on to another coordinator while this was on its way.
                coordinators.giveBack(parts(answer));
            }
        }, reached -> {
            if (search.call == call && !over(search)) {
                if (reached) {
                    // It does not lead the group any more. The next one is found with what is known by then.
                    search.call++;
                    loop.after(AGAIN, () -> ask(search));
                } else {
                    leave(search, node, true, "node " + node + " did not answer");
                }
            }
        });
        loop.after(RECEIPT, () -> listen(search, node, call));
    }

    /** The first coordinator in the order of the map that this scan has not left and that is not silent. */
    private String next(Search search) {
        String next = search.next;
        search.next = null;
        if (next != null && !search.left.contains(next)) {
            return next;
        }
        var inOrder = new ArrayList<String>();
        for (var group : map) {
            String leader = coordinators.leader(group);
            if (leader != null && !inOrder.contains(leader) && !search.left.contains(leader)) {
                inOrder.add(leader);
            }
        }
        silent.values().removeIf(until -> until - loop.nanoTime() <= 0);
        return inOrder.stream().filter(node -> !silent.containsKey(node)).findFirst()
                .orElse(inOrder.isEmpty() ? null : inOrder.getFirst());
    }

    private void listen(Search search, String node, long call) {
        if (search.call != call || over(search)) {
            return;
        }
        long quiet = loop.nanoTime() - search.heard;
        long limit = (search.received ? SILENCE : RECEIPT).toNanos();
        if (quiet >= limit) {
            coordinators.silent(node);
            leave(search, node, true, "node " + node + " did not answer");
        } else {
            loop.after(Duration.ofNanos(limit - quiet), () -> listen(search, node, call));
        }
    }

    private void leave(Search search, String node, boolean isSilent, String reason) {
        changes++;
        search.cancel.run();
        search.cancel = () -> {};
        search.call++;
        search.reason = reason;
        search.left.add(node);
        if (isSilent) {
            silent.put(node, loop.nanoTime() + AVOID.toNanos());
        }
        ask(search);
    }

    private void answer(Search search, String node, SnapshotAcquireAnswer answer) {
        search.heard = loop.nanoTime();
        switch (answer.getAnswerCase()) {
            case RECEIVED -> {
                search.received = true;
                search.number = answer.getReceived().getNumber();
                search.numberedBy = answer.getReceived().getNumberedBy();
                silent.remove(node);
            }
            case ALIVE -> waits(search, answer.getAlive().getGroupId());
            case TAKEN -> {
                search.call++;
                // The call has done its work. The coordinator would take a cancel for a result that did not arrive.
                search.cancel = () -> {};
                if (!search.result.complete(parts(answer))) {
                    coordinators.giveBack(parts(answer));
                }
            }
            case UNREACHABLE -> {
                waits(search, answer.getUnreachable().getGroupId());
                leave(search, node, false, search.reason);
            }
            case ELSEWHERE -> {
                search.sentOn = true;
                search.next = answer.getElsewhere().getNode();
                search.call++;
                ask(search);
            }
            case GAVE_UP -> {
                search.call++;
                var gaveUp = answer.getGaveUp();
                waits(search, gaveUp.getGroupId());
                // Another coordinator is not asked. Two of them at the same groups would be slower still.
                if (gaveUp.getFull()) {
                    search.reason = "too many scans wait at node " + node;
                }
                fail(search);
            }
            case ANSWER_NOT_SET -> throw new IllegalArgumentException("An answer to a scan without content");
        }
    }

    private static List<Part> parts(SnapshotAcquireAnswer answer) {
        return answer.getTaken().getPartsList().stream()
                .map(part -> new Part(uuid(part.getGroupId()), part.getNode(), part.getToken())).toList();
    }

    private static void waits(Search search, ByteString failedLast) {
        search.reason = "the groups were not free";
        if (!failedLast.isEmpty()) {
            search.failedLast = uuid(failedLast);
        }
    }

    static UUID uuid(ByteString id) {
        var bytes = id.asReadOnlyByteBuffer();
        return new UUID(bytes.getLong(), bytes.getLong());
    }
}
