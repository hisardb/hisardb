package io.github.hisardb.point;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Decides whether one order explains writes to many keys and reads that see several keys at one moment (M2-02d): each
 * operation takes effect at one point between its start and its end, and a read sees the last write before it of every
 * key that it covers. A snapshot that is broken, contradicts another one or is older than one that ended before it
 * began has no such order.
 *
 * <p>Each key has one writer, which numbers its writes 1, 2, 3 and so on and starts each only after the one before was
 * acknowledged. So the order of the writes of a key is known, and what is left is a graph: a write comes after the one
 * before it, a read after the writes that it saw and before the next ones, and an operation after every other one that
 * had ended when it started. There is an order exactly if this graph has no cycle.
 *
 * <p>A write without an answer can take effect at any time after its start or never. It counts only if a read saw it.
 */
final class SnapshotHistory {
    static final long UNKNOWN = Long.MAX_VALUE;

    /** Write number {@code version} of a key. {@code end} is {@link #UNKNOWN} if nobody heard how it ended. */
    record Write(String key, int version, long start, long end) {}

    /** What a read saw of each key that it covers. 0 stands for no value. */
    record Read(String client, long start, long end, Map<String, Integer> versions) {}

    private final List<Object> operations = new ArrayList<>();
    private final List<long[]> times = new ArrayList<>();
    private final List<List<Integer>> after = new ArrayList<>();

    private SnapshotHistory() {}

    /** What is wrong, or nothing. Throws if the history breaks the rules for the writers above. */
    static Optional<String> check(Collection<Write> writes, Collection<Read> reads) {
        var byKey = new TreeMap<String, TreeMap<Integer, Write>>();
        for (var write : writes) {
            if (byKey.computeIfAbsent(write.key(), any -> new TreeMap<>()).put(write.version(), write) != null) {
                throw new IllegalArgumentException("Two writes with one number: " + write);
            }
        }
        for (var versions : byKey.values()) {
            Write last = null;
            for (var write : versions.values()) {
                if (write.version() != (last == null ? 1 : last.version() + 1) || last != null
                        && (last.end() == UNKNOWN || last.end() > write.start())) {
                    throw new IllegalArgumentException("The write " + write + " did not wait for " + last);
                }
                last = write;
            }
        }
        var seen = new HashMap<String, Integer>();
        for (var read : reads) {
            for (var version : read.versions().entrySet()) {
                if (version.getValue() != 0 && !byKey.getOrDefault(version.getKey(), new TreeMap<>())
                        .containsKey(version.getValue())) {
                    return Optional.of("Nobody wrote what this read saw of " + version.getKey() + ": " + read);
                }
                seen.merge(version.getKey(), version.getValue(), Math::max);
            }
        }
        var history = new SnapshotHistory();
        var nodes = new HashMap<String, TreeMap<Integer, Integer>>();
        byKey.forEach((key, versions) -> {
            int before = -1;
            var ofKey = nodes.computeIfAbsent(key, any -> new TreeMap<>());
            for (var write : versions.values()) {
                if (write.end() == UNKNOWN && seen.getOrDefault(key, 0) < write.version()) {
                    continue;
                }
                int node = history.add(write, write.start(), write.end());
                ofKey.put(write.version(), node);
                if (before >= 0) {
                    history.after.get(before).add(node);
                }
                before = node;
            }
        });
        for (var read : reads) {
            int node = history.add(read, read.start(), read.end());
            read.versions().forEach((key, version) -> {
                var ofKey = nodes.getOrDefault(key, new TreeMap<>());
                if (version != 0) {
                    history.after.get(ofKey.get(version)).add(node);
                }
                var next = ofKey.higherEntry(version);
                if (next != null) {
                    history.after.get(node).add(next.getValue());
                }
            });
        }
        history.orderByTime();
        return history.cycle();
    }

    private int add(Object operation, long start, long end) {
        if (end < start) {
            throw new IllegalArgumentException("It ended before it began: " + operation);
        }
        operations.add(operation);
        times.add(new long[] {start, end});
        after.add(new ArrayList<>());
        return operations.size() - 1;
    }

    /**
     * An operation comes after all that had ended before it started. An edge for each such pair would be too many, so
     * there is a node for each end, in the order of time.
     */
    private void orderByTime() {
        int count = operations.size();
        long[] ends = times.stream().mapToLong(time -> time[1]).filter(end -> end != UNKNOWN).sorted().distinct().toArray();
        for (int i = 0; i < ends.length; i++) {
            operations.add(null);
            after.add(new ArrayList<>());
            if (i > 0) {
                after.get(count + i - 1).add(count + i);
            }
        }
        for (int node = 0; node < count; node++) {
            long start = times.get(node)[0];
            long end = times.get(node)[1];
            if (end != UNKNOWN) {
                after.get(node).add(count + Arrays.binarySearch(ends, end));
            }
            int at = Arrays.binarySearch(ends, start);
            // The last end that lies before the start.
            int before = (at >= 0 ? at : -at - 1) - 1;
            if (before >= 0) {
                after.get(count + before).add(node);
            }
        }
    }

    /** Takes away whatever has nothing before it, then whatever has nothing after it. What is left holds a cycle. */
    private Optional<String> cycle() {
        int[] before = new int[after.size()];
        after.forEach(nodes -> nodes.forEach(node -> before[node]++));
        var free = new ArrayDeque<Integer>();
        for (int node = 0; node < before.length; node++) {
            if (before[node] == 0) {
                free.add(node);
            }
        }
        int left = before.length;
        while (!free.isEmpty()) {
            left--;
            for (int next : after.get(free.remove())) {
                if (--before[next] == 0) {
                    free.add(next);
                }
            }
        }
        if (left == 0) {
            return Optional.empty();
        }
        var earlier = new ArrayList<List<Integer>>();
        after.forEach(any -> earlier.add(new ArrayList<>()));
        int[] behind = new int[before.length];
        for (int node = 0; node < before.length; node++) {
            for (int next : before[node] > 0 ? after.get(node) : List.<Integer>of()) {
                earlier.get(next).add(node);
                behind[node]++;
            }
        }
        for (int node = 0; node < before.length; node++) {
            if (before[node] > 0 && behind[node] == 0) {
                free.add(node);
            }
        }
        while (!free.isEmpty()) {
            int node = free.remove();
            before[node] = 0;
            for (int previous : earlier.get(node)) {
                if (--behind[previous] == 0) {
                    free.add(previous);
                }
            }
        }
        // Each node that is left has one before it, so the way back runs into a cycle.
        var way = new LinkedHashSet<Integer>();
        int at = IntStream.range(0, before.length).filter(node -> before[node] > 0).findFirst().orElseThrow();
        while (way.add(at)) {
            at = earlier.get(at).stream().filter(node -> before[node] > 0).findFirst().orElseThrow();
        }
        // A short one, so that somebody can read it: the shortest through some of the operations of the one found.
        int first = at;
        var shortest = way.stream().dropWhile(node -> node != first).filter(node -> operations.get(node) != null)
                .limit(200).map(node -> cycleThrough(node, before)).min(Comparator.comparingInt(List::size))
                .orElseThrow();
        var text = new StringBuilder("No order explains these operations. Each one must come before the next, and the last"
                + " before the first:");
        shortest.stream().map(operations::get).flatMap(Stream::ofNullable).forEach(any -> text.append("\n  ").append(any));
        return Optional.of(text.toString());
    }

    private List<Integer> cycleThrough(int start, int[] left) {
        var from = new HashMap<Integer, Integer>();
        var queue = new ArrayDeque<>(List.of(start));
        while (!queue.isEmpty()) {
            int node = queue.remove();
            for (int next : after.get(node)) {
                if (next == start) {
                    var path = new ArrayList<Integer>();
                    for (Integer at = node; at != null; at = from.get(at)) {
                        path.addFirst(at);
                    }
                    return path;
                }
                if (left[next] > 0 && from.putIfAbsent(next, node) == null) {
                    queue.add(next);
                }
            }
        }
        throw new IllegalStateException("Not on a cycle: " + operations.get(start));
    }
}
