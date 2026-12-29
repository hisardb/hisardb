package io.github.hisardb.point;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * The Raft log below their newest bases that the voters of a process keep for followers that are behind (ADR 0003
 * decision 7, M2-11). A restart does not replay it, so it does not count for the reserve of the node or for
 * {@link LogEntries}. It takes free space, and about 161 bytes of memory for each entry. So the voters share two limits,
 * and what is kept gives way when anything else needs the space.
 *
 * <p>Each voter looks at its own log about once a second, on its report thread, and removes what it does not keep.
 */
final class KeptLog {
    static final long DEFAULT_MAX_ENTRIES = 1_000_000;
    /** A follower that needs an image first holds log only while it answers. A healthy one answers several times a second. */
    static final long ANSWERS_WITHIN_MILLIS = 10_000;
    /** For how long nothing is kept after the space was needed. The images that arrive then count by themselves. */
    static final long GIVES_WAY_NANOS = 10_000_000_000L;

    /** A closed file of the log. Ratis removes only whole ones. */
    record Segment(long start, long end, long bytes) {
        long entries() {
            return end - start + 1;
        }
    }

    /**
     * What a leader knows of a follower.
     *
     * @param match the last entry that it confirmed, or less than 0
     * @param next the next entry that the leader will send it
     * @param silentMillis the time since its last answer, or since the leader began
     */
    record Follower(long match, long next, long silentMillis) {}

    /**
     * What a voter does with its log.
     *
     * @param through the last entry that may go
     * @param bytes the bytes of the segments up to the base that stay
     * @param entries their entries
     */
    record Plan(long through, long bytes, long entries) {}

    /** Whether a voter may keep so much. */
    @FunctionalInterface
    interface Limit {
        boolean allows(long bytes, long entries);
    }

    private static final class Held {
        private long bytes;
        private long entries;
        private Runnable wake;
    }

    private final long maxEntries;
    private final LongSupplier nanoTime;
    /** In a fixed order, which decides between voters that keep the same. Guarded by this. */
    private final Map<Object, Held> voters = new LinkedHashMap<>();
    private boolean givesWay;
    private long gaveWayAt;

    KeptLog(long maxEntries, LongSupplier nanoTime) {
        this.maxEntries = maxEntries;
        this.nanoTime = nanoTime;
    }

    /**
     * The last entry that no follower needs any more, or {@link Long#MAX_VALUE} if none of them counts. A follower needs
     * the last entry that it confirmed too: the leader has to name its term with the next one.
     *
     * @param logStart the first entry of the leader's log
     * @param silentMillis a follower that did not answer for so long does not count
     */
    static long notNeeded(List<Follower> followers, long logStart, long silentMillis) {
        var needs = needs(followers, logStart, silentMillis);
        return needs.isEmpty() ? Long.MAX_VALUE : needs.getFirst() - 1;
    }

    /** The first entry that each follower that counts needs, from the lowest on. */
    private static List<Long> needs(List<Follower> followers, long logStart, long silentMillis) {
        return followers.stream()
                .filter(follower -> follower.silentMillis() < (follower.next() < logStart
                        ? Math.min(ANSWERS_WITHIN_MILLIS, silentMillis) : silentMillis))
                .map(follower -> Math.max(0, follower.match())).sorted().toList();
    }

    /**
     * How much of the {@code covered} segments stays. If what the followers need is more than {@code limit} allows, the
     * one that is furthest behind does not count, then the next one.
     *
     * @param covered the segments that end at or before {@code base}
     */
    static Plan plan(List<Segment> covered, long base, List<Follower> followers, long logStart, long silentMillis,
            Limit limit) {
        for (long need : needs(followers, logStart, silentMillis)) {
            long through = Math.min(base, need - 1);
            long bytes = 0;
            long entries = 0;
            for (var segment : covered) {
                if (segment.end() > through) {
                    bytes += segment.bytes();
                    entries += segment.entries();
                }
            }
            if (bytes == 0 || limit.allows(bytes, entries)) {
                return new Plan(through, bytes, entries);
            }
        }
        return new Plan(base, 0, 0);
    }

    /** The closed segments in {@code directory} that end at or before {@code base}. */
    static List<Segment> covered(Path directory, long base) throws IOException {
        var covered = new ArrayList<Segment>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, "log_*")) {
            for (Path file : files) {
                var closed = ReplayDebt.CLOSED.matcher(file.getFileName().toString());
                if (closed.matches() && Long.parseLong(closed.group(2)) <= base) {
                    try {
                        covered.add(new Segment(Long.parseLong(closed.group(1)), Long.parseLong(closed.group(2)),
                                Files.size(file)));
                    } catch (NoSuchFileException purged) {
                        // Removed meanwhile.
                    }
                }
            }
        } catch (java.nio.file.DirectoryIteratorException failed) {
            throw failed.getCause();
        }
        return covered;
    }

    /** A voter begins. {@code wake} makes it look at its log at once. It must not block. */
    synchronized void join(Object voter, Runnable wake) {
        voters.computeIfAbsent(voter, any -> new Held()).wake = wake;
    }

    /** The voter has ended, or it does not run its log any more. */
    synchronized void leave(Object voter) {
        voters.remove(voter);
        notifyAll();
    }

    /**
     * Whether {@code voter} may keep so much. If all of them together keep too much, the one that keeps the most lets go.
     *
     * @param room what is free above the reserve and the headroom, without what others were promised
     */
    synchronized boolean allows(Object voter, long bytes, long entries, long room) {
        if (givingWay()) {
            return false;
        }
        long allBytes = bytes;
        long allEntries = entries;
        boolean mostBytes = true;
        boolean mostEntries = true;
        boolean earlier = voters.containsKey(voter);
        for (var other : voters.entrySet()) {
            if (other.getKey().equals(voter)) {
                earlier = false;
                continue;
            }
            var held = other.getValue();
            allBytes += held.bytes;
            allEntries += held.entries;
            mostBytes &= held.bytes < bytes || held.bytes == bytes && !earlier;
            mostEntries &= held.entries < entries || held.entries == entries && !earlier;
        }
        return !(allBytes > room / 2 && mostBytes) && !(allEntries > maxEntries && mostEntries);
    }

    /** Notes what is there below the base of {@code voter}, also what is about to be removed. */
    synchronized void hold(Object voter, long bytes, long entries) {
        var held = voters.get(voter);
        if (held != null) {
            held.bytes = bytes;
            held.entries = entries;
            if (bytes == 0) {
                notifyAll();
            }
        }
    }

    synchronized long bytes(Object voter) {
        var held = voters.get(voter);
        return held == null ? 0 : held.bytes;
    }

    synchronized long bytes() {
        return voters.values().stream().mapToLong(held -> held.bytes).sum();
    }

    /** Lets every voter remove what it keeps, because the space is needed. Returns whether there is anything. */
    synchronized boolean giveWay() {
        if (bytes() == 0) {
            return false;
        }
        givesWay = true;
        gaveWayAt = nanoTime.getAsLong();
        voters.values().forEach(held -> held.wake.run());
        return true;
    }

    /** Waits at most {@code nanos} until the voters have removed what they kept. */
    synchronized void awaitGone(long nanos) throws InterruptedException {
        long until = System.nanoTime() + nanos;
        while (bytes() > 0 && System.nanoTime() - until < 0) {
            wait(50);
        }
    }

    private boolean givingWay() {
        givesWay = givesWay && nanoTime.getAsLong() - gaveWayAt < GIVES_WAY_NANOS;
        return givesWay;
    }
}
