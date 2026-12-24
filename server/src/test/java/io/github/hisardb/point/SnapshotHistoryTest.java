package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.point.SnapshotHistory.Read;
import io.github.hisardb.point.SnapshotHistory.Write;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class SnapshotHistoryTest {
    private static final long UNKNOWN = SnapshotHistory.UNKNOWN;

    @Test
    void aBrokenSnapshotIsFound() {
        var writes = List.of(new Write("a", 1, 0, 10), new Write("b", 1, 20, 30));
        assertTrue(ok(writes, read(5, 40, "a", 1, "b", 1)));
        assertTrue(ok(writes, read(5, 40, "a", 1, "b", 0)));
        assertTrue(ok(writes, read(5, 40, "a", 0, "b", 0)));
        assertTrue(!ok(writes, read(5, 40, "a", 0, "b", 1)), "it saw the second write and not the first");
        assertTrue(SnapshotHistory.check(writes, List.of(read(5, 40, "a", 0, "b", 1), read(50, 60, "a", 1, "b", 1)))
                .orElseThrow().lines().count() == 4, "it names the read and the two writes, and nothing that follows");
        // Neither one ended before the other began.
        assertTrue(ok(List.of(new Write("a", 1, 0, 25), new Write("b", 1, 20, 30)), read(5, 40, "a", 0, "b", 1)));
        assertTrue(ok(List.of(new Write("a", 1, 0, 20), new Write("b", 1, 20, 30)), read(5, 40, "a", 0, "b", 1)));
    }

    @Test
    void snapshotsThatContradictEachOtherAreFound() {
        var writes = List.of(new Write("a", 1, 0, 100), new Write("b", 1, 0, 100));
        var onlyA = read(10, 90, "a", 1, "b", 0);
        var onlyB = read(10, 90, "a", 0, "b", 1);
        assertTrue(ok(writes, onlyA) && ok(writes, onlyB));
        assertTrue(!ok(writes, onlyA, onlyB));
        assertTrue(ok(writes, onlyA, read(10, 90, "a", 1, "b", 1), read(10, 90, "b", 1)));
        // Over three reads of two groups each: no pair of them is wrong.
        var three = List.of(new Write("a", 1, 0, 100), new Write("b", 1, 0, 100), new Write("c", 1, 0, 100));
        assertTrue(ok(three, read(1, 99, "a", 1, "b", 0), read(1, 99, "b", 1, "c", 0)));
        assertTrue(!ok(three, read(1, 99, "a", 1, "b", 0), read(1, 99, "b", 1, "c", 0), read(1, 99, "c", 1, "a", 0)));
    }

    @Test
    void aReadThatGoesBackIsFound() {
        var writes = List.of(new Write("a", 1, 0, 10), new Write("a", 2, 20, 100));
        assertTrue(!ok(writes, read(30, 40, "a", 2), read(50, 60, "a", 1)));
        assertTrue(ok(writes, read(30, 55, "a", 2), read(50, 60, "a", 1)), "they overlap");
        assertTrue(!ok(writes, read(101, 110, "a", 1)), "an acknowledged write is missing");
        assertTrue(!ok(writes, read(11, 15, "a", 2)), "a write that had not begun");
        assertTrue(!ok(writes, read(11, 15, "a", 3)), "nobody wrote it");
        assertTrue(!ok(List.of(), read(11, 15, "x", 1)));
    }

    @Test
    void aWriteWithoutAnAnswerCanTakeEffectLateOrNever() {
        var writes = List.of(new Write("a", 1, 0, UNKNOWN), new Write("b", 1, 20, 30));
        assertTrue(ok(writes, read(40, 50, "a", 0, "b", 1), read(60, 70, "a", 1, "b", 1)));
        assertTrue(!ok(writes, read(40, 50, "a", 1, "b", 1), read(60, 70, "a", 0, "b", 1)));
        assertThrows(IllegalArgumentException.class, () -> ok(List.of(new Write("a", 1, 0, UNKNOWN),
                new Write("a", 2, 20, 30))), "nobody knows which one is the last");
        assertThrows(IllegalArgumentException.class, () -> ok(List.of(new Write("a", 2, 0, 5))));
    }

    @Test
    void whatLiesBetweenTwoCyclesIsNotNamed() {
        var writes = List.of(new Write("a", 1, 0, 10), new Write("b", 1, 1_000, 1_010));
        var reads = new ArrayList<Read>();
        for (int i = 0; i < 300; i++) {
            reads.add(read(100 + i, 101 + i, "c", 0));
        }
        reads.add(read(20, 30, "a", 0));
        reads.add(read(1_020, 1_030, "b", 0));
        assertEquals(3, SnapshotHistory.check(writes, reads).orElseThrow().lines().count());
    }

    /** Real orders are accepted, and moving one version of a late read back is found. */
    @Test
    void randomHistoriesWithAnOrderAreAcceptedAndBrokenOnesAreNot() {
        for (int seed = 0; seed < 300; seed++) {
            var random = new Random(seed);
            var writes = new ArrayList<Write>();
            var reads = new ArrayList<Read>();
            var state = new HashMap<String, Integer>();
            var free = new HashMap<String, Long>();
            for (long at = 1_000; at < 100_000; at += 1 + random.nextInt(200)) {
                String key = "" + (char) ('a' + random.nextInt(6));
                if (random.nextBoolean()) {
                    // It takes effect at this point, and the writer of the key is still busy with its last one before.
                    long start = Math.max(free.getOrDefault(key, 0L) + 1, at - random.nextInt(500));
                    if (start > at) {
                        continue;
                    }
                    long end = at + random.nextInt(500);
                    writes.add(new Write(key, state.merge(key, 1, Integer::sum), start, end));
                    free.put(key, end);
                } else {
                    var versions = new HashMap<String, Integer>();
                    for (char any = key.charAt(0); any < 'g'; any++) {
                        versions.put("" + any, state.getOrDefault("" + any, 0));
                    }
                    reads.add(new Read("r", at - random.nextInt(500), at + random.nextInt(500), versions));
                }
            }
            assertEquals(java.util.Optional.empty(), SnapshotHistory.check(writes, reads), "seed " + seed);
            var last = reads.getLast();
            var key = last.versions().entrySet().stream().filter(any -> any.getValue() > 3).findAny().orElseThrow();
            var broken = new HashMap<>(last.versions());
            broken.put(key.getKey(), key.getValue() - 3);
            reads.set(reads.size() - 1, new Read("broken", last.start(), last.end(), broken));
            // Three writes of one key take longer than a read of it can last, unless they are very quick.
            var newer = writes.stream().filter(write -> write.key().equals(key.getKey())
                    && write.version() == key.getValue() - 2).findFirst().orElseThrow();
            if (newer.end() < last.start()) {
                assertTrue(SnapshotHistory.check(writes, reads).orElseThrow().contains("broken"), "seed " + seed);
            }
        }
    }

    private static boolean ok(List<Write> writes, Read... reads) {
        return SnapshotHistory.check(writes, List.of(reads)).isEmpty();
    }

    private static Read read(long start, long end, Object... versions) {
        var map = new HashMap<String, Integer>();
        for (int i = 0; i < versions.length; i += 2) {
            map.put((String) versions[i], (Integer) versions[i + 1]);
        }
        return new Read("r", start, end, Map.copyOf(map));
    }
}
