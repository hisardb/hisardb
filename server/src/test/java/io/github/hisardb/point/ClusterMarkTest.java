package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.ClusterMark.Mark;
import io.github.hisardb.point.ClusterMark.Number;
import io.github.hisardb.point.ClusterMark.Refused;
import io.github.hisardb.point.ClusterMark.Work;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The rules of ADR 0015 decision 6 on one node, and that each answer is durable. */
class ClusterMarkTest {
    private static final ByteString CLUSTER = ByteString.copyFrom(new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13,
        14, 15, 16});
    private static final Work NOTHING = () -> {};
    private static final Work NEVER = () -> {
        throw new AssertionError("The voters were touched");
    };

    @TempDir
    Path directory;
    private ClusterMark mark;
    private final Number first = Number.after(null, "a");
    private final Number second = Number.after(first, "b");

    @BeforeEach
    void open() throws IOException {
        mark = reopened();
    }

    /** What a process that starts now finds. */
    private ClusterMark reopened() throws IOException {
        return ClusterMark.open(directory, CLUSTER, false);
    }

    private void expect(Mark expected, Number promised) throws IOException {
        assertEquals(expected, mark.held().mark());
        assertEquals(promised, mark.held().promised());
        assertEquals(mark.held(), reopened().held());
    }

    @Test
    void aFoundingGoesThroughItsStepsAndEachIsDurable() throws Exception {
        expect(Mark.NONE, null);
        mark.promise(first);
        assertEquals(Mark.NONE, mark.confirm(first).mark());
        expect(Mark.NONE, first);
        mark.discard(first, NOTHING);
        mark.begin(first, NOTHING);
        expect(Mark.BEGUN, first);
        assertEquals(first, mark.held().founding());
        mark.finish(first, NOTHING);
        expect(Mark.FINISHED, first);
        assertFalse(mark.isOpen());
        mark.open(first);
        expect(Mark.OPEN, first);
        assertTrue(mark.isOpen());
    }

    @Test
    void noStepOfAnEarlierCommandIsTakenAfterALaterPromise() throws Exception {
        mark.promise(first);
        mark.promise(second);
        assertThrows(Refused.class, () -> mark.promise(first));
        assertThrows(Refused.class, () -> mark.confirm(first));
        assertThrows(Refused.class, () -> mark.discard(first, NEVER));
        assertThrows(Refused.class, () -> mark.begin(first, NEVER));
        assertThrows(Refused.class, () -> mark.finish(first, NEVER));
        assertThrows(Refused.class, () -> mark.adopt(first));
        assertThrows(Refused.class, () -> mark.open(first));
        expect(Mark.NONE, second);
    }

    /** The groups of both would start in the same term. */
    @Test
    void ofTwoCommandsWithTheSameRoundOnlyTheFirstOneIsFollowed() throws Exception {
        var higher = Number.after(null, "z");
        assertEquals(first.round(), higher.round());
        mark.promise(first);
        assertThrows(Refused.class, () -> mark.promise(higher));
        mark.promise(first);
        expect(Mark.NONE, first);
        var next = Number.after(first, "a");
        mark.promise(next);
        assertTrue(ClusterMark.firstTerm(next) > ClusterMark.firstTerm(first));
    }

    @Test
    void aNodeThatLostItsDiskFollowsNoCommandThatItHasForgotten() throws Exception {
        mark.promise(first);
        Files.delete(directory.resolve(ClusterMark.FILE));
        mark = reopened();
        assertThrows(Refused.class, () -> mark.confirm(first));
        assertThrows(Refused.class, () -> mark.discard(first, NEVER));
        assertThrows(Refused.class, () -> mark.begin(first, NEVER));
        expect(Mark.NONE, null);
    }

    @Test
    void aLaterCommandThrowsTheEarlierFoundingAwayBeforeItBegins() throws Exception {
        mark.promise(first);
        mark.begin(first, NOTHING);
        mark.promise(second);
        expect(Mark.BEGUN, second);
        assertThrows(Refused.class, () -> mark.begin(second, NEVER));
        assertThrows(Refused.class, () -> mark.finish(second, NEVER));
        assertThrows(Refused.class, () -> mark.open(second));
        var deleted = new AtomicInteger();
        mark.discard(second, deleted::incrementAndGet);
        assertEquals(1, deleted.get());
        expect(Mark.NONE, second);
        mark.begin(second, NOTHING);
        assertEquals(second, mark.held().founding());
    }

    @Test
    void aRepeatedRequestToBeginIsAnsweredAndALateOneToDiscardIsNot() throws Exception {
        mark.promise(first);
        mark.begin(first, NOTHING);
        var created = new AtomicInteger();
        mark.begin(first, created::incrementAndGet);
        assertEquals(1, created.get());
        assertThrows(Refused.class, () -> mark.discard(first, NEVER));
        expect(Mark.BEGUN, first);
    }

    @Test
    void nothingIsCreatedOrDeletedOnceTheNodeIsFinished() throws Exception {
        mark.promise(first);
        mark.begin(first, NOTHING);
        mark.finish(first, NOTHING);
        mark.promise(second);
        assertThrows(Refused.class, () -> mark.discard(second, NEVER));
        assertThrows(Refused.class, () -> mark.begin(second, NEVER));
        mark.adopt(second);
        expect(Mark.FINISHED, second);
        mark.open(second);
        assertThrows(Refused.class, () -> mark.discard(second, NEVER));
        mark.adopt(second);
        mark.finish(second, NEVER);
        expect(Mark.OPEN, second);
    }

    @Test
    void workThatFailsLeavesTheMark() throws Exception {
        Work failing = () -> {
            throw new IOException("no");
        };
        mark.promise(first);
        assertThrows(IOException.class, () -> mark.discard(first, failing));
        expect(Mark.NONE, first);
        // The mark comes before the first voter: one without it would look like a voter whose mark was lost.
        assertThrows(IOException.class, () -> mark.begin(first, failing));
        expect(Mark.BEGUN, first);
        assertThrows(IOException.class, () -> mark.finish(first, failing));
        expect(Mark.BEGUN, first);
    }

    @Test
    void anotherNodeThatIsOpenOpensThisOneUnlessAFoundingIsUnderWay() throws Exception {
        assertTrue(mark.hearOpen());
        expect(Mark.OPEN, null);
        Files.delete(directory.resolve(ClusterMark.FILE));
        mark = reopened();
        mark.promise(first);
        mark.begin(first, NOTHING);
        assertFalse(mark.hearOpen());
        expect(Mark.BEGUN, first);
        mark.adopt(first);
        assertTrue(mark.hearOpen());
        expect(Mark.OPEN, first);
    }

    @Test
    void aDamagedMarkAndVotersWithoutOneCountAsOpen() throws Exception {
        assertEquals(Mark.OPEN, ClusterMark.open(directory, CLUSTER, true).held().mark());
        mark.promise(first);
        Path file = directory.resolve(ClusterMark.FILE);
        byte[] whole = Files.readAllBytes(file);
        for (int at = 0; at < whole.length; at++) {
            byte[] damaged = whole.clone();
            damaged[at] ^= 0x10;
            Files.write(file, damaged);
            assertEquals(Mark.OPEN, reopened().held().mark(), "byte " + at);
        }
        for (int length = 0; length < whole.length; length++) {
            Files.write(file, java.util.Arrays.copyOf(whole, length));
            assertEquals(Mark.OPEN, reopened().held().mark(), "length " + length);
        }
        Files.write(file, whole);
        assertEquals(first, reopened().held().promised());
    }

    @Test
    void aMarkOfAnotherClusterIsRefused() throws Exception {
        mark.promise(first);
        var other = ByteString.copyFrom(new byte[PointCommand.IDENTITY_BYTES]);
        assertThrows(StorageErrors.CheckFailed.class, () -> ClusterMark.open(directory, other, false));
    }

    @Test
    void noTwoCommandsHaveTheSameNumberAndLaterFoundingsHaveHigherTerms() {
        var same = Number.after(null, "a");
        assertNotEquals(first, same);
        assertNotEquals(0, first.compareTo(same));
        assertTrue(second.compareTo(first) > 0 && second.compareTo(same) > 0);
        assertTrue(new Number(1, "b", new UUID(0, 0)).compareTo(first) > 0);
        assertTrue(ClusterMark.firstTerm(first) > 0);
        assertEquals(1L << 32, ClusterMark.firstTerm(second) - ClusterMark.firstTerm(first));
        assertTrue(ClusterMark.firstTerm(new Number(Integer.MAX_VALUE, "a", new UUID(0, 0))) > 0);
        assertThrows(IllegalArgumentException.class, () -> new Number(1L + Integer.MAX_VALUE, "a", new UUID(0, 0)));
    }
}
