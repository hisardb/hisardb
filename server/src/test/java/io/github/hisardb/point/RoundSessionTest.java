package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** What the leader's side of a stream leaves behind, whatever moment the stream ends at. */
class RoundSessionTest {
    private static final RoundOrder ORDER = new RoundOrder(3, "n1", "n1", 9);
    private static final ByteString ATTEMPT = ByteString.copyFromUtf8("attempt");

    private final List<String> steps = new ArrayList<>();
    private final Map<ByteString, CompletableFuture<RatisPointNode.RoundPin>> pins = new HashMap<>();
    private final Map<ByteString, CompletableFuture<RatisPointNode.RoundEnd>> releases = new HashMap<>();
    private final CompletableFuture<Void> probe = new CompletableFuture<>();
    private final List<SnapshotRoundAnswer> answers = new ArrayList<>();
    private final List<String> hints = new ArrayList<>();
    private boolean serves = true;
    private boolean room = true;

    private final RoundSession session = new RoundSession(new RoundGroup() {
        @Override
        public CompletableFuture<RatisPointNode.RoundPin> pinRound(ByteString attempt, RoundOrder order) {
            steps.add("pin");
            return pins.computeIfAbsent(attempt, any -> new CompletableFuture<>());
        }

        @Override
        public CompletableFuture<RatisPointNode.RoundEnd> releaseRound(ByteString attempt) {
            steps.add("release");
            return releases.computeIfAbsent(attempt, any -> new CompletableFuture<>());
        }

        @Override
        public long cancelRound(ByteString attempt) {
            steps.add("cancel");
            return 7;
        }

        @Override
        public AnswerHold.Standing askRound(RoundOrder order) throws IOException {
            if (!serves) {
                throw new RatisPointNode.UnavailableException("not the leader");
            }
            steps.add("ask");
            return new AnswerHold.Standing(0, null, 3);
        }

        @Override
        public void giveBackRound(RoundOrder order) {
            steps.add("give back");
        }

        @Override
        public List<ByteString> openViews(ByteString attempt, List<ScanRegistry.Part> parts) throws IOException {
            if (!room) {
                throw new RatisPointNode.ScanRestartRequired("The view has ended");
            }
            return parts.stream().map(part -> part.id().concat(ByteString.copyFromUtf8(" token"))).toList();
        }

        @Override
        public void endViews(List<ByteString> ids) {
            steps.add("end " + ids.size());
        }

        @Override
        public boolean hasRoom() {
            return room;
        }

        @Override
        public CompletableFuture<Void> probeRound() {
            return probe;
        }

        @Override
        public boolean servesRounds() {
            return serves;
        }

        @Override
        public String knownLeader() {
            return "n2";
        }
    }, new RoundSession.Out() {
        @Override
        public void answer(SnapshotRoundAnswer answer) {
            answers.add(answer);
        }

        @Override
        public void notServing(String leader) {
            hints.add(leader);
        }
    }, Runnable::run);

    @Test
    void anAttemptThatIsPinnedEndsWithTheStream() {
        pin();
        pins.get(ATTEMPT).complete(new RatisPointNode.RoundPin(true, new AnswerHold.Standing(0, null, 3)));
        assertEquals(ATTEMPT, answers.getFirst().getPinned().getAttempt());
        session.end();
        session.end();
        assertEquals(List.of("pin", "cancel", "give back"), steps);
        take(SnapshotRoundRequest.newBuilder().setRelease(SnapshotRoundRequest.Release.newBuilder().setAttempt(ATTEMPT)));
        assertEquals(3, steps.size(), "nothing is taken after the end");
    }

    @Test
    void anAttemptEndsWithTheStreamAlsoBeforeItsPinAndDuringItsRelease() {
        pin();
        session.end();
        pins.get(ATTEMPT).complete(new RatisPointNode.RoundPin(true, new AnswerHold.Standing(0, null, 3)));
        assertEquals(List.of("pin", "cancel", "give back"), steps);
        assertTrue(answers.isEmpty());
    }

    @Test
    void aViewThatIsConfirmedAfterTheEndIsNotKept() {
        pin();
        pins.get(ATTEMPT).complete(new RatisPointNode.RoundPin(true, new AnswerHold.Standing(0, null, 3)));
        release();
        session.end();
        steps.clear();
        releases.get(ATTEMPT).complete(new RatisPointNode.RoundEnd(null, 5));
        assertEquals(List.of("cancel"), steps);
        assertEquals(1, answers.size());
    }

    @Test
    void aViewThatTheCoordinatorKnowsOutlivesTheStream() {
        pin();
        pins.get(ATTEMPT).complete(new RatisPointNode.RoundPin(true, new AnswerHold.Standing(0, null, 3)));
        release();
        releases.get(ATTEMPT).complete(new RatisPointNode.RoundEnd(null, 5));
        assertTrue(answers.getLast().getEnded().getConfirmed());
        assertEquals(5, answers.getLast().getEnded().getPauseNanos());
        assertEquals(List.of(ByteString.copyFromUtf8("one token"), ByteString.copyFromUtf8("two token")),
                answers.getLast().getEnded().getTokensList());
        session.end();
        assertEquals(List.of("pin", "release", "give back"), steps);
    }

    @Test
    void aReleaseWhoseViewsCannotBeMadeIsNotConfirmed() {
        pin();
        pins.get(ATTEMPT).complete(new RatisPointNode.RoundPin(true, new AnswerHold.Standing(0, null, 3)));
        release();
        room = false;
        releases.get(ATTEMPT).complete(new RatisPointNode.RoundEnd(null, 5));
        assertTrue(!answers.getLast().getEnded().getConfirmed());
        assertEquals("cancel", steps.getLast());
        take(SnapshotRoundRequest.newBuilder().setEndViews(SnapshotRoundRequest.EndViews.newBuilder().addIds(ATTEMPT)));
        assertEquals("end 1", steps.getLast());
    }

    @Test
    void aCanceledAttemptHasOneAnswer() {
        pin();
        take(SnapshotRoundRequest.newBuilder().setCancel(SnapshotRoundRequest.Cancel.newBuilder().setAttempt(ATTEMPT)));
        pins.get(ATTEMPT).complete(new RatisPointNode.RoundPin(false, new AnswerHold.Standing(0, null, 3)));
        assertEquals(1, answers.size());
        assertEquals(7, answers.getFirst().getEnded().getPauseNanos());
    }

    @Test
    void aFailureEndsTheStreamOnlyIfTheLeadershipIsGone() {
        pin();
        pins.get(ATTEMPT).completeExceptionally(new IOException("a commit failed"));
        assertEquals(ATTEMPT, answers.getFirst().getFailed().getAttempt());
        take(SnapshotRoundRequest.newBuilder().setProbe(SnapshotRoundRequest.Probe.newBuilder().setProbe(4)));
        assertEquals(4, answers.getLast().getProbeReceived().getProbe());
        probe.complete(null);
        assertTrue(answers.getLast().getProbeDone().getCommitted());
        serves = false;
        take(SnapshotRoundRequest.newBuilder().setAsk(SnapshotRoundRequest.Ask.newBuilder().setQuestion(1)
                .setOrder(RoundMessages.encode(ORDER))));
        assertEquals(List.of("n2"), hints);
        assertEquals("give back", steps.getLast());
    }

    @Test
    void aNumberWithoutASuccessorIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> take(SnapshotRoundRequest.newBuilder().setAsk(
                SnapshotRoundRequest.Ask.newBuilder().setQuestion(1).setOrder(RoundMessages.encode(
                        new RoundOrder(Long.MAX_VALUE, "n1", "n1", 9))))));
        assertTrue(steps.isEmpty());
    }

    @Test
    void aGroupWithoutRoomSaysSoToAPinAndToAQuestion() {
        room = false;
        pin();
        pins.get(ATTEMPT).completeExceptionally(new java.util.concurrent.CompletionException(
                new ScanRegistry.CapacityExhausted()));
        assertTrue(answers.getFirst().getRefused().getWait().getFull());
        take(SnapshotRoundRequest.newBuilder().setAsk(SnapshotRoundRequest.Ask.newBuilder().setQuestion(1)
                .setOrder(RoundMessages.encode(ORDER))));
        assertTrue(answers.getLast().getStanding().getWait().getFull());
        assertTrue(answers.getLast().getStanding().getWait().getNanos() > 0);
    }

    private void pin() {
        take(SnapshotRoundRequest.newBuilder().setPin(SnapshotRoundRequest.Pin.newBuilder().setAttempt(ATTEMPT)
                .setOrder(RoundMessages.encode(ORDER))));
    }

    private void release() {
        take(SnapshotRoundRequest.newBuilder().setRelease(SnapshotRoundRequest.Release.newBuilder().setAttempt(ATTEMPT)
                .addViews(SnapshotRoundRequest.View.newBuilder().setId(ByteString.copyFromUtf8("one")).setLimit(1))
                .addViews(SnapshotRoundRequest.View.newBuilder().setId(ByteString.copyFromUtf8("two")).setLimit(1))));
    }

    private void take(SnapshotRoundRequest.Builder request) {
        session.take(request.build());
    }
}
