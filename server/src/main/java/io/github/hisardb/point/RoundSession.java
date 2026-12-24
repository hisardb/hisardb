package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundRequest;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * The leader's side of the stream between one coordinator and one group (ADR 0013). The stream keeps the messages in
 * order, so a cancellation never overtakes its request. When the stream ends, the coordinator can no longer finish what
 * it began: the session then cancels its attempts and gives its places back, instead of waiting for their limits.
 *
 * <p>The answers of the group can arrive on the thread that applies entries or inside a lock of Ratis. They go on in
 * {@code executor}.
 */
final class RoundSession {
    /** Where the answers go. The session calls it from several threads, but one at a time. */
    interface Out {
        void answer(SnapshotRoundAnswer answer);

        /** This voter does not serve rounds now. {@code leader} is the one that it knows, or null. */
        void notServing(String leader);
    }

    private final RoundGroup group;
    private final Out out;
    private final Executor executor;
    /** Attempts whose view has not gone to the coordinator. */
    private final Set<ByteString> attempts = new HashSet<>();
    private final Set<RoundOrder> places = new HashSet<>();
    private boolean ended;

    RoundSession(RoundGroup group, Out out, Executor executor) {
        this.group = Objects.requireNonNull(group, "group");
        this.out = Objects.requireNonNull(out, "out");
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    synchronized void take(SnapshotRoundRequest request) {
        if (ended) {
            return;
        }
        switch (request.getStepCase()) {
            case PIN -> pin(request.getPin().getAttempt(), RoundMessages.decode(request.getPin().getOrder()));
            case RELEASE -> release(request.getRelease().getAttempt(), request.getRelease().getViewsList().stream()
                    .map(RoundMessages::decode).toList());
            case END_VIEWS -> group.endViews(request.getEndViews().getIdsList());
            case CANCEL -> {
                var attempt = request.getCancel().getAttempt();
                attempts.remove(attempt);
                ended(attempt, false, group.cancelRound(attempt), List.of());
            }
            case ASK -> {
                var order = RoundMessages.decode(request.getAsk().getOrder());
                try {
                    var standing = group.askRound(order);
                    places.add(order);
                    out.answer(SnapshotRoundAnswer.newBuilder().setStanding(SnapshotRoundAnswer.Standing.newBuilder()
                            .setQuestion(request.getAsk().getQuestion())
                            .setWait(group.hasRoom() ? RoundMessages.encode(standing) : full())).build());
                } catch (IOException | RuntimeException unavailable) {
                    notServing();
                }
            }
            case GIVE_BACK -> {
                var order = RoundMessages.decode(request.getGiveBack().getOrder());
                places.remove(order);
                group.giveBackRound(order);
            }
            case PROBE -> probe(request.getProbe().getProbe());
            case STEP_NOT_SET -> throw new IllegalArgumentException("A round message without a step");
        }
    }

    private void pin(ByteString attempt, RoundOrder order) {
        attempts.add(attempt);
        places.add(order);
        group.pinRound(attempt, order).whenCompleteAsync((pin, failure) -> {
            synchronized (this) {
                if (ended || !attempts.contains(attempt)) {
                    // Canceled meanwhile, which has its own answer.
                    return;
                }
                if (failure == null && pin.pinned()) {
                    out.answer(SnapshotRoundAnswer.newBuilder().setPinned(SnapshotRoundAnswer.Pinned.newBuilder()
                            .setAttempt(attempt).setHighestNumber(pin.standing().highestNumber())).build());
                    return;
                }
                attempts.remove(attempt);
                if (failure == null) {
                    out.answer(SnapshotRoundAnswer.newBuilder().setRefused(SnapshotRoundAnswer.Refused.newBuilder()
                            .setAttempt(attempt).setWait(RoundMessages.encode(pin.standing()))).build());
                } else if (isFull(failure)) {
                    // Views end by themselves, so the group is worth another question.
                    out.answer(SnapshotRoundAnswer.newBuilder().setRefused(SnapshotRoundAnswer.Refused.newBuilder()
                            .setAttempt(attempt).setWait(full())).build());
                } else if (group.servesRounds()) {
                    out.answer(SnapshotRoundAnswer.newBuilder().setFailed(SnapshotRoundAnswer.Failed.newBuilder()
                            .setAttempt(attempt)).build());
                } else {
                    notServing();
                }
            }
        }, executor);
    }

    private static SnapshotRoundAnswer.Wait full() {
        return SnapshotRoundAnswer.Wait.newBuilder().setNanos(AnswerHold.LIMIT.toNanos()).setFull(true).build();
    }

    private static boolean isFull(Throwable failure) {
        for (var cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof ScanRegistry.CapacityExhausted) {
                return true;
            }
        }
        return false;
    }

    private void release(ByteString attempt, List<ScanRegistry.Part> parts) {
        group.releaseRound(attempt).whenCompleteAsync((end, failure) -> {
            synchronized (this) {
                attempts.remove(attempt);
                if (ended) {
                    // Nobody will hear of this view.
                    group.cancelRound(attempt);
                } else if (failure == null) {
                    try {
                        ended(attempt, true, end.pauseNanos(), group.openViews(attempt, parts));
                    } catch (IOException | RuntimeException gone) {
                        ended(attempt, false, group.cancelRound(attempt), List.of());
                    }
                } else {
                    ended(attempt, false, group.cancelRound(attempt), List.of());
                }
            }
        }, executor);
    }

    private void ended(ByteString attempt, boolean confirmed, long pauseNanos, List<ByteString> tokens) {
        out.answer(SnapshotRoundAnswer.newBuilder().setEnded(SnapshotRoundAnswer.Ended.newBuilder().setAttempt(attempt)
                .setConfirmed(confirmed).setPauseNanos(pauseNanos).addAllTokens(tokens)).build());
    }

    private void probe(long probe) {
        if (!group.servesRounds()) {
            notServing();
            return;
        }
        out.answer(SnapshotRoundAnswer.newBuilder().setProbeReceived(SnapshotRoundAnswer.ProbeReceived.newBuilder()
                .setProbe(probe)).build());
        group.probeRound().whenCompleteAsync((done, failure) -> {
            synchronized (this) {
                if (!ended) {
                    out.answer(SnapshotRoundAnswer.newBuilder().setProbeDone(SnapshotRoundAnswer.ProbeDone.newBuilder()
                            .setProbe(probe).setCommitted(failure == null)).build());
                }
            }
        }, executor);
    }

    private void notServing() {
        String leader = group.knownLeader();
        end();
        out.notServing(leader);
    }

    /** The stream is over. What the coordinator has not finished ends too. Views that it knows of stay. */
    synchronized void end() {
        if (ended) {
            return;
        }
        ended = true;
        attempts.forEach(group::cancelRound);
        places.forEach(group::giveBackRound);
        attempts.clear();
        places.clear();
    }
}
