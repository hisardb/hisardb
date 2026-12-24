package io.github.hisardb.point;

import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundOrder;

/** Between the messages of a round and the values that the leader and the coordinator use. */
final class RoundMessages {
    private RoundMessages() {}

    static SnapshotRoundOrder encode(RoundOrder order) {
        return SnapshotRoundOrder.newBuilder().setNumber(order.number()).setNumberedBy(order.numberedBy())
                .setCoordinator(order.coordinator()).setStart(order.start()).build();
    }

    static RoundOrder decode(SnapshotRoundOrder order) {
        return new RoundOrder(order.getNumber(), order.getNumberedBy(), order.getCoordinator(), order.getStart());
    }

    static SnapshotRoundAnswer.Wait encode(AnswerHold.Standing standing) {
        var wait = SnapshotRoundAnswer.Wait.newBuilder().setNanos(standing.waitNanos())
                .setHighestNumber(standing.highestNumber());
        if (standing.keptFor() != null) {
            wait.setKeptFor(encode(standing.keptFor()));
        }
        return wait.build();
    }
}
