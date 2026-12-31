package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.SnapshotRoundAnswer;
import io.github.hisardb.v1.SnapshotRoundOrder;
import io.github.hisardb.v1.SnapshotRoundRequest;

/** Between the messages of a round and the values that the leader and the coordinator use. */
final class RoundMessages {
    /**
     * No number of a round comes near this. A larger one is a fault of the node that sent it, and would leave no higher
     * number for the scans after it. A node that sends just this number on purpose can still do that: the nodes of a
     * cluster trust each other here.
     */
    static final long LARGEST_NUMBER = 1L << 62;

    private RoundMessages() {}

    static SnapshotRoundOrder encode(RoundOrder order) {
        return SnapshotRoundOrder.newBuilder().setNumber(order.number()).setNumberedBy(order.numberedBy())
                .setCoordinator(order.coordinator()).setStart(order.start()).build();
    }

    static RoundOrder decode(SnapshotRoundOrder order) {
        if (order.getNumber() > LARGEST_NUMBER) {
            throw new IllegalArgumentException("The number of a round is too large");
        }
        return new RoundOrder(order.getNumber(), order.getNumberedBy(), order.getCoordinator(), order.getStart());
    }

    static SnapshotRoundRequest.View encode(ByteString id, ScanQuery query) {
        var view = SnapshotRoundRequest.View.newBuilder().setId(id).setLimit(query.limit());
        if (query.lower() != null) {
            view.setLower(query.lower());
        }
        if (query.upper() != null) {
            view.setUpper(query.upper());
        }
        if (query.collection() != null) {
            view.setCollection(query.collection());
        }
        return view.build();
    }

    static ScanRegistry.Part decode(SnapshotRoundRequest.View view) {
        return new ScanRegistry.Part(view.getId(), new ScanQuery(view.hasLower() ? view.getLower() : null,
                view.hasUpper() ? view.getUpper() : null, view.getLimit(), view.hasCollection() ? view.getCollection() : null));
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
