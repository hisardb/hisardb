package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;

/** What a round of a snapshot asks of one group's leader (ADR 0013). {@link RatisPointNode} describes the steps. */
interface RoundGroup {
    CompletableFuture<RatisPointNode.RoundPin> pinRound(ByteString attempt, RoundOrder order);

    CompletableFuture<RatisPointNode.RoundEnd> releaseRound(ByteString attempt);

    long cancelRound(ByteString attempt);

    AnswerHold.Standing askRound(RoundOrder order) throws IOException;

    void giveBackRound(RoundOrder order);

    /** Whether the group has room for another view. */
    boolean hasRoom();

    /** Commits a marker as a pin does, without a pin and without a hold. */
    CompletableFuture<Void> probeRound();

    /** Whether this voter leads its group and serves. */
    boolean servesRounds();

    /** The leader that this voter knows, or null. */
    String knownLeader();
}
