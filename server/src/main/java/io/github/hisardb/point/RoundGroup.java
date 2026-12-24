package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** What a round of a snapshot asks of one group's leader (ADR 0013). {@link RatisPointNode} describes the steps. */
interface RoundGroup {
    CompletableFuture<RatisPointNode.RoundPin> pinRound(ByteString attempt, RoundOrder order);

    CompletableFuture<RatisPointNode.RoundEnd> releaseRound(ByteString attempt);

    long cancelRound(ByteString attempt);

    /**
     * Gives each scan of a confirmed round its own view. Returns their first tokens in the same order. The token is empty
     * for a scan that has no view, because the group has no room for more.
     */
    List<ByteString> openViews(ByteString attempt, List<ScanRegistry.Part> parts) throws IOException;

    void endViews(List<ByteString> ids);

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
