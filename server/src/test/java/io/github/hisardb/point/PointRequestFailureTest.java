package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.grpc.Status;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class PointRequestFailureTest {
    /** The client may repeat the operation on the reason alone, because nothing was proposed. */
    @Test
    void aMovingLeadershipIsUnavailableWithItsReason() {
        var failure = PointRpcService.requestFailure(
                new CompletionException(new RatisPointNode.LeadershipMovingException()));
        assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(failure).getCode());
        assertEquals(PointRpcService.LEADERSHIP_MOVING,
                Status.trailersFromThrowable(failure).get(PointRpcService.REJECTION_REASON));
    }
}
