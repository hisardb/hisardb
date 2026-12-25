package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** ADR 0014 decision 2: what may end a group. */
class SuccessionTest {
    private static final UUID RANGE = new UUID(0, 1);
    private static final UUID NEXT = new UUID(7, 7);
    static final Membership GROUP = new Membership(RANGE, RANGE, 1, Map.of("a", id(1), "b", id(2), "c", id(3)));
    /** Node d takes the place of c. */
    static final Succession STEP = step(RANGE, RANGE, NEXT, 2, "b", voter("a", 1), voter("b", 2), voter("d", 4));

    /** One step for each way to break a rule, with the reason that it gets. */
    static Map<Succession, PointResult.NotEnded> broken() {
        var broken = new LinkedHashMap<Succession, PointResult.NotEnded>();
        var voters = STEP.voters().toArray(Succession.Voter[]::new);
        broken.put(step(NEXT, RANGE, NEXT, 2, "b", voters), PointResult.NotEnded.OTHER_RANGE);
        broken.put(step(RANGE, new UUID(5, 5), NEXT, 2, "b", voters), PointResult.NotEnded.OTHER_GROUP);
        broken.put(step(RANGE, RANGE, NEXT, 3, "b", voters), PointResult.NotEnded.OTHER_NUMBER);
        broken.put(step(RANGE, RANGE, RANGE, 2, "b", voters), PointResult.NotEnded.USED_GROUP_ID);
        broken.put(step(RANGE, RANGE, NEXT, 2, "b", voter("a", 1), voter("b", 2), voter("b", 4)),
                PointResult.NotEnded.SHARED_NODE);
        broken.put(step(RANGE, RANGE, NEXT, 2, "b", voter("a", 1), voter("b", 2),
                new Succession.Voter("d", id(4), address("a"))), PointResult.NotEnded.SHARED_NODE);
        broken.put(step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1), voter("b", 2), voter("c", 3)),
                PointResult.NotEnded.NOT_ONE_REPLACED);
        broken.put(step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1), voter("d", 4), voter("e", 5)),
                PointResult.NotEnded.NOT_ONE_REPLACED);
        // The node is right and the voter is not: its disk was replaced, or the ID is the one of another node.
        broken.put(step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1), voter("b", 9), voter("d", 4)),
                PointResult.NotEnded.NOT_ONE_REPLACED);
        broken.put(step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1), voter("b", 3), voter("d", 2)),
                PointResult.NotEnded.NOT_ONE_REPLACED);
        // The new voter has the ID of the one that it replaces, or of one that stays.
        broken.put(step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1), voter("b", 2), voter("d", 3)),
                PointResult.NotEnded.NOT_ONE_REPLACED);
        broken.put(step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1), voter("b", 2), voter("d", 2)),
                PointResult.NotEnded.NOT_ONE_REPLACED);
        broken.put(step(RANGE, RANGE, NEXT, 2, "c", voters), PointResult.NotEnded.PREFERRED_LEADER_ELSEWHERE);
        return broken;
    }

    @Test
    void aStepThatKeepsTwoVotersIsTaken() {
        assertNull(GROUP.refusal(STEP));
        assertNull(GROUP.refusal(step(RANGE, RANGE, NEXT, 2, "c", voter("c", 8), voter("b", 2), voter("a", 1))),
                "the new voter may be on the node of the old one, whose disk was lost");
        var second = new Membership(RANGE, NEXT, 2, Map.of("a", id(1), "b", id(2), "d", id(4)));
        assertNull(second.refusal(step(RANGE, NEXT, new UUID(8, 8), 3, "c", voter("c", 3), voter("b", 2),
                voter("a", 1))));
        assertEquals(PointResult.NotEnded.OTHER_GROUP, second.refusal(STEP), "a late command for the group before");
        assertEquals(PointResult.NotEnded.USED_GROUP_ID, second.refusal(step(RANGE, NEXT, RANGE, 3, "c",
                voter("c", 3), voter("b", 2), voter("a", 1))));
    }

    @Test
    void aBrokenRuleIsNamed() {
        broken().forEach((step, reason) -> assertEquals(reason, GROUP.refusal(step), step.toString()));
    }

    @Test
    void onlyTheFirstGroupHasTheIdOfTheRange() {
        assertThrows(IllegalArgumentException.class, () -> new Membership(RANGE, NEXT, 1, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new Membership(RANGE, RANGE, 2, Map.of()));
    }

    @Test
    void theFormIsCheckedAndKept() {
        var own = new Ownership(1, ByteString.copyFrom(new byte[KeyspaceMap.DIGEST_BYTES]), RANGE, ByteString.EMPTY, null);
        var longest = "n".repeat(63);
        for (var step : List.of(STEP, step(RANGE, RANGE, NEXT, Long.MAX_VALUE, longest, voter(longest, 1),
                voter(longest, 2), new Succession.Voter(longest, id(3), "h".repeat(249) + ":12345")))) {
            var command = new PointCommand.Succeed(step);
            var encoded = PointCommandCodec.encode(command, own);
            assertEquals(command, PointCommandCodec.decode(encoded, own));
            for (int length = 0; length < encoded.size(); length++) {
                var cut = encoded.substring(0, length);
                assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.decode(cut, own));
            }
            var longer = step.encode().concat(ByteString.copyFrom(new byte[1]));
            assertThrows(IllegalArgumentException.class, () -> Succession.decode(longer));
        }
        assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.encode(new PointCommand.Succeed(STEP)));
        // Operation 5 in the format of a group without a map.
        var foreign = ByteString.copyFrom(new byte[] {0x48, 0x53, 0x44, 0x42, 2, 5});
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.decode(foreign))
                .getMessage().contains("no successor"));
        assertThrows(IllegalArgumentException.class, () -> step(RANGE, RANGE, NEXT, 1, "a", voter("a", 1),
                voter("b", 2), voter("d", 4)));
        assertThrows(IllegalArgumentException.class, () -> step(RANGE, RANGE, NEXT, 2, "a", voter("a", 1)));
        assertThrows(IllegalArgumentException.class, () -> voter("a/b", 1));
        assertThrows(IllegalArgumentException.class, () -> new Succession.Voter("a", ByteString.EMPTY, "a:1"));
        for (String address : new String[] {null, "", "a", "a:", ":1", "a b:1", "a:123456", "a:0", "a:65536",
                "a".repeat(250) + ":1"}) {
            assertThrows(IllegalArgumentException.class, () -> new Succession.Voter("a", id(1), address), address);
        }
        assertEquals("[::1]:65535", new Succession.Voter("a", id(1), "[::1]:65535").address());
    }

    /** A client may repeat the request: it had no effect. */
    @Test
    void aClientHearsThatTheGroupHasEnded() {
        var answer = (io.grpc.StatusRuntimeException) PointRpcService.scanFailure(
                new java.util.concurrent.CompletionException(new RatisPointNode.GroupEnded(STEP)));
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, answer.getStatus().getCode());
        assertEquals("GROUP_ENDED", answer.getTrailers().get(PointRpcService.REJECTION_REASON));
        assertTrue(answer.getStatus().getDescription().contains(NEXT.toString()));
    }

    static Succession step(UUID range, UUID ended, UUID successor, long number, String leader,
            Succession.Voter... voters) {
        return new Succession(range, ended, successor, number, List.of(voters), leader);
    }

    static Succession.Voter voter(String node, int id) {
        return new Succession.Voter(node, id(id), address(node));
    }

    static String address(String node) {
        return "127.0.0.1:" + (100 + node.charAt(0));
    }

    private static ByteString id(int value) {
        byte[] bytes = new byte[VoterId.BYTES];
        bytes[0] = (byte) value;
        return ByteString.copyFrom(bytes);
    }
}
