package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Which of the groups of its range a Raft group is, and who its voters are (ADR 0014 decisions 1 and 3). All voters of
 * the group hold the same, so each of them decides alike on a {@link Succession}.
 *
 * @param number the first group of a range has the number 1 and the ID of the range
 * @param voters the nodes of the voters and the ID of each
 */
record Membership(UUID rangeId, UUID groupId, long number, Map<String, ByteString> voters) {
    Membership {
        Objects.requireNonNull(rangeId, "rangeId");
        Objects.requireNonNull(groupId, "groupId");
        voters = Map.copyOf(voters);
        if (number < 1 || (number == 1) != rangeId.equals(groupId)) {
            throw new IllegalArgumentException("Only the first group of a range has the ID of the range");
        }
    }

    /** Why this group cannot end with {@code step}, or null if it can. */
    PointResult.NotEnded refusal(Succession step) {
        if (!step.rangeId().equals(rangeId)) {
            return PointResult.NotEnded.OTHER_RANGE;
        }
        if (!step.ended().equals(groupId)) {
            return PointResult.NotEnded.OTHER_GROUP;
        }
        if (step.number() != number + 1) {
            return PointResult.NotEnded.OTHER_NUMBER;
        }
        if (step.successor().equals(groupId) || step.successor().equals(rangeId)) {
            return PointResult.NotEnded.USED_GROUP_ID;
        }
        var nodes = new HashSet<String>();
        step.voters().forEach(voter -> nodes.add(voter.node()));
        if (nodes.size() != step.voters().size()) {
            return PointResult.NotEnded.SHARED_NODE;
        }
        if (step.voters().stream().filter(voter -> voter.id().equals(voters.get(voter.node()))).count()
                != step.voters().size() - 1) {
            return PointResult.NotEnded.NOT_ONE_REPLACED;
        }
        if (!nodes.contains(step.preferredLeader())) {
            return PointResult.NotEnded.PREFERRED_LEADER_ELSEWHERE;
        }
        return null;
    }
}
