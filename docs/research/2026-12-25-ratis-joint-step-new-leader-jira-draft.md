# Apache Ratis issue draft: a new leader in the joint step drops the old voters

Status: **not filed**. The maintainer files Ratis issues. Evidence: [note on replacing a voter](2026-12-25-membership-change.md).

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Critical (two leaders can acknowledge different entries at the same index)

**Summary:** The start entry of a new leader ends a joint configuration before it is committed

**Affects versions:** 3.2.1 (reproduced with the unchanged release in 3 of 4 rounds; it depends on the timing). 3.3.1 and the main branch at `93e88e8` (December 24, 2026) have the same code, read but not run.

### Description

`LeaderStateImpl.StartupLogEntry` appends a configuration when a leader starts:

```java
appendConfiguration(RaftConfigurationImpl.newBuilder()
    .setConf(server.getRaftConf().getConf())
    .setLogEntryIndex(raftLog.getNextIndex())
    .build());
```

If the leader's configuration is transitional, `getConf()` is only the new half. The old half is lost, and the entry takes effect at once. The leader then commits with a majority of the new voters alone, although the joint entry before it was never committed by the old ones.

### How to reproduce

Voters a, b, c1; c1 is replaced by c2. c1 is healthy but cannot be reached.

1. The leader a appends the joint entry. It reaches c2 but not b.
2. a loses its majority, stands for election again and gets b's vote. After its vote, b receives nothing more from a, so it still has the old configuration.
3. a appends its start entry with {a, b, c2} and commits it with c2. It acknowledges writes.
4. c1 can reach b again. Both have the configuration {a, b, c1}, and one of them becomes leader. It acknowledges writes too.

In our test both leaders acknowledged five writes each at the same time, and after the network healed the state machines kept different entries ([JointProbe](https://github.com/hisardb/hisardb/blob/main/scripts/research/joint/JointProbe.java), mode A).

### Suggested fix

Keep the old configuration in the start entry while the leader's configuration is transitional, and append the new one alone when that entry is committed. With this change the same order acknowledges nothing on the first side.

### Found next to it

- `ServerState.updateConfiguration` removes every configuration from the first index of a request on, also when the entries are already in the log and nothing is truncated. A follower that gets an earlier part of its log again forgets a joint entry that it still holds.
- `LeaderStateImpl.restart` does not start an appender again for a server that is still catching up. `checkStaging` then finds no server that lags, and `setConfiguration` succeeds although the new server has an empty log. We saw this with `restart` called by the test, not after a real error.
- After a restart in the joint step, a server that is only in the old or only in the new half stays in `STARTING` and does not vote. A server that is only in the old half closes itself when it stands for election. If the leader is lost in this step, the group can stay without a leader.
