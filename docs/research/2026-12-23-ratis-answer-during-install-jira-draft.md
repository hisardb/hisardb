# Apache Ratis issue draft: the answer during a snapshot install can name an index past the leader's log

Status: **filed** by the maintainer on December 23, 2026 (UTC) as [RATIS-2904](https://issues.apache.org/jira/browse/RATIS-2904); the filed issue is authoritative. Evidence: the [research note](2026-12-23-install-answer-past-the-leaders-log.md) and the M1-41 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-the-answer-during-an-install-m1-41-accepted-maintainer-approval-december-23-2026). A search of the RATIS project on December 23, 2026 found no report of it.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major (a follower stays behind until the leader's log grows past the wrong index)

**Summary:** A follower that is installing a snapshot replies with the end of its own log as the next index, which can lie past the leader's log and stop replication to it

**Affects versions:** 3.2.1 (reproduced in a cluster); 3.3.1 and master at commit 7eba84eb8d (December 23, 2026), by source inspection only, not run.

**Related:** RATIS-2500 (a loop of install notifications) and RATIS-2523 describe other ways into a similar state. RATIS-2657 asks for a pause between notifications.

### Description

The setup uses `raft.server.log.appender.install.snapshot.enabled=false`: the leader notifies, and the follower's state machine installs the snapshot.

1. An old leader was cut off with a long uncommitted tail. The new leader's log ends below the end of that tail and starts above the common entries, which were purged.
2. The new leader notifies the old one to install a snapshot. While the install runs, `checkInconsistentAppendEntries` refuses every append and returns `state.getNextIndex()` (master `AppendEntriesHandler.java:229-234`): the end of the follower's **own** log.
3. The leader takes that index as it is (`LogAppenderBase.getNextIndexForInconsistency`). It is not below the leader's first entry any more, so `shouldNotifyToInstallSnapshot` stops notifying. It also lies past the leader's last entry, so there is nothing to send.
4. The follower restarts during the install. It comes back at the snapshot and waits for entries. The leader sends only heartbeats, without a previous entry because it has none at that index, and the follower accepts them.

Nothing corrects the index until the leader's log grows past it. In an idle group that is never. The group has one server less meanwhile. No acknowledged write is lost.

The fault is easy to miss: if the leader steps back exactly to its first entry, its appender fails on the missing previous entry, starts again and treats the follower as a new peer, which it notifies.

### How it was found and reproduced

A randomized cluster test of HisarDB on 3.2.1 ended with a leader at `nextIndex` 3610, its own log ending at 3603 and the follower at 3588. A deterministic test repeats it: [PointInstallTailIT](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/PointInstallTailIT.java) ends at `nextIndex` 447 with the leader's log at 182. `aFollowerThatInstallsABaseNeverNamesAnEntryTheLeaderHasNot` in [RatisAppendAcknowledgementTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RatisAppendAcknowledgementTest.java) asks one follower directly.

### Suggested fix

While an install is in progress, name an index the leader cannot send from its log. `installSnapshot` is the leader's first available entry, as the notification of the running install named it:

```java
if (installSnapshot != RaftLog.INVALID_LOG_INDEX) {
  return Math.max(RaftLog.LEAST_VALID_LOG_INDEX, Math.min(state.getNextIndex(), installSnapshot - 1));
}
```

The leader then keeps notifying until the install ends, also after a restart of the follower. It notifies about 130 times a second meanwhile (measured on macOS), the rate it already has for a follower whose log ends below the leader's first entry; see RATIS-2657. A limit on the leader's side, never past its own next index, would be a second guard.

HisarDB carries this change for 3.2.1 in [RaftServerImpl.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/RaftServerImpl.patch) (the part marked M1-41).
