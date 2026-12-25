# Apache Ratis issue draft: a new leader counts entries it has not written while its log still truncates

Status: **filed** by the maintainer on December 25, 2026 as [RATIS-2908](https://issues.apache.org/jira/browse/RATIS-2908); the filed issue is authoritative. Evidence: the M1-53 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-the-log-bounds-the-flush-index-during-a-truncation-m1-53-approved-by-the-maintainer-on-december-24-2026). It has the same cause as [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878), which describes only the follower's side. Link the two.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Critical (a committed entry can have one durable copy in a group of three; needs a slow disk and an election at that moment)

**Summary:** A new leader counts its own entries toward the majority before it wrote them, if its log is still truncating when it is elected

**Affects versions:** 3.2.1 (reproduced with the released jar); master at commit 93e88e85e1 (December 24, 2026), by source inspection only, not run. Other releases were not examined.

### Description

`SegmentedRaftLog.truncateImpl` changes the cache at once and queues a `TruncateLog` task. The worker lowers `flushIndex` only when that task ends (`flushIndex.setUnconditionally(...)` in `TruncateLog.execute`). Until then, `getFlushIndex()` still covers the entries that were replaced.

`LeaderStateImpl.updateCommit` takes the leader's own share of the majority from `raftLog::getFlushIndex`. If a server becomes leader in that window, its new entries at the same indices count as flushed although none of them is written.

**The order of events**, with three servers:

1. Follower B holds entries 3 to 5 of an old term, flushed. The leader of a later term sends other entries from 3 on. B changes its cache and queues the truncation. Its disk is slow, so the task waits.
2. A vote request of a later term (not a pre-vote) reaches B. B replaces its `FollowerState`, and with it the `outstandingOp` count that keeps a follower with an append in progress from starting an election.
3. No leader is heard for an election timeout. B starts an election and wins. Its flush index is still 5.
4. B sends its entries from 3 on to C. C writes and acknowledges them.
5. B counts itself (flush index 5) and C, and commits up to 5. The state machine applies the entries and clients get their answers.

The only durable copy is on C. If C is lost, or if B and C lose power and only B returns, an acknowledged write is gone.

`TransferLeadership` could open the same window without step 2, because a server accepts `StartLeaderElection` with an append in progress. A correct leader does not send it before the server has acknowledged the whole log.

### How it was found and reproduced

It was found by reading the source. A test starts two real servers of a group of three, holds the log worker of one before its `TruncateLog`, and lets that server win an election, once through step 2 and once through a `StartLeaderElection` request. With the released 3.2.1 jar both cases fail: the leader commits up to index 5 and has written nothing from 3 on. The test is `aNewLeaderDoesNotCountAnEntryBehindAPendingTruncation` in [RatisAppendAcknowledgementTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RatisAppendAcknowledgementTest.java). No loss of data was produced; the test shows the commit without the leader's copy.

### Suggested fix

Let the log bound the index itself. Before `truncateImpl` changes the cache, register the first truncated index. Remove it after `TruncateLog` has lowered `flushIndex`. `getFlushIndex()` returns the lower of `flushIndex` and the lowest registered index minus one, and reads the registered indices first. Leaders and followers then read the same bounded value, which also closes the follower's side in RATIS-2878.

HisarDB carries this for 3.2.1 in [SegmentedRaftLogWorker.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/SegmentedRaftLogWorker.patch) and [SegmentedRaftLog.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/SegmentedRaftLog.patch) (the parts marked M1-53).
