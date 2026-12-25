# Apache Ratis issue draft: a lost AppendEntries reply can stop a group

Status: **filed** by the maintainer on December 23, 2026 (UTC) as [RATIS-2903](https://issues.apache.org/jira/browse/RATIS-2903); the filed issue is authoritative. A [pull request](https://github.com/apache/ratis/pull/1758) is open (December 25, 2026). Its review found that it can report an entry behind a pending truncation as durable. The patch of HisarDB does not, because of M1-53. Evidence: the M1-48 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-a-heartbeat-reports-what-the-follower-holds-m1-48-approved-by-the-maintainer-on-december-23-2026). A search of the RATIS project for `keep nextIndex`, `resetClient nextIndex`, `heartbeat matchIndex` and `lost appendEntries reply` on December 23, 2026 found no report of it.

**Project:** RATIS · **Type:** Bug · **Component:** gRPC, server · **Priority (suggested):** Major (a group with a healthy majority stops)

**Summary:** After a broken connection the leader never learns that a follower has an entry whose reply was lost

**Affects versions:** 3.2.1 (reproduced); 3.3.1 not checked; master at commit 7eba84eb8 (December 23, 2026), by source inspection only, not run.

**Related:** RATIS-1909 (why `resetClient` keeps `nextIndex`), RATIS-2605 (a heartbeat must not advance `matchIndex` to the end of the follower's own log; the fix suggested here uses only the previous entry of the request), RATIS-2877 and RATIS-2878.

### Description

1. The leader sends entry `n` and moves the follower's `nextIndex` to `n + 1`. The follower writes the entry.
2. The connection breaks before the reply arrives. `AppendLogResponseHandler.onError` finds no call ID in the error, so `GrpcLogAppender.resetClient(null, ERROR)` clears the pending requests, logs `keep nextIndex (...) unchanged and retry`, and returns.
3. The new stream carries heartbeats whose previous entry is `n`. The follower has it, so they succeed. The reply to a heartbeat has `matchIndex = INVALID_LOG_INDEX` (`RaftServerImpl.appendEntriesAsync` in 3.2.1, `AppendEntriesHandler` on master), so `matchIndex` on the leader stays below `n`.

Entry `n` commits only when a later entry is sent and its reply arrives. If the leader is new and `n` is the first entry of its term, there is no later entry: the leader is not ready and rejects client requests. With three servers of which one is down, the group makes no progress, although two servers have the entry. The leader does not step down, because the heartbeats succeed.

### How it was found and reproduced

A measurement with 12 groups on three servers, 1 MiB values and slow disks found a group in this state: `next = 80`, `match = -1` on the leader, and entry 79 flushed on the follower, unchanged for two minutes.

[PointLostAppendReplyIT](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/PointLostAppendReplyIT.java) holds the follower's log write, closes the leader's channel to it (`RaftServerRpc.handleException(id, e, true)`), lets the write go on, and waits 20 s for the commit. The third server is cut off.

### Suggested fix

Let the reply to a heartbeat carry the index of the request's previous entry as `matchIndex`, if the follower has that entry with the same term **and has flushed it**. HisarDB does this for 3.2.1 in [RaftServerImpl.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/RaftServerImpl.patch) (the part marked M1-48), on top of its fix for RATIS-2877 and RATIS-2878, which computes that index.

Setting `nextIndex` back to `matchIndex + 1` in `resetClient` when the request is unknown would also work, at the cost of sending entries again.
