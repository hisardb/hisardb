# Apache Ratis issue draft: a follower can write log entries in another order than it checked them

Status: **filed** by the maintainer on December 23, 2026 (UTC) as [RATIS-2901](https://issues.apache.org/jira/browse/RATIS-2901); the filed issue is authoritative. Evidence: the [research note](2026-12-22-ratis-append-order.md) and the M1-25 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-the-order-of-a-followers-writes-m1-25-accepted-maintainer-approval-december-22-2026). A search of the RATIS project on December 22, 2026 found no report of it.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Critical (a follower can lose an entry it has acknowledged; needs a request that stalls between two statements)

**Summary:** AppendEntriesHandler queues a follower's log write after releasing the server lock, so writes can run in another order than their checks

**Affects versions:** 3.2.1 (reproduced on one follower, see below); master at commit 040eeeed5a (December 22, 2026), by source inspection only, not run. Other releases were not examined.

**Related:** RATIS-2644 fixed a third case, a write that was queued before a vote and acknowledged after it. The two cases below remain with that fix.

### Description

`AppendEntriesHandler.appendEntriesAsync` checks a request inside `synchronized (server)` (master `AppendEntriesHandler.java:127-165`): the leader's term in `recognizeLeader`, and the previous entry in `checkInconsistentAppendEntries`. It then releases the lock, waits in `future.join()` (`:166`) and only afterwards calls `appendLogTermIndices.append(entries, this::appendLog)` (`:167-168`). That method again takes two separate steps (`ServerImplUtils.java:145-151`): `alreadyExists` registers the indices, and `future.updateAndGet` chains the write. Nothing ties the order of the writes to the order of the checks, and no check is repeated when a write runs.

**Case 1: a request overtakes the one it relies on, and the follower stops appending.**

1. Request A (entries 11-12) passes the checks and registers its indices in `alreadyExists`, but has not chained its write yet.
2. Request B (previous 12, entry 13) arrives on another thread. `checkInconsistentAppendEntries` accepts its previous entry because `appendLogTermIndices.contains(previous)` is true. B registers and chains its write before A does.
3. B's write runs first and fails on the gap in `RaftLogBase` ("Difference between entry index and RaftLog's last index ... is greater than 1").
4. `NavigableIndices.future` now holds a failed future. `thenComposeAsync` on it never runs the next write, so A's write and every later one fail with the same exception. The follower keeps answering heartbeats but does not append again until it restarts.

This needs `raft.server.log.append-entries.compose.enabled=true`, because only then is a registered entry accepted as the previous one.

**Case 2: a late write of an old leader truncates an acknowledged entry.**

1. The leader of term 1 sends entry 11 of term 1. The follower checks the request and releases the lock; the thread stalls before `:167`.
2. A leader of term 2 is elected and sends its own entry 11. The follower writes and flushes it, and acknowledges it. The leader of term 2 may commit it with this acknowledgement.
3. The first thread resumes. `SegmentedRaftLog.appendImpl` finds an entry of another term at index 11 (`computeTruncateIndices` compares only for inequality), truncates it and writes the entry of term 1.

The old leader receives `NOT_LEADER` because of RATIS-2644, but the follower has already lost an entry that it acknowledged to the current leader. Until the leader finds the mismatch and sends the entry again, fewer servers hold the committed entry than the leader counted, and an election in that time can choose a leader without it. This case does not depend on the compose setting.

### How it was found and reproduced

A CI run of HisarDB on 3.2.1 showed case 1 on a real follower: request #661 (previous 184, entry 185) was written before #660 (entries 183-184), and the follower stayed at index 182.

For each case, a unit test on 3.2.1 drives one follower directly and holds a request before or after its registration. In case 1 all later appends fail. In case 2 the follower acknowledges the entry of term 2, and after a restart its log holds the entries of term 1. The tests are `anAppendNeverOvertakesTheOneItReliesOn` and `aStaleLeadersAppendNeverReplacesAnAcknowledgedEntry` in [RatisAppendAcknowledgementTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RatisAppendAcknowledgementTest.java). They fail on 3.2.1 with only HisarDB's earlier patches and pass with the change below. No lost write was observed in a cluster.

### Suggested fix

1. Call `appendLogTermIndices.append(...)` inside the `synchronized (server)` block that checked the request, so that writes are chained in the order of the checks. The chained write must then wait for the future of `changeToFollowerAndPersistMetadata`, which today is joined first.
2. When a chained write runs, take the server lock and check again, in the same hold in which the entries enter the log, that the current term is still the request's `leaderTerm` and that the log contains the previous entry. If the term has changed, drop the write; the reply is `NOT_LEADER` already (RATIS-2644). If the previous entry is missing, fail only this request.
3. Do not let a failed write fail the later ones: chain with `handle` instead of `thenCompose` on the earlier result. The check of the previous entry in step 2 replaces what the failed future protected.

With the compose setting off, `state.getLog().append(entries)` needs the same: the call has to be in the lock hold that checked the request.

HisarDB carries this change for 3.2.1 in [RaftServerImpl.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/RaftServerImpl.patch) (the parts marked M1-25). The lock is then held while entries enter the log cache and the log worker's queue, but not during the flush.
