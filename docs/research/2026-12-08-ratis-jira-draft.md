# Draft: Apache Ratis issue for the skipped-append acknowledgement

Status: draft for the maintainer to review and file. Not submitted. Before attaching the probe, remove the lines of its header comment that refer to this repository. Evidence: [research note](2026-12-08-ratis-skipped-append.md).

---

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Critical

**Summary:** Follower acknowledges and commits entries it skipped when an AppendEntries request starts at the index of an append still in flight

**Affects versions (reproduced):** 3.2.1, 3.3.1 (with `raft.server.log.append-entries.compose.enabled` at its default, true)

**Affects versions (by source inspection only, not run):** 3.2.0, 3.2.2, 3.3.0, and master at the time of writing (the code moved to `AppendEntriesHandler` in RATIS-2737 without a change in behavior). 3.1.3 does not contain `NavigableIndices` and was not examined further.

**Environment of the reproduction:** Oracle Java 25.0.2 (build 25.0.2+10-LTS-69), macOS 27.2 on Apple M2 (arm64), local APFS disk, default Ratis properties except long election timeouts. The defect follows from the code paths below and is not expected to depend on the platform. It was not reproduced on Linux or on another JDK.

### Description

When the compose path is enabled (the default), `RaftServerImpl.appendLog` (3.2.x, 3.3.x) registers each request's runs of same-term entries in `NavigableIndices`, keyed by start index. If a run with the same start index is already registered by an append in flight, `NavigableIndices.append` / `alreadyExists` reverts and the request's entries are not appended; the request waits for the future of the latest append instead.

The success reply then sets `matchIndex` to the index of the request's last entry, and the follower updates its commit index from the leader's commit index bounded by the request's last index (`ServerImplUtils.effectiveCommitIndex`, then capped at the flush index). Neither depends on which entries were appended. Two consequences follow:

1. **Longer request, same term.** Request A carries entries 0..2 and is still being flushed; request B carries entries 0..3 of the same term. B is not appended, but its reply is SUCCESS with `matchIndex` 3. The follower's log ends at 2. The leader records `matchIndex` 3 for the follower and counts it toward the commit majority (`LeaderStateImpl.updateCommit` takes the majority minimum of follower match indexes and the leader's flush index). The next heartbeat with previous entry (term, 3) gets INCONSISTENCY with next index 3, and `LogAppenderBase.getNextIndexForInconsistency` replaces that hint with `matchIndex + 1`, so on an idle group the leader never resends entry 3 (the loop reported in RATIS-2523).
2. **Request from a newer leader.** Request A carries entries 0..2 of term 1 and is still being flushed; the leader of term 2 sends B with entries 0..3 of term 2. The start index collides regardless of term, B is not appended, and B's reply is SUCCESS with `matchIndex` 3. With `leaderCommit` 3 in B, the follower sets its commit index to 2 and so commits the **term 1** entries 0..2 that the term 2 leader had replaced. The state machine then applies entries that are not committed in the group.

Case 1 lets a commit rest on a voter that lacks the entry: with one voter of three down, an entry can be reported committed while only the leader holds it. Case 2 can make a follower apply entries that diverge from the committed log.

Requests with the same start index reach a follower in practice when the leader resends from an earlier index (an INCONSISTENCY reply that resets the next index while earlier requests are still being processed, or a stream reset) or when leadership changes while an append from the old leader is in flight. We observed case 1 once in an integration test: a restarted follower held entries up to N-1, the leader's heartbeats assumed N, and the follower was stuck for 90 seconds on an idle group; the follower had received the same range twice, 7 ms apart.

### Reproduction

A self-contained program drives one real follower (`RaftServer` with a `BaseStateMachine` that implements `DataApi` and holds the first `flush(long)` call) and calls `appendEntriesAsync` directly, playing the leaders. It is attached as `RatisSkippedAppendProbe.java`. Results on 3.2.1 and on 3.3.1 with the default setting, identical in three runs of each:

| Case | Reply to B | Follower log after the flush is released | Follower commit index | Next heartbeat |
| --- | --- | --- | --- | --- |
| B = 0..3, term 1, while A = 0..2 is held | SUCCESS, matchIndex 3 | t1/0, t1/1, t1/2 | 2 | INCONSISTENCY, next 3 |
| B = 0..2, term 1 (resend), while A is held | SUCCESS, matchIndex 2, after A's flush | t1/0, t1/1, t1/2 | 2 | SUCCESS |
| B = 0..3, term 2, while A = 0..2 of term 1 is held | SUCCESS, matchIndex 3 | t1/0, t1/1, t1/2 | 2 (term 1 entries) | INCONSISTENCY, next 3 |
| B = 0..3, term 1, after A completed | SUCCESS, matchIndex 3 | t1/0 .. t1/3 | 3 | SUCCESS |

With `raft.server.log.append-entries.compose.enabled=false` on 3.3.1, the first and third cases are correct (B goes through `RaftLog.append`, which skips or truncates), but the resend case replies SUCCESS before A's entries are flushed (the follower's flush index was -1 when the reply completed): `SegmentedRaftLog.appendImpl` returns no futures for entries already in the cache, so `JavaUtils.allOf` completes at once. That acknowledges entries that are not yet durable. Disabling the compose path may also bring back the concurrent appends that RATIS-2235 serialized; we have not checked that.

### A related window: commit index above the durable log during a truncation

This may deserve a separate issue. When a request from a newer leader conflicts with the follower's log, `SegmentedRaftLog.appendImpl` truncates the cache at once and queues a `TruncateLog` task, and the new entries follow in the cache. `TruncateLog.execute` truncates the segment files, waits for `StateMachine.DataApi.truncate`, and only then lowers the flush index (`flushIndex.setUnconditionally`); the new entries are written after that. Until then the flush index still covers the replaced range.

A heartbeat does not wait for the append. In that window, a heartbeat from the new leader whose previous entry is one of the new entries passes the consistency check against the cache. The follower then sets its commit index to `effectiveCommitIndex`, capped at the stale flush index. Requests with entries are not affected, because the compose path chains each append on the previous one.

Reproduced on 3.2.1 and on 3.3.1 with either compose setting, three runs each, with the state machine holding the truncate future:

| Step | Follower state |
| --- | --- |
| Log t1/0..t1/2 flushed, commit index 0 | |
| B from the term 2 leader: previous (1,0), entries 1..2 of term 2, truncation held | flush index 2, cache t1/0, t2/1, t2/2 |
| Heartbeat at (2,2) with leaderCommit 2 | SUCCESS, commit index 2, state machine applied (2,2) |
| Release the truncation | B: SUCCESS matchIndex 2 after its flush |

The committed entries are the right ones, since they come from the cache and the leader reports them committed. But the follower commits and applies entries that its durable log does not hold: index 1..2 holds the truncated term 1 entries or nothing. We did not test what a crash in this window leaves after a restart.

On 3.3.1 with `raft.server.log.append-entries.compose.enabled=false`, B's own reply also completed while the flush index was 0, before B's entries were flushed. We did not examine why.

### Suggested fix

Make the reply and the follower's commit depend on the log rather than on the request. After the append future completes, acknowledge the highest index of the request (its previous entry, then its entries in order) that the log holds with the same term and that is durable. Update the follower's commit index no further than that index, for heartbeats too. A request whose entries were skipped then reports what the follower really holds, and the leader resends the rest.

"Durable" must exclude a truncation in progress, not just compare with the flush index: an append that overlaps the log can mark its first index before it changes the cache and clear the mark when it completes. The bound is then the flush index, kept below that mark, but never below the snapshot index.

We are testing this change on 3.2.1, about 70 lines in `RaftServerImpl`. With it, all the cases above, including the truncation window, are correct with and without a restart from disk.

An alternative for the skipped append is to not skip a colliding request but to append it after the in-flight append completes, which `RaftLog.append` already handles for overlapping and conflicting entries. That alone would not close the truncation window.

### Related

* RATIS-2523 (open): the heartbeat INCONSISTENCY loop after a follower restart. Case 1 above produces the same loop after a skipped append, without a restart.
* RATIS-2278 (fixed in 3.2.0): a different race in `NavigableIndices.append` (an `IllegalStateException` on overlapping appends).
* RATIS-2605 (fixed in 3.3.0): the leader advanced `matchIndex` from a heartbeat reply's `nextIndex`. Different path: here the wrong `matchIndex` comes from the follower's reply to a request with entries.
* RATIS-2235 (fixed in 3.1.3) and RATIS-2387 (fixed in 3.2.2): serialized appends, and the switch that makes them optional.

The probe program covers all the cases above; it takes the Ratis version from the classpath.
