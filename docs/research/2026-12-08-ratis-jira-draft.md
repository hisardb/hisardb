# Three Apache Ratis issues from HisarDB probes

Status: **filed** by the maintainer on December 16, 2026, all three open at filing:

* Issue A: [RATIS-2877](https://issues.apache.org/jira/browse/RATIS-2877), the skipped-append acknowledgement.
* Issue B: [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878), the commit index while a truncation is pending.
* Issue C: [RATIS-2879](https://issues.apache.org/jira/browse/RATIS-2879), the restart cache eviction.

The text below is the draft as reviewed before filing; its `[issue A]` and `[issue B]` placeholders stand for RATIS-2877 and RATIS-2878. The filed issues are authoritative. Evidence: [research note](2026-12-08-ratis-skipped-append.md).

Issues A and B come from the skipped-append probe. Both issues use the same attachment, `RatisSkippedAppendProbe.java`. It runs every case on each run and takes the Ratis version from the classpath. Issue A uses its LONGER, EQUAL, NEWER and CONTROL cases, and issue B uses its TRUNCATE case.

Issue C (added December 14, 2026) is independent of A and B and can be filed in any order. It has no standalone attachment yet; its reproduction is an application test, and the description gives the steps for a Ratis-only test. Evidence: [research note](2026-12-10-checkpoint-image-limit.md#results), [ADR 0005 amendment](../adr/0005-ratis-append-acknowledgement-patch.md), [patch](../../ratis-patch/SegmentedRaftLog.patch).

---

## Issue A (RATIS-2877)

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

A self-contained program drives one real follower (`RaftServer` with a `BaseStateMachine` that implements `DataApi` and holds the first `flush(long)` call) and calls `appendEntriesAsync` directly, playing the leaders. It is attached as `RatisSkippedAppendProbe.java`; the cases below are its LONGER, EQUAL, NEWER and CONTROL lines. Results on 3.2.1 and on 3.3.1 with the default setting, identical in three runs of each:

| Case | Reply to B | Follower log after the flush is released | Follower commit index | Next heartbeat |
| --- | --- | --- | --- | --- |
| B = 0..3, term 1, while A = 0..2 is held | SUCCESS, matchIndex 3 | t1/0, t1/1, t1/2 | 2 | INCONSISTENCY, next 3 |
| B = 0..2, term 1 (resend), while A is held | SUCCESS, matchIndex 2, after A's flush | t1/0, t1/1, t1/2 | 2 | SUCCESS |
| B = 0..3, term 2, while A = 0..2 of term 1 is held | SUCCESS, matchIndex 3 | t1/0, t1/1, t1/2 | 2 (term 1 entries) | INCONSISTENCY, next 3 |
| B = 0..3, term 1, after A completed | SUCCESS, matchIndex 3 | t1/0 .. t1/3 | 3 | SUCCESS |

With `raft.server.log.append-entries.compose.enabled=false` on 3.3.1, the first and third cases are correct (B goes through `RaftLog.append`, which skips or truncates), but the resend case replies SUCCESS before A's entries are flushed (the follower's flush index was -1 when the reply completed): `SegmentedRaftLog.appendImpl` returns no futures for entries already in the cache, so `JavaUtils.allOf` completes at once. That acknowledges entries that are not yet durable. Disabling the compose path may also bring back the concurrent appends that RATIS-2235 serialized; we have not checked that.

### Suggested fix

Make the reply and the follower's commit depend on the log rather than on the request. After the append future completes, acknowledge the highest index of the request (its previous entry, then its entries in order) that the log holds with the same term and that is durable. Update the follower's commit index no further than that index, for heartbeats too. A request whose entries were skipped then reports what the follower really holds, and the leader resends the rest.

A bound of the flush index alone is not enough while a truncation is pending; [issue B] describes that window and the extra bound it needs. We are testing both bounds together on 3.2.1, about 70 lines in `RaftServerImpl`. With them, all the cases above are correct with and without a restart from disk.

An alternative is to not skip a colliding request but to append it after the in-flight append completes, which `RaftLog.append` already handles for overlapping and conflicting entries.

### Related

* [issue B]: the follower's commit index exceeds its durable log while a truncation is pending. Separate code path, same fix area.
* RATIS-2523 (open): the heartbeat INCONSISTENCY loop after a follower restart. Case 1 above produces the same loop after a skipped append, without a restart.
* RATIS-2278 (fixed in 3.2.0): a different race in `NavigableIndices.append` (an `IllegalStateException` on overlapping appends).
* RATIS-2605 (fixed in 3.3.0): the leader advanced `matchIndex` from a heartbeat reply's `nextIndex`. Different path: here the wrong `matchIndex` comes from the follower's reply to a request with entries.
* RATIS-2235 (fixed in 3.1.3) and RATIS-2387 (fixed in 3.2.2): serialized appends, and the switch that makes them optional.

---

## Issue B (RATIS-2878)

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major

**Summary:** Follower commit index can exceed its durable log while a log truncation is pending

**Affects versions (reproduced):** 3.2.1, and 3.3.1 with `raft.server.log.append-entries.compose.enabled` either true (the default) or false

**Affects versions (not examined):** other versions were neither run nor inspected for this issue.

**Environment of the reproduction:** Oracle Java 25.0.2 (build 25.0.2+10-LTS-69), macOS 27.2 on Apple M2 (arm64), local APFS disk, default Ratis properties except long election timeouts. The window follows from the code paths below and is not expected to depend on the platform. It was not reproduced on Linux or on another JDK.

### Description

When an AppendEntries request from a newer leader conflicts with a follower's log, `SegmentedRaftLog.appendImpl` truncates the log cache at once, under the log's write lock, and queues a `TruncateLog` task for the log worker; the new entries follow in the cache and their `WriteLog` tasks are queued after it. `TruncateLog.execute` truncates or deletes the segment files, waits for `StateMachine.DataApi.truncate`, and only then lowers the flush index (`flushIndex.setUnconditionally(lastWrittenIndex)`). Until then the flush index still covers the replaced range, while the cache already holds the new entries.

Requests with entries do not reach this window on the compose path, because each append is chained on the previous one. A heartbeat does not wait for any append. A heartbeat from the new leader whose previous entry is one of the new entries passes the consistency check against the cache, and the follower sets its commit index to `effectiveCommitIndex`, capped at the stale flush index (`RaftLogBase.updateCommitIndex` for a follower). The state machine then applies those entries.

The committed entries are the right ones, since they come from the cache and the leader reports them committed. But the follower commits and applies entries that its durable log does not hold: those indexes still hold the replaced entries on disk, or nothing. We did not test what a crash in this window leaves after a restart.

By source inspection of 3.2.1 only, not run: if `DataApi.truncate` fails after the segment files were truncated, `TruncateLog.execute` throws before it lowers the flush index, the log worker fails every later task, and the flush index stays above the truncated log for the life of the log worker, so heartbeats can keep committing up to it.

### Reproduction

The attached program `RatisSkippedAppendProbe.java` drives one real follower (`RaftServer` with a `BaseStateMachine` that implements `DataApi`) and calls `appendEntriesAsync` directly, playing the leaders. Its TRUNCATE line is this case. The state machine holds the future of `DataApi.truncate` to keep the window open deterministically; without the hold, the window lasts as long as the file truncation and `DataApi.truncate`. Results on 3.2.1 and on 3.3.1 with either compose setting, identical in three runs of each:

| Step | Follower state |
| --- | --- |
| Log t1/0..t1/2 flushed, commit index 0 | |
| B from the term 2 leader: previous (1,0), entries 1..2 of term 2; the truncation is held | flush index 2, cache t1/0, t2/1, t2/2 |
| Heartbeat at (2,2) with leaderCommit 2 | SUCCESS, commit index 2, state machine applied (2,2) |
| Release the truncation | B: SUCCESS, matchIndex 2, after B's entries are flushed |

On 3.3.1 with `raft.server.log.append-entries.compose.enabled=false`, B's own reply also completed while the flush index was 0, before B's entries were flushed. We did not examine why.

### Suggested fix

Bound the follower's commit index, for heartbeats too, by what is durable, and exclude a truncation in progress from it. One way, in `RaftServerImpl`: an append that overlaps the log records its first index before it changes the cache, and clears the record when it completes successfully. The bound is the flush index, kept below that recorded index, but never below the snapshot index. A record left by a failed append only lowers the bound. We are testing this on 3.2.1 together with the fix of [issue A]; the TRUNCATE case then commits nothing beyond index 0 in the window and commits 2 after the flush.

Lowering the flush index eagerly in `SegmentedRaftLog.truncateImpl`, under the write lock, would also close the window, but tasks queued before the `TruncateLog` can still raise the flush index again (`updateFlushedIndexIncreasingly`), so it needs care.

### Related

* [issue A]: the skipped-append acknowledgement. Its suggested fix bounds the reply and commit by the flush index and needs this bound as well.

---

## Issue C (RATIS-2879)

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major

**Summary:** After a restart, SegmentedRaftLog cannot evict the cache of closed segments above the snapshot, so replaying a log larger than the heap runs out of memory

**Affects versions (reproduced):** 3.2.1

**Affects versions (by source inspection only, not run):** master at the time of writing (the same `Math.min` in `SegmentedRaftLog.openImpl`). The code dates from RATIS-923. Other releases were not examined.

**Environment of the reproduction:** Oracle Java 25.0.2 (build 25.0.2+10-LTS-69), macOS 27.2 on Apple M2 (arm64), local APFS disk. The behavior follows from the code paths below and is not expected to depend on the platform. The failing case was not run on Linux; the fixed case passed on Linux x86-64 (GitHub Actions ubuntu runner).

### Description

At startup, `SegmentedRaftLog.openImpl` starts the log worker with

```java
fileLogWorker.start(Math.max(cache.getEndIndex(), lastIndexInSnapshot),
    Math.min(cache.getLastIndexInClosedSegments(), lastIndexInSnapshot),
    openSegmentFile);
```

The second argument becomes the worker's `safeCacheEvictIndex`. `CacheInvalidationPolicyDefault` evicts only closed segments whose end index is at or below that index. After startup the index rises only when the worker finalizes a segment it rolled itself (`FinalizeLogSegment` calls `updateToMax(endIndex)`), when it syncs with an installed snapshot, or when it truncates.

With the minimum, the index starts at the snapshot index whenever the log extends past the snapshot. The `StateMachineUpdater` then replays every entry above the snapshot through `SegmentedRaftLog.get`, and `LogSegment.loadCache` puts each closed segment it reads into the cache. None of them can be evicted until a new segment is rolled, so the cache keeps the whole replayed log. A server restarted alone, while the rest of the group keeps the term and sends no new entries for a while, holds every entry above its last snapshot on the heap.

The field comment of `safeCacheEvictIndex` and the javadoc of `CacheInvalidationPolicy`, both added by RATIS-923, describe the index as the maximum of the snapshot index and the largest index in a closed segment. The commit gives no reason for the minimum.

### Reproduction

Observed in an application that stores 1 MiB values in log entries (no state machine data) and takes snapshots rarely:

1. Three servers, segment size 4 MiB, `raft.server.log.segment.cache.num.max` 2, no snapshot.
2. Write 384 entries of 1 MiB and wait for every server to apply them.
3. Stop one follower and restart it alone with `-Xmx128m`.
4. The follower's `StateMachineUpdater` fails with `OutOfMemoryError` in `LogSegment.loadCache`, and the server closes the state machine. This happened in 3 of 3 runs on 3.2.1 and in 0 of 3 runs with the fix below. With a 1 GiB heap the replay finishes on 3.2.1, which shows the failure is the heap bound and not the log.

The same defect killed a server restarted alone over about 2 GiB of log with a 4 GiB heap in 2 of 4 attempts.

A Ratis-only test, in the style of `TestSegmentedRaftLog`: write several closed segments, close the log, open it again with a snapshot index below the first closed segment, read every entry with `get`, then call `checkAndEvictCache` and assert that the cached segment count is bounded by `segment.cache.num.max`. It fails on 3.2.1 because `getSafeCacheEvictIndex()` stays at the snapshot index.

### Suggested fix

Start the worker with the last index in a closed segment alone:

```java
fileLogWorker.start(Math.max(cache.getEndIndex(), lastIndexInSnapshot),
    cache.getLastIndexInClosedSegments(),
    openSegmentFile);
```

The segments closed at startup were read from complete files, so their cache can be evicted and reloaded; the loader returns only the entry with the requested term and index. The open segment stays out of reach, as with the minimum.

The maximum that the field comment describes is not safe here. The snapshot index can cover the open segment, for example after a snapshot of the whole log. A roll on the next term change closes that segment in the cache before the worker renames its file, and evicting it in that window makes a read of it fail, which is the race RATIS-923 fixed. The last closed index never reaches the open segment.

We run this one-line change on 3.2.1. It passes the reproduction above and our other replication tests.

### Related

* RATIS-923 (fixed): introduced `safeCacheEvictIndex` so that a segment is not evicted before its roll completes. This issue is the startup value of the same index.
* RATIS-1198: out of memory when writing a 1 GB file with the FileStore example. A write path, not the restart replay.
* RATIS-2719 (fixed after 3.2.1): a deadlock between `SegmentedRaftLog.close` and the cache eviction thread. Separate defect in the same code.
