# Ratis acknowledges and commits entries of an append it skipped

**Task.** M1-05 in the [backlog](../BACKLOG.md). **Questions.** Does a Ratis follower reply SUCCESS with a `matchIndex` that covers entries it never wrote, as the [parallel execution analysis](2026-12-07-integration-execution.md#a-follower-that-acknowledges-an-entry-it-never-wrote) inferred from the source and one failed run? Which mitigation removes it, at what cost? The decision is proposed in [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md).

**Answers.**

* Yes, deterministically, on Ratis 3.2.1 and on 3.3.1, the newest release, with its default setting. When an append request starts at the index of one still in flight, the follower skips it and acknowledges its last index anyway.
* If the request comes from a newer leader, the follower also commits the older term's entries that the newer leader replaced.
* Turning off 3.3.1's compose path removes both but acknowledges a resent range before it is flushed.
* Separately, while a newer leader's truncation is pending, 3.2.1 and 3.3.1 followers commit and apply entries that their durable log does not hold: a heartbeat raises the commit index up to a flush index that the truncation has not yet lowered. The first version of the patch had the same window.
* A patch of 3.2.1's `RaftServerImpl` of about 70 lines makes all five cases correct. It acknowledges and commits only the durable, term-matching prefix of a request, and it bounds that prefix below an overlapping append still in progress.
* Below a snapshot the patch does not hold a follower back: Ratis refuses such requests before the append with the snapshot's next index, and the patch counts the snapshot index as durable (source and test).
* HisarDB-level data loss has **not** been shown experimentally. The evidence is the follower-level probe, the source of the leader's commit rule, and one integration run in which a follower held fewer entries than the leader recorded and stayed stuck.

## Method

[RatisSkippedAppendProbe](../../scripts/research/RatisSkippedAppendProbe.java) starts one real Ratis server as a follower in a three-peer group whose other two peers do not run, with 60-second election timeouts so that it stays a follower. The probe plays the leaders and calls the follower's `appendEntriesAsync` directly, bypassing the gRPC transport. The follower's state machine holds the first log flush (`StateMachine.DataApi.flush`), which keeps request A (entries 0 to 2 of term 1) in flight and registered while request B arrives. B's leader reports B's entries as committed (`leaderCommit` = B's last index).

| Case | Request B |
| --- | --- |
| LONGER | entries 0..3 of term 1, while A is held |
| EQUAL | entries 0..2 of term 1 (a resend of A), while A is held |
| NEWER | entries 0..3 of term 2 from the next leader, while A is held |
| CONTROL | entries 0..3 of term 1, after A completed |
| TRUNCATE | see below |

In TRUNCATE the follower holds entries 0..2 of term 1, flushed, with 0 committed. The term 2 leader sends B (previous (1,0), entries 1..2 of term 2), which truncates the log at 1. The state machine holds the truncation (`StateMachine.DataApi.truncate`), which the log worker waits for after it truncates the segment file and before it lowers the flush index; B's entries are written only after that. While the truncation is held:

* the term 2 leader sends heartbeat H at (2,2), reporting 2 as committed;
* it also sends request R with entry 3.

The probe records the follower's flush index, commit index and last applied entry in that window, and whether R completed. Then it releases the truncation and applies the checks below to B and R. TRUNCATE is SAFE when, in addition, the follower commits nothing above index 0 in the window: index 0 is the only entry of the committed log that it holds durably then.

For each case the probe records:

* B's reply and the follower's flush index when that reply completed;
* the follower's commit index;
* the term and content of every log entry after the flush is released, and again after a restart from disk;
* the reply to the heartbeat B's leader sends next, whose previous entry is (B's term, the acknowledged index).

A case is SAFE when three things hold:

* every acknowledged index was flushed before the reply and holds B's entry on disk;
* every committed index holds B's entry;
* the next heartbeat succeeds.

The run commands are in the probe's header. The system property `probe.compose` sets `raft.server.log.append-entries.compose.enabled`.

## Results

Oracle Java 25.0.2 (build 25.0.2+10-LTS-69), macOS 27.2 on Apple M2 (ARM64). Three runs per configuration gave the same values, as did six earlier runs of LONGER and CONTROL on 3.2.1. The first patch version ran TRUNCATE once.

| Configuration | LONGER | EQUAL | NEWER | CONTROL | TRUNCATE |
| --- | --- | --- | --- | --- | --- |
| 3.2.1 | **UNSAFE**: acknowledges 3, log ends at 2, heartbeat INCONSISTENCY | SAFE | **UNSAFE**: acknowledges term 2 entries 0..3, commits term 1 entries 0..2 | SAFE | **UNSAFE**: commits and applies (2,2) in the window |
| 3.3.1, compose default (true) | **UNSAFE**, as 3.2.1 | SAFE | **UNSAFE**, as 3.2.1 | SAFE | **UNSAFE**, as 3.2.1 |
| 3.3.1, compose false | SAFE | **UNSAFE**: acknowledges 2 with flush index -1 | SAFE (truncates to term 2) | SAFE | **UNSAFE**: as 3.2.1, and acknowledges B with flush index 0 |
| 3.2.1, first patch version | SAFE | SAFE | SAFE | SAFE | **UNSAFE**, as 3.2.1 |
| 3.2.1 with the patch | SAFE: acknowledges 2 | SAFE | SAFE: acknowledges nothing (-1), commits nothing | SAFE | SAFE: commit stays 0 in the window |

In every TRUNCATE run, R completed only after the truncation was released and was acknowledged after its flush. B and R were acknowledged correctly except on 3.3.1 with compose off. The mechanism of that early acknowledgement was not examined; 3.3.1 with compose off does not chain appends (`appendLog`).

## Mechanism

From the 3.2.1 and 3.3.1 sources and the 3.2.1 bytecode of `ServerImplUtils.NavigableIndices`:

* **Skip.** With the compose path (the only path in 3.2.0 and 3.2.1, the default from 3.2.2), `appendLog` registers each run of same-term entries of a request by its start index only. If a run's start index is already registered by an append in flight, the request's entries are not appended and the request waits for the latest append's future.
* **Reply and commit.** The SUCCESS reply sets `matchIndex` to the request's last index. The follower's commit index follows the leader's commit index bounded by the request (`ServerImplUtils.effectiveCommitIndex`), capped at its flush index. Neither looks at which entries were appended, so in NEWER the follower commits its term 1 entries at the indexes the term 2 leader sent.
* **Leader.** A SUCCESS reply raises the follower's `matchIndex` (`FollowerInfoImpl.updateMatchIndex`, never lowered), and `LeaderStateImpl.updateCommit` commits the majority minimum of the followers' match indexes and the leader's flush index. An INCONSISTENCY reply to a heartbeat is answered with `matchIndex + 1` when that is larger (`LogAppenderBase.getNextIndexForInconsistency`), so after LONGER the leader never resends the missing entry on an idle group: the loop of the open [RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523) and the stuck follower of the failed integration run.
* **Compose off (3.2.2 and later).** Each request goes directly to `RaftLog.append` under the log's write lock. `SegmentedRaftLogCache.computeTruncateIndices` skips entries already present with the same term and truncates at the first conflicting term, so LONGER and NEWER are handled. But `SegmentedRaftLog.appendImpl` returns futures only for newly appended entries; for a resend of entries still in flight the list is empty, `JavaUtils.allOf` completes at once, and the reply acknowledges entries before they are flushed.

Overlapping requests reach a follower in a running group in two ways:

* The leader resends from an earlier index while the follower is still processing the earlier requests. In 3.2.1 `GrpcLogAppender` does this after an INCONSISTENCY reply, which resets the next index and clears pending requests, and after a stream error (`resetClient`).
* Leadership changes while the old leader's append is in flight.

The failed integration run streamed the same range twice, 7 ms apart, after a follower restart.

### A pending truncation

From the 3.2.1 source (`SegmentedRaftLog`, `SegmentedRaftLogWorker`, `RaftLogBase`, `RaftServerImpl`); 3.3.1 behaves the same in the probe:

* `SegmentedRaftLog.appendImpl` finds the first conflicting term (`computeTruncateIndices`) and calls `truncate`. Under the log's write lock, `truncateImpl` truncates the cache and queues a `TruncateLog` task, then the new entries are added to the cache and their write tasks queued.
* The single log worker runs `TruncateLog.execute`: it deletes or truncates the segment files, waits for the state machine's truncate future, and only then sets the flush index down to the last kept entry (`flushIndex.setUnconditionally`). The new entries are written and flushed after that.
* Until then the flush index still covers the replaced range, while the cache holds the new entries.
* Requests with entries cannot use that window. With the compose path, `appendLog` chains each append on the previous append's future, so a later request's append starts only after the truncating append has completed. A skipped request waits for that same future.
* A heartbeat does not wait (its append future is already complete). Upstream, it sets the commit index to `effectiveCommitIndex`, capped at the flush index. In the patch's first version it used `durableMatchIndex`, which accepted a previous entry at or below the flush index. Either way the follower commits, and its state machine applies, entries at indexes whose durable content is the truncated older term or nothing.
* The committed entries are the right ones (they come from the cache, and the leader reports them committed), but the follower's durable log does not hold them. What a crash in that window leaves on restart was not tested.
* The patch now marks an append that overlaps the log before it changes the cache and clears the mark when the append completes. `durableMatchIndex` reads the terms first and then bounds the result below the mark. A term read from a range that a concurrent overlapping append changed is therefore excluded.

### Snapshots and installs

From the 3.2.1 source; the `aFollowerAfterASnapshotAcknowledgesTheResendFromIt` test drives the restart case:

* `checkInconsistentAppendEntries` refuses a request whose first entry is at or below the higher of the snapshot index and the commit index, before any append. It replies INCONSISTENCY with that index plus one, as upstream. The patch does not see such a request.
* A previous entry equal to the snapshot passes `ServerState.containsTermIndex`, which checks the installed and the latest snapshot. The patch counts every index at or below `ServerState.getSnapshotIndex` as durable, so a request from the snapshot on is acknowledged to its last flushed entry.
* After an install, `SegmentedRaftLog.onSnapshotInstalled` calls `syncWithSnapshot`, which sets the flush index to the snapshot index. After a restart over a snapshot, the log worker starts with the flush index at the higher of the last log entry and the snapshot index.
* In the test, a follower restored from a snapshot at (1,4) with an empty log answers a request with entries 3..6 with INCONSISTENCY and next index 5. It acknowledges a heartbeat at (1,4), acknowledges the resend of 5..6 with `matchIndex` 6 after its flush, and commits 6. It passes on upstream and patched 3.2.1 alike.
* The follower-install integration classes, which pass with the patch locally and in CI, exercise the install path.

### Versions

| Version | Skip on start-index collision | Compose switch (default) | `matchIndex` = request's last index | Evidence |
| --- | --- | --- | --- | --- |
| 3.1.3 | no `NavigableIndices` | none | yes | source |
| 3.2.0 | yes | none | yes | source |
| 3.2.1 | yes | none | yes | **probe** |
| 3.2.2 | yes | yes (true) | yes | source |
| 3.3.0 | yes | yes (true) | yes | source |
| 3.3.1 | yes | yes (true) | yes | **probe** |
| master, December 8, 2026 | yes (moved to `AppendEntriesHandler`, RATIS-2737) | yes (true) | yes | source |

### Related upstream records

Read from the Apache JIRA REST API on December 8, 2026. None reports this defect.

* [RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523): open; affects 3.2.0 to 3.2.2. The heartbeat INCONSISTENCY loop after a follower restarts with an empty log. LONGER produces the same loop without a restart.
* [RATIS-2278](https://issues.apache.org/jira/browse/RATIS-2278): fixed in 3.2.0. A validation race in `NavigableIndices.append`, which threw on overlapping appends; it is not about the reply.
* [RATIS-2605](https://issues.apache.org/jira/browse/RATIS-2605): fixed in 3.3.0. The leader advanced `matchIndex` from a heartbeat reply's next index. Here the wrong `matchIndex` comes from the follower's reply to a request with entries.
* [RATIS-2235](https://issues.apache.org/jira/browse/RATIS-2235): fixed in 3.1.3. Serializes follower appends ("Already running a method" errors, RATIS-2208).
* [RATIS-2387](https://issues.apache.org/jira/browse/RATIS-2387): fixed in 3.2.2. Makes the serialized path optional after a write slowdown of up to 30% in Apache Ozone, which links an issue that turns it off by default.

The maintainer filed the [issue drafts](2026-12-08-ratis-jira-draft.md) on December 16, 2026: the skipped append as [RATIS-2877](https://issues.apache.org/jira/browse/RATIS-2877) and the pending truncation as [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878).

## Mitigations compared

| Option | Safety evidence | Measured cost (median of 3) | Maintenance |
| --- | --- | --- | --- |
| Stay on 3.2.1 | **Unsafe**: LONGER and NEWER (probe) | baseline: 300 sequential puts 6.55 s; 1,500 puts with 64 in flight 23.19 s | none |
| 3.3.1, compose default | **Unsafe**: LONGER and NEWER (probe) | not measured | a baseline upgrade that fixes nothing here |
| 3.3.1, compose off | **Unsafe**: EQUAL acknowledges before the flush (probe). The serialization that RATIS-2235 added is gone; its effect here is unchecked | 6.67 s; 24.54 s (+6%) | baseline upgrade plus a setting; data written by 3.2.1 restarts (above); the full suite was not run on 3.3.1; still needs a fix for EQUAL |
| 3.2.1, at most one append in flight per follower (`raft.grpc.server.leader.outstanding.appends.max=1`) | **Insufficient by construction**: NEWER involves one request from each leader, and a leader drops pending requests on a timeout, INCONSISTENCY or stream reset while the follower keeps processing them (`GrpcLogAppender`), so a resend can still collide. The probe cannot apply a leader setting | 6.31 s; 24.01 s (+4%). Estimate, not measured: on a real network each follower would get one request per round trip, a much larger loss | a setting |
| **3.2.1 with the patch** | **Safe** in all five cases, with restart from disk (probe, `RatisAppendAcknowledgementTest`). The full suite passes locally | 6.54 s; 23.76 s (+2%), measured with the first patch version | a patch of about 70 lines in the `hisardb-ratis-server` module, re-applied for every Ratis version until upstream fixes the defect |

The measurement ([PointWriteThroughputProbe](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointWriteThroughputProbe.java), [ratis_variant_throughput.sh](../../scripts/research/ratis_variant_throughput.sh)) has these conditions:

* one three-voter in-process group on one laptop disk, over loopback, with 1 KiB values;
* three rounds with the variants interleaved, after 200 warmup puts;
* variant order: upstream, patched, one-in-flight, 3.3.1. The patched variant always ran second, so its 2% difference is within the possible order effect;
* one ack-probe run overlapped the first round.

It is fsync-bound (about 46 sequential puts per second) and cannot resolve small CPU costs. The patch adds, per reply, one term lookup per entry of the request in the log's in-memory cache. The truncation bound adds one atomic read per reply and two atomic writes per overlapping append. It was added after the measurement and not measured. Both costs are estimated as negligible. A full benchmark is M4's work.

## Restart compatibility

[PointRestartCompatibilityProbe](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointRestartCompatibilityProbe.java) is a main program in the test sources, not a test. Its `create` phase:

* runs three child voters with the purging and install profile;
* writes 200 keys and publishes a checkpoint on every voter, after which Ratis took a snapshot and purged the log below 367;
* writes 100 more keys into the retained log, then stops the voters in order.

Its `verify` phase:

* restarts the voters from those directories and requires each to restore from its published base;
* reads all 300 keys through committed reads;
* writes 50 more keys, then requires three equal stores holding the 350 values.

| Data created by | Restarted by | Result |
| --- | --- | --- |
| `main` (upstream 3.2.1), commit 3b99a5a | this branch (patched 3.2.1) | COMPATIBLE: bases 403, 404, 404; 350 values; equal stores |
| `main` (upstream 3.2.1), commit 3b99a5a | `main` built with `-Dratis.version=3.3.1` | COMPATIBLE, the same values |

The patch changes no file format, so the first row is the expected result. The second row is evidence for a later upgrade, not for the proposed decision. The full test suite was not run on 3.3.1.

## Limits

* Every probe drives one follower directly: no leader, no gRPC transport, no HisarDB state machine. The leader-side consequences are read from the source.
* macOS ARM64 only. The mechanism is platform independent; Linux runs are limited to the regression test in CI.
* The patch's liveness after a newer-term collision (the leader stepping back entry by entry) and after a lower `matchIndex` is argued from the 3.2.1 leader source and covered only indirectly by the integration suite.
