# Ratis acknowledges and commits entries of an append it skipped

**Task.** M1-05 in the [backlog](../BACKLOG.md). **Questions.** Does a Ratis follower reply SUCCESS with a `matchIndex` that covers entries it never wrote, as the [parallel execution analysis](2026-12-07-integration-execution.md#a-follower-that-acknowledges-an-entry-it-never-wrote) inferred from the source and one failed run? Which mitigation removes it, at what cost? The decision is proposed in [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md).

**Answers.**

* Yes, deterministically, on Ratis 3.2.1 and on 3.3.1, the newest release, with its default setting. When an append request starts at the index of one still in flight, the follower skips it and acknowledges its last index anyway.
* If the request comes from a newer leader, the follower also commits the older term's entries that the newer leader replaced.
* Turning off 3.3.1's compose path removes both but acknowledges a resent range before it is flushed.
* A 30-line patch of 3.2.1's `RaftServerImpl` makes every case correct.
* HisarDB-level data loss has **not** been shown experimentally. The evidence is the follower-level probe, the source of the leader's commit rule, and one integration run in which a follower held fewer entries than the leader recorded and stayed stuck.

## Method

[RatisSkippedAppendProbe](../../scripts/research/RatisSkippedAppendProbe.java) starts one real Ratis server as a follower in a three-peer group whose other two peers do not run, with 60-second election timeouts so that it stays a follower. The probe plays the leaders and calls the follower's `appendEntriesAsync` directly, bypassing the gRPC transport. The follower's state machine holds the first log flush (`StateMachine.DataApi.flush`), which keeps request A (entries 0 to 2 of term 1) in flight and registered while request B arrives. B's leader reports B's entries as committed (`leaderCommit` = B's last index).

| Case | Request B |
| --- | --- |
| LONGER | entries 0..3 of term 1, while A is held |
| EQUAL | entries 0..2 of term 1 (a resend of A), while A is held |
| NEWER | entries 0..3 of term 2 from the next leader, while A is held |
| CONTROL | entries 0..3 of term 1, after A completed |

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

Java 25.0.2, macOS ARM64. Three runs per configuration gave the same values, as did six earlier runs of LONGER and CONTROL on 3.2.1.

| Configuration | LONGER | EQUAL | NEWER | CONTROL |
| --- | --- | --- | --- | --- |
| 3.2.1 | **UNSAFE**: acknowledges 3, log ends at 2, heartbeat INCONSISTENCY | SAFE | **UNSAFE**: acknowledges term 2 entries 0..3, commits term 1 entries 0..2 | SAFE |
| 3.3.1, compose default (true) | **UNSAFE**, as 3.2.1 | SAFE | **UNSAFE**, as 3.2.1 | SAFE |
| 3.3.1, compose false | SAFE | **UNSAFE**: acknowledges 2 with flush index -1 | SAFE (truncates to term 2) | SAFE |
| 3.2.1 with the patch | SAFE: acknowledges 2 | SAFE | SAFE: acknowledges nothing (-1), commits nothing | SAFE |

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

The [issue draft](2026-12-08-ratis-jira-draft.md) is for the maintainer to file.

## Mitigations compared

| Option | Safety evidence | Measured cost (median of 3) | Maintenance |
| --- | --- | --- | --- |
| Stay on 3.2.1 | **Unsafe**: LONGER and NEWER (probe) | baseline: 300 sequential puts 6.55 s; 1,500 puts with 64 in flight 23.19 s | none |
| 3.3.1, compose default | **Unsafe**: LONGER and NEWER (probe) | not measured | a baseline upgrade that fixes nothing here |
| 3.3.1, compose off | **Unsafe**: EQUAL acknowledges before the flush (probe). The serialization that RATIS-2235 added is gone; its effect here is unchecked | 6.67 s; 24.54 s (+6%) | baseline upgrade plus a setting; data written by 3.2.1 restarts (above); the full suite was not run on 3.3.1; still needs a fix for EQUAL |
| 3.2.1, at most one append in flight per follower (`raft.grpc.server.leader.outstanding.appends.max=1`) | **Insufficient by construction**: NEWER involves one request from each leader, and a leader drops pending requests on a timeout, INCONSISTENCY or stream reset while the follower keeps processing them (`GrpcLogAppender`), so a resend can still collide. The probe cannot apply a leader setting | 6.31 s; 24.01 s (+4%). Estimate, not measured: on a real network each follower would get one request per round trip, a much larger loss | a setting |
| **3.2.1 with the patch** | **Safe** in all four cases, with restart from disk (probe, `RatisAppendAcknowledgementTest`). The full suite passes locally | 6.54 s; 23.76 s (+2%) | a 30-line patch in the `hisardb-ratis-server` module, re-applied for every Ratis version until upstream fixes the defect |

The measurement ([PointWriteThroughputProbe](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointWriteThroughputProbe.java), [ratis_variant_throughput.sh](../../scripts/research/ratis_variant_throughput.sh)) has these conditions:

* one three-voter in-process group on one laptop disk, over loopback, with 1 KiB values;
* three rounds with the variants interleaved, after 200 warmup puts;
* variant order: upstream, patched, one-in-flight, 3.3.1. The patched variant always ran second, so its 2% difference is within the possible order effect;
* one ack-probe run overlapped the first round.

It is fsync-bound (about 46 sequential puts per second) and cannot resolve small CPU costs. The patch adds, per reply, one term lookup per entry of the request in the log's in-memory cache; that cost is estimated as negligible, not measured. A full benchmark is M4's work.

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
