# ADR 0005 | Patch the Ratis follower append acknowledgement

**Status** Accepted (M1-05; maintainer approval, December 8, 2026, conditional on the truncation and snapshot checks below, which pass). It changes the [ADR 0001](0001-baseline.md) baseline: HisarDB runs Apache Ratis 3.2.1 with patched server classes instead of the unmodified release: `RaftServerImpl` (M1-05) and, by the amendment below, `SegmentedRaftLog` (M1-12; maintainer approval, December 14, 2026). Evidence: [research note](../research/2026-12-08-ratis-skipped-append.md).

## Context

A Ratis follower that receives an AppendEntries request whose start index matches an append still in flight skips the request's entries and waits for the earlier append. Its reply then acknowledges the request's last index, and it commits up to the leader's commit index within the request, whatever it appended. A deterministic probe reproduced this on 3.2.1 and 3.3.1 (the newest release, with its default setting):

* **Longer request.** The follower acknowledged entry 3 while its log ended at 2. The leader counts that acknowledgement toward commit, so an entry can be reported committed while only the leader holds it, and the follower's next heartbeat loops on INCONSISTENCY (as in RATIS-2523).
* **Request from a newer leader.** The follower acknowledged term 2 entries 0..3 and committed entries 0..2 of term 1, which the term 2 leader had replaced. It can apply entries that are not in the committed log.
* **Pending truncation.** While a newer leader's truncation waits in the log worker, the flush index still covers the replaced range and the cache already holds the new entries. A heartbeat then raises the follower's commit index above what its durable log holds, and the state machine applies those entries. The committed content is right, but it is not durable on the follower. This is a separate upstream behavior, reproduced on 3.2.1 and 3.3.1.

Raft safety and every HisarDB point, recovery and scan guarantee rest on a voter acknowledging only entries it holds durably. The defect is in the replication layer, independent of the HisarDB state machine. HisarDB-level data loss has not been shown experimentally: the cluster evidence is one integration run in which a follower held fewer entries than the leader recorded and stayed stuck, and no lost write was observed.

## Decision

Build `hisardb-ratis-server`, a reactor module that is the upstream `ratis-server-3.2.1.jar` with `RaftServerImpl` recompiled from the 3.2.1 source plus a change of about 70 lines ([RaftServerImpl.patch](../../ratis-patch/RaftServerImpl.patch)):

1. After the append future of a request completes, the follower computes the highest index of the request, its previous entry first and then its entries in order, that the log holds with the same term.
2. It bounds that index by what is durable. The bound is the flush index, lowered to just below the first index of an append in progress that overlaps the log (which may truncate it). The append is marked before it changes the cache and unmarked when it completes. The bound is never lower than the snapshot index.
3. The reply's `matchIndex` is the bounded index, and `nextIndex` follows from it.
4. The follower's commit index moves no further than the bounded index, for heartbeats too.

Everything else, including the deduplication, the wire protocol and the on-disk format, stays upstream behavior. The server module excludes `org.apache.ratis:ratis-server` and the enforcer bans it, so the unpatched class cannot return through `ratis-grpc` or `ratis-metrics-default`. `RatisAppendAcknowledgementTest` fails on the unpatched class and passes on the patched one.

The patch is HisarDB-owned until an upstream release fixes the defect. The maintainer filed the [two reports](../research/2026-12-08-ratis-jira-draft.md) on December 16, 2026: the skipped append as [RATIS-2877](https://issues.apache.org/jira/browse/RATIS-2877) and the pending truncation as [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878).

### Amendment: the restart cache eviction (M1-12; accepted, maintainer approval, December 14, 2026)

A second class of the same module, `SegmentedRaftLog`, is recompiled from the 3.2.1 source with a one-line change ([SegmentedRaftLog.patch](../../ratis-patch/SegmentedRaftLog.patch)). At a restart, `openImpl` starts the log worker with the cache's safe eviction index at the last index in a closed segment; upstream takes the lower of that index and the snapshot index. The cache evicts only closed segments at or below that index, and the worker raises it only when it rolls a new segment, syncs with an installed snapshot or truncates. With the lower index, the replay after a restart kept every segment above the last base in memory, and a voter restarted alone over about 2 GiB of retained 1 MiB entries failed stop with `OutOfMemoryError` in two of four attempts ([research note](../research/2026-12-10-checkpoint-image-limit.md#results)). `PointRestartHeapIT` restarts a follower with a 128 MiB heap and a two-segment cache over 384 MiB of log and compares its values with the leader's: it failed stop in 3 of 3 runs on the upstream class and passed 3 of 3 on the patched one (December 14, 2026, macOS); an earlier version of the test with a 1 GiB heap passed on the upstream class. The segments closed on disk are complete, so an evicted entry is reloaded from its file, and the loader returns only the entry with the requested term and index. The snapshot index is left out: it may cover the open segment, which a roll on a term change closes in the cache before the worker renames its file, and evicting it in that window would make a read fail (the window RATIS-923 closed). An independent review found that hazard in a first version that took the maximum of the two indexes, and found no other dependence on the lower index. The field comment of `safeCacheEvictIndex`, added by RATIS-923, describes the maximum; upstream `master` still takes the minimum. Not covered by a test: the restarted voter as leader serving a lagging follower, and a truncation right after a restart. The maintainer filed the upstream report as [RATIS-2879](https://issues.apache.org/jira/browse/RATIS-2879) on December 16, 2026 ([draft](../research/2026-12-08-ratis-jira-draft.md)); the patch is removed once an upstream release fixes the defect. A byte-based checkpoint trigger (M1-11b) would shorten the retained log but not remove the defect.

## Alternatives considered

Evidence and measurements: [research note](../research/2026-12-08-ratis-skipped-append.md#mitigations-compared).

* **Stay on 3.2.1 unchanged.** Rejected: the probe shows a follower acknowledging entries it never wrote and committing entries a newer leader replaced.
* **Upgrade to 3.3.1, compose path on (default).** Rejected: the same two defects (probe). Data written by 3.2.1 restarts on 3.3.1, so a later upgrade is not blocked.
* **Upgrade to 3.3.1 with `raft.server.log.append-entries.compose.enabled=false`.** Rejected for now:
  * Unsafe for a resend of a range still in flight: the follower acknowledges it before the flush (probe), because `RaftLog.append` returns no futures for entries it already holds.
  * It drops the serialization that RATIS-2235 added, with effects not checked here.
  * It costs a baseline upgrade without the full suite run on 3.3.1, and measured about 6% slower with 64 writes in flight.
* **Limit the leader to one append in flight per follower** (`raft.grpc.server.leader.outstanding.appends.max=1`). Rejected:
  * It cannot prevent the newer-leader case, which takes one request from each leader.
  * A leader drops pending requests on a timeout, an INCONSISTENCY or a stream reset while the follower keeps processing them, so a resend can still collide.
  * Its throughput loss on a real network is an estimate (one request per round trip per follower), not measured; on loopback it measured about 4%.
* **Patch 3.2.1 differently: append a colliding request after the in-flight one instead of skipping it.** This would also be correct, since `RaftLog.append` handles overlap and conflicts once the earlier append has completed. It is not chosen because it changes the follower's append ordering, while the proposed change touches only the reply and the commit bound.
* **Patch 3.2.1 by reporting only the durable, term-matching prefix (chosen).** Safe in all five cases with a restart from disk, and the full suite passes locally. Its first version, bounded by the flush index alone, failed the pending-truncation case. That version measured about 2% slower with 64 writes in flight, within the possible order effect of the measurement; the truncation bound was not measured. It costs a module to maintain until upstream fixes the defect.

## Consequences

* The follower no longer acknowledges or commits an entry it does not hold durably with the leader's term. This holds in the four overlap cases and the pending-truncation case of the probe and the regression test.
* While an overlapping append is in progress, heartbeats commit nothing at or above its first index. The mark clears only when that append completes successfully. An append that fails or never completes also stalls every later append of the upstream append chain, so the mark adds no new stall.
* A failed log write does not stop the division in Ratis 3.2.1 (source): the log worker fails that task and every later one and calls `notifyLogFailed`, while the follower keeps answering heartbeats. HisarDB therefore fails stop on `notifyLogFailed`, as an ambiguous install does ([ADR 0003](0003-follower-checkpoint-install.md) decision 6), except during its own orderly close (maintainer decision, December 8, 2026). A real write error of a follower's and of a leader's log on Linux took this path and exited with status 70 (M1-04b, [run 48100580058](https://github.com/sefamertkaya/hisardb/actions/runs/48100580058)).
* Below a snapshot nothing changes. Ratis refuses a request that reaches at or below the snapshot or commit index before the append. The bound never drops below the snapshot index. `syncWithSnapshot` sets the flush index to an installed snapshot's index. A test covers a follower restored from a snapshot with an empty log, and the follower-install integration classes pass.
* A skipped request is answered with a lower `matchIndex`. The leader keeps its optimistic next index, the follower's next request or heartbeat gets INCONSISTENCY, and the leader steps back to the acknowledged index. After a newer-term collision the follower walks back entry by entry until the leader resends from the divergence, which costs round trips but not safety. Neither path was measured in a running cluster.
* Ratis upgrades carry a merge: the patch must be re-applied and re-tested for each version until upstream fixes the defect, and the module's dependency list must follow the upstream POM.
* The 3.2.1 behaviors that HisarDB already works around (for example an install answer below the follower's last entry, ADR 0003) are unchanged.

## Review

The maintainer reviewed the proposal and asked for the pending-truncation and snapshot checks. The truncation check found the first version unsafe and led to the bound in step 2. No independent code review has run. The read order is the point to review: the terms are read first, then the mark, then the flush index. An overlapping append sets the mark before it changes the cache under the log's write lock. A reader that saw a changed term under the read lock therefore sees the mark, unless that append has already completed and flushed.

The leader cannot lower its record of the follower after a lower `matchIndex` in a SUCCESS reply: from the 3.2.1 source, `FollowerInfoImpl.updateMatchIndex` and `updateNextIndex` only move up (`updateToMax`).
