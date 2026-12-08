# ADR 0005 | Patch the Ratis follower append acknowledgement

**Status** Proposed (M1-05). It changes the [ADR 0001](0001-baseline.md) baseline: HisarDB would run Apache Ratis 3.2.1 with one patched server class instead of the unmodified release. It needs maintainer approval before it reaches `main`. Evidence: [research note](../research/2026-12-08-ratis-skipped-append.md).

## Context

A Ratis follower that receives an AppendEntries request whose start index matches an append still in flight skips the request's entries and waits for the earlier append. Its reply then acknowledges the request's last index, and it commits up to the leader's commit index within the request, whatever it appended. A deterministic probe reproduced this on 3.2.1 and 3.3.1 (the newest release, with its default setting):

* **Longer request.** The follower acknowledged entry 3 while its log ended at 2. The leader counts that acknowledgement toward commit, so an entry can be reported committed while only the leader holds it, and the follower's next heartbeat loops on INCONSISTENCY (as in RATIS-2523).
* **Request from a newer leader.** The follower acknowledged term 2 entries 0..3 and committed entries 0..2 of term 1, which the term 2 leader had replaced. It can apply entries that are not in the committed log.

Raft safety and every HisarDB point, recovery and scan guarantee rest on a voter acknowledging only entries it holds durably. The defect is in the replication layer, independent of the HisarDB state machine. HisarDB-level data loss has not been shown experimentally: the cluster evidence is one integration run in which a follower held fewer entries than the leader recorded and stayed stuck, and no lost write was observed.

## Decision

Build `hisardb-ratis-server`, a reactor module that is the upstream `ratis-server-3.2.1.jar` with `RaftServerImpl` recompiled from the 3.2.1 source plus a 30-line change ([RaftServerImpl.patch](../../ratis-patch/RaftServerImpl.patch)):

1. After the append future of a request completes, the follower computes the highest index of the request, its previous entry first and then its entries in order, that the log holds with the same term at an index no higher than the flush index.
2. The reply's `matchIndex` is that index, and `nextIndex` follows from it.
3. The follower's commit index moves no further than that index.

Everything else, including the deduplication, the wire protocol and the on-disk format, stays upstream behavior. The server module excludes `org.apache.ratis:ratis-server` and the enforcer bans it, so the unpatched class cannot return through `ratis-grpc` or `ratis-metrics-default`. `RatisAppendAcknowledgementTest` fails on the unpatched class and passes on the patched one.

The patch is HisarDB-owned until an upstream release fixes the defect; the [draft report](../research/2026-12-08-ratis-jira-draft.md) waits for the maintainer to file it.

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
* **Patch 3.2.1 by reporting only the durable, term-matching prefix (chosen).** Safe in all four cases with a restart from disk, and the full suite passes locally. It measured about 2% slower with 64 writes in flight, within the possible order effect of the measurement. It costs a module to maintain until upstream fixes the defect.

## Consequences

* The follower no longer acknowledges or commits an entry it does not hold durably with the leader's term, in the four overlap cases of the probe and the regression test.
* A skipped request is answered with a lower `matchIndex`. The leader keeps its optimistic next index, the follower's next request or heartbeat gets INCONSISTENCY, and the leader steps back to the acknowledged index. After a newer-term collision the follower walks back entry by entry until the leader resends from the divergence, which costs round trips but not safety. Neither path was measured in a running cluster.
* Ratis upgrades carry a merge: the patch must be re-applied and re-tested for each version until upstream fixes the defect, and the module's dependency list must follow the upstream POM.
* The 3.2.1 behaviors that HisarDB already works around (for example an install answer below the follower's last entry, ADR 0003) are unchanged.

## Review

No independent review has run. Before acceptance, a reviewer should confirm from the 3.2.1 source that `state.containsTermIndex`, `RaftLog.getTermIndex` and `getFlushIndex` give a consistent view when read after the append future completes, and should review the leader's handling of a lower `matchIndex` in a SUCCESS reply. From the 3.2.1 source it cannot lower the leader's record: `FollowerInfoImpl.updateMatchIndex` and `updateNextIndex` only move up (`updateToMax`).
