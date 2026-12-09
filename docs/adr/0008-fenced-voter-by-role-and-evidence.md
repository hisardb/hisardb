# ADR 0008 | A fenced voter, by role and evidence

**Status** Proposed (December 9, 2026). Awaits a maintainer decision. Until then, the fence behaves as described under "Today". I/O errors are decided in [ADR 0007](0007-local-storage-io-errors-fail-stop.md), and a RocksDB failure in committed application in [ADR 0006](0006-storage-failure-restart-and-disk-full.md) decision 6. This ADR covers the fences that remain.

## Context

### Today

A fence sets a failure on the state machine:
- `startTransaction` throws for every client request;
- `applyTransaction` returns a failed future;
- reads, scans, checkpoints and serving are refused.

The process keeps running, and Ratis is not told. The node fences, and does not fail stop, on these failures:

| Evidence | Where it is met | Role |
| --- | --- | --- |
| RocksDB `Corruption` or a HisarDB check while reading a scan page | `scanReadFailed` | leader (only a leader serves scans) |
| A HisarDB check of stored rows during committed application: an expiry entry, an outcome fingerprint, the occupancy counter | `RocksPointStore.apply` | any |
| A committed command that does not decode or exceeds its size limit | `applyTransaction` | any |
| A noncontiguous application | `RocksPointStore.ensureNext` | any |
| A committed configuration that is not the fixed voter set, or a removal of the group | `notifyConfigurationChanged`, `notifyGroupRemove` | any |
| An unexpected snapshot installation, an entry beyond an offered base, or a leader apply during an install | install paths | any |

### What Ratis 3.2.1 does with a fenced node

This was read from the upstream source of tag `ratis-3.2.1` and checked against the jar's bytecode. Nothing below was run.

- **A fenced leader keeps its leadership.**
  - Heartbeats and the leader's majority checks never consult the state machine.
  - A `startTransaction` that throws fails only that request (`RaftServerImpl.writeAsyncImpl`).
  - Ratis steps a leader down on a state machine failure only when `preAppendTransaction` throws (`STATE_MACHINE_EXCEPTION` in `appendTransaction`), which a fenced `startTransaction` never reaches.
  - So no client request succeeds until an operator restarts the node, although two healthy voters could elect a new leader. One fenced leader stops the whole group.
- **A fenced follower keeps replicating.**
  - The append path consults only terms, the previous entry, the snapshot index and the commit index (`appendEntriesAsync`, `checkInconsistentAppendEntries`). It appends, acknowledges and counts toward the commit quorum.
  - `StateMachineUpdater.applyLog` logs a failed apply future and moves on. The updater keeps running, but the state machine's applied index stays where the fence stopped it.
  - `takeSnapshot` fails, so this voter never purges its log.
  - Ratis evicts cached log segments only below the state machine's applied index (`SegmentedRaftLog.checkAndEvictCache`). The cache of a fenced follower may therefore keep growing. This is inferred from the source and has not been measured.
- **A fenced follower can win an election.** Votes and pre-votes compare only logs, terms and priorities (`VoteContext`), and its log is current. Once elected, it is a fenced leader and stops the group.
- **Ratis offers the controls a fenced node needs, inside the process.**
  - `RaftServer.leaderElectionManagementAsync(LeaderElectionManagementRequest.newPause(...))` makes `RoleInfo.startLeaderElection` return at once, forced elections included.
    - The pause is in memory only, and it does not check the role.
    - A follower whose election timer fires still turns into an idle candidate until the next append from a leader, and it still votes for others.
  - `RaftServer.transferLeadershipAsync(new TransferLeadershipRequest(..., null, timeoutMs))` steps the leader down in the same term (`FORCE`). After a step-down for any reason other than lost heartbeats, the node may campaign again at once, so the pause must come first.

## Proposal

The response follows what the evidence says about the voter's log and about its role.

**Class A: local state damaged, log intact.** The damage is in the state machine's own data, and the Raft log is checksummed separately. Its acknowledgements remain valid. Examples: RocksDB `Corruption` on a read, or a HisarDB check of stored rows that fails.

**Class B: the replicated history or the role cannot be trusted.** Examples: an undecodable committed command, a noncontiguous application, a voter set that is not the fixed one, an unexpected install.

1. **Class B fails stop on every role.** The node cannot trust the log it would keep acknowledging. A restart verifies it again. If the cause is common to every voter, such as a bug, all voters stop on the same entry. Today they would all fence and leave the group unavailable anyway, but now the stop is visible and no voter serves past it.
2. **Class A on a leader: leadership ends at once.**
   1. The leader pauses its own elections.
   2. It steps down with a `FORCE` transfer.
   3. It then behaves as in point 3.

   If it is still the leader after twice the maximum election timeout, it fails stop.
3. **Class A on a follower: a log-only replica.**
   - The node stays fenced and keeps its elections paused. It keeps appending and acknowledging, so the group keeps three copies of the log and three votes. It applies nothing and serves nothing.
   - It fails stop when its unapplied suffix passes a bound, so that the log and the log cache stay bounded. A restart then verifies the voter again: it recovers when the published base is intact, and it refuses to start when the damage is also in the base.
   - The pause is lost at a restart, but a restart verifies again anyway.
4. **Health.** A fenced voter reports a non-serving state with its reason, so that an operator or the M3 probes can replace it.

### Recommendation

Adopt the proposal as one change. Point 1 needs no new mechanism. Points 2 and 3 are worth their cost:
- A fenced follower's acknowledgements keep commits going when another voter is down.
- Hard links share table files between the live store and the published base, so corruption in a table file usually makes the restart refuse. A fail stop would then lose the voter for good, until an operator acts.

If the cache measurement in the acceptance tests shows that the bound in point 3 would have to be too small to matter, replace point 3 by a fail stop. Points 1 and 2 stand either way.

## Alternatives considered

- **Keep today's fence.** Rejected: one fenced leader stops the group, and a fenced follower can become that leader.
- **Fail stop on every fence, any role and any evidence.** This is the simplest, and it uses only the tested fail-stop path. It is the right fallback, but it gives up the fenced follower's log copy and vote even where they are sound, and a voter whose base shares the damage cannot come back by itself.
- **Step down without pausing elections.** Rejected: after a `FORCE` step-down the node may be elected again at once.
- **Narrow ADR 0006 decision 6 so that RocksDB `Corruption` in committed application leads to a log-only replica too.** Not proposed: decision 6 is accepted, and a follower whose application fails on every entry gains little by staying.

## Acceptance tests

In-process tests with three voters and `FailStop.FENCE` replaced by a recording action, plus one child-process run:
- A corrupt block under a scan on the leader:
  - leadership moves within twice the maximum election timeout;
  - writes commit through the new leader;
  - the old leader stays a follower through five forced elections and a transfer aimed at it.
- With a fenced follower and one healthy voter stopped, writes still commit (the fenced follower's acknowledgement counts).
- A fenced follower stops by itself once its unapplied suffix passes the bound, and its restart recovers or refuses as the base allows.
- The cache measurement: a fenced follower under steady writes, compared with a healthy one; the result sets the bound or replaces point 3.
- Class B on a follower and on a leader fails stop with status 70.
