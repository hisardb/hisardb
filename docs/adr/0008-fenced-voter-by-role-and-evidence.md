# ADR 0008 | A fenced voter, by role and evidence

**Status** Accepted with changes (maintainer decision, December 9, 2026). Implemented in M1-04i. The proposal's election pause, leadership transfer and log-only replica were not adopted; they are recorded under "Alternatives considered" with the conditions for revisiting them. I/O errors are decided in [ADR 0007](0007-local-storage-io-errors-fail-stop.md), and a RocksDB failure in committed application in [ADR 0006](0006-storage-failure-restart-and-disk-full.md) decision 6. This ADR covers the fences that remain.

## Context

### Before this decision

A fence sets a failure on the state machine:
- `startTransaction` throws for every client request;
- `applyTransaction` returns a failed future;
- reads, scans, checkpoints and serving are refused.

The process keeps running, and Ratis is not told. The failure is never cleared: only a fresh instance serves again. The node fenced, and did not fail stop, on these failures:

| Evidence | Where it is met | Role | Class |
| --- | --- | --- | --- |
| RocksDB `Corruption` or a HisarDB check while reading a scan page | `scanReadFailed` | leader (only a leader serves scans) | A |
| A HisarDB check of stored rows during committed application: an expiry entry, an outcome fingerprint, the occupancy counter | `RocksPointStore.apply` | any | A |
| A committed command that does not decode or exceeds its size limit | `applyTransaction` | any | B |
| A noncontiguous application | `RocksPointStore.ensureNext` | any | B |
| A committed configuration that is not the fixed voter set, or a removal of the group | `notifyConfigurationChanged`, `notifyGroupRemove` | any | B |
| An unexpected snapshot installation, an entry beyond an offered base, or a leader apply during an install | install paths | any | B |

**Class A: local state damaged, log intact.** The damage is in the state machine's own data; the Raft log is checksummed separately.

**Class B: the replicated history or the role cannot be trusted.**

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
- **Ratis offers controls inside the process.**
  - `RaftServer.leaderElectionManagementAsync(LeaderElectionManagementRequest.newPause(...))` makes `RoleInfo.startLeaderElection` return at once, forced elections included.
    - The pause is in memory only, and it does not check the role.
    - A follower whose election timer fires still turns into an idle candidate until the next append from a leader, and it still votes for others.
  - `RaftServer.transferLeadershipAsync(new TransferLeadershipRequest(..., null, timeoutMs))` steps the leader down in the same term (`FORCE`). After a step-down for any reason other than lost heartbeats, the node may campaign again at once, so a pause would have to come first.

## Decision

1. **A permanent fence fails stop on every role.** Every failure of class A or B, on a leader or a follower, fences the node and hands it to the fail-stop action that ADR 0006 and ADR 0007 use: the process prints `HisarDB fail stop: <reason>` and exits with status 70. The restart verifies the voter again through the recovery path.
   - *Exception (maintainer decision, December 31, 2026; [ADR 0016](0016-collections.md#6-a-committed-command-that-does-not-fit-its-definition) decision 6; not implemented yet).* A committed command that does not fit the definition of its collection stops only the voter that applies it, and a mark on the disk keeps that voter down. The process and its other voters go on. Such a command can only be found when it is applied, so a stop of the process would come back at every start and take the other groups of the node along. Nothing else is part of the exception. In particular a command that does not decode, has another stamp or another group number still stops the process, and so does an I/O error while the exception is handled.
   - A leader's exit ends its leadership; the two other voters elect a new leader after their election timeout.
   - A follower's exit takes away one copy of the log and one vote until it restarts.
   - A restart recovers a voter whose published base is intact. A voter whose base shares the damage, for example through a table file hard-linked into the base, refuses to start and stays down until it is rebuilt (M1-09).
   - If the cause is common to every voter, such as a bug in applying one committed entry, every voter stops on that entry. A fence would also have left the group unavailable; the stop makes it visible, and no voter serves past it.
   - During the node's own orderly close, a fence does not stop the process, and a Raft log failure only fences ([ADR 0007](0007-local-storage-io-errors-fail-stop.md) decision 3). A close that Ratis starts, such as a group removal, is not the node's own.
   - A running node whose division Ratis closes by itself, for example after an `Error` reached the state machine updater, would stay up and never serve again. It fails stop (`Ratis closed the point state machine by itself`, M1-04j). A start that fails before the node runs throws instead. This includes a JVM pause longer than the Ratis close threshold, which used to leave the process up without serving. Not covered: a close that waits forever on a stuck updater, and an `Error` in the Raft log worker, whose thread then ends without closing the division.
   - A failure that only reports a closing or installing node, or a closed store generation (a `STATE` failure), refuses the entry without a stop: it is no evidence of damage.
   - A local checkpoint publication whose outcome is uncertain fences the publisher for good: no later base, no purge. It fails stop as well (`Point checkpoint publication is uncertain`), and the restart validates whichever pointer survived.
2. **Transient serving fences are out of scope.** They refuse a request while a condition lasts and serve again once it ends, so they neither fence nor fail stop:
   - an install that is pending, and the replay of the retained prefix after a start (`UNAVAILABLE`);
   - the node's own close (`UNAVAILABLE`);
   - free space below a level ([ADR 0006](0006-storage-failure-restart-and-disk-full.md), `STORAGE_SPACE_LOW`);
   - a full scan budget (`SCAN_PAGE_CAPACITY_EXHAUSTED`) and a refused checkpoint publication, which a later attempt retries;
   - a scan page read that fails because a component is closed or busy, or the volume is full: only that page fails.
3. **Health.** A node reports whether it serves, and why not:
   - a running node answers `RatisPointNode.health()`: serving, or not serving with the reason that refuses requests and whether it failed stop;
   - a permanent fence ends the process, and the fail-stop line with status 70 is its report.

   M3-01 exposes this state through the deployment's probes.

## Alternatives considered

- **Keep the fence.** Rejected: one fenced leader stops the group, and a fenced follower can become that leader.
- **Election suppression on a fenced node** (pause its elections through `leaderElectionManagementAsync`). Not adopted:
  - it helps only a node that stays running, and under decision 1 no fenced node does;
  - the pause is in memory only and does not check the role, and a paused follower still turns into an idle candidate when its timer fires;
  - it is untested in this profile.

  **Revisit** if a fenced node must stay running (for example, if the log-only replica is adopted), or if Ratis offers a persistent pause that checks the role.
- **Leadership transfer before the stop** (a `FORCE` step-down of a fenced leader). Not adopted:
  - the exit already ends the leadership, and the healthy voters elect after their election timeout;
  - a transfer needs an election pause first, or the node may campaign again at once;
  - it adds a path that can itself hang, and would still need a fail stop as its fallback.

  **Revisit** if the measured failover after a leader's fail stop exceeds the availability target that M1-07 sets, or if a step-down proves faster in a measurement under the chosen timing profile.
- **A log-only replica** (a fenced follower that keeps appending and acknowledging, with elections paused, and fails stop past a bound on its unapplied suffix). Not adopted:
  - its log cache growth is inferred, not measured, and its log is never purged;
  - it depends on the election pause above, and it is a Ratis behavior no test exercises;
  - what it keeps, one log copy and one vote, matters only while another voter is also down.

  **Revisit** if voters with damaged state stay down long enough to cost availability before M1-09 can rebuild them, if a measurement shows the cache of a fenced follower stays bounded, or if larger groups make a lost vote cheaper to keep than to restore.
- **Fail stop on class B only, and keep class A as a fence.** Rejected: a class A fence on a leader stops the group.

## Consequences

- A corrupt block met by a scan on the leader ends the leader's process. Every live scan ends; the client restarts its scan on the new leader.
- A voter with damaged state can loop between start and fail stop, or refuse to start. Each attempt prints its reason. Rebuilding it from a trusted peer is M1-09, which depends on enabling follower installs outside tests safely (M1-08, [ADR 0003](0003-follower-checkpoint-install.md)).
- A deterministic failure in the read path, such as a row that never fits a page, is common to every voter. Each leader that serves the scan fails stop in turn as the client retries.
- `health()` waits for no application or checkpoint (since M1-39; before, it took the machine monitor). It can therefore say `SERVING` while an apply stalls; `LeaderProgressWatch` covers that on a leader.
- In-process tests replace the fail-stop action with a recording one; `FailStop.FENCE` keeps a stopped node fenced in a running test JVM. In-process clusters (`PointFaultCluster`) use `fence` by default.

## Acceptance tests

- Unit tests (`RatisPointStateMachineTest`), with a recording fail-stop action:
  - a corrupt block or a failed check under a scan fails stop, and a closing store fails only the page;
  - a failed check of stored rows in committed application and in the metadata path fails stop;
  - an undecodable committed command, a noncontiguous application, a configuration that is not the fixed voter set and a group removal fail stop;
  - an unexpected snapshot installation and an entry beyond an offered base fail stop;
  - an uncertain local publication fails stop;
  - a close that Ratis starts by itself fails stop;
  - `health()` reports `SERVING`, a transient reason, and the reason of a fail stop.
- In-process three-voter test: a corrupt block under a scan on the leader fails stop the leader, and writes commit through the new leader.
