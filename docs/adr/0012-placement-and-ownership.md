# ADR 0012 | Placement: ordered ranges, several groups on a node, a fixed map

**Status:** accepted by the maintainer on December 23, 2026. Alternatives, measurements and the cost of leaving M1's layout are in the [proposal](../research/2026-12-23-m2-placement.md). This ADR replaces the open points of [ADR 0002](0002-ordered-keyspace-and-replication.md) decision 2.

## Decisions

1. **Ordered ranges.** The key space is divided into half-open intervals in unsigned byte order. They cover it without a gap or an overlap, and each belongs to one Raft group. HisarDB never changes a key to spread load. Keys that grow in order therefore all go to the last range, and the documentation for applications says so. *(Changed by [ADR 0016](0016-collections.md), December 31, 2026, not implemented yet: an application sees collections. The intervals of the map are the numbers of the groups, which stand in front of each stored key. A `hashed` collection spreads its partitions.)*
2. **Groups on a node.** A node holds 12 voters by default and at most 48. It refuses to start with more. The number of groups is chosen when the cluster is created. On three nodes with three copies the default means 12 groups.
3. **A fixed map in M2.** The map from ranges to groups, voters and preferred leaders does not change during the life of a cluster. It has an epoch and a digest over its canonical form. Every command in a Raft log and the persisted identity of every voter carry them. *(Amended while implementing M2-01: the accepted text also said "every request between nodes". [Below](#how-the-decisions-are-implemented-m2-01-december-23-2026) is what takes its place.)* *(Changed by [ADR 0014](0014-membership-change.md), December 25, 2026: the voters in the map are the first ones of each range. They and the preferred leader can change later. Boundaries, range IDs, the epoch and the digest stay.)*
4. **One RocksDB for each group,** as in M1. The process shares one block cache, one limit for memtables, one view of the free space of a volume, and limits for the checkpoints, compaction steps and installs that run at once.

## What must hold

- A mutation is applied only by the group whose range holds its key. The owner checks cluster, epoch, digest and range before it proposes, and every voter checks them again when it applies. A committed command that fails this check is a broken invariant: it has no effect, and the process stops. *(Extended by [ADR 0016](0016-collections.md), December 31, 2026: a command that fits the map but not the definition of its collection has no effect either. It stops the voter and keeps it down, and the process goes on.)*
- A voter that was created with one map never serves with another one, also at the same epoch.
- The map comes with the deployment, and its digest is given separately. A node whose map does not match the digest does not start.
- A stale or wrong route gets an error that names the epoch. It never leads to a write in another group.
- A group without a quorum does not stop the others.
- Boundaries belong to the map. No group ID or directory name is derived from one.

## Consequences

- **A voter cannot be replaced.** If a node loses its disk for good, its groups go on with two of three voters and cannot survive another failure. Replacing or adding voters is the milestone [M2B](../ROADMAP.md), before M3 (maintainer decision, December 23, 2026).
- A cluster grows only by larger machines or by copying into a new cluster, until M2B. A bad choice of boundaries can be repaired only by such a copy, also after M2B.
- One hot key or a hot end of the key space loads one group. More nodes do not help it.
- Every voter costs threads and memory without any traffic: about 12 threads and 10 MiB with an empty store.
- Each group syncs its own Raft log. More groups on one disk therefore write less in all once there are enough of them.

## What would reopen this

- Ranges that split and move by themselves. Thousands of small groups on a node need another store layout and a common log.
- A workload that mostly writes ascending keys and rarely scans.
- A log that several groups can sync together. Ratis 3.2.1 has none.

## How the decisions are implemented (M2-01, December 23, 2026)

- **Identity.** A voter of a mapped cluster persists epoch, digest, group and range with its genesis and in every checkpoint image, and its commands carry epoch, digest and group. A cluster without a map keeps its files and its log format byte for byte.
- **Messages between nodes** (changed while building it; the change is approved by the maintainer, December 23, 2026)**.** Raft messages carry only the group ID, because Ratis has no place for more. Instead a voter looks at the format, map and group of every command before it stores the entry, and takes none of another map. It also takes no Raft configuration with other voters or addresses than its own, because the first leader writes one before anything is proposed. A leader with another map, or with none, therefore never gets a majority. In addition every voter confirms its map to the leader before the group begins, so that the mistake shows at the start and names the node. Status requests and image transfers between voters carry the identity. A map that changes (M2B) needs the epoch in Raft messages or another proof, and that is part of its design.
- **Routing.** A node has one client endpoint for all its groups. It serves a request with its own voter or refuses it with a [typed reason](../specifications/point-api.md#deadlines-results-and-sdk-retries). It never forwards one, so a client needs the addresses of the nodes.
- **Memory.** The block cache is one for all voters. The memtables and the Raft log cache are divided evenly. A common memtable limit of RocksDB would let the full memtables of idle groups make a busy one flush at every write.
- **Space.** All voters of a node share a volume, so the reserve `R` and the headroom `H` of [ADR 0006](0006-storage-failure-restart-and-disk-full.md) first counted once for each voter: 24 GiB for 12 voters. *Amended December 29, 2026 (M2-04):* the reserve follows the logs of all voters and the headroom counts once for the node, as the amendment of ADR 0006 says. With 12 voters that is 2.2 GiB at rest and at most 9.7 GiB.
- **Turns.** Two checkpoints, one compaction step, one image fetch for an install, one for a rebuild and one planned change of a leader run at a time in a process. All but the compaction steps go in the order of asking; a voter that finds a compaction step running tries again later. An interrupted or closed voter leaves the queue, and so does an install whose term has passed.
- **Preferred leaders.** A healthy leader that is not the preferred one hands over after 60 seconds, if the preferred voter qualifies as for a [handover at the debt bound](0009-checkpoint-off-the-apply-path.md#amendment-hand-over-the-leadership-at-the-bound-m1-15-december-22-2026) and its syncs take at most 30 ms or twice the leader's. A majority with it must sync in less than the shortest election timeout, 500 ms (added with M1-28). The wait doubles with each attempt up to an hour. The group's scan views are lost, as with every change of the leader. *(Amended with M2-06, accepted by the maintainer on December 24, 2026; built with M2-02c:)* before its first attempt in a term the leader waits for the scan views that were pinned before the return became possible, for at most 10 minutes. Later scans do not prolong this wait; [the rules](0013-cross-group-snapshot.md#how-long-a-client-may-read-m2-06).

## The limits 12 and 48

Measured on Linux with a modeled disk for each of three nodes, because the runner has only one real disk ([numbers and limits](../research/2026-12-23-m2-placement.md#voters-per-node-on-separate-disks)):

- **12** gives the highest write rate on fast disks (2,651 and 3,115 puts a second with 240 writers) and as much as 4 voters on slow ones.
- **48** works: every voter starts, no put fails and no voter stops. It writes about half as much as 12 on fast disks and a quarter less on slow ones. Part of that comes from the four processors that all three nodes share.

Not measured: real separate disks, and 48 voters with full stores. The shared limits of decision 4 have to hold the memory of the latter.

## Amendment: a limit for the log entries of a process (M1-52; approved by the maintainer on December 25, 2026)

**1,000,000 is a starting value** (maintainer, December 25, 2026). It was measured with small stores only, and M3-06 looks at it again with large ones.

Ratis keeps about 160 bytes for every entry of a log, also for one whose content is not in memory. A log is cut only after a checkpoint, and the trigger of 400,000 entries counts one group. A node with 12 groups of small values therefore passed 1 GB of live heap within 20 minutes, with pauses of several seconds.

1. **One limit for all voters of a process:** 1,000,000 entries that a checkpoint could remove (`hisardb.point.process.log-entries`). Above it, voters take a checkpoint in the order of their entries times the time since their last base, only as many as cover the excess. So a group that went idle gives its room back. The trigger of 400,000 entries for each group stays.
2. **The log cache of a process** falls from 512 to 256 MiB. A log segment takes a quarter of a voter's share, from 4 to 32 MiB, because Ratis cannot evict the open one.

**Consequences.** The heap no longer grows with the time since the last checkpoint. Many busy groups take checkpoints more often than before. A node that was away for a short time needs an install more often, because there is still no window of old entries after a checkpoint ([ADR 0003](0003-follower-checkpoint-install.md) decision 7): 13 of 432 returns of a group in the measurements, against none without the limit. The guarantees do not change.

The limit does not cover entries that are committed and not applied yet, up to about two log segments of each voter that Ratis cannot remove yet, a voter whose checkpoints keep failing, and, with follower install turned off, a log that is kept for a dead follower.

[Measurement and alternatives](../research/2026-12-25-log-memory-bound.md).
