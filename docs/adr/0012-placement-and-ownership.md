# ADR 0012 | Placement: ordered ranges, several groups on a node, a fixed map

**Status:** accepted by the maintainer on December 23, 2026. Alternatives, measurements and the cost of leaving M1's layout are in the [proposal](../research/2026-12-23-m2-placement.md). This ADR replaces the open points of [ADR 0002](0002-ordered-keyspace-and-replication.md) decision 2.

## Decisions

1. **Ordered ranges.** The key space is divided into half-open intervals in unsigned byte order. They cover it without a gap or an overlap, and each belongs to one Raft group. HisarDB never changes a key to spread load. Keys that grow in order therefore all go to the last range, and the documentation for applications says so.
2. **Groups on a node.** A node holds 12 voters by default and at most 48. It refuses to start with more. The number of groups is chosen when the cluster is created. On three nodes with three copies the default means 12 groups.
3. **A fixed map in M2.** The map from ranges to groups, voters and preferred leaders does not change during the life of a cluster. It has an epoch and a digest over its canonical form. Every request between nodes, every command in a Raft log and the persisted identity of every voter carry them.
4. **One RocksDB for each group,** as in M1. The process shares one block cache, one limit for memtables, one view of the free space of a volume, and limits for the checkpoints, compaction steps and installs that run at once.

## What must hold

- A mutation is applied only by the group whose range holds its key. The owner checks cluster, epoch, digest and range before it proposes, and every voter checks them again when it applies. A committed command that fails this check is a broken invariant, and the voter is fenced before any effect.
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

## The limits 12 and 48

Measured on Linux with a modeled disk for each of three nodes, because the runner has only one real disk ([numbers and limits](../research/2026-12-23-m2-placement.md#voters-per-node-on-separate-disks)):

- **12** gives the highest write rate on fast disks (2,651 and 3,115 puts a second with 240 writers) and as much as 4 voters on slow ones.
- **48** works: every voter starts, no put fails and no voter stops. It writes about half as much as 12 on fast disks and a quarter less on slow ones. Part of that comes from the four processors that all three nodes share.

Not measured: real separate disks, and 48 voters with full stores. The shared limits of decision 4 have to hold the memory of the latter.
