# M2-01: how data is divided and placed

**Status:** accepted by the maintainer on December 23, 2026, as recommended here; [ADR 0012](../adr/0012-placement-and-ownership.md) is the decision. Replacing and adding voters (option B in section 3) becomes a milestone of its own before M3, not part of M2. This note keeps the alternatives and the reasons.

**Question.** Four choices: how the keys are divided into groups, how many groups a node holds, whether the map from keys to groups can change, and how the groups of a node use RocksDB.

## Recommendation

| Choice | Recommendation | Main reason | Main cost |
| --- | --- | --- | --- |
| Division | Ordered key ranges | A range scan reads only the groups that its interval meets | Keys that grow in order all go to the last range |
| Groups per node | More groups than nodes from the start. A number fixed when the cluster is created, with a tested upper limit | Groups are the unit of write parallelism, recovery and later movement | Each voter costs threads, memory and idle work ([measured](#what-one-more-voter-costs)) |
| Map | Fixed when the cluster is created. Its version and digest are in every request, command and voter from the first day | Splits and moves are protocols of their own; a routing error is easier to rule out without them | A bad choice of boundaries can only be repaired by copying the data into a new cluster |
| RocksDB | One RocksDB for each group, as in M1, but one block cache, one memtable limit and one set of background limits for the process | Checkpoint, install, restart, rebuild and the restart of one voter all work on a whole database directory | More files and more small memtable flushes than one shared database |

The four fit together, but only two depend on each other: a shared RocksDB pays off with thousands of groups for each node, and only small ranges that split by themselves lead there.

## 1. Division

| | Ordered ranges | Hash of the whole key | Hash of a partition key, order by a sort key |
| --- | --- | --- | --- |
| Get, Put, Delete | One group | One group | One group |
| Scan of an interval | The groups that the interval meets, one after the other | Every group, merged | One group inside a partition key; an interval across them needs every group |
| Common snapshot across groups (M2-02) | Only when an interval crosses a boundary | For every scan. The validated double collect would then fail whenever any group is written | Only across partition keys |
| Keys that grow in order | One hot group | Even | Even across partition keys, one hot group for a hot one |
| Public API | Unchanged | Unchanged | Two key parts are required |
| Split of a group later | At any key | By hash range | By hash range or inside a partition |

**Recommendation: ordered ranges.** Range scans are a first-class capability of the product. With a hash each scan would need all groups to answer, and one group without a quorum would stop every scan. The [fixture of M0](2026-12-06-m0-design.md) shows the other side: all 4,096 keys of an interval at the end of the key space went to one group. An application can spread such keys with a prefix of its own; the documentation has to say so. The database must not do it silently, because that changes the order of a scan.

**What would change this:** a workload that mostly writes ascending keys and rarely scans.

## 2. Groups per node

More groups give more parallel logs, smaller units of recovery and finer units to move later. Each also costs something even without traffic.

### What one more voter costs

[`GroupCountProbe`](../../server/src/test/java/io/github/hisardb/point/GroupCountProbe.java) starts groups with three voters each, all in one process, with the code of M2-00 and M1's layout.

Linux x86-64, 4 virtual processors, 16 GB of memory, one disk; [run 51299350308](https://github.com/hisardb/hisardb/actions/runs/51299350308), two runs for each count, 240 writers in all, values of 128 bytes, 15 s. A cell with two numbers shows both runs.

| Groups | Voters in the process | Threads for each voter | Open files for each voter | Java heap for each voter | Resident memory for each voter | Processors used without traffic, whole process | Puts/s | p50 / p99 of the first run |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 3 | 23 | 25 | 2.4 MiB | 66 MiB | 0.09 | 3,262 / 3,237 | 72 / 131 ms |
| 4 | 12 | 15 | 16 | 0.7 MiB | 24 MiB | 0.19 | 5,132 / 4,987 | 43 / 107 ms |
| 16 | 48 | 13 | 14 | 0.3 MiB | 14 MiB | 0.41 | 2,676 / 3,055 | 85 / 200 ms |
| 40 | 120 | 12 | 13 | 0.2 MiB | 11 MiB | 0.49 | 1,306 / 1,589 | 182 / 290 ms |
| 80 | 240 | 12 | 13 | 0.2 MiB | 11 MiB | 0.79 | 1,163 / 1,276 | 199 / 437 ms |

No put failed and no voter stopped. The numbers for one voter include its share of what the process needs anyway, so they fall as voters are added. Each further voter costs about 12 threads and 10 MiB with empty stores; memtables and cached blocks come on top.

**More groups are not faster on one disk.** With the same 240 writers the rate rises from 1 to 4 groups and then falls. At 80 groups it is a quarter of the best. The likely reason is that every group syncs its own Raft log, and that the same writers spread over more groups leave fewer entries for each sync. The probe did not measure the syncs, so this is an inference. In a cluster every node has a disk of its own, and the figure to compare is the number of voters on one disk: best at 12, 40 to 50% less at 48.

An Apple M2 showed the same threads, files and memory for each voter (12.4, 13.5 and 12 MiB with 120 voters). Its rates are left out: a full sync there takes so long that it hides everything else.

### Voters per node on separate disks

The maintainer asked for a check of 12 and 48 with a disk for each node. The Linux runner has one real disk, so [`group_count_disks.sh`](../../scripts/research/group_count_disks.sh) models the disks with the kernel's `null_blk`: a device with a write cache that answers each request after a fixed time and takes a fixed number at once. In the layout "own disks" each of the three nodes has such a device, in "one disk" all three share one. The fast model answers after 500 µs and takes 32 requests at once, the slow one 700 µs and 2. ext4 needs several requests for each sync, so a synced write of 4 KiB takes 2.1 ms on the fast and 2.9 ms on the slow model.

[Run 51370587718](https://github.com/hisardb/hisardb/actions/runs/51370587718), two samples of each, 240 writers in all, values of 128 bytes, 15 s. With three nodes and three copies the number of groups is the number of voters on a node. Puts per second, and p99 for own disks:

| Voters on a node | Fast, own disks | Fast, one disk | p99, fast, own disks | Slow, own disks | Slow, one disk | p99, slow, own disks |
| --- | --- | --- | --- | --- | --- | --- |
| 4 | 2,148 / 2,209 | 2,092 / 2,156 | 150 / 141 ms | 353 / 490 | 192 / 182 | 740 / 724 ms |
| 12 | 2,651 / 3,115 | 1,862 / 1,812 | 192 / 170 ms | 385 / 346 | 143 / 143 | 811 / 857 ms |
| 24 | 2,056 / 2,738 | 1,225 / 1,321 | 229 / 195 ms | 307 / 311 | 111 / 106 | 882 / 899 ms |
| 48 | 1,211 / 1,494 | 795 / 808 | 375 / 338 ms | 285 / 255 | 99 / 90 | 914 / 1,057 ms |

- **12 holds as the default.** It has the highest rate on fast disks of their own. On slow ones it cannot be told from 4.
- **48 holds as the limit.** All 144 voters start in 11 to 16 s, no put failed and no voter stopped. The price is about half the rate of 12 on fast disks and a quarter less on slow ones.
- **Part of the price is the processor, not the disk.** The three nodes and the writers share four processors, and from 12 voters on the fast disks they use 3.8 to 3.9 of them. A node with processors of its own loses less; how much is not measured.
- **The number of syncs explains the shape.** A device completes nearly the same number of flushes for 4 and for 48 voters (slow model: 670 and 510 to 570 a second). More groups share them, so each sync carries fewer entries. This confirms the inference above.
- **Not covered:** a real disk for each node, full memtables and caches, installs and restarts of many voters at once.

An earlier run is not valid: its devices of 3 GB were smaller than the space reserve of the voters ([run 51370141808](https://github.com/hisardb/hisardb/actions/runs/51370141808)).

### Bounds

- **From below:** at least as many groups as nodes, so that every node can lead. Several per node, so that the loss of a node spreads its leaders over more than one other node.
- **From above:** the idle cost, and the memory below.
- **Size of a group:** a new or lagging voter receives the whole image of its group, and a rebuild hashes all of it. (Corrected on January 1, 2027: the 8 to 12 s per GiB on the Linux runner and 3 to 5 s on an Apple M2 that stood here are for making and publishing a checkpoint as it was then ([M1-11](2026-12-15-checkpoint-cost.md)), not for a new voter. A new voter got 2 GiB in 11.9 to 20.7 s on the runner ([measurement](2026-12-26-replacement-pause.md)).)
- **Memory:** with RocksDB's default options a voter may hold up to eight memtables of 64 MiB (four column families with two each) before writes wait. That is harmless with one voter and not with thirty. A common limit is therefore part of the proposal, not an optimization for later.

For comparison, YugabyteDB, which also gives each tablet its own RocksDB, speaks of tens of tablets for each virtual processor and hundreds for each node, and of tens to hundreds of GB as the largest good size of a tablet ([2022](https://www.yugabyte.com/blog/distributed-sql-sharding-how-many-tablets-size/)). Its RocksDB writes no WAL and its Raft is its own, so the numbers do not carry over.

**Recommendation:** about 12 voters on a node as the default, and 48 as the limit that M2-01 tests and enforces. On three nodes with three copies that means 12 groups, four leaders on each node. It is where the probe was fastest, and it leaves room to move voters later. A cluster that expects to grow to more nodes can choose up to 48 and pays with write rate until then. Both numbers come from one small runner; modeled separate disks confirm them ([above](#voters-per-node-on-separate-disks)).

**What would change this:** a common sync for the logs of several groups. Ratis 3.2.1 has none.

### Which node holds which voter

With three nodes every node holds a voter of every group. With more, the map names the three voters of each group, and the tool that creates the map spreads voters and leaders evenly. The map also names a preferred leader for each group. Without one, the first node that starts can win every election, and a restart moves its leaders away for good. HisarDB can already hand over a leadership (M1-15). The preference must yield to health: a node that is slow or short of space does not take leadership back.

## 3. Fixed or changing map

| | A. Fixed for the life of the cluster | B. Fixed ranges, voters can move | C. Ranges split and move by themselves |
| --- | --- | --- | --- |
| New protocols | None | Membership change of a group: a new voter by install, joint configuration, removal | B, and a split as a committed command, a new group from an old one, a placement service with its own replicated state, and clients that follow a changing map |
| Adding a node | Not possible without a new cluster | Move voters to it | Automatic |
| A hot or large range | Stays | Its node can be relieved of other groups | Split |
| What M1 must change | Nothing | M1 fixes the configuration in the genesis, the checkpoint binding, the restart check and the install | As B, and the range moves into the persisted identity as a value that changes |
| Tests | Routing, identity, wrong owner | Every crash case of M1 during a membership change | All of these during a split |

**Recommendation: A for M2, built so that B can follow.** Ratis 3.2.1 can change a configuration, but HisarDB's safety checks rest on a fixed one: genesis, checkpoint binding, `RatisLogRecovery` and the install compare against it. B opens each of them again and is a milestone of its own. The price of A is real. The number of groups and their boundaries are chosen once, and a cluster grows only by moving to larger machines or to a new cluster.

What makes B and C possible later costs little now:

- Many more groups than nodes, so that growing means moving voters, not splitting ranges.
- An epoch and a digest of the map in every request, every command and every voter's identity. A voter refuses another digest. A stale client gets an error that names the epoch, never a write in the wrong group.
- Every voter checks the key against its own range before it proposes, and again when it applies.
- Boundaries belong to the map and not to the names of groups or directories.

**A file or a service?** The map comes from the deployment, as ADR 0002 proposes, with its digest given separately. Each group commits the digest with its bootstrap command. A replicated service for the map would need its own recovery and has nothing to decide while the map is fixed.

**For the maintainer to weigh:** if adding nodes to a running cluster is needed for the first release, B belongs in the roadmap before M3, because upgrades and backups depend on the identity of a voter.

## 4. RocksDB on a node

| | A. One RocksDB for each group, nothing shared (M1) | B. As A, with shared limits | C. One RocksDB, column families for each group | D. One RocksDB, group prefix in the key |
| --- | --- | --- | --- | --- |
| Memory limit for the node | None | One block cache and one `WriteBufferManager` | One | One |
| Files and flushes | Grow with the groups | Grow with the groups | Grow with the groups | Grow with the data |
| Checkpoint of one group | Hard links of its directory | As A | RocksDB links the whole database. One group needs an export | As C; the export reads and writes the range |
| Log purge after a checkpoint | Per group | Per group | Per group only with an export per group | As C |
| Install and restart | A new directory takes the place of the old one | As A | Drop the families and import tables | Delete the range and import tables, in a store that others write |
| Damage of one table | One voter | One voter | The database reports an error for all groups | As C |
| Restart of one voter (M2-00) | Close and open its directory | As A | The store stays open; its part has to be replaced in place | As C |
| Split of a range later | Link the directory twice, then delete the other half in each | As A | Export or logical | Only the map changes |
| Thousands of groups | No | No | No | Yes |

**A shared database would not save syncs.** The usual reason for it is one common WAL. Since [ADR 0010](../adr/0010-state-machine-sync-policy.md) the store's WAL is not synced for each entry. The syncs come from the Raft logs, and Ratis keeps one for each group in every variant. Merging those logs would mean replacing Ratis's log, which is outside this decision.

**What leaving one RocksDB for each group would cost.** M1 assumes it in these places:

| Area | What it relies on |
| --- | --- |
| Checkpoint capture and publication (ADR 0009) | A RocksDB checkpoint is exactly one group at one position |
| Install (ADR 0003) and rebuild from a peer (ADR 0011) | An image replaces a whole store |
| Restart (ADR 0006) | Every start builds a new store from the base and the log and then deletes the old directory. The old store is the witness of what was applied |
| Bounded compaction (ADR 0009 F) and replay debt | The compaction, the flush and their debt belong to one group |
| Pinned scan views | A snapshot holds back only the files of its own group |
| Damage and fences (ADR 0008) | A damaged store concerns one voter |

The classes that do this work are about 6,200 of the server's 15,800 lines, and the crash, power-loss and disk-fault tests of M1 were made for this layout. I estimate that most of them would have to be written or argued again; the count shows the size of the area, not of the change. The change would also reopen the format of images on disk and between voters.

**Others:** YugabyteDB keeps one RocksDB for each tablet with a common block cache and memtable limit, and names copying files as they are as a reason ([2019](https://www.yugabyte.com/blog/enhancing-rocksdb-for-speed-scale/)). TiKV shares one RocksDB by default and calls its variant with one for each region experimental ([documentation](https://docs.pingcap.com/tidb/dev/partitioned-raft-kv)). Apache Ozone, which also uses Ratis, went from one RocksDB for each container to one for each volume, because a node could reach hundreds of thousands of them ([documentation](https://ozone.apache.org/docs/system-internals/components/datanode/rocksdb-schema)). The number of units decides, and a fixed map stays far below those numbers.

**Recommendation: B.** RocksJava 9.10.0 offers the shared [`WriteBufferManager`](https://github.com/facebook/rocksdb/wiki/Write-Buffer-Manager), which can also count memtables against the block cache. What has to become common to the process in M2-01:

- block cache and memtable limit;
- the free-space levels and the reserve: today each voter keeps its own reserve, as if it were alone on the volume;
- how many checkpoints, compaction steps and installs run at once;
- a bound that keeps one stalled group from holding threads that others need (M1-39).

**What would change this:** a decision for small ranges that split by themselves. D is then the layout to study, together with the log. The interface between the state machine and `RocksPointStore` stays narrow, so that this remains possible, but it would be a new format.

## What M2-01 would build

1. The map: format, canonical digest, checks for gaps, overlaps and double groups.
2. Identity: the digest and range in genesis, bootstrap, checkpoint binding and commands.
3. Several voters in one process through `RatisPointHost`, with the shared limits.
4. Routing: a server forwards or refuses; the owner checks cluster, epoch, digest and range before the proposal and at the apply.
5. Preferred leaders.
6. Tests with at least two groups: another digest at the same epoch, a wrong owner, a stale client, a group without a quorum while the others serve, and the long test of M2-03 with several groups.

Scans across groups stay in M2-02.

## Limits of this note

- The probe runs three nodes and the writers in one process on one computer. The separate disks are models. It shows how costs grow, not what a cluster reaches.
- The variants C and D were not built or measured. Their rows follow from how RocksDB and M1 work.
- No workload of a real user exists yet.
