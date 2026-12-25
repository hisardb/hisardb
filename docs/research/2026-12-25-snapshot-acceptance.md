# Acceptance measurement of snapshots over several groups (M2-02e)

**Question.** Does the snapshot of [ADR 0013](../adr/0013-cross-group-snapshot.md) keep the [limits of its acceptance measurement](../adr/0013-cross-group-snapshot.md#how-we-check-it)?

**Answer.** Not all of them, so `OpenScan` stays off. With free processors every limit for scans with one coordinator was kept, except the comparison of p99 in 2 of 25 cells. After faults the cluster came back in time. **The limit of 500 ms is not shown for loads up to half of the write capacity:** at that load the four processors of the runner are busy, and only 6 of 48 cells kept it. Two coordinators kept their limits when nothing was killed, except in one cell with 96% busy processors.

**Closed with this result** (maintainer, December 25, 2026): the limit of 500 ms at half of the write capacity is measured on real machines in [M3-06](../BACKLOG.md), and `OpenScan` stays off until then. When the node of a coordinator dies, the [criterion](../adr/0013-cross-group-snapshot.md#how-we-check-it) is the recovery after the groups have leaders again.

## Setup

[`snapshot_acceptance.sh`](../../scripts/research/snapshot_acceptance.sh) on GitHub runners with four processors and 16 GB: a process, a network namespace and a modeled disk (500 us for a request) for each node, a process for the clients, 12 groups with three voters, values of 128 bytes, 40 s for each cell, three machines for each series. Every request is measured from the time at which it was due. All nodes, the clients, the network and the disks share the four processors.

| Run | Code | Series |
| --- | --- | --- |
| [51720139543](https://github.com/hisardb/hisardb/actions/runs/51720139543) | before the fixes below | all |
| [51735592586](https://github.com/hisardb/hisardb/actions/runs/51735592586) | `9080f7c` | all |
| [51747862998](https://github.com/hisardb/hisardb/actions/runs/51747862998) | `7bb866b` | faults and two coordinators, at most 25 Puts a second in each group |
| [51754074677](https://github.com/hisardb/hisardb/actions/runs/51754074677) | `6a7cb1b` | two coordinators, at most 25 and 10 Puts a second in each group, a slow group that commits in about 100 ms |

`gh workflow run research-probe.yml --ref m2-02e -f probe=SnapshotAcceptance -f seconds=40 -f 'series=["load 3 500", "load 3 2000", "load 3 10000", "load 6 2000", "faults 3 2000", "two 3 2000"]'`, then `python3 scripts/research/snapshot_acceptance.py < log`. The lighter series are `"faults-25 3 2000"`, `"two-25 3 2000"` and `"two-10 3 2000"`.

## Results

**One coordinator, second run, by how busy the processors were.** Scans at one and at all nodes, round trips of 0.5, 2 and 10 ms, three and six nodes. Each number counts cells on one machine.

| Limit | Below 70% | 70 to 85% | 85% and more |
| --- | --- | --- | --- |
| 99.9% complete within 5 s | 46 of 46 | 35 of 35 | 89 of 111 |
| p99 of the time to a snapshot at most 500 ms | 46 of 46 | 29 of 35 | 13 of 111 |
| p50 from all nodes at most 1.5 times that from one | 25 of 25 | 16 of 16 | 73 of 79 |
| p99 from all nodes at most 1.5 times that from one | 23 of 25 | 15 of 16 | 60 of 79 |
| p99 of Put grows by at most a round trip and the p99.9 of a commit | 12 of 12 | 22 of 24 | 117 of 156 |
| The same for Get | 12 of 12 | 22 of 24 | 103 of 156 |
| Nothing is left behind | 46 of 46 | 35 of 35 | 160 of 162 |

**The same by load:**

| Load | Processors busy | p99 at most 500 ms | Median of the p99 | 99.9% complete |
| --- | --- | --- | --- | --- |
| None | 20 to 96% | 47 of 48 | 150 ms | 48 of 48 |
| 25 Puts a second in each group | 52 to 96% | 34 of 48 | 367 ms | 48 of 48 |
| Half of the write capacity | 75 to 99% | 6 of 48 | 1.9 s | 44 of 48 |
| 100 Puts a second in each group | 83 to 100% | 1 of 48 | 2.4 s | 30 of 48 |

So the limit fails together with free processor time. That is a correlation: no machine with more processors was measured. 1,200 Puts a second without any scan already keep 78 to 96% of the processors busy.

**Kept in every cell of the second run:** no group holds for more than 25% of 10 s (303 of 303), no scan needs more than 5 attempts (12 of 12), scans complete again within 2 s after the groups have leaders (29 of 29) or after a slow disk or group is fast again (18 of 18), and a fault costs the writers one wait of at most 300 ms (47 of 47).

**Faults with free processors** (third run): the same limits were kept in 34 of 34, 18 of 18 and 52 of 52 cases. A slow group held the others up more than once in 1 of 9 rounds; it was 3 of 9 and 2 of 9 in the first two runs.

**Two coordinators** (fourth run, six machines):

| Series | Complete | p99 (limit) | Processors busy |
| --- | --- | --- | --- |
| Both take scans | 100% on 6 of 6 | 602 to 859 ms on five, 1,496 ms on one (1 s) | 88 to 96% |
| Scans move to the second one | 100% on 6 of 6 | 664 to 968 ms (1 s) | 86 to 93% |
| One group commits in 88 to 95 ms | 100% on 6 of 6 | 1.7 to 2.4 s (5 s) | 76 to 89% |
| A node with a coordinator is killed four times | 98.4 to 100%, 99.9% on 3 of 6 | 2.7 to 4.6 s (1 s) | not measured |

- With the slow group at 136 to 160 ms, in the runs before, only 27 to 30% of the scans completed. ADR 0013 decision 5 says so for groups near or above 120 ms, but its series asks for 100 ms.
- The killed node also leads four groups. They have no leader for more than a second, and no scan over all groups can complete meanwhile. A limit of 1 s for the p99 cannot be kept in this case. The time from the return of the leaders to complete scans was measured only in the series with one coordinator, also for a killed coordinator (at most 2 s in every case).

**Pages.** No page was refused in a cell below 85% busy. In 8 of 255 cells without a change of a leader some were, all with at least 91% busy processors, and in most of them 1 to 5 pages. The ADR asks that no page is refused *because of a hold*; the cause of these was not found. Cells with a change of a leader are not judged, because a new leader has no views.

**What is left behind.** In the second run something was left 3 s after the last scan in 14 of 353 cases, 7 of them after a node had been killed. Nobody can end the views of a process that has died, so they stay for their lease of 30 s. In the third run one view was left in 73 cases, and it ended with its lease; in the fourth none.

## Faults that the measurement found

- **A round stopped halfway.** If a node counts as silent, its connection is given up, and gRPC ends the calls of other groups on it. Sending on such a call throws, and the round stayed open, so its groups took part in no other. On four of 13 machines this exception was seen under extra load, without a round that stayed open at the end. In the later runs no step failed.
- **Views stayed until their lease** if a result, or the end of a view, was lost with a connection. The node that asks now confirms a result, and what ends a view is said again after a broken connection. Cases with nothing left went from 274 of 351 to 339 of 353.
- An independent review found that a node could use a snapshot whose call had already ended, and that the end of a view could go to a node that did not have it. The runs above have a first fix. A second review found a snapshot that was used just after the node itself had given up the connection; that fix came after the runs.

## Limits of this measurement

- One machine with four processors for everything. The load for which the ADR sets its limits fills it.
- At 40 s and 10 scans a second a p99 rests on the four slowest scans, so a comparison of two p99 varies.
- Three machines for each cell, and the machines differ by a factor of three in the writes that they reach.
- The series on real machines is [M3-06](../BACKLOG.md).
