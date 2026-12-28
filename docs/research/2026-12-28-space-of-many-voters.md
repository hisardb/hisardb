# The free space that a node with many voters needs (M2-04)

**Question.** The reserve `R` and the headroom `H` of [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) count once for each voter, 1 GiB each. A node with 12 voters needs 24 GiB free before it takes a Put, one with 48 needs 96 GiB. Which parts does each voter need for itself, and what is enough for the process?

**Answer.** A sudden loss of space does not grow with the number of voters. Only the Raft log that a restart replays does. A reserve that follows the logs as they are now, with one headroom for the process, needs 2.2 GiB for 12 voters at rest instead of 24. It held on volumes that were really full. It is a proposal: the product still counts 1 GiB + 1 GiB for each voter.

## What uses the space

| Part | For each voter or for the process | Why |
| --- | --- | --- |
| Replay of the log at a restart | Each voter: all restart together | Measured below |
| Write-ahead log blocks and MANIFEST of a new store | Each voter, but smaller with more of them: two blocks of 1.1 times its memtable share, and 4 MiB. 145 MiB for one voter, 98 of 12, 27.5 of 48 | The memtables of a process share 512 MiB |
| Compactions that RocksDB starts | Process: one at a time | All stores of a process share the background threads of RocksDB. With `max_background_jobs` at 2, that is one thread for compactions and one for flushes, also with four stores open (asked through `Env.getBackgroundThreads`) |
| Own compaction steps, image fetches | Process: one at a time | `ProcessLimits` (M2-01d) |
| What is written between two samples of the free space | Process | One volume takes the writes of all voters |

## Measurements

`VoterSpaceProbe` runs three nodes in processes of their own. The measured one has an ext4 volume for itself, whose free space is read every 10 ms. The runs are on GitHub's Linux runners. One disk there carries all three nodes, so the syncs are switched off with `eatmydata`. That changes the speed, not what the files take.

```sh
gh workflow run research-probe.yml --ref m2-04 -f probe=VoterSpace -f series='["12 150 32768 40 -Dspace.x=0"]'
```

**A restart of all voters with their logs at the bound.** No voter publishes a checkpoint, the writers go on until every Put is refused, and the node is killed and started again.

| Voters | Values | Logs | Free space below what it was before the kill, at most | Free space after the check of the first voter, at most | Run |
| --- | --- | --- | --- | --- | --- |
| 1, 1 GiB of data | 32 KiB | 203 MiB | 273 MiB | 964 MiB | [52351772064](https://github.com/hisardb/hisardb/actions/runs/52351772064) |
| 1, 1 GiB of data | 32 KiB | 235 MiB | 122 MiB | 798 MiB | [52353777553](https://github.com/hisardb/hisardb/actions/runs/52353777553) |
| 12, bound of 60 MiB | 32 KiB | 794 MiB | 313 MiB | 384 MiB | 52353777553 |
| 12 | 32 KiB | 2,415 MiB | 743 MiB | 1,006 MiB | 52353777553 |
| 12 | 1 MiB | 4,808 MiB | 1,183 MiB | 1,475 MiB | [52356702090](https://github.com/hisardb/hisardb/actions/runs/52356702090) |
| 48, bound of 60 MiB | 32 KiB | 1,238 MiB | 18 MiB | 45 MiB | 52353777553 |

A restart deletes the old store before it builds the new one, and the old one held the same data. So it needs little beyond what the node had free before. The check of the restart runs after that deletion, which is why the difference after it is larger. The rule of today would set aside 12 GiB for the restart of 12 voters.

**The fastest loss of free space.**

| Voters | In 1 s, under writes | In 2 s, under writes | In 1 s, during a restart |
| --- | --- | --- | --- |
| 1 | 202 and 484 MiB | 266 and 623 MiB | 325 and 727 MiB |
| 12 | 193, 284, 480 and 584 MiB | 322, 476, 533 and 781 MiB | 240, 432 and 486 MiB |
| 48 | 222 MiB | 341 MiB | 195 MiB |

**Twelve voters that return after their logs were purged** fetched their images one after the other. The free space fell by at most 238 MiB, because each voter gives back its old state before the next one fetches.

## The proposed rule

- The reserve of a node is the larger of 1 GiB and the sum over its voters of `2.5 × L + F`. `L` is the log that a restart of this voter would replay now, and `F` is what its new store takes before it holds data. The factor 2.5 is the one of [ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) decision C4. It was measured from the check on, so it is on the safe side here.
- The headroom of a node is 1 GiB, whatever the number of voters.
- The bound on the log of one voter stays as it is, 205 MiB. A node with one voter keeps exactly the rule of today.

| Voters | Today | At rest | All logs at the request mark, 102 MiB | All logs at the bound, no checkpoint succeeds |
| --- | --- | --- | --- | --- |
| 1 | 2 GiB | 2 GiB | 2 GiB | 2 GiB |
| 12 | 24 GiB | 2.2 GiB | 5.1 GiB | 9.7 GiB |
| 48 | 96 GiB | 2.8 GiB | 14.3 GiB | 32.5 GiB |

The last columns are not a demand on an empty volume. If space gets short while the logs are long, the node goes to Low earlier. Low asks for checkpoints, these shorten the logs, and the reserve shrinks with them. A follower's log counts too, which no bound of the leader covers today ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) decision C5).

## The rule on full volumes

A prototype of the rule ([patch](https://github.com/hisardb/hisardb/blob/ec090ee/scripts/research/VoterSpaceRule.patch)) ran with a volume of 16 GiB for each of the three nodes. The rule of today would refuse to start 12 voters there. The writers wrote new keys, first with checkpoints, then with all checkpoints held back until every Put was refused. Then all three nodes were killed at once and restarted.

| Voters | Values | Purge gap | Free on the measured node after the Puts stopped | Its reserve then | Least free space in the whole run |
| --- | --- | --- | --- | --- | --- |
| 12 | 32 KiB | 1,024 | 7,332 MiB | 6,999 MiB | 7,183 MiB |
| 12 | 32 KiB | 1 | 7,941 MiB | 7,116 MiB | 7,416 MiB |
| 12 | 1 MiB | 1,024 | 4,354 MiB | 4,782 MiB | 4,259 MiB |
| 12 | 1 MiB | 1 | 6,376 MiB | 6,260 MiB | 6,158 MiB |
| 48 | 32 KiB | 1,024 | 10,039 MiB | 9,527 MiB | 10,008 MiB |

These are runs 52356702090, [52356783231](https://github.com/hisardb/hisardb/actions/runs/52356783231), [52365241850](https://github.com/hisardb/hisardb/actions/runs/52365241850) and [52367859723](https://github.com/hisardb/hisardb/actions/runs/52367859723). No node stopped for lack of space, and after each restart all voters served. After the restart without checkpoints, one node of each run with 12 voters stood at Critical. With 1 MiB values and the gap of 1,024 the measured node, a follower, was there before the restart too. A follower takes what the leader sends, and each MiB of log raises the reserve by 2.5 MiB while it takes free space. So Low can turn into Critical sooner than today. Each node came back to Normal by itself within 40 s once the checkpoints were let go.

The first two runs with 1 MiB values hung. That was a mistake of the probe, which waited for a leader that had just changed. It is corrected.

## Log that nobody needs any more

Ratis removes the log that a checkpoint covers only once 1,024 entries have come together (its purge gap). With values of 1 MiB that is up to 1 GiB for each voter. The checkpoint that Low asks for does not free it, and at Low no Puts come that would bring the 1,024 entries together. With 12 voters and 1 MiB values the logs took 4,808 MiB, about twice what their voters would replay. At the end of the runs on full volumes with 1 MiB values, when all checkpoints had succeeded, the logs of the node still took 4,707 MiB of its 16 GiB with the gap of 1,024, and 60 MiB with a gap of 1. In a small run on macOS with four voters, the logs grew from 353 to 825 MiB although the checkpoints succeeded, and the nodes went to Low.

This is so today, whatever the reserve. A purge gap of 1 removes the log at every checkpoint. The price: a follower that was away for a short time finds its entries gone sooner and takes an image instead.

## Starting with what is there (M2-08)

The maintainer approved the rule on the condition that a node that ended at Critical can start again if it really has the room. The prototype asked at the start only for the need of the voter that starts. The proposal asked for the sum over the node, and in the run with 1 MiB values and a gap of 1,024 (4,354 MiB free, reserve 4,782 MiB) that would have kept the node from starting. The rule of the prototype alone is not safe either, because voters that start together could count on the same free bytes. So a start now asks for the need of its voter beyond what the others may still take.

**A replay takes more if RocksDB compacts meanwhile.** [`ReplaySpace`](../../scripts/research/ReplaySpace.java) builds a store of 1 GiB, takes an image and replays a log into a copy that shares its files. The table shows the most that the copy took of its own (macOS, two runs each).

| Log | Values | With RocksDB's compactions | Without |
| --- | --- | --- | --- |
| 200 MiB | 32 KiB | 930 and 815 MiB (4.65 and 4.08 times the log) | 380 and 380 MiB (1.90 times) |
| 200 MiB | 512 bytes | 888 and 908 MiB (4.44 and 4.54 times) | 318 and 320 MiB (1.60 times) |

`2.5 × L + F` is 645 MiB here. It holds only without the compactions. So a store does without them until its replay has ended, whatever is free at the start. That also corrects the rule of today for one voter: its check counts on the factor of 2.5 with the compactions on.

## Limits

- The syncs were off, and one disk carried three nodes. A faster disk of its own can lose more in one second. M3-06 measures that on real machines, and the headroom has to be looked at again there.
- At most 1 GiB of data for one voter and 2.5 GiB for a node. An image keeps the files that a compaction replaces. That space grows with the data and is not in `R` or `H`. It was the largest part in these runs, up to 4.7 GiB. The advice of ADR 0006 to plan four times the data stays.
- The volumes of the three nodes were equal. A follower cannot refuse what a leader sends, so a smaller volume can still fill up.
