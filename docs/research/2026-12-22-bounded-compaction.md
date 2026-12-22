# M1-27: giving back deleted values in bounded compaction steps

**Question.** Below Normal, RocksDB's own triggers can leave deleted values in the live store ([M1-24 note](2026-12-21-space-test-failures.md#when-no-compaction-runs)). The maintainer approved compaction in bounded steps, none of which takes the usable bytes below the reserve `R`. How large is a step, how can it be kept small, does it also find overwritten values, and what does the bound cost normal writes?

**Answer.** A step's size is set by how much of the next level one table reaches, and RocksDB's option `max_compaction_bytes` bounds that. A step must also end after one level, and it must be checked when RocksDB starts it, because an estimate alone was not a bound. At 128 MiB instead of the default 1.6 GiB, every measured case gave all deleted and overwritten values back. The option has a cost: under sustained random overwrites of an 8 GiB store, compaction wrote about 16% more and the overwrites took about 13% longer. In a 1 GiB store it cost nothing measurable. The decision is [ADR 0009 F](../adr/0009-checkpoint-off-the-apply-path.md#f-compacting-deleted-and-overwritten-values-below-normal).

## Method

RocksDB JNI 9.10.0, macOS ARM64, December 22, 2026. [BoundedCompactionProbe](../../scripts/research/BoundedCompactionProbe.java) fills a store with random values, deletes or overwrites a part, and takes a checkpoint. It then repeats: run the smallest step that fits into the given room, take a new checkpoint, drop the old one. Sizes are table files in MiB, each inode once, sampled every 2 ms while a step runs. Each case ran once.

```
java -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar \
  scripts/research/BoundedCompactionProbe.java <empty directory> steps <room in MiB> <bound in MiB, 0 for the default>
java -cp … scripts/research/BoundedCompactionProbe.java <empty directory> writes <bound in MiB, 0 for the default>
```

The source statements below are from RocksDB `v9.10.0` (`compaction_outputs.cc`, `compaction_picker.cc`, `db_impl_compaction_flush.cc`).

## What did not work: splitting tables by size

The first version named the tables of a step itself (`compactFiles`) and, when a step was too large, first rewrote the upper table into smaller ones. It got stuck on thin Deletes. RocksDB checks an output's size only between data blocks. One 4 KiB block holds more than 60 deletions of small keys, and those can span more than 300 MiB of 1 MiB values. With 200 MiB of room, deleting every 5th or the first 10% of 400 large values left no step that fit.

`compactFiles` cannot do better: it passes RocksDB no information about the next level. `compactRange` does. RocksDB then ends an output between any two keys once the output and the tables it overlaps one level down exceed `max_compaction_bytes`. RocksJava has no public way to change the block size of an open store.

## Steps with `compactRange` down to the last level

These cases measured the first version, whose steps went down to the last level. They show why the bound is needed. [One pass at a time](#one-pass-at-a-time) describes the steps as built.

Room 900 MiB, bound 256 MiB:

| Case (400 MiB filled unless noted) | Value size | Steps | Largest estimate | Largest growth | Written | Held before | Held after | Live data |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| delete every 5th | 1 MiB | 2 | 396 | 267 | 383 | 396 | 319 | 319 |
| delete first 10% | 1 MiB | 1 | 399 | 103 | 103 | 399 | 359 | 359 |
| overwrite every 5th | 1 MiB | 2 | 479 | 351 | 543 | 479 | 399 | 399 |
| overwrite first 10% | 1 MiB | 1 | 439 | 183 | 183 | 439 | 399 | 399 |
| delete every 5th | 4 KiB | 2 | 401 | 272 | 392 | 400 | 323 | 320 |
| delete first 10% | 4 KiB | 1 | 405 | 109 | 109 | 404 | 364 | 360 |
| overwrite every 5th | 4 KiB | 2 | 486 | 363 | 554 | 485 | 404 | 400 |
| overwrite first 10% | 4 KiB | 1 | 446 | 190 | 190 | 445 | 404 | 400 |
| delete every 10th of 1,500 MiB | 1 MiB | 5 | 255 | 230 | 1150 | 1694 | 1348 | 1348 |

- With a bound of 128 MiB and only 400 MiB of room, all nine cases ended the same way, with at most 9 steps, a largest estimate of 358 MiB and a largest growth of 213 MiB.
- With RocksDB's default bound and 900 MiB of room, no step fit in any case: the smallest estimate was 1.4 GiB.
- Overwritten values need no deletion to look for. A table above the last level that overlaps older tables is enough. It may hold only new keys, so tables with deletions come first.

## Cost for normal writes

1 GiB of 4 KiB values, then 2 GiB of random overwrites, as fast as one thread writes:

| `max_compaction_bytes` | Written by compaction | Tables | Above the last level | Held | Seconds | Stalled |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| default, two runs | 5684, 5684 | 22, 22 | 5, 5 | 1275, 1275 | 19.9, 34.3 | 0 |
| 256 MiB | 5646 | 22 | 5 | 1265 | 21.8 | 0 |
| **128 MiB** | 5578 | 28 | 11 | 1269 | 21.4 | 0 |
| 64 MiB | 5452 | 29 | 12 | 1270 | 20.6 | 0 |

The bound makes more and smaller tables above the last level. It did not add compaction writes at this size. The two runs with the default differ by 14 s, so the times say nothing about small differences.

An 8 GiB store has more levels. 8 GiB of 4 KiB values, then 8 GiB of random overwrites, as fast as four threads write (`sustained <bound> 8 8 4`), two runs each on a machine that also ran other work at times:

| `max_compaction_bytes` | Written by compaction, MiB | Tables | Above the last level | Held, MiB | Overwrites, s | Stalled, s | Most level 0 tables |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| default | 44579, 45943 | 146, 146 | 15, 16 | 9277, 9226 | 153.6, 137.5 | 31.2, 24.8 | 21, 21 |
| 256 MiB | 50097, 50667 | 155, 156 | 24, 25 | 9375, 9443 | 176.1, 159.9 | 42.4, 41.3 | 21, 22 |
| **128 MiB** | 53054, 52355 | 206, 219 | 75, 87 | 9358, 9325 | 164.3, 165.9 | 42.1, 41.7 | 21, 22 |

So the bound costs about 16% more compaction writes, 13% more time and about 14 s more stalls in this load, which writes as fast as RocksDB takes it. Lighter loads were not measured. 256 MiB saves a third of the extra writes but none of the stalls, and its steps would need up to twice the room, which the default `H` of 1 GiB does not always give. The bound cannot be raised at Normal only, because the reach of a table is fixed when it is written. 128 MiB stays.

## Why an estimate was not enough

The first version estimated a step from the table list and started it if the estimate fit. A test on random stores with tables 256 times smaller found two errors, and after both were fixed, 162 further stores showed none. **That result was misleading:** the test flushed the memtable before every step and used small stores. An independent review then exceeded the estimate:

| Cause | Room needed by plan | Growth |
| --- | ---: | ---: |
| Two Deletes in the memtable, one in the step's range and one far away: RocksDB flushes a table that spans the store and starts at level 0 | 516 KiB | 1,316 KiB |
| Neighbors: RocksDB adds tables of the input level up to **twice** `max_compaction_bytes` (`compaction_picker.cc`) | 516 KiB | 917 KiB |

The review also showed that on stores of three levels a step to the last level often did not fit into `H`, and that a canceled step, which then needed twice the room, could stay excluded until a restart.

## One pass at a time

A step now covers one level and is checked while it runs:

- `compactRange` with a single key takes one table, and goes down one level at a time. A RocksDB event listener cancels it once the first pass is installed.
- The listener gets the pass's input files before RocksDB writes. If they hold more than planned, it cancels the pass.
- RocksDB picks the first level by looking the key up, not by table ranges (`Version::OverlapWithLevelIterator`). So a table can be compacted although a higher table spans it, unless that table holds the same key.

**Canceling did not work at first.** RocksJava creates the cancel flag at the first `setCanceled` call, and RocksDB binds the flag when a pass starts. A first call during a pass therefore had no effect on it. A test in which a pass meets more than planned found this. The flag is now set to false up front. The first version had the same defect: falling below `R` or closing the store did not stop a pass that was already running.

`ValueCompactorTest` samples the table bytes while each step runs, with RocksDB's own compactions off, on stores of 6 to 25 MiB that stand for 1.5 to 6.3 GiB. Some stores get Deletes before every step, which wait in the memtable, and some while a step starts. Removing either cancel from the listener makes tests fail.

A second review found that a canceled pass left its finished tables on disk (2,017 KiB in its run) until RocksDB next scanned its directory, which an idle voter may not cause for hours. RocksDB skips the scan after a canceled compaction (`db_impl_compaction_flush.cc`). Turning file deletions off and on again forces it.

## Ending the process

RocksDB waits for its background threads in a C exit handler. [ExitDuringCompactionProbe](../../scripts/research/ExitDuringCompactionProbe.java) ends a process during a compaction that is slowed to a few seconds (macOS ARM64, one run each):

| Event listener | Ended with | Result |
| --- | --- | --- |
| no | `Runtime.halt` | status 70 after 2.3 s |
| yes | `Runtime.halt` | still running after 20 s |
| no | `_exit` | status 70 at once |
| yes | `_exit` | status 70 at once |

So a fail stop waited for a running compaction before M1-27 too. With the listener it never ended, because the compaction's thread cannot enter a JVM that is exiting.

Ratis ends the process by itself in further places, through `System.exit` or `Runtime.halt`. They need no change of a Ratis class: handlers run in reverse order, and glibc's `on_exit` passes the exit status to its handler, so registering `_exit` there after RocksDB has started skips RocksDB's handler on every path. macOS has no `on_exit`. `FailStopExitTest` covers a fail stop on both systems, and the two Ratis paths on Linux.

`aStepThatDoesNotFitDoesNotBlockTheTablesUnderIt` failed once in a full local run on December 22, 2026, and once in 32 repeats: the level 0 table that should not fit was gone. Its keys were also keys of lower tables. When a level 5 table ended at such a key, RocksDB started that table's step at level 0. Making them share the key on purpose failed 6 of 6 runs; with keys that no other table holds, 12 of 12 passed. The same case showed a gap in the product: the step had planned no room for the compaction that may follow a pass above the last level, which decision F promises. The listener now checks it (`aStepThatStartsHigherThanPlannedNeedsTheRoomForWhatMayFollow`, which fails without the check). No such follow-on compaction was observed taking a voter below `R`.

The first version of that test, and of the test that cancels a step while it writes, slowed RocksDB with a rate limiter that started fast and was slowed later. That does not work: RocksDB first spends the quota it had granted. The compaction ran at full speed, and CI on Linux failed. Both tests now open the store with a limiter that is slow from the start, and check that the compaction still runs. The cancel test then failed on Linux once more: the step ended before the cancel. Its store was built with automatic compactions, so its layout, and with it the size of the pass, depended on timing. That is the likely cause; it was not reproduced on macOS. The test now builds a fixed layout, cancels at the first table, and prints the plan and the times if it fails.
