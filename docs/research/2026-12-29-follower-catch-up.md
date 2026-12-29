# A follower that cannot catch up (M2-11)

**Question.** If a leader writes the log of one checkpoint interval faster than a follower takes an image, the entries after the image are gone when it is there, and the follower takes the next one ([M2-08](2026-12-28-space-of-many-voters.md#log-that-nobody-needs-any-more)). Can the leader keep that log, without a change to Ratis, and what limits it?

**Answer.** Yes, in the measured case. If the leader keeps what its followers have not confirmed yet, a follower that was away for 6 or 20 s catches up without any image. Today it takes one image after the other.

## Measurement

[`ShortAbsenceProbeIT`](../../scripts/research/ShortAbsenceProbeIT.java) at `d0a6e2f` with the prototype in [`KeptLog.patch`](../../scripts/research/KeptLog.patch): three nodes in one process on a Mac, values of 1 MiB, 400 MiB of live data, a checkpoint at every 24 MiB of log, a purge gap of 1. The follower is cut off while eight writers go on. The leader refuses Puts at a replay debt of 48 MiB, which held the writers to about 10 MiB/s after the cut.

```bash
git apply scripts/research/KeptLog.patch && cp scripts/research/ShortAbsenceProbeIT.java server/src/test/java/io/github/hisardb/point/ && mvn verify -pl server -am -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=ShortAbsenceProbeIT -Dfailsafe.failIfNoSpecifiedTests=false
```

The command repeats the last three runs of the table. The runs before them had other parameters, and rule A another prototype, which is in the history of `KeptLog.patch` (commit `b0f5961`).

Two rules were tried. **A:** the leader keeps the log from the image on while it sends one, until the follower has confirmed the newest base. **B:** the leader removes nothing that a follower has not confirmed.

| Rule | Away | Written meanwhile | Images | Caught up | Most log on the leader, its replay debt included |
| --- | --- | --- | --- | --- | --- |
| today | 6 s | 81 MiB | 3 | not within 40 s | not measured |
| today | 6 s | 90 MiB | 4 | not within 40 s | 58 MiB |
| A | 6 s | 84 to 166 MiB, 4 runs | 1 each | after 5.7, 17.5, 18.4 and 24.9 s | 100 to 118 MiB, 3 runs |
| B | 6 s | 75, 92 and 78 MiB | 0 each | see below, 11.5 s, about 8 s | 85, 127 and 103 MiB |
| B | 20 s | 324, 291 and 285 MiB | 0 each | 34.9 s, about 34 s, about 38 s | 334, 316 and 304 MiB |

"Caught up" is a distance of fewer than 30 entries that lasts until the end of the run. One run of B ended after 40 s with a time of 39.8 s, which does not show whether it lasted. The last three runs of B were therefore watched for 80 s, and their distance was printed every 2 s. It fell, with short rises on the way, from 129 entries within about 8 s and from about 500 within 34 and 38 s, and was at most 33 after that. Their times in the table are from that line.

The follower's Ratis answered the leader at least every 0.3 s, also during an install. The time counts from 2 s after the cut ended.

**One run of today's rule failed at its end**, after the measurement: a voter did not close in time (`A peer message is still handled by the old division`). The host reported it and did not open the directory again. Backlog M1-63.

## Why it needs no change to Ratis

Read in the bytecode of Ratis 3.2.1:

- The leader removes log only in `StateMachineUpdater.takeSnapshot`, up to the index that the state machine returns. `-1` removes nothing. An index below one that was returned before fails an assertion, and the updater then closes the server.
- Ratis does not call `takeSnapshot` on a group without writes once its newest base covers all entries. So a node that lets go of kept log has to start the purge itself. `RaftLog.purge` is public, takes the write lock of the log and removes whole segments. A second call with a lower index finds nothing. An install already purges from another thread than the updater.
- To send entry `M + 1`, the leader needs the term of entry `M`, from the log or from its newest checkpoint if that is exactly at `M`. If `M` itself is gone, the follower gets neither the entry nor an image. A segment can end at `M`, so the purge must stop before it.
- `match`, the last entry that a follower has confirmed, and the time since its last answer come from the same list of followers. A new leader starts with an unknown `match` for each.
- When a checkpoint is due follows from the published base. The replay debt, the reserve of the node and the limit on log entries (M1-52) also count from it. So a restart does not replay the kept log, but **nothing counted it on a running node before M2-11**, neither its bytes nor its entries in memory (about 161 bytes each, M1-52). A restart does read it: the log recovery and Ratis go through every segment that is there. And before that, `RatisPointNode.logsIn` counted every log file for the reserve of the node, 2.5 times, also what lies below the base. So far there was little of that.

## The finished code

The same probe at `1324f5c`, which has the limits and removes log in every role, and at `50a75dd`, the last change of the code (`-Dprobe.debt=48`, and `-Dprobe.away` in milliseconds):

| Away | Written meanwhile | Images | Caught up |
| --- | --- | --- | --- |
| 6 s | 94 and 75 MiB | 0 each | 11.3 and 25.3 s |
| 20 s | 324 and 294 MiB | 0 each | 34.0 and 38.9 s |
| 3 s, at `50a75dd` | 49 and 45 MiB | 0 each | 4.4 and 5.3 s |
| 6 s, at `50a75dd` | 168 and 78 MiB | 0 each | 16.2 and 10.0 s |

The second run of each pair sets the purge gap of Ratis to 1,024 entries, which makes no difference to the images.

## The memory of the leader

This was the condition of the approval. [`LeaderMemoryProbe`](../../scripts/research/LeaderMemoryProbe.java) runs the leaders of all groups in one process and the two other nodes in processes of their own. One of these is killed, the writes go on, and it starts again and catches up while more is written. In most runs it is then stopped with SIGSTOP in the middle, so that its connections stay open and nothing is read from them. The leader's process is sampled about eight times a second, each time after a full collection, so the heap below is what is really in use. A Mac, one disk, a heap of 1 GiB; the runs with a checkpoint while the node is away have a bound of 32 MiB on the replay debt.

| Groups, values | Behind | Live heap: all there | node away | stopped | catching up | Direct buffers, most | Kept log, most |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1, 1 MiB | 535 entries | 275 MiB | 432 MiB | not stopped | 481 MiB | 39 MiB | 279 MiB |
| 16, 1 MiB | 707 entries | 362 MiB | 546 MiB | 551 MiB | 541 MiB | 191 MiB | 360 MiB |
| 2, 100 B | 99,086 entries | 37 MiB | 82 MiB | 86 MiB | 95 MiB | 49 MiB | 0 |

Another run of the second case with a heap of 768 MiB and no forced collections ended without an error (`-Dprobe.collect=false`). No follower took an image in these runs. The process with 16 groups refused some Puts at its small bound on the replay debt.

So the memory grows when a follower is away and the caches of the log fill, up to their limit of 256 MiB for the process, and hardly more when it catches up, also with 16 groups at once. The reasons in Ratis 3.2.1:

- The log cache drops segments that all followers have passed. A follower that reads far behind loads old segments again, one after the other. Above the limit the cache drops the one that it has left.
- The leader sends at most 8 batches of 4 MiB to a follower without an answer. It also waits before each one until gRPC has sent the one before (`StreamObservers.onNext`), so a follower that does not read holds about two.
- Each entry that is still in the log takes about 161 bytes of memory (M1-52). The limit of 1,000,000 kept entries bounds that to about 160 MB.

**On Linux** (GitHub runner with 4 cores, runs [52511306345](https://github.com/hisardb/hisardb/actions/runs/52511306345), [52512552781](https://github.com/hisardb/hisardb/actions/runs/52512552781) and [52514635307](https://github.com/hisardb/hisardb/actions/runs/52514635307)). "Used" is without forced collections, so it includes garbage. The slow follower was stopped for 180 of every 200 ms.

| Groups, values | Heap limit | Behind | Heap: all there | node away | stopped | catching up | Resident, most | Kept log, most |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16, 1 MiB | 1 GiB | 813 entries | 371 MiB | 548 MiB | 571 MiB | 577 MiB | 1,776 MiB | 432 MiB |
| 16, 1 MiB | 640 MiB, used | 835 entries | 585 MiB | 637 MiB | 636 MiB | 625 MiB | 1,386 MiB | 375 MiB |
| 8, 1 MiB, slow follower | 1 GiB | 277 entries | 311 MiB | 400 MiB | not stopped | 374 MiB | 1,008 MiB | 171 MiB |
| 4, 100 B | 1 GiB | 1,339,739 entries | 49 MiB | 808 MiB | 714 MiB | 656 MiB | 1,563 MiB | 159 MiB |
| 4, 100 B | 1 GiB | 1,401,190 entries | 54 MiB | 730 MiB | 689 MiB | 683 MiB | 1,557 MiB | 131 MiB |
| 4, 100 B | 800 MiB, used | 1,471,142 entries | 150 MiB | 787 MiB | 727 MiB | 754 MiB | 1,345 MiB | 123 MiB |

No process ran out of memory. A Put failed only in the last run: 12,000 were refused because the leader had lost the leadership of a group for a time, with a heap that was nearly full. In two of the runs with small values the kept log was let go while the follower was stopped. The entries in the logs fell from about 1.4 million to 196,000 and 427,000, and the follower still caught up.

**The many small writes do not fill the heap through the log.** When the log fell from 1,367,797 to 196,076 entries, the heap fell only from 808 to 714 MiB. A list of the classes shows what holds it: the retry cache of Ratis. It keeps the reply of every write for 60 seconds, about half a KiB each, on every voter. With 992,264 replies in it, the live heap was 730 MiB. With `raft.server.retrycache.expirytime=5s` the same load left 1,350,379 entries in the logs and a live heap of 382 MiB, 290 MiB while the follower caught up. With that setting and a heap of 800 MiB no leader lost its leadership and no Put failed. So this memory follows from the rate of the writes, not from a follower that is behind. It was there before M2-11. [M1-65](2026-12-25-log-memory-bound.md#the-replies-that-ratis-kept-m1-65-december-29-2026) removed it afterwards.

```bash
cp scripts/research/LeaderMemoryProbe.java server/src/test/java/io/github/hisardb/point/ && mvn test-compile
java -Xmx1g --enable-native-access=ALL-UNNAMED -Dprobe.groups=16 -Dprobe.backlog=30 -Dprobe.keys=10 -Dprobe.stopped=8 -Dprobe.set=hisardb.point.replay-debt.max-bytes=33554432,hisardb.point.replay-debt.read-allowance-bytes=4194304,raft.server.log.segment.size.max=4194304 -cp <test classpath of the server module> io.github.hisardb.point.LeaderMemoryProbe <empty directory>
```

## Not shown

- One machine for all nodes, a Mac or a Linux runner. Larger stores and a real network were not measured.
- Which limit made the kept log go in the runs with small values. The program does not print it.
- More than 16 groups in one process, and the native memory of RocksDB, which the kept log does not change.
- How long a restart reads a large kept log.
- A leader that changes meanwhile, and a follower whose replication is slower than the writes.

## Decision

Rule B, with limits, is an amendment of [ADR 0003](../adr/0003-follower-checkpoint-install.md), decision 7. The maintainer approved it on December 29, 2026, on the condition that the memory of the leader is measured while a follower catches up, and is bounded. The first proposal was rule A. Its review found that it let go one checkpoint too early, and that nothing removed the kept log on a group without writes. It also proposed rule B. A second review found no way in which rule B removes too much, and added how kept log gives way, what counts as kept, and the reserve at a start.
