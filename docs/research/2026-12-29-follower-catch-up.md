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
- When a checkpoint is due follows from the published base. The replay debt, the reserve of the node and the limit on log entries (M1-52) also count from it. So a restart does not replay the kept log, but **nothing counts it on a running node today**, neither its bytes nor its entries in memory (about 161 bytes each, M1-52). A restart does read it: the log recovery and Ratis go through every segment that is there. And before that, `RatisPointNode.logsIn` counts every log file for the reserve of the node, 2.5 times, also what lies below the base. So far there was little of that.

## Not shown

- One case, on one Mac, with all nodes on one disk and in one process. Small values, larger stores, Linux and a real network were not measured.
- The limits of the proposal. The prototype had only the one on silence, at 10 minutes, and no run reached it.
- How much memory Ratis takes while a follower reads hundreds of MiB behind the leader, and how long a restart reads a large kept log.
- A leader that changes meanwhile, and a follower whose replication is slower than the writes.

## Decision

Rule B, with limits, is an amendment of [ADR 0003](../adr/0003-follower-checkpoint-install.md), decision 7. The maintainer approved it on December 29, 2026, on the condition that the memory of the leader is measured while a follower catches up, and is bounded. The first proposal was rule A. Its review found that it let go one checkpoint too early, and that nothing removed the kept log on a group without writes. It also proposed rule B. A second review found no way in which rule B removes too much, and added how kept log gives way, what counts as kept, and the reserve at a start.
