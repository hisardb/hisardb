# A follower that cannot catch up (M2-11)

**Question.** If a leader writes the log of one checkpoint interval faster than a follower takes an image, the entries after the image are gone when it is there, and the follower takes the next one ([M2-08](2026-12-28-space-of-many-voters.md#log-that-nobody-needs-any-more)). Can the leader keep that log, without a change to Ratis, and what limits it?

**Answer.** Yes, in this one case. With a prototype that keeps it, the follower caught up after one image in each of four runs. Without it, it had taken three images and had not caught up after 40 s.

## Measurement

[`ShortAbsenceProbeIT`](../../scripts/research/ShortAbsenceProbeIT.java) with the prototype and the changes to the probe in [`KeptLog.patch`](../../scripts/research/KeptLog.patch), at `d0a6e2f`: three nodes in one process on a Mac, values of 1 MiB, 400 MiB of live data, a checkpoint at every 24 MiB of log, a purge gap of 1. The follower is cut off for 6 s while eight writers go on, and is watched for 40 s after that. The leader refuses Puts at a replay debt of 48 MiB, which held the writers to the rates below.

| Log kept | Written while away | Then | Images | Caught up after | Most log on the leader | Longest silence of the follower |
| --- | --- | --- | --- | --- | --- | --- |
| no | 81 MiB | 10 MiB/s | 3 | not within 40 s | not measured | not measured |
| yes | 84 MiB | 11 MiB/s | 1 | 17.5 s | not measured | not measured |
| yes | 166 MiB | 11 MiB/s | 1 | 18.4 s | 118 MiB | 255 ms |
| yes | 95 MiB | 9 MiB/s | 1 | 24.9 s | 118 MiB | 255 ms |
| yes | 84 MiB | 12 MiB/s | 1 | 5.7 s | 100 MiB | 263 ms |

The run of M2-08 without the kept log had the same result, three images and no end within 40 s. "Silence" is the time since the last answer that the leader's Ratis reports for the follower. It counts from 2 s after the cut ended, and covers the transfer and the reload.

## Why it needs no change to Ratis

Read in the bytecode of Ratis 3.2.1:

- The leader removes log only in `StateMachineUpdater.takeSnapshot`, up to the index that the state machine returns. An index below the newest checkpoint is allowed, but never one below an index returned before (`updateIncreasingly`). `-1` changes nothing.
- When a checkpoint is due follows from the published base, not from the returned index. The replay debt, the reserve of the node and the limit on log entries (M1-52) also count from the published base. So a restart does not replay the kept log. The other side: **nothing counts the kept log**, neither its bytes nor its entries in memory.
- To send entry `S + 1`, the leader needs the term of entry `S`, from the log or from its newest checkpoint if that is exactly at `S`. Once the leader has a newer checkpoint, a purge that removes `S` itself leaves the follower without the entry that it must be compared with. Purges take whole segments, so this happens only if a segment ends at `S`. The purge must therefore stop before `S`. The prototype did not do that.

## Not shown

- One case, on one Mac, with all three nodes on one disk and in one process. Small values, larger stores and a real network were not measured.
- A leader that changes meanwhile. The new one has kept nothing, so the follower may need one more image.
- A follower whose replication is slower than the writes. No kept log helps it, and the limits must let go of it.
- The limits of the proposal below. The prototype had none.

## Decision

Proposed as an amendment of [ADR 0003](../adr/0003-follower-checkpoint-install.md), decision 7.
