# When a restart may drop a damaged entry at the end of the Raft log (M1-51)

**Status.** Design, proposed. Nothing of it is implemented on `main`. The maintainer decides before several entries share one sync.

**Question.** One sync for several log entries makes a group fast on a slow disk. A power loss during that sync can leave a hole between entries that were never acknowledged, and today the voter then refuses to start. When may it drop them and start?

**Condition** (maintainer, December 24, 2026). If the voter cannot prove that the damaged entry was never acknowledged, it refuses to start, as today.

**Answer.** Only with a record of its own. After each sync of the log, and before anything counts its entries as flushed, the voter writes a small *mark* that names the last synced entry, and syncs that too. A damaged entry behind the mark was never acknowledged. Any other damage keeps the voter from starting.

## Why the log alone is not enough

- A sync that was interrupted can leave any subset of the written sectors. Damage to entries that were synced and acknowledged can look the same.
- Alagappan et al., [Protocol-Aware Recovery for Consensus-Based Storage](https://www.usenix.org/conference/fast18/presentation/alagappan), FAST 2018, section 3.3.3: with a record that is ordered after the entry by a sync of its own, a missing record proves a crash. With entry and record in one sync, a damaged last entry cannot be told from an interrupted write. The authors call this a fundamental limitation of log-based systems. Their system avoids the second sync and asks the other nodes instead.
- etcd's [`decoder.go`](https://github.com/etcd-io/etcd/blob/main/server/storage/wal/decoder.go) (read on December 24, 2026) takes a 512-byte sector of zeros inside the damaged record of the last file for a torn write, and `repair.go` cuts the log there. Neither file checks whether the record was acknowledged. A synced sector that the disk lost also reads as zeros.

## A gap in today's check

The check already accepts one kind of damage. Ratis fills a segment with zeros in advance, so `RatisLogRecovery` reads zeros after the last complete entry as unused space. If the last entries themselves read as zeros, the log looks shorter and nothing is reported.

Tried on the log of a real voter, calling `RatisLogRecovery.verify` directly: with the last entry overwritten by zeros the check refuses it only because the store recorded that entry as applied. Without that record it accepts the log. An entry that was acknowledged and not yet durably applied has no such record. The mark closes this gap: the log must reach it.

This needs a disk that loses a write it reported as synced. A power loss alone does not cause it.

## Where an entry becomes acknowledged

Every acknowledgement is bounded by `flushIndex` of `SegmentedRaftLogWorker`: the leader's own share of a majority (`LeaderStateImpl`, `RaftLogBase.updateCommitIndex`) and a follower's reply (`RaftServerImpl.durableMatchIndex`). The mark is synced after the entries and before `flushIndex` moves.

Three places need a change so that this holds, all found by the review of shared syncs:

1. After a failed sync the earlier writes of the batch get no result. All of them must fail.
2. After a truncation, and for the first entry of a new log, a write's future completes before its sync. `flushIndex` still bounds the reply, so nothing false was found, but the order must not depend on that.
3. Closing a segment does not check that all of it is synced.

## The mark

A file of its own in the group's Raft directory holds two copies, 1 MiB apart, 512 bytes each: a format version, a sequence number, the index and term of the last synced entry, an optional *low* index for a truncation, and a checksum. Both copies are written and then synced together.

| Moment | Order |
| --- | --- |
| Append | write entries, sync, write mark, sync, move `flushIndex` |
| Truncation to entry *k* | mark (last, low = *k*), sync, replace the segment by its shortened copy, mark (*k*), sync, append |
| Log dropped for an installed base | the same, with the base as *k* |
| First start | the mark is created before Ratis opens the log |
| Every start | after the checks and any cut, a new mark for the last entry replaces the file, before Ratis opens the log and counts those entries as flushed |

## What a restart concludes

The entries that the published base covers count as present.

| Copies of the mark | Log | Result |
| --- | --- | --- |
| Equal | reaches the mark, nothing damaged | Start |
| Equal, no truncation under way | reaches the mark, damaged behind it | **Cut at the first damaged entry, then start** |
| Equal, truncation under way | whole, or a shortened file that ends exactly at *k* | Start |
| Both readable, but different | reaches both, nothing damaged | Start: the power failed while the mark was written, so the log was already synced |
| Anything else: a copy missing or unreadable, a log that does not reach the mark, damage at or before the mark, damage in a closed segment, a read error, a contradiction in terms or votes | | **Refuse, as today** |

Only a wrong length, a wrong checksum or bytes after the end count as damage that can be cut. An entry that is readable and contradicts Raft's rules never does. Intact entries behind the first damaged one go with it: they lie behind the mark too.

## Check of every crash

[`torn_batch_model.py`](../../scripts/research/torn_batch_model.py) runs one log worker over six short histories, three of them with a truncation. It cuts the power after every step with every subset of the unsynced sectors on the disk, then damages up to two sectors of the log and some copies of the mark, and restarts.

```bash
python3 scripts/research/torn_batch_model.py
```

| Rule | Damaged copies of the mark | Restarts | Refused after a power loss alone | Acknowledged entry dropped |
| --- | --- | --- | --- | --- |
| Today | – | 6,957 | 152 | 23 |
| Zeros mean a torn write (etcd) | – | 6,957 | 0 | 2,163 |
| Mark in the same sync as the entries | 0 | 29,635 | 522 | 0 |
| One copy of the mark | 1 | 59,285 | 0 | 4,232 |
| Mark lowered only after a truncation | 0 | 10,962 | 12 | 0 |
| **Proposed** | 0 | 11,857 | **0** | **0** |
| **Proposed** | 1 | 59,285 | **0** | **0** |
| Proposed | 2 | 106,713 | 0 | 4,232 |

The model corrected the first version of the rule, which dropped acknowledged entries in 4 and 68 restarts. It accepted a log that reached one of two different copies, and it did not tell a shortened segment from one whose tail was lost.

The model has one segment and no install, no roll and no purge. The implementation needs tests for those.

## What the proof rests on

- **A sector is written completely or not at all.** The mark is one sector. If this fails, a copy is unreadable and the voter refuses.
- **A sync that succeeded put the data on the disk.** The rule tolerates damage to the log together with damage to one copy of the mark. It is wrong only if the entry and *both* copies are lost, and both copies show the same older value.
- **A disk that ignores flush commands can do exactly that in one power loss.** No record on the same disk can reveal it. Raft's term and vote depend on the same promise: such a disk can also forget a vote. The deployment guide has to require a disk that keeps what it reported as synced.

## Alternatives

| Alternative | Assessment |
| --- | --- |
| Keep refusing | Safe, but shared syncs make the refusal after a power loss more likely, and several voters can meet it at once. |
| Guess from the shape of the damage | No proof. It fails the condition. |
| Mark in the same sync | No extra sync, but it cannot decide about the last batch, the only one in question. |
| Ask the other voters | It answers whether an entry was committed, not whether this voter acknowledged it, and it needs a change to elections, because a voter with a hole must not vote as if its log were shorter. It could later repair a voter that refuses. |
| Mark of a batch together with the entries of the next one | Under load one sync per batch, still two syncs until the acknowledgement. It needs the mark inside the segment, and a power loss could then tear both. A later step if the cost of the simple form matters. |
