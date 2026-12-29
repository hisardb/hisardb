# When a restart may drop a damaged entry at the end of the Raft log (M1-51)

**Status.** Approved by the maintainer: the rule of the mark on December 24, 2026, and its implementation with a buffered mark on December 25, 2026. A direct write of the mark is deferred until a measurement on a real disk shows a gain. Implemented by M1-51 ([ADR 0005 amendment](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-shared-log-syncs-and-the-mark-of-what-was-synced-m1-51-approved-by-the-maintainer-on-december-25-2026)).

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

One more bound is the published base: a follower also reports entries up to its snapshot index, and an install moves `flushIndex` up to the base. The base covers those entries. An install in a running voter keeps the log's entries above the base (M1-30), and they may be acknowledged. Its mark therefore names the last entry of the log or the base, whichever is higher, and never moves down. If the log does not hold the entry that the mark names, the term in the mark is 0: then only the published base can cover it.

A vote states the last entry in memory, which may not be synced. That acknowledges nothing: it only makes the voter stricter, and a leader needs its own flush before it commits.

Three places need a change so that the order holds everywhere, all found by the review of shared syncs:

1. After a failed sync the earlier writes of the batch get no result. All of them must fail.
2. After a truncation, and for the first entry of a new log, a write's future completes before its sync. `flushIndex` still bounds the reply, so no false acknowledgement was found, but the order must not depend on that.
3. Closing a segment raises `flushIndex` without checking that all of it is synced.

## The mark

A file of its own in the group's Raft directory holds two copies, 1 MiB apart, 512 bytes each: a format version, a sequence number, the index and term of the last synced entry, an optional *low* index for a truncation, and a checksum. Both copies are written in place and then synced together.

The file is created once, at the first start, and never replaced. A replacement by a rename would leave an old file with two equal, readable, old copies. If the disk then lost the write of the directory, the old file would come back.

| Moment | Order |
| --- | --- |
| Append | write entries, sync, write mark, sync, move `flushIndex` |
| Truncation to entry *k* | mark (last, low = *k*), sync, delete and shorten segments, mark (*k*), sync, append |
| Install in a running voter | mark (the higher of last entry and base), sync, move `flushIndex` |
| Restart that drops the log for an installed base | as a truncation, with the base as *k*; the first mark comes before `RatisLogRecovery.retire` |
| First start | the mark is created, both blocks are written and synced, and only then `raft-meta` gets its name |
| Every start | sync the log, cut it if the rule allows, write a mark for the last entry, then open Ratis, which counts those entries as flushed |

The cut comes right after the sync of the log. A rebuild of a damaged base checks the log too, and it must not meet a torn batch first. The cut needs only two equal copies without *low* and a first damaged index above the mark. Whether the log or the base reaches the mark is checked later, once the base is known: right after an install or a purge a torn first batch leaves a log without any whole entry.

Overwriting in place is safe after a failed sync as long as the blocks were written and synced before (M1-20; M1-31 concerns blocks that the failed sync allocated). A start always writes both copies, even unchanged ones, because a page whose sync failed counts as clean. This was measured on ext4 only. XFS needs the test, and copy-on-write file systems are not covered.

Only one worker may write the file. A worker that outlives its division would overwrite the mark of the next one, so the existing check that the old worker has ended becomes part of the proof.

A full volume must not keep a voter from starting (M1-31). The mark needs no new space. A cut writes a shortened copy; without room for it, the segment is shortened in place. A power loss can then leave damage only behind the mark, which the next start cuts again.

## What a restart concludes

Entries that the published base covers count as present.

| Copies of the mark | Log | Result |
| --- | --- | --- |
| Equal | reaches the mark, nothing damaged | Start |
| Equal, no truncation under way | reaches the mark, damaged behind it | **Cut at the first damaged entry, then start** |
| Equal, truncation under way | nothing damaged, and either whole, or the last file (the one with the highest start index) holds the last entry, which is *k* or later, and ends exactly there | Start |
| Both readable, but different | nothing damaged, and acceptable for each copy by the first or the third row | Start: the power failed while the mark was written, so the log was already synced |
| Anything else: a copy missing or unreadable, a log that does not reach the mark, damage at or before the mark, damage in a closed segment, a read error, a contradiction in terms or votes | | **Refuse** |

A missing mark refuses too, even when the log looks undamaged; otherwise the gap described above would stay. No version of HisarDB has been released, so no migration is planned. A directory written before this change needs a new first start.

An empty last file refuses while a truncation is under way: an open segment that lost everything reads the same. The review ran the real log worker through all eight stops of `RaftLogTruncationTest`; each time the last file ended exactly at its last entry.

Only a wrong length, a wrong checksum or bytes after the end count as damage that can be cut. An entry that is readable and contradicts Raft's rules never does. Intact entries behind the first damaged one go with it: they lie behind the mark too.

## Check of every crash

[`torn_batch_model.py`](../../scripts/research/torn_batch_model.py) runs one log worker over nine short histories, six of them with a truncation and three of those over several segments. It stops the worker after every step with every subset of the unsynced sectors on the disk, damages up to two sectors of the log and some copies of the mark, restarts, stops again at every step of an accepted restart, and restarts once more.

```bash
python3 scripts/research/torn_batch_model.py
```

| Rule | Damaged copies of the mark | Restarts | Refused without damage | Acknowledged entry dropped | Superseded entry dropped |
| --- | --- | --- | --- | --- | --- |
| Today | – | 9,835 | 185 | 37 | 16 |
| Zeros mean a torn write (etcd) | – | 9,835 | 0 | 3,272 | 192 |
| Mark in the same sync as the entries | 0 | 36,843 | 751 | 0 | 0 |
| One copy of the mark | 1 | 91,700 | 0 | 5,296 | 552 |
| Only the target of a truncation accepted | 0 | 18,340 | 4 | 0 | 0 |
| Target of a truncation marked first | 1 | 90,150 | 0 | 0 | 620 |
| **Proposed** | 0 | 18,340 | **0** | **0** | **0** |
| **Proposed** | 1 | 91,700 | **0** | **0** | **0** |
| Proposed | 2 | 165,060 | 0 | 5,296 | 552 |

A *superseded* entry was acknowledged to an old leader, and a leader of a newer term has ordered this voter to drop it. It can never be committed.

Two corrections came out of this:

- The model showed that the first version of the rule dropped acknowledged entries. It accepted a log that reached one of two different copies, and it did not tell a shortened segment from one whose tail was lost.
- The independent review showed that the second version refused an undamaged voter that was killed between the deletions of two segments. The review's simplest remedy marks the target first. It can drop superseded entries on a damaged disk: the proof would then be "can never be committed" rather than "never acknowledged". The proposed rule keeps the stricter proof.

Not in the model: installs, purges, a first start, and loss of a file's name. The implementation needs tests for those.

## Cost

Prototype on the branch `probe-group-sync`, not for `main`: up to 128 entries for each sync, and a mark file after every sync. It has no restart logic.

**On a slow disk** (Apple M2, three voters in one process, 65 ms added to every sync, marks included, 57 Puts per second for 8 s, one run each, all 456 Puts completed):

| Followers | Mark | Median Put | p99 |
| --- | --- | --- | --- |
| As today | no | 624 ms | 734 ms |
| As today | yes | 1,250 ms | 1,708 ms |
| Share a sync | no | 137 ms | 177 ms |
| Share a sync | yes | **297 ms** | **393 ms** |

With followers as today, the mark takes away what shared syncs gained: on the Linux runner the group on the slow disk completed almost no Put within its deadline of 1 s, as without shared syncs.

**On the Linux runner** (three nodes, 12 groups, 2 ms round trip, a modeled SSD with 500 µs for each request, three machines each, one run per variant, medians over the cells; segments of 4 MiB and a checkpoint after 50,000 entries in all of them). Machines differ between runs, so small differences mean little.

| | Today | Shared, no mark | Shared, mark | Shared by followers too, no mark | **Shared by followers too, mark** |
| --- | --- | --- | --- | --- | --- |
| Run | [51635310261](https://github.com/hisardb/hisardb/actions/runs/51635310261) | [51639910103](https://github.com/hisardb/hisardb/actions/runs/51639910103) | [51639914661](https://github.com/hisardb/hisardb/actions/runs/51639914661) | [51644421245](https://github.com/hisardb/hisardb/actions/runs/51644421245) | [51644425569](https://github.com/hisardb/hisardb/actions/runs/51644425569) |
| Put at 300/s, median / p99 | 7 / 26 ms | 8 / 31 ms | 11 / 67 ms | 8 / 23 ms | **11 / 38 ms** |
| Put at 1,200/s, median / p99 | 31 / 142 ms | 40 / 176 ms | 65 / 289 ms | 23 / 150 ms | **36 / 195 ms** |
| Puts per second, closed loop | 1,790 | 1,582 | 1,367 | 2,166 | **2,065** |
| Time to a snapshot at 1,200/s, p99 | 1.1 s | 1.5 s | 3.8 s | 0.9 s | **2.9 s** |
| Group on a slow disk (65 ms more per sync): Puts completed in 40 s | see below | 2,048 to 4,126 | 0 to 8 | 1,511 to 3,884 | **2,716 to 4,053** |
| The same, median Put | see below | 602 ms | – | 142 to 156 ms | **313 to 319 ms** |

An earlier series without shared syncs, with the default segments, completed 8 to 9 Puts of the slow group in 40 s ([51624925669](https://github.com/hisardb/hisardb/actions/runs/51624925669)). A sync of the mark takes about as long as one of the entries: a median of 1.6 ms against 1.7 ms.

So the mark cost the prototype about 4 ms for each Put at a light load, and snapshots across groups wait longer under a heavy one.

### Writing the mark past the page cache

The maintainer asked how much a direct write saves before the mark is implemented. A buffered write and its sync cost the disk two writes and a flush of its whole cache. A file opened for direct and synchronous writes (`O_DIRECT` and `O_DSYNC`) lets Linux send each write as a forced one (FUA) instead, if the disk accepts that. The two copies can then go at the same time, from two threads.

[MarkWriteProbe](../../scripts/research/MarkWriteProbe.java), run by [mark_write.sh](../../scripts/research/mark_write.sh), does what a log worker does: write and sync 1 KiB of a log, then write the mark. Ten rounds of 300 steps on each of five machines, all variants in each round in a random order, with one log and with twelve at once ([run 51654175148](https://github.com/hisardb/hisardb/actions/runs/51654175148)). The modeled disks take 500 µs for a request. The table has the time of the mark in µs, the median over machines, and in brackets the lowest and highest of the 50 rounds. ext4 and XFS differ by less than 3%; the table shows ext4.

| Disk | Logs | Buffered | Direct, one after the other | **Direct, both at once** | Difference |
| --- | --- | --- | --- | --- | --- |
| Write cache, forced writes (most NVMe disks) | 1 | 1,036 [1,030–1,051] | 1,034 [1,023–1,039] | **548 [521–676]** | −47% |
| | 12 | 1,574 [1,556–1,597] | 1,049 [1,041–1,080] | **554 [548–606]** | −65% |
| Write cache, only flushes | 1 | 1,036 [1,030–1,050] | 2,066 [2,049–2,078] | 1,582 [1,547–1,678] | +53% |
| | 12 | 1,573 [1,555–1,596] | 3,134 [3,113–3,198] | 1,590 [1,582–1,648] | +1% |
| No volatile write cache (protected disks, most cloud volumes) | 1 | 520 [517–530] | 1,033 [1,023–1,038] | 550 [520–646] | +6% |
| | 12 | 524 [519–537] | 1,037 [1,022–1,048] | 540 [528–565] | +3% |

The disk's own counters confirm the reason: a step with a buffered mark costs a single log two flushes, and with a direct one on the first disk only one. The disk of the runners has no volatile write cache as they report it, and there the direct mark saved nothing either (78 against 88 µs).

So a direct mark pays only where the disk accepts forced writes, and that is also where the mark costs most. Linux tells which disk it is in `/sys/dev/block/<major>:<minor>/queue/fua`. The voter would take the direct write only if that says 1, and the buffered one everywhere else, also where the file system refuses direct writes. Both leave the same bytes and are durable before anything is acknowledged, so the rule of the restart does not change.

**What clients notice.** The same comparison in the cluster of M2-02e: three nodes, 12 groups, a round trip of 2 ms, and a modeled disk for each node with a write cache and forced writes, which is the best case for the direct write. Shared syncs are on in every variant. Six machines, and on each three rounds of all three variants in a changing order, 40 s for each rate ([run 51663272324](https://github.com/hisardb/hisardb/actions/runs/51663272324), prototype on the branch `probe-group-sync`, commit `4f30f57`). Times of a Put in ms, the median of the 18 rounds:

| Puts per second | | No mark | Buffered mark | Direct mark | Direct against buffered: machines that were faster |
| --- | --- | --- | --- | --- | --- |
| 300 | median | 6.3 | 7.9 | 7.0 | 5 of 6 |
| | p99 | 15.7 | 11.4 | 15.6 | 0 of 6 |
| 600 | median | 6.6 | 8.5 | 7.5 | 6 of 6 |
| | p99 | 13.2 | 15.0 | 17.0 | 1 of 6 |
| 1,200 | median | 9.9 | 13.8 | 13.3 | 3 of 6 |
| | p99 | 35.8 | 132.8 | 50.7 | 6 of 6 |

The mark itself takes 0.9 ms instead of 1.6 ms in the median. So the direct write takes back about half of what the mark adds to the median at 300 and 600 Puts per second. At 1,200 it leaves the median as it is and removes most of what the mark adds to the p99. Its price is about 4 to 5 points more processor time and a p99 that is some milliseconds higher at the two lower rates. No variant lost a leader. An earlier single round on six machines ([run 51654178931](https://github.com/hisardb/hisardb/actions/runs/51654178931)) was too noisy above 300 Puts per second to say anything.

Not measured: a real disk with forced writes. The model gives every request the same 500 µs, whether it is forced or not.

**Decision** (maintainer, December 25, 2026): the buffered mark. The direct write comes later if a real disk shows that it gains something. Both leave the same bytes, so it can be added without a new format. Before that, look at the [loss of concurrent direct writes on ext4](2026-12-29-nearly-full-ext4.md#known-upstream-december-30-2026) when a quota is used up.

### The final code in the cluster

The load series of the [acceptance measurement](../../scripts/research/snapshot_acceptance.sh) (December 25, 2026): three nodes on one Linux runner with four processors, 2 ms between the nodes, 40 s for each cell, six machines for each side. Both sides hold the code of M2-02e and M1-53, and one of them M1-51 as well ([without](https://github.com/hisardb/hisardb/actions/runs/51686685904) it, [with](https://github.com/hisardb/hisardb/actions/runs/51686693979) it). Medians of the six machines:

| Load | Without M1-51 | With M1-51 |
| --- | --- | --- |
| No limit: Puts per second | 2,143 | 2,706 |
| No limit: Put p50 / p99 | 41 / 110 ms | 32 / 97 ms |
| 1,200 Puts per second: Put p50 / p99 | 11 / 87 ms | 13 / 88 ms |
| 300 Puts per second: Put p50 / p99 | 6 / 12 ms | 8 / 14 ms |
| Cells in which a leader changed | 35 of 145 | 35 of 144 |

- The mark costs about 2 ms for each Put at a light load here, and shared syncs carry about a quarter more Puts at full load.
- The leader changes do not come from M1-51. In 22 of the 35 cells without it, and in 26 of the 35 with it, a node stood still for 450 ms or longer, nearly always in a full garbage collection. The heap of the Raft logs is the subject of M1-52. The runs of the table [above](#cost) had smaller segments and more frequent checkpoints, and leaders changed in at most 4 of 75 cells there. The other changes are not explained.
- The machines of the runner differ, and the two sides did not run on the same ones.

## Followers have to share a sync too

`RaftServerImpl.appendLog` starts to write a request only when the sync of the previous one has ended, as upstream does. A follower therefore never has two requests to sync together, and a Put waits for a row of syncs. The prototype lets the next request enter the log queue as soon as the previous one is in it. The reply still waits for the sync.

The review drove a real follower with this prototype and found that it is **not correct as it stands**. An append that completes clears the bound of a later one that truncates. The follower then reported and applied an entry of the new term that it had not written. The correct form needs:

1. **The bound inside the log.** A truncation registers its index before the log's cache changes and removes it after `flushIndex` has fallen; a failed one never removes it. `getFlushIndex()` never reports an entry at or above a pending truncation. This replaces the bound in `RaftServerImpl` and also covers a new leader's own share, which has no bound today ([M1-53](../BACKLOG.md)).
2. **Two chains.** The next write waits for the previous one to be queued. A repeated request, and every error, follows the sync as today.
3. **A limit.** Followers may have at most half of the log queue's bytes and entries waiting for a sync; beyond that they wait as today. A full queue blocks the server's monitor, and heartbeats and votes with it: the review saw both wait for more than 3 s. The implementation allows a quarter: a follower that becomes leader still has its waiting entries in the queue, next to up to 24 MB of a leader's own requests in a queue of 32 MB.
4. **The term of a mark** is taken when its task is queued. With two truncations waiting, the cache may already hold a later term.

## What the proof rests on

- **A sector is written completely or not at all.** The mark is one sector. If this fails, a copy is unreadable and the voter refuses.
- **A sync that succeeded put the data on the disk.** The rule tolerates damage to the log together with damage to one copy of the mark. It is wrong only if the entry and *both* copies are lost, and both copies show the same older value. The copies share one file, so lost metadata of that file can affect both.
- **A disk that ignores flush commands can do exactly that in one power loss.** No record on the same disk can reveal it. Raft's term and vote depend on the same promise: such a disk can also forget a vote. The deployment guide has to require a disk that keeps what it reported as synced.
- **The volume is not rolled back.** An older volume snapshot or backup brings back an older mark, as it brings back an older vote.

## Alternatives

| Alternative | Assessment |
| --- | --- |
| Keep refusing | Safe, but shared syncs make the refusal after a power loss more likely, and several voters can meet it at once. |
| Guess from the shape of the damage | No proof. It fails the condition. |
| Mark in the same sync | No extra sync, but it cannot decide about the last batch, the only one in question. |
| Ask the other voters | It answers whether an entry was committed, not whether this voter acknowledged it, and it needs a change to elections, because a voter with a hole must not vote as if its log were shorter. It could later repair a voter that refuses. |
| Mark of a batch together with the entries of the next one | Under load one sync per batch, still two syncs until the acknowledgement. It needs the mark inside the segment, and a power loss could then tear both. A later step if the cost of the simple form matters. |

## Tests for the implementation

- Every stop inside a truncation (`RaftLogTruncationTest`), a drop for an installed base, a cut, and the first start, each with a mark, and a second stop during the recovery.
- A torn batch together with a damaged base, with a full volume, and as the first batch after an install or a purge.
- An install below acknowledged entries, then damage to one of them: refused.
- A truncation under way whose open segment reads as zeros: refused.
- A log worker that outlives its division does not write the mark.
- A failed sync of the log, and of the mark, each followed by a restart on the same kernel and then a power cut, on ext4 and XFS.
- Power cuts during batched writes on ext4 and XFS, with one voter and with all three.
- A log whose last acknowledged entries read as zeros is refused.
- Every sector of a real segment damaged in turn, at and behind the mark.
