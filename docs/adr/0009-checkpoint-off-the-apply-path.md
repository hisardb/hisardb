# ADR 0009 | Checkpoints off the apply path, one hashing pass and a replay debt bound

**Status** Accepted with conditions (maintainer decision, December 15, 2026); conditions met and final values approved (maintainer decision, December 16, 2026); implemented (M1-14). Amended by decision E (maintainer approval, December 22, 2026; M1-24) and decision F (approach approved the same day; M1-27). Decision A7 (a capture does not wait for a compaction; M1-40) was added the same day and approved by the maintainer on December 23, 2026; it changes when a capture starts, not a guarantee. An amendment on how often an image is read (M2B-06) was approved by the maintainer on December 26, 2026. Proposed and revised after an independent adversarial review the same day. See "Maintainer decision" below. On acceptance it amends [ADR 0003](0003-follower-checkpoint-install.md) decision 7 (the checkpoint no longer stalls apply) and [ADR 0006](0006-storage-failure-restart-and-disk-full.md) (a new admission level, and the replay part of rule 9). Evidence: [M1-14 note](../research/2026-12-15-async-checkpoint.md) and [M1-11b measurements](../research/2026-12-15-checkpoint-cost.md).

## Context

Ratis calls `takeSnapshot` on its updater thread, and the node runs the whole checkpoint there: the RocksDB checkpoint, five SHA-256 passes over the image, two sync passes and the publication. Apply stops for 2.7 to 4.5 s per GiB of image on an M2 and 8.1 to 11.7 s on the Linux runner. From about 1 GiB every checkpoint holds writes past the 5 s submission timeout, which answers them `DEADLINE_EXCEEDED` with an unknown outcome. The maintainer classified this as an availability defect (December 15, 2026). Taking the checkpoint off the apply path must not weaken durability, corruption detection, publication, purge or follower install.

Only RocksDB's own checkpoint needs a frozen store, and the store monitor already provides that: `checkpointTo` and `apply` are synchronized on the store, and the image embeds the applied marker read under that monitor (2 to 113 ms measured). Once apply continues during a publication, though, the log after the published base grows by what is committed meanwhile. No trigger threshold then bounds the log that a restart replays.

## Decision

### A. The publication runs beside apply

1. **Capture on the caller, under the store monitor.** When a checkpoint is due, `takeSnapshot` creates the RocksDB checkpoint in a new stage directory through `RocksPointStore.checkpointTo`, as today. It runs on the updater, under the snapshot lock. Apply pauses only for that call. A capture is due only if the applied index is above the published base, so an idle log never captures again and `publish` never meets an equal position. *Decision E adds one exception (M1-24).*
2. **One background publication at a time.** A single platform thread owned by the state machine (`hisardb-checkpoint`) takes the captured stage. It pins the current published image, hashes (decision B), syncs, writes the manifest and calls the publisher. It takes neither the store monitor, nor the snapshot lock, nor the state machine monitor, nor any Ratis lock. No new capture starts while a publication runs. Each publication carries the store generation it was captured from.
3. **Ratis sees only durable bases, and `takeSnapshot` never throws.** Every call returns the index of the latest base whose pointer switch and directory sync have completed, or `-1` before the first one. It never returns a captured or staged position. *Amended by M2-11 ([ADR 0003](0003-follower-checkpoint-install.md), decision 7):* it also returns `-1` while a follower still needs log below that base, and the voter then removes the rest itself. The contract permits this: an equal index is accepted, a repeated purge at the same index deletes nothing, and nothing past the returned index can be purged ([note §2](../research/2026-12-15-async-checkpoint.md#2-the-ratis-contract-for-a-lagging-snapshot-index)). Durable publication therefore still precedes purge by construction.
   - **Why it must not throw:** Ratis completes pending snapshot requests only on a normal return. Today a failed checkpoint throws, which leaves the one-shot request pending until it times out (5 minutes), and swallows later requests meanwhile.
   - **Failures:** a capture failure and every background failure are recorded, and the call still returns the durable index.
   - **While a publication runs:** the call does nothing else and returns at once, because the auto trigger calls it after every apply batch until the index advances.
   - **Never means never:** a `RuntimeException` or `Error` is caught as well and handled as a failed outcome. Ratis no longer logs "Failed to take snapshot", so the node logs each failed publication itself and counts it in a metric.
   - **The updater calls no synchronized publisher method.** A publication or a pin's verification can hold the publisher monitor for long. The publication thread takes the ticket, and the durable index is kept in a volatile field.
4. **Outcomes are taken monotonically.** The thread records its outcome and completes a `done` future. Whoever next holds the snapshot lock (`takeSnapshot`, or the install path) takes the outcome. A success raises `published`, which `getLatestSnapshot` reports, only if it belongs to the current store generation and lies above the current base. Otherwise the outcome is discarded. So the reported index never decreases, which `RaftLogIndex.updateIncreasingly` asserts. After `done`, a separate request thread sends Ratis a snapshot request, so that an idle log reports the new base. It sends it without anything waiting on it: the request takes the Ratis server monitor, and `pause` runs under that monitor.

   *Revision after the second review.* Raising `published` from outside `takeSnapshot` is not enough to tell Ratis. `RaftServerImpl.takeSnapshotAsync` answers a request at once, without calling `takeSnapshot`, when the applied index minus `getLatestSnapshot()` is below the request's gap, and a request can also join one that the updater is already answering with the old index. So the machine keeps two positions:
   - `published`, the durable base, which `publishedBase()`, the install paths and the debt use;
   - `reported`, the last index returned to Ratis from `takeSnapshot`, or the restored or installed base. `getLatestSnapshot` returns `reported`, and `reinitialize` sets both.

   The request thread re-sends its request, spaced by a short interval, while `reported` is below `published`, the node is not closing and no install is unanswered (E1). `checkpointNow` waits for the same condition before it returns, so that its caller knows Ratis has been told. No correctness depends on a Ratis reply: Ratis's request timeout clears whichever request is pending at that moment.

   Failures keep their current handling:
   - an I/O error of the local storage fails stop (ADR 0007), through `failStopLater` from the publication thread. Unlike today's synchronous fail stop, apply may continue for the short time the new thread waits for the monitor. The error was met on checkpoint files, so no applied entry depends on it;
   - an uncertain publication, which fences the publisher, fails stop the same way (ADR 0008);
   - a CRC32C mismatch (decision B4) fails stop as damage to the local store (ADR 0008 class A);
   - any other failure, out of space included, spaces out the next automatic attempt (ADR 0003 decision 7). The stage is removed, as today.
5. **The node decides when a checkpoint starts.** Ratis calls `takeSnapshot` for its own reasons. A call starts a capture only if no publication is pending, the applied index is above the published base, and one of these holds:
   - a checkpoint was requested: by the space levels, by `checkpointNow` or by an install;
   - the entry trigger (400,000 entries) has been reached since the published base;
   - the replay debt is at or above the request mark (decision C3);
   - *(added with M1-52, approved by the maintainer on December 25, 2026:)* the voters of the process hold more log entries than [their common limit](0012-placement-and-ownership.md#amendment-a-limit-for-the-log-entries-of-a-process-m1-52-approved-by-the-maintainer-on-december-25-2026), and this voter is among those that have to make room. This request obeys the backoff, as the one of the space levels does.

   The existing conditions still apply: bootstrap applied, no install running, backoff ready unless requested.

   *Revision after the second review.* A request is a one-shot token, not a held level: a capture start consumes it. A token from the space sampler or from the debt mark is issued only while the backoff is ready, and such a capture obeys the backoff. Only `checkpointNow` and an install's own checkpoint bypass it. Otherwise a held level would capture after every apply batch while publications fail fast, each time flushing the memtable on the updater and writing to a volume that may already be low.
6. **Waiting, and the lock order.** The lock order stays: snapshot lock, then the state machine monitor.
   - **Callers that need a base now** (`checkpointNow`, and an install's own checkpoint through `publishCheckpoint`) take the snapshot lock only to start or join a capture and later to take the outcome. They wait on `done` without holding it, on their own thread: a gRPC thread or the install executor, never the updater or a Ratis thread. If a publication of an older capture was pending, `publishCheckpoint` captures again after it, so that the base it returns covers the applied index it was asked for.
   - **`beginInstall` and `adoptPublished`** raise the publication's cancel flag and wait for `done` while holding the snapshot lock only. Then they take the outcome and only after that take the monitor. `FollowerInstall` calls them on its own executor.
   - **`FollowerInstall.once`** first sets an install-pending flag under the snapshot lock, which stops every capture except the install's own, and cleared after each failed try, so that captures can run until the next one (E1). Then it waits for a pending publication and takes its outcome. Only then does it read `publisher.current()`, so that no background switch lands between that read and its install record. *(Corrected after the second review: without the flag, the updater could start a capture after the wait and before `adoptPublished`, which then fails its equality check.)* If `adoptPublished` fails anyway, the attempt retires the install record it wrote.
   - **`pause` never waits** and does not take the snapshot lock, because Ratis calls it under its server monitor. It raises the cancel flag only. A publication that still completes after a fence publishes a valid base of the fenced generation. The monotonic rule above discards it if a reload has moved past it.
   - **`failStop`** raises the cancel flag too.
   - **`close`** raises the flag and waits for the publication thread after the Ratis server has stopped. The waits on `done` are interruptible: `FollowerInstall.close` interrupts its executor.
   - **A pin that outlives the publisher.** The publication's pin may close after Ratis has closed the publisher. Closing a pin prunes superseded images, so a closed publisher prunes nothing: its directory lock may already belong to a successor owner in the same JVM.
   - **Cancellation and crashes.** The publication thread checks the flag between files and before it calls the publisher. A cancelled stage is deleted. A crash at any point is today's crash during a publication: `CheckpointPublisher.open` removes stages and `pointer.tmp`, and the restart uses whichever pointer is durable. The log after that pointer was never purged.

7. **A capture never waits for a compaction** (added December 22, 2026; M1-40). Before RocksDB links the tables it flushes the memtables, and it holds that flush back while one more level 0 table would slow writes down (`DBImpl::WaitUntilFlushWouldNotStallWrites`). RocksJava 9.10.0 offers no checkpoint without that wait. The capture holds the store's monitor, so decision A1's "apply pauses only for that call" would mean a pause as long as the compaction.
   - A capture that is due is put off while RocksDB would wait: at 18 tables on level 0 of any column family, memtables that wait for a flush included, or at RocksDB's soft limit of bytes to compact. The request stays, and the next call looks again.
   - A caller that waits for a checkpoint (`takeCheckpoint`, an install's own) waits without a lock, up to its deadline. A compaction step of decision F does not start meanwhile, because its flush would wait in the same way.
   - A capture still holds the store for its own work: the WAL sync, the flushes, and a memtable whose flush has started. On a busy disk that took seconds.
   - **Consequence:** the published base falls behind for as long as RocksDB cannot keep up with the writes, and the replay debt grows. On the leader the bound of decision C stays the limit; a follower has no such bound (decision C5). The leader then refuses writes with `CHECKPOINT_BACKLOG`, which also lets the compaction catch up. If that lasts for 60 s, the leader tries to hand the leadership to a voter that keeps up; if there is none, it stays (M1-15). Requests are answered or refused meanwhile; before, they waited for up to 455 s in a test with three voters in one process ([measurements](../research/2026-12-22-apply-that-never-returns.md#the-longest-pause-under-load)). If RocksDB cannot compact at all, for example without space, no checkpoint follows. The voter logs a warning after a minute.

### B. One hashing pass

1. **Reuse the digest of a shared table file.** For each `*.sst` file of a new stage, the stage looks for a file in the pinned published image for which `Files.isSameFile` is true, whose size is equal and whose `fileKey` is not null. If one exists, the stage takes that file's digest from the published manifest without reading the file. The pin keeps the inode alive, so a reused inode number cannot match. Every other file is read exactly once, computing its SHA-256 and its CRC32C, and then synced:
   - metadata files and WAL files (RocksDB may hard-link a WAL file into a checkpoint, and WAL recycling would rewrite it in place);
   - new tables;
   - tables a restore copied;
   - any file on a file system without a `fileKey`.
2. **Metadata fences replace passes 2 to 5.** For each file the stage takes the file key, size and modification time before and after reading it. The two must be equal, so a write during the read fails the stage. It keeps them in memory; a matched file is recorded when it is matched. Two checks then compare the file names and these attributes with that record: after the read-only open that reads the position marker, and after the move into `images/`. A difference fails closed, as a digest mismatch does today. The publisher accepts the in-memory record from the stage it was handed, instead of rehashing a path. Its manifest checks, ticket, pointer, directory syncs, second sync pass and fencing are unchanged.
3. **What this keeps, and what it gives up.**
   - **Changes through the file system are still caught.** Passes 2 to 5 detected a change made through the file system between pass 1 and the pointer switch ([note §3](../research/2026-12-15-async-checkpoint.md#3-what-each-of-the-five-hashing-passes-guarantees)). The fences detect every such change that alters the size, the inode or the modification time. A writer that changes a file in place without changing its size and then restores its modification time would pass them. Only a process with write access to the voter's checkpoint root or live store can do that. The failure model does not cover such a process, and use-time verification still catches the change.
   - **The one weakening: a device error during the publication window.** When an image is larger than the page cache available to the voter (the 16 GiB M2 run; a Kubernetes pod whose cache counts against its memory limit), passes 2 to 5 re-read part of the device. They could then catch a device error that appeared during the seconds to minutes between pass 1 and the switch. Without them, that error is caught at the next use instead: start, restore, transfer send or receipt, each of which verifies the whole image. The same holds today for an error one second after a publication. **Maintainer decision needed:** accept this shift.
   - **What makes up for it.** Decision B4, which this ADR makes part of B: every newly read table is compared with an independent value RocksDB computed when it wrote the file. That covers creation to first checkpoint, a longer window that nothing checks today.
   - **Reuse and corruption.** Reuse keeps the original digest of a shared table that the device corrupted after its first hashing. Today pass 1 would rehash the corrupted bytes, and the new manifest would certify them. With reuse, the mismatch surfaces at the next use. If that use is the verification at start, the voter does not start (ADR 0008 class A) instead of restoring from damaged bytes. Its live store shares the damaged inode, so it would fail later anyway.
4. **RocksDB's CRC32C as a creation-time reference.** The store sets `file_checksum_gen_factory=FileChecksumGenCrc32cFactory` through `DBOptions.getDBOptionsFromProps`, which RocksJava 9.10.0 supports where no setter exists. The single pass computes `java.util.zip.CRC32C` beside SHA-256 and compares it with RocksDB's 4-byte value for the file. The byte order (big-endian is expected) and the source of the values (`getLiveFilesMetaData` on the read-only open of the image) are verified by the first implementation test. A mismatch fails stop (decision A4). Tables without a value (written before the option, or copied) are skipped. The manifest's SHA-256 stays the integrity contract; a 32-bit checksum is not a replacement.

### C. The replay debt bound, separate from the trigger

1. **Terms.**
   - The *replay debt* `D` of a voter is the size of its Raft log after its published base. It is sampled from the segment files, counting the whole segment that holds the base, so the sample overestimates by at most one segment `S`.
   - The *trigger* only decides when a checkpoint starts: the entry trigger now, and a byte trigger once M1-11 decides one.
   - The *bound* `D_max` limits `D` on the leader by admission, whether checkpoints are fast, slow or failing.
2. **Admission on the leader.** Before proposing, the leader estimates `D` as its last sample plus the bytes it admitted since. Each admitted entry counts its command size plus a fixed per-entry overhead for the log entry header (to be measured). It takes a fresh sample when it becomes leader, before it admits anything, so that entries it appended as a follower are counted.
   - At `D ≥ D_max` it rejects Put with `RESOURCE_EXHAUSTED` and the new stable reason `CHECKPOINT_BACKLOG`.
   - At `D ≥ D_max + G` it also rejects Delete and every other request that would propose an entry, as Critical does. `G` is a small allowance (proposed 16 MiB) that keeps reads working while Puts are held.

   *Revision (December 15, 2026, before implementation).* Deletes are held only at `D_max + G`, like reads, because ADR 0006 admits Deletes at Low so that a volume can free space. Rejecting them at `D_max` would block that path whenever the debt and the space level are high together. A Delete entry is small, so `G` bounds what they add.

   Each rejection happens before anything is proposed, so it has no effect: back off and retry with the same handle. The node keeps its role and returns to service when a base publishes.

   *Revision after the second review.*
   - **`G` is a budget of reads, not read availability.** A Get and a scan page propose a marker entry. While Puts are held, Gets, scan markers and Deletes share `G`. If publications keep failing, reads stop once `G` is spent, about 10^5 markers at 16 MiB. Reads stay available only as long as a publication succeeds within `G` divided by the proposing rate.
   - **Reservation is atomic.** Concurrent RPC threads must not each pass the check. An admission reserves its size with a compare-and-set (reject if `E + size` exceeds the limit, else add) and releases it if the proposal is not submitted.
   - **A sample per term.** The estimate is keyed by the leader's term. The first admission of a term samples the segment files on its own RPC thread, before admitting anything. No I/O runs in `notifyLeaderChanged`, which Ratis calls under its server monitor, nor on the updater. Ratis itself rejects writes until the new leader is ready.
   - **Reason precedence.** When the space level is Low and `D ≥ D_max` at once, the rejection reports `STORAGE_SPACE_LOW`, checked first as in ADR 0006.
   - **The bound.** While the leader admits, the log after its base stays below `D_max + G + P + 4096 × h`: `P` is the Ratis pending byte limit or, if larger, the byte limit of the log's queue (24 and 32 MiB since M1-39; before, the pending limit's default of 64 MiB), which counts message bytes only, 4096 its element limit and `h` the per-entry overhead. The sample overestimates, so `S` is not added here. It still bounds the request mark's floor (C3).
3. **A request mark, re-sent while it holds.** While `D ≥ D_max / 2` and the applied index is above the published base, the node requests a checkpoint. It sends the request again after each backoff interval for as long as the condition holds, so a failed or cancelled publication is retried. A start refuses a `D_max / 2` that is not above `S + G`, since the sample alone could then hold the mark. The mark acts like a byte trigger. Without it, values large enough to fill `D_max` long before 400,000 entries would meet the bound before any trigger fired, and nothing would start a checkpoint once Puts were rejected. **Maintainer decision needed:** M1-14 keeps the entry trigger, as instructed, but proposes this mark, derived from the bound, as part of the bound. M1-11 still chooses and measures the tuned trigger.
4. **What the startup check guarantees, and what it does not.** A node refuses to start when `2.5 × (D_max + G + P + 4096 × h + S)` exceeds `R`. *Amended December 16, 2026: the check adds `F`, the bytes a new store generation may preallocate, 144.8 MiB at the defaults; any `R` must then be at least about 425 MiB plus 2.5 times `D_max` (see "Acceptance results and proposed final values").* `S` stays in the check as a margin for the segment a follower's or a restarted node's replay may begin in, with the reason `Replay debt bound exceeds the restart reserve`.
   - **The factor.** M1-11a measured a restart at 1.2 to 2.2 times the replayed log (Linux, 1 MiB values) and asserted 2.5 times.
   - **The proposed default** is `D_max = R / 5`, 204 MiB for the default `R` of 1 GiB. That gives about `2.5 × (204 + 16 + 64 + 32) MiB` = 790 MiB, since `4096 × h` stays below 1 MiB for an overhead under 256 bytes (to be measured), and leaves about 230 MiB for rule 9's other items. Any `R` must be at least 280 MiB plus 2.5 times `D_max`. Tests with a smaller `R` must also lower `P` and `S`.
   - **What it covers.** The check bounds the replay of a leader whose admission has run since its last sample. It is not a restart guarantee for a follower, and not for a newly elected leader whose debt was already above the bound when it won: both can exceed it by their own lag in publishing. The factor is a measured model and stays one until the acceptance test on the disk fault runner confirms it, with large and with small values.
5. **Followers are not bounded by admission.** A follower cannot refuse appends (ADR 0006 rule 5). Its debt is the leader's admitted log plus its own lag in publishing, which is one publication while its checkpoints succeed. If they keep failing, its debt grows. A restart may then exceed `R`, meet the restart preflight or an out-of-space error, and fail stop: an availability loss, not a safety loss. Each voter exports `D` as a metric. Extending admission to the followers' reported debt is left open.

### D. Unchanged

The 400,000-entry trigger stays. The manifest format, SHA-256 per file and the publisher's pointer protocol, fencing and pruning stay. So do use-time verification, ADR 0003's install and its fail-stop rules, the space levels and rules 7 and 8 of ADR 0006, and the structural limits (M1-13). M1-11 re-measures the checkpoint cost after M1-14 and updates the threshold proposal.

### E. Replacing an image at its own position

*Amendment, M1-24, approved by the maintainer on December 22, 2026.*

**Why.** A1 made an equal position impossible, so an idle voter keeps its last image. If a compaction finishes after that capture, the image becomes the only holder of the tables the compaction replaced. Below Normal the leader rejects Puts, nothing new is applied, and the space never returns ([M1-24 note](../research/2026-12-21-space-test-failures.md)). That breaks ADR 0006's promise that a voter returns to service by itself.

1. **When.** The space sampler asks, as before at most once per checkpoint spacing and only below Normal. A replacement starts only if all of these hold:
   - nothing was applied after the published base, no publication is pending, no try of an install and no reload runs, and the backoff is ready;
   - the published image lists at least one `*.sst` file that the live store's directory no longer has.

   With something applied after the base, the ordinary checkpoint is due and replaces the image anyway. A failed install turns captures on again until its next try, and a request that arrives during a try waits for its end. Otherwise a follower whose fetch is refused for lack of space could never free that space. Ratis refuses every snapshot request until the install is answered, so between two tries the report thread also starts the ordinary checkpoint, under the usual conditions of A5.
2. **Why it cannot loop.** A new image holds exactly the live tables, so the condition is false right after it. RocksDB does not reuse a table's file number, so the condition becomes true again only after another compaction has finished. Each replacement therefore needs its own compaction, and a store to which nothing is applied runs out of compactions. The compaction can be a small one: each capture with newly applied entries flushes the position marker, and RocksDB compacts four such files, which allows one replacement for a few KiB. The level alone never starts one.
3. **Who starts it.** The node's report thread, not `takeSnapshot`. Ratis answers a snapshot request at once, without calling the state machine, while the applied index equals the reported snapshot index. The report thread also takes the outcome, for the same reason. It looks at the live directory without the snapshot lock, because that step waits for the publisher monitor (A3), and checks the conditions again under the lock.
4. **How it is published.** As any other image: the same capture, hashing, fences, ticket, pointer switch and directory syncs, and the same handling of failures. Only the publisher's rule for an equal position differs. By default it still discards the stage and keeps the published image; a replacement asks for the switch explicitly. An equal index with another term is still rejected, and so is a lower index. A crash at any cut leaves the old or the new pointer, each with its whole image.
5. **What Ratis sees.** Nothing. The position does not change, so no purge bound moves.
6. **Two images at one position never mix.** They hold the same committed prefix in different files, so `(term, index)` names a state, not an image. Wherever bytes matter, the image is named by more than its position:

   | Path | What ties the bytes to one image |
   | --- | --- |
   | Pointer | the image directory's unique name and the SHA-256 of its manifest |
   | Transfer | one pin for the whole stream; the header carries that image's manifest, and the receiver checks every file against it. A retry starts a new stage from nothing |
   | Install and rebuild | the fetched stage with its own manifest, published under a new name. The install and rebuild records name a position on purpose: they explain why a base may lie beyond the log, which holds for either image |
   | Reload and restart | the image that the pointer names, pinned and verified as a whole |
   | Digest reuse (B1) | the same inode as the pinned image's file, not the same name |

   A pinned image stays until its pin closes, so its space returns only when the transfer ends.
7. **What it does not do.** It gives back only what a compaction already replaced. If no compaction runs after the Deletes, the live store itself keeps the deleted values, and a new image would hold them too ([measurements](../research/2026-12-21-space-test-failures.md#when-no-compaction-runs)). Decision F starts one. On a volume with no free byte at all the capture fails too and is retried after the backoff.

### F. Compacting deleted and overwritten values below Normal

*Amendment, M1-27. The maintainer approved the approach on December 22, 2026: bounded steps, none of which takes the usable bytes below `R`.*

**Why.** RocksDB compacts when its levels grow or a large share of a level is deleted. A smaller Delete, or an overwrite, leaves the old values in place once writes stop. Below Normal the leader rejects the Puts that would trigger a compaction, so the space never returns ([M1-27 note](../research/2026-12-22-bounded-compaction.md)).

1. **What a step is.** One pass of RocksDB's `compactRange` from one level into the next, started at a single key of one table. RocksDB would follow the key down to the last level. An event listener cancels the compaction as soon as the first pass is installed, so later passes never start. Candidates are the tables above the last level that overlap older ones: first those that no higher table covers, first those with deletions, then by the space they may free per byte written.
2. **What bounds it.** `max_compaction_bytes` of the values is 128 MiB, instead of RocksDB's default of 1.6 GiB. RocksDB then cuts the tables it writes above the last level so that each reaches at most about that much of the next level, however thinly the deletions are spread. Under sustained random overwrites of an 8 GiB store this costs about 16% more compaction writes and 13% more time ([measurement](../research/2026-12-22-bounded-compaction.md#cost-for-normal-writes)). The other column families keep the default.
3. **The floor.** The voter plans, from the table list, the most a pass can read: the tables that RocksDB must take together, or the neighbors it may add, up to twice `max_compaction_bytes`. A pass writes no more than it reads. A step starts only if this fits into the usable bytes above `R`, read at that moment, together with the memtable, 144 MiB for preallocated files, and one compaction of up to 256 MiB, plus 72 MiB for its files, that RocksDB may start because the next level grew. So none starts at Critical.
4. **When the plan is wrong.** An entry applied after the plan can make RocksDB start at a higher level with more input. The listener sees the input before RocksDB writes, and cancels a pass that reads more than planned. RocksDB also starts higher if a table there holds the step's key, which the table list does not show. Such a pass can be as small as planned and still make the next level grow, so the listener also cancels it if it and the compaction that may follow do not fit. After either cancel the voter remembers what a start at this key needs while the tables it met exist. The next plan counts that, or starts at the other end of the table if that needs less, so the same start is not canceled again in the same room. The listener cannot stop a pass that only moves a table down: RocksDB does not ask again before a move. A move writes no values. If something else takes the space and the voter falls below `R`, the sampler cancels the step. RocksDB keeps the tables that a canceled pass had finished, so the voter makes it scan its directory and delete them. That scan spares tables written since the start of a flush or compaction that still runs; the next scan takes them. After a cancel by the sampler the voter waits 30 s, doubled up to 8 minutes while cancels repeat, and then tries in the same room.
5. **When.** On the sampler's request, as for decision E, and only below Normal. No publication may be pending, no try of an install and no reload may run, and the published image must have nothing to give back. The voter need not be idle, because Gets keep a leader at Low busy. A round runs steps while they fit and leaves half of its first room free, because the image still holds the old tables. Then the voter asks for a checkpoint and for decision E's replacement at once, and starts the next round when the new image is published. Ratis can drop such a request, so the voter repeats it for up to 60 s, but never past the second image after the round. A round that runs no step ends the series, unless RocksDB was compacting by itself, and the sampler's next request looks again.
6. **Why it ends.** A pass moves its table toward the last level, and no table is compacted twice at one level. Below Normal no new values arrive from this leader's clients, so the candidates run out.
7. **When it cannot help.** If no step fits, or if nothing is left to compact, the voter logs that once, with the room a step needs, and keeps the outcome for metrics. It looks again at the next request, which reads only the table list. With the default sizes a pass into the last level that starts as planned needs about 400 MiB, a pass between higher levels about 730 MiB, and one from level 0 up to about 920 MiB. A table that does not fit does not keep the tables under it from being compacted, unless it holds the keys at both ends of such a table: RocksDB then starts with the higher table from either end, and the step needs that room. **With an `H` below about 400 MiB no step may ever fit,** and the operator has to free space or enlarge the volume.
8. **Where it runs.** On a thread of its own, without any lock, so applying, captures and the replay debt check go on. RocksDB frees the database on close even under a running compaction. Therefore a close or a reload cancels the step and waits for it before it closes the store. A try of an install checks the free space, so it waits for a running step and keeps further ones off. It does not cancel the step: an install that waits for free space tries again every 2 s, and the voter could then never compact.
9. **Failures.** A step that fails on the device, out of space included, or that meets damaged tables fails stop (ADR 0007, ADR 0006 decision 6), also if it was canceled.
10. **The event listener.** RocksDB calls it on its own threads. It takes only its own lock. A process with such a listener cannot end through the C library's `exit` while a compaction runs, so every end of the process has to skip that ([ADR 0007](0007-local-storage-io-errors-fail-stop.md#decision)).

**What it does not cover.** RocksDB's own compactions take space as before, and `R` covers them. A step can cause more than the one that its room includes, though each is bounded as in point 2. Two causes are known for which a step into the last level includes no room: RocksDB starts it higher and only moves a table down, which makes that level grow, and a step into the last level can shrink that level and with it the target size of the level above. The second was produced in a test store; it needs a level just below its target, which with the default sizes means more than about 2.5 GiB of values.

**Alternatives.** RocksDB's `CompactOnDeletionCollector` also rewrites data at Normal, does not see overwrites and counts deletions, so a few Deletes of large values do not reach its trigger. A full `compactRange` needs as much free space as the store holds.

## Alternatives considered

- **Keep the checkpoint on the updater and only cut the passes.** It costs a fifth of today but still grows with the store and stalls apply. It does not meet the availability requirement.
- **Take it off the apply path without reusing digests.** It removes the stall, but a publication still reads the whole image once: about 12 s at 16 GiB on the M2. The debt then reaches `D_max` at a sustained write rate of about `D_max / (2C)`, about 8 MiB/s at the proposed default. Reuse keeps `C` near the changed bytes.
- **Keep one re-read of the newly hashed files after the move.** It would restore detection of a device error in the publication window for those files only, through the page cache when they are cached. B4 covers a longer window at no extra read, so it is not proposed. The maintainer may still prefer it.
- **Return `-1` until a publication completes.** Equivalent for purge, but it forgets the base Ratis already knows; returning the durable base is more direct and fits the contract.
- **Replace SHA-256 with RocksDB's file checksums.** Rejected: 32 bits, missing on tables written before the option, not bound to the image identity, a manifest format change, and only built-in generators are reachable from Java.
- **Hash tables when RocksDB creates them** (`AbstractEventListener.onTableFileCreated`). It would spread the cost further, but adds a cache keyed by files that compaction may delete before they are hashed. Deferred until the re-measurement shows it is needed.
- **A Ratis patch for asynchronous snapshots.** Unneeded: the contract already allows a lagging index.
- **Bound the debt only by the trigger** (`2.5 × T ≤ R`). Rejected at the maintainer's direction and by the model: with apply running during a publication, the debt reaches `T + w·C` or more and grows without limit while checkpoints fail.

## Consequences

- Apply pauses only for the capture: the RocksDB checkpoint with its memtable flush, which grows with the memtable size rather than the store. Writes no longer time out behind a checkpoint unless the capture itself is slow. To be measured.
- Hashing, syncing and publication use CPU and I/O in the background. A publication still syncs every file once more after the move and waits for the publisher monitor. A transfer holds that monitor while it verifies its pinned image, so a running transfer can delay a publication by a full image verification. A stage pins its table files while it is published, and compactions now continue meanwhile; rule 9's "one checkpoint stage" covers it.
- If the leader's checkpoints fail persistently for a reason other than an I/O error, the group stops accepting writes at `D_max` and every proposing request at `D_max + G`. That happens much sooner than it would reach a full disk. Nothing makes the leader step down. This is the price of a bounded replay; whether a leader should step down is left open.
- A new admission reason, `CHECKPOINT_BACKLOG`, joins `STORAGE_SPACE_LOW` in the point API's error table. Clients already retry `RESOURCE_EXHAUSTED` with the same handle.
- The minimum `R` rises to 280 MiB plus 2.5 times `D_max` with the default `P` and `S`.
- Internal API changes:
  - `CheckpointStage` and `CheckpointPublisher` exchange an in-memory staged record;
  - the publisher keeps verifying full images at open and for pins;
  - `takeSnapshot` reports failures through recorded outcomes, not exceptions.
- Existing images and stores stay valid. Digests of reused tables are the digests of their first hashing. Tables written before decision B4 have no CRC32C.

## Maintainer decision (December 15, 2026)

- **Approved:** the background publication, durable publication before purge, the lifecycle rules and the reuse of table digests (decisions A and B).
- **Accepted trade-off, on one condition:** a device error during a publication may be caught at the next use instead of at publication, provided that every use-time SHA-256 verification stays complete: start, restore, transfer send and receipt.
- **Approved in principle:** the replay debt admission (decision C). `D_max = R / 5` and the request mark at `D_max / 2` are provisional. They are fixed after the new checkpoint measurements and the restart acceptance tests.
- **To verify:** the admission's effect on sustained throughput, read availability, leader changes, and Deletes freeing space at Low.
- **Added to the acceptance tests:** a process killed at every cut while a background publication runs.
- **Follow-up (M1-15):** a timed fail-stop for a leader held at `D_max` for long when the cause is specific to that leader.
- **Process:** the revised concurrency and admission design gets an independent review before implementation.

## Independent review (December 15, 2026)

A read-only adversarial review checked the Ratis claims against the 3.2.1 bytecode and found them correct:
- equal index accepted;
- `-1` and the purge gap;
- auto trigger and idle requests;
- install notifications decided from the log start index, not the snapshot index;
- `getLatestSnapshot` callers safe with a lagging durable base;
- stop and remove triggers off.

It found two blocking defects, which this revision fixes:
- `pause` waiting for the publication under the Ratis server monitor, while the publication's request needs that monitor (decisions A4 and A6);
- a leader stuck at `D_max`, because a thrown `takeSnapshot` leaves the one-shot request pending and the mark was sent once (A3 and C3).

It also found important gaps, now addressed:
- the claim that passes 2 to 5 never re-read the device (B3);
- the bound overstated for followers and new leaders, entry overhead and samples on leader change (C2 and C4);
- lock order, install races and monotonic outcomes (A4 and A6);
- the idle capture loop (A1 and C3).

Its minor findings are applied:
- reuse limited to `*.sst` with a `fileKey`;
- CRC32C byte order and failure class;
- sizing;
- the publication's remaining costs and the corrected rate;
- the stuck-group consequence.

## Second independent review (December 15, 2026)

A second read-only review checked the revised concurrency (A1 to A6) and admission (C1 to C5) against the Ratis 3.2.1 source and bytecode. It found no deadlock and no unbounded wait, given A2's rule that the publication thread takes no snapshot lock, state machine, store or Ratis lock. It confirmed:
- `pause`, the install notification and the answer callback run where A6 assumes;
- the never-throwing rule fixes the stuck request;
- the monotonic rule is sufficient, since `reload` resets both Ratis indices from `getLatestSnapshot`.

Its important findings, applied:
- an idle log's new base is short-circuited by the request's gap check (A4: `reported` and re-sent requests);
- requests held as levels skip the backoff (A5: one-shot tokens);
- `G` limits reads rather than keeping them available (C2);
- check-then-add admission, the leader sample, the per-entry overhead in `P` and the reason precedence (C2).

Its minor findings, applied:
- the install race before `adoptPublished` (A6);
- a pin that outlives the publisher, and fail stop not cancelling (A6);
- synchronized publisher calls on the updater (A3);
- test, logging and timeout consequences (A3, A4);
- the asynchronous fail stop window (A4);
- an added crash case (test 3).

It did not verify by a run that the B2 fences hold for WAL files (RocksDB copies the last WAL and links older ones). The implementation tests check it.

## Implementation notes (M1-14)

- **Waiting without a lock.** `beginInstall` and `adoptPublished` cancel a pending publication and wait for it holding no lock, then take the snapshot lock and the monitor. This is stronger than A6's "holding only the snapshot lock": the updater never waits behind a publication. The install-attempt flag keeps a new capture from starting in between, and both methods check again under the lock.
- **Who captures.** The updater captures for the entry trigger (counted from the durable base, not the reported one, so a base Ratis has not yet taken starts no second capture) and for a one-shot request. `checkpointNow` and an install's own checkpoint capture on their own thread, outside the backoff; the store monitor makes the capture atomic with application. Ratis rejects a returned index above its applied index (`StateMachineUpdater.takeSnapshot`, "Bug in StateMachine"); a captured position never exceeds the updater's applied index when it is reported, because it was applied before it was captured.
- **The sample overestimates by up to two segments.** Ratis preallocates the open segment up to the segment size (`SegmentedRaftLogOutputStream.actualPreallocateSize`), so the sample may count the base's segment and the open segment's unwritten tail. The mark's floor is therefore `D_max / 2 > 2 × S + G`.
- **Tests with a small reserve.** Debt admission has an internal switch, `hisardb.point.replay-debt.admission`. Test harnesses whose reserve is below the startup check's minimum turn it off: the disk fault voter process (64 MiB), the dead follower space test (128 KiB) and the storage level test. The bound itself is tested with its own sizes.
- **Per-entry overhead.** A provisional 256 bytes, deliberately high, until measured.

- **An unchanged base is not returned on every batch.** While a publication is pending, Ratis's entry trigger stays true and calls `takeSnapshot` after every apply batch. Each non-negative return logs "Took a snapshot" and calls `RaftLog.purge`; a return of -1 still completes a pending snapshot request but skips both (`StateMachineUpdater.takeSnapshot` bytecode, Ratis 3.2.1). `takeSnapshot` therefore returns an index that it already returned only once every 10 seconds, and -1 in between. It keeps repeating the base because the purge index is also capped by the followers' commit indexes (`purgeUptoSnapshotIndex` is off), so a repeat lets the purge follow followers that caught up.
- **`takeCheckpoint` keeps a covering base.** It returns a durable base that covers the requested index even if an install or a fail stop began after the publication. Before this change, an install that started right after a local publication made the call fail although its base was durable.

## Implementation review (December 15, 2026)

An independent read-only review of the implementation (decisions A and C, the local cuts and the hook) found no blocker and no counterexample to the eight invariants it attacked: purge order, no throw or wait on the updater, lock order, monotonic outcomes, install interplay, use-time verification, atomic admission and cleanup. Its findings and what was done:

| Finding | Done |
| --- | --- |
| Ratis logs and calls purge on every apply batch while a publication is pending | An unchanged base is returned every 10 s, -1 in between (above) |
| Most acceptance tests are missing | Open; tracked in M1-14 |
| A reservation is released only when submission throws synchronously, while Ratis 3.2.1 refuses through the future | Also released when the reply or failure is `NotLeaderException`, `LeaderNotReadyException` or `ResourceUnavailableException` |
| An I/O error while sampling the log does not fail stop | Fails stop (`Raft log storage failed while sampling the replay debt`), ADR 0007 |
| The report thread outlives a start that fails after it started | Started after everything that can fail |
| A timeout waiting for Ratis to take the base reads as an I/O error | `UnavailableException` (STATE) |
| `done` is not completed in a `finally` | Completed in a `finally` |
| A failed forced publication moves the automatic backoff; a discarded outcome resets it | The publication carries `forced`; only an adopted outcome resets the backoff |
| A request token outlives its reason on an idle log | Cleared when the applied index does not pass the base |
| `awaitReported` holds `reportSignal` across the monitor | The activity check runs outside `reportSignal` |
| A plain `IOException` from the test hook fails the node stop | Documented on the hook |

## Acceptance tests

1. **Ratis contract.** With small segments and a small purge gap:
   - a publication held at each `Cut` leaves `takeSnapshot` returning the previous base, Ratis's snapshot index unchanged and no segment past that base deleted;
   - releasing it reports the new base through the request, also with no further writes, and purges;
   - a report request that Ratis answers from its gap check is re-sent until Ratis's snapshot index equals the durable base;
   - a failed publication completes pending snapshot requests and leaves no request stuck;
   - an idle log starts no further capture.
2. **No stall.** Under sustained Puts on stores of 1 and 4 GiB, a checkpoint produces no `DEADLINE_EXCEEDED`. The longest apply pause equals the capture time within a stated margin. Measured on macOS and on the Linux runner.
3. **Crash cuts** (required by the maintainer). A process killed at every cut of a background publication (capture done, during hashing, each `CheckpointPublisher.Cut`) while apply keeps running and Puts keep arriving, and also during the capture, restarts from the old or the new base with a contiguous log after it. One more case: a crash while `adoptPublished` is retried after a capture raced it. The existing crash harness, on the disk fault runner where power loss matters.
4. **Reuse.**
   - A table shared with the published image is not read (counted through a hook); a copied table and a WAL file are read.
   - A shared table corrupted on disk after its publication makes the next restore and transfer fail verification, although the next checkpoint succeeds.
   - A file whose size or modification time changes during or after hashing fails the publication closed, as does a name that appears or disappears.
5. **Install and lifecycle.**
   - An install or adoption during a publication cancels or completes it first, and no base below the install's base is reported after it.
   - `pause` during a publication returns without waiting, and the division keeps answering heartbeats.
   - An install's own checkpoint and `checkpointNow` return only a published base that covers the applied index they were called at.
6. **Failures.**
   - An I/O error in the publication thread fails stop (ADR 0007).
   - An uncertain publication fails stop (ADR 0008).
   - A CRC32C mismatch fails stop.
   - Out of space and other failures retry after the backoff.
7. **Debt bound.**
   - The leader rejects Puts with `CHECKPOINT_BACKLOG` at `D_max`, and Deletes and other proposals at `D_max + G`; it resumes after a publication.
   - The maintainer's checks: the sustained write rate with admission against without it; Gets keep succeeding while Puts are held, for a read rate times hold duration within `G`, with a failing publisher, and stop past it; a leader change with a large debt on the new leader; Deletes at Low still free space while the debt is above `D_max`.
   - With publications failing, the mark's request is re-sent and `D` stays below `D_max + G + P + 4096 × h`. Concurrent admissions never overshoot the limit.
   - A new leader samples before admitting.
   - On the disk fault runner, a leader restarted over a log at the bound stays within `R`, with 1 MiB values and with small values. This replaces the restart test that M1-11b moved to M1-11.
8. **CRC32C.** Byte order and the read-only source are confirmed first. A table altered between creation and its first checkpoint fails that checkpoint, and tables without a checksum pass.
9. **Re-measurement.** `CheckpointCostProbe` is extended with the capture time, the bytes hashed against the bytes reused and the apply latency under load. It runs at 1, 4 and 16 GiB on macOS and at 1 and 4 GiB on the Linux runner. M1-11 then updates the threshold proposal.

## Acceptance results and proposed final values (December 16, 2026)

Evidence: [section 8](../research/2026-12-15-async-checkpoint.md#8-admission-under-sustained-load-the-entry-overhead-and-the-restart-at-the-bound-adr-0009-acceptance-tests-2-and-7) and [section 9](../research/2026-12-15-async-checkpoint.md#9-proposed-final-values-for-maintainer-approval) of the M1-14 note.

**Amendment to decision C4: the check counts a new store generation.** On the disk fault runner, a restart at the bound with small values exceeded an `R` that the check allowed: a peak of 78.1 MB over a retained log of 9.4 MB, against `R` = 48 MiB. Every restart builds a new RocksDB generation, and RocksDB preallocates its WAL in blocks of 1.1 × `write_buffer_size` (capped by `max_total_wal_size` and `db_write_buffer_size` when set) and its MANIFEST by `manifest_preallocation_size` before it holds data. A memtable switch preallocates a new WAL while the old one keeps its unused block until it is closed, so a restart can hold two blocks (independent review of the RocksDB 9.10 source; one block was observed). The check is now `2.5 × (D_max + G + P + 4096 × h + S) + F ≤ R`, with `F` = two WAL blocks plus the MANIFEST, computed from the options the store opens with: 144.8 MiB at the defaults. The defaults need 939 MiB of the 1 GiB reserve, and with `D_max = R / 5` any `R` must be at least 855 MiB. The change only makes the check stricter. With `F` counted, both restart cases stayed within `R`: peaks of 214.3 MB over a 92.2 MB log (`R` = 448 MiB) and 78.2 MB over 9.4 MB (`R` = 192 MiB).


**Status of the acceptance tests.**

| Test | Result | Evidence |
| --- | --- | --- |
| 1. Ratis contract | Passed: a hold at every cut keeps Ratis's snapshot index and purge at the old base; the base reaches Ratis with no write; a request answered from the gap check is re-sent (one re-send observed); a failed publication completes the requests; an idle log captures nothing more | `PointBackgroundCheckpointIT`, `RatisPointStateMachineTest` |
| 2. No stall | No `DEADLINE_EXCEEDED`: no Put or Get timed out in 36 cluster runs at 1 and 4 GiB, on the Linux runner and an M2. Apply stops for at most 0.46 s on Linux and 1.3 s at 16 GiB on the M2. Risk: the slowest Put took 4.6 s, on a cold shared runner, in queueing that the runs without admission show too | `AdmissionThroughputProbe` (note, section 8); `CheckpointCostProbe` (section 7) |
| 3. Crash cuts | Passed at all nine cuts, `CAPTURING` added, with power loss on Linux. The `adoptPublished` race cannot occur: an install attempt waits for a pending publication, and from then on no capture starts. No test kills an adopting follower; its reload steps are those of an install, which `PointInstallCrashIT` kills on the fetch path | `PointCheckpointCrashIT`, `PointCheckpointDiskFaultIT`, `RatisPointStateMachineTest.noCaptureStartsBetweenAnInstallAttemptAndItsAdoption` |
| 4. Reuse | Passed | `CheckpointSealTest` |
| 5, 6. Install, lifecycle and failures | Passed | `RatisPointStateMachineTest` |
| 7. Debt bound | Passed: Puts held at `D_max`, the rest at `D_max + G`; Gets pass while Puts are held, all of them at a read rate whose rate times hold stays within `G`, and they stop once the reads have consumed `G` (asserted: `readsPassWhileTheirRateTimesTheHoldStaysWithinGAndStopPastIt`); the mark re-sends; a new leader over a log at the bound samples before admitting and holds its first Put; Deletes pass at Low with the debt above `D_max`; `h` is 44 to 54 B against 256; a restart at the bound stays within `R` with 1 MiB and 128-byte values once `F` is counted; in one of six runs with small values the restarted voter had not reached the commit after 60 s. M1-16 found that its replay, one synced batch per entry, was still progressing: 3 of 30 instrumented runs needed 61 to 72 s. Throughput with admission against without it is equal within the runs' spread of about 10% | `PointBackgroundCheckpointIT`, `PointReplayDebtDiskFaultIT`, `AdmissionThroughputProbe` |
| 8. CRC32C | Passed | `CheckpointSealTest` |
| 9. Re-measurement | Done | Note, section 7 |

Not covered: the cluster probe used only 1 MiB values on a shared disk, and the apply pause was measured on one store, not under the cluster load.

**Independent review of the acceptance tests.** A read-only review of the tests and probe found five issues, all addressed: the restart peak was undercounted (now measured from the restarted voter's own `R` check, which found `F`); the leader change test had too thin a margin above the bound; the Deletes at Low test did not prove a debt above `D_max` or require the hold; the adoption race was claimed without the reason it cannot occur; and the first probe compared admission with an unmatched trigger, from different start states, once per mode. A second review, of the commit that added `F`, found that a restart can hold two preallocated WAL blocks, not one; `F` now counts two. It also asked for one source of the column family options, which the estimate now reads, and for a test at the exact boundary of the check, now added. It noted that the `F` unit test only restates the defaults; the disk fault test is what measures it.

**Proposed for the maintainer's decision, approved December 16, 2026.** `R` stays 1 GiB, `D_max` stays `R / 5` (205 MiB), the request mark stays `D_max / 2` (102 MiB), `G` 16 MiB and `h` 256 B. `F` joins the startup check. There is no separate byte threshold for the checkpoint trigger: the mark is the byte trigger, and Ratis's 400,000-entry trigger stays as the entry ceiling. M1-11's 256 MiB threshold would lie above `D_max` and never fire.

## Maintainer decision (December 16, 2026)

The maintainer approved the proposed final values: `R` = 1 GiB, `D_max = R / 5`, the request mark at `D_max / 2`, `G` = 16 MiB, `h` = 256 B, `F` computed from the store options and included in the startup check, and no separate byte threshold, with Ratis's 400,000-entry trigger kept. The maintainer asked for the read availability condition to be asserted rather than printed. `PointBackgroundCheckpointIT.readsPassWhileTheirRateTimesTheHoldStaysWithinGAndStopPastIt` now asserts it, with every publication failing and Puts held at a fresh sample:
- every Get passes at a paced rate whose rate times hold reserves at most half of `G`;
- Gets past `G` are held with `CHECKPOINT_BACKLOG` at a fresh sample;
- the reads grew the log by at least `G` less the two-segment sample margin, so they did not stop early;
- the log stays within `D_max + G` plus that margin;
- Gets pass again once a publication succeeds.

On macOS, 100 Gets at 20 per second over 5 s reserved 27,100 of 65,536 bytes and all passed. Past `G`, 937 more passed before the hold, and the log grew by 69,520 bytes at 67 bytes per read. On Linux, in [CI run 49751708748](https://github.com/hisardb/hisardb/actions/runs/49751708748) at commit `1849cf2`, 922 more passed past `G`, and the log grew by 69,585 bytes at 68.1 bytes per read.

The stalled restart found by test 7 was followed up separately as M1-16. It was a harness timeout: the replay after the restart was still progressing when the test stopped waiting at 60 s ([M1-16 note](../research/2026-12-16-restarted-voter-stall.md)).

## Amendment: hand over the leadership at the bound (M1-15, December 22, 2026)

**Status: approved by the maintainer on December 22, 2026, and implemented** ([behavior](../features/point-reference.md#handover-of-a-leader-held-at-the-bound)). The maintainer also asked to verify the handover on Linux with separate processes and to explain the one measured handover that timed out without a known cause. It changes the follow-up named in the maintainer's decision of December 15, 2026: a handover takes the place of a timed fail stop. Evidence: [research note](../research/2026-12-22-leader-at-the-debt-bound.md).

1. **When.** A leader has rejected a proposal with `CHECKPOINT_BACKLOG` and no base has been published for 60 seconds since the first such rejection. Failing and hanging checkpoints both count. A setting changes the time.
2. **To whom.** The leader asks each other voter for its replay debt, applied index and space level, over the peer endpoint that serves checkpoints. A voter qualifies if its debt is below `D_max / 2`, its space level is Normal and it has applied what the leader had committed when it asked. The one with the lowest debt is chosen. *Added in the implementation:* the voter and enough others for a majority, the leader included, must also make a small write durable in less than the longest election timeout (300 ms; approved by the maintainer on December 22, 2026; 1,000 ms since the maintainer approved a longer election timeout with M1-28 on December 23, 2026). With slower votes no candidate can win, which explains the handover that timed out ([note](../research/2026-12-22-leader-at-the-debt-bound.md#the-handover-that-timed-out)).
3. **None qualifies.** The leader stays and logs it, and asks again after another 60 seconds. This covers a cause common to all voters.
4. **How.** The leader rejects every proposal with `CHECKPOINT_BACKLOG`, for at most 2 seconds, until its log is committed. Then it asks Ratis to transfer the leadership, with a timeout of 5 seconds. If it still leads afterwards, it admits again as before. If the log does not come to rest within the 2 seconds, it does not ask, because the target could not win. It rejects proposals until the transfer has ended.
5. **No fail stop.** ADR 0007, 0008 and decision A4 keep theirs. The bound, its values and the client contract stay: a client backs off and retries with the same handle.
6. **Consequences.** A group can change its leader at most once per 60 seconds for this reason. If every voter publishes too slowly for the write rate, the leadership may alternate; each new leader has at least half the bound free. A voter that cannot publish goes on as a follower with a growing log (decision C5), so it logs a warning and counts the handovers.
7. **Acceptance tests.** With publications failing, and with one that hangs, on the leader only: Puts are accepted again through another voter, no acknowledged write is lost, three voters stay healthy. With publications failing on all voters: no transfer. With Gets under way: the named voter wins. A kill of the old or the new leader during the handover. The disk fault suite stays green.

**Alternatives.** A timed fail stop costs a voter and, after a restart, can repeat. Leaving it as it is needs an operator to restart the leader.

## Amendment: read an image once for each use, and after the start when a voter goes on in the next group (M2B-06, December 26, 2026)

**Status: approved by the maintainer on December 26, 2026, all four points, and implemented.** It changes the condition of the maintainer's decision of December 15, 2026, that every verification at use stays complete. The maintainer also decided that M2B-07 is done before the first release, so that the case of two damaged voters does not stay open. Evidence: [measurement](../research/2026-12-26-replacement-pause.md).

**Why.** Every start read its base four times: twice when the publisher opened, where the second pass showed that opening the image had changed nothing, and twice again when the store was restored from it a moment later. The replacement of a voter ([ADR 0014](0014-membership-change.md)) starts each voter that stays once, while the range takes no write. With 2 GiB on Linux that took 7 to 9 s of a pause of 10.6 to 12.3 s; with this amendment the pause was 2.2 to 4.8 s. A new voter read the state eight times.

1. **One pass for each verification.** The second pass becomes a comparison of the stamps of decision B2 (file key, size, modification time). Every file is still hashed.
2. **Start and restore share one read.** The first restore after the publisher opened an image, in the same process, compares the stamps. Every later one reads the image.
3. **Receipt, publication and the restore that follows share one read.** For an install, a rebuild and a voter that joins a later group. A rebuild still reads its base once more, because it opens the publisher again.
4. **A voter that goes on in the next group starts before its base is read.** The process that has just written the base hands the stamps to the first start. Most of its tables are matched with the image before (B1), so nobody may have read them since the last start of the process. Once the voter has applied an entry of the new group it reads its published image, which is that base or a later one. Only then does it say that the group has committed and delete the older one. If the image is damaged, this voter restarts and gets another one from a peer. A start after a stop or a kill in between reads the base first.

**What stays.** Damage never reaches another voter: the sender hashes what it sends, and the receiver verifies the whole image. No copy of the state goes before a base that replaces it was read. RocksDB checks each block of a table when it reads it.

**What it gives up.**

- **A voter can serve with a damaged table that nobody has noticed.** The read begins once an entry of the new group is applied, so without a majority this can last as long as the majority is missing. If the group ends before the read did, the next one starts from an unread base again; the older copies stay until a read has succeeded. A read or a compaction that meets the damage fails and fences the voter, as damage in the live store always did.
- **The damage can interrupt the range a second time.** The voter that finds it has served by then and may lead. It restarts, and until the new voter has begun the range has no majority. It also needs a base that holds what it has applied. The other voter that stayed may have to wait for the new one before it can give that. Before, the damage was found before the voter served, and the base at the end of the old group was enough.
- **Two damaged voters.** If both that stay have a damaged table, each needs a base with entries of the new group, and the new voter may not have them. Then no automatic way may be left, although writes were acknowledged. This takes two faults at once. M2B-07 closes it before the first release.
- **The read runs next to the clients** right after the pause. The p99 of 300 writes a second, from 1 s after the pause until 5 s after the new voter served, was on two machines that were quiet before: 6.6 to 10.8 ms with 2 GiB (2.3 ms before) and 10 to 257 ms with 512 MiB (6.9 ms before). On two slower ones it was 24 to 406 ms (282 and 293 ms before). The new voter catches up in the same time; what part the read has was not separated. The first second was not measured.
- A change of a file between two of the reads that are now one is found only if it changes a stamp, as in B3.

**Alternatives.** Only points 1 to 3: no verification moves, and a voter that stays reads its base once. The pause then still grows with the state, by about 2 s for 2 GiB on these machines (a quarter of what the four passes took; not measured). Without the read of point 4: the older copy could go on the word of a base that nobody has read. The independent review reproduced that, and it is why the read is there. Reading the images of both voters that stay before the group ends (M2B-07 in the [backlog](../BACKLOG.md)) would find older damage while the old group still has its majority. It comes on top of the read of point 4 and does not replace it.

## Amendment: read the images of the voters that stay before a group ends (M2B-07, December 30, 2026)

**Status: approved by the maintainer on December 30, 2026**, with the two cases that stay open and one correction: the proposal said that a range with two damaged copies goes on and only some reads fail. That was wrong, see points 2 and 4.

**Why.** After the amendment above, a voter that stays reads the tables that it took from an older image only once the new group runs. If both that stay have a damaged table then, no automatic way may be left, although writes were acknowledged. Older damage has to be found while the old group still goes on.

1. **Both read before the end.** A replacement asks both voters that stay to read their published image whole, next to their clients. A voter remembers for each table when it was last read, and which ones were damaged. A checkpoint that follows takes these times with the tables that it keeps, and reads each new table when it is written, as today. The leader proposes the step only if every table of both images was read recently: the read began at most 10 minutes ago, or twice as long as it took if that is more. So the base at the end consists only of tables that were read shortly before.
2. **A damaged voter says so and goes on for now.** The read alone does not restart it. That lasts only until something else meets the damaged block: RocksDB checks each block that it reads, and a Get or a write, which every voter applies from the log, a scan page or a step of the compaction that meets it stops the voter for good and with it the process of the node ([ADR 0008](0008-fenced-voter-by-role-and-evidence.md)). No client gets wrong data. A compaction needs no client, so this can happen at any time.
3. **One is repaired after the other.** The leader lets a damaged voter restart and take a base from a peer only if another voter has just read its own image without a fault: the read began at most a minute ago, or twice as long as it took. The leader must also have applied an entry of its own term, and the damaged voter nothing that the leader does not know to be committed. Otherwise a peer that is left alone could give no base that holds what the damaged voter has applied, and the range would never come back (found by the independent review). So a leader that is damaged hands its role over first. After that the replacement goes on by itself.
4. **If no voter has a whole image, the group does not end.** The command says which files are damaged on which node, and what that means: the old group still serves, but the first operation that meets a damaged block stops that voter, and it cannot come back by itself, because no peer can give it a whole base. If the replaced voter is gone, the range has then lost its majority and stops as a whole.

5. **An I/O error of this read counts as damage and does not stop the process** (maintainer decision, December 30, 2026, an exception to [ADR 0007](0007-local-storage-io-errors-fail-stop.md) for this read only).
   - The voter goes on and reports the error. Its image is no source for another voter: it refuses to give it. The group does not end.
   - It does not lead if any other voter can, also the one that is to be replaced. The leader looks for one by itself, not only when the command asks. It would stop at the next read of the bad place, it gives no image to a follower that needs one, and the repair below must not take the last entries with it. The rule of the preferred leader does not give the role back before the voter has started again.
   - The voter does not restart to get another image, because a start that meets the error again is refused. An operator has to repair the disk and start the node again. The bad place may read as something else then, and the voter needs an image from a peer. So the command says when the node can be stopped: once another voter leads and knows all to be committed that this one has applied (found by the independent review).
   - The command names at most one node to stop, and none while another damaged voter can still take a whole image by a restart, unless that one leads and no voter qualifies to take its role. And a damaged voter, with an I/O error or not, goes away only when a voter with a whole image has applied all that is committed. Of those that stay one has to, if one has a whole image. The replaced voter may lead by now, and if it is lost, nobody else could give an image that holds the last entries (both found by the independent review).
   - Under steady writes a damaged voter has nearly always applied more than the leader knew to be committed when it asked. The leader then holds its proposals until its log is at rest, at most 2 s, and asks again, at most 1 s for each of the two questions. It does so at most every 10 s. Without that the repair took up to 30 s and once missed the limit of the command (measured by the independent review).
   - **What stays open:** if the voter with the I/O error is the only one that has the state which a follower needs, the follower waits until the disk is repaired. Giving the image anyway would stop the process and so all ranges of the node, and the range would still have no majority.
   - The error stays known in later images that share the file, until a compaction replaces it or the voter starts again. A disk that answers again proves nothing.
   - The leader now looks at the images before the copy in advance, and again before the end. The copy waits for the reads and for damage, but not for a voter that does not answer: the wait for that one would otherwise be followed by a long copy. The state is not copied from such a voter, because nobody knows whether its image is whole. The voter that gives the copy reads the same files, and there an I/O error stops it as before.

**What stays.** The read after the start (point 4 of the amendment above), and every check at a transfer.

**What it costs.**

- A replacement takes longer by one read of the image, on both voters at the same time. For 2 GiB that was about 2 s (calculated in M2B-06, not measured alone). The pause does not grow, because the read ends before it.
- The reads run next to the clients, twice for each replacement instead of once.
- If the replaced voter is gone and one of the others is damaged, its repair leaves the range without a majority until it has the base. That grows with the state. It happened after the end before, and could then fail for good.

**What is left.** If the replaced voter is gone and both others have a damaged table, nothing repairs them automatically. The range serves only until the first read, write or compaction meets one of the damaged blocks. Then it stops completely and does not return by itself. The operator has to act before that: the data has to be taken out of the copies. The recovery of data in M3-02 covers this case (maintainer decision, December 30, 2026): if the two copies are damaged in different places, their sound parts can be put together. Damage on both voters that comes in the minutes between the read and the end is found only afterwards, as today.

**Alternatives.** Each voter reads its image all the time, a little each hour: it finds damage without a replacement and may come later, but says nothing about the last days. The damaged voter restarts at once, as after a start: with the replaced voter gone and both damaged, the range would stop for good. Repairing single tables from another voter: the voters have different tables, so the keys of a damaged one would have to be read there and written here, a mechanism of its own.

**Check.** A damaged table in one and in both images before the command, with the replaced voter there and gone; one that is damaged between the read and the end; the pause measured again.
