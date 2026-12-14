# Checkpoint image limit and the space rules (M1-11)

**Status:** measured December 14, 2026. The maintainer decided the same day: proposal 1 approved, proposal 2 approved in principle with the threshold to be measured (M1-11b), proposal 3 approved as a deployment guideline, not a guarantee ([ADR 0003 decision 10](../adr/0003-follower-checkpoint-install.md), [ADR 0006 rule 9](../adr/0006-storage-failure-restart-and-disk-full.md)). Nothing is implemented yet (M1-11a).

**Question.** When the store outgrows `hisardb.point.checkpoint.max-image-bytes` (8 GiB by default), no checkpoint is published, Ratis stops purging and the log grows until the volume reaches Critical ([backlog M1-11](../BACKLOG.md)). What should replace the fixed limit? And does [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) rule 8 (a fetch needs the image size above `R` free) bound the disk use of an image over its whole life?

## Disk use of each step, from the code

`S` is the logical size of an image (the manifest's `totalBytes`), `L` the live store, `G` the retained Raft log. "New bytes" are blocks that the step allocates beyond what is already on the volume. The list was read from commit bb4a1b3; the results below measure the steps that add the most.

| Step | Where | New bytes at the step | Held until | Space check today |
| --- | --- | --- | --- | --- |
| Checkpoint creation (`RocksPointStore.checkpointTo`, RocksDB `Checkpoint`) | every voter | a memtable flush (one SST, also part of `L`), copies of MANIFEST, OPTIONS and the live WAL; table files are hard links | the stage is published or deleted | none; the size limit is checked after creation, when hashing the stage |
| A published image ages | every voter | 0 at once; each table file that compaction later deletes stays allocated through the link, up to `S` per retained image | `pruneSuperseded` after the next publication, and the release of every pin | none |
| Retained images | every voter | the current image, the stage being published, and every image pinned by a transfer or a restore | prune or unpin | none |
| Serving a transfer (`CheckpointTransferService`) | the leader | 0; the image is pinned for the whole stream, so its divergence keeps growing; one transfer at a time per voter | end of the stream | none |
| Fetch into staging (`CheckpointFetcher`) | an installing follower | `S`, a full copy | publication moves it into `images/` | rule 8: free − `S` ≥ `R`, sampled once before the fetch |
| Publication and verification | the follower | 0 (rename, hashing, sync) | | |
| Install restore into a new generation (`RocksPointStore.restore`) | the follower | links for table files, copies for the rest; a full copy of a table file only where a link is unsupported | | none beyond rule 8 |
| The old generation | the follower | 0; it stays until the witness ledger is written and `retire` deletes it | retirement after the reload | none |
| The follower's previous image | the follower | 0; diverged from its old generation by up to its size | prune | none |
| Replay of the retained log into the new store | every restart, and the install reload | the applied tail, plus flushes and compactions | | rule 7 at a restart: `R` free after retiring old generations |
| Ratis log | every voter | `G`, unbounded while no checkpoint is published | purge after a published checkpoint | admission levels Low and Critical (rules 4 and 5) |

What this suggests, to be checked by measurement:

- **The leader side has no check at all.** A published image costs nothing at once, but every retained image can grow to a full second copy of the store once compaction has rewritten its files. The worst case on any voter is then roughly `L + k·S + G`, where `k` counts the images that diverged (current, previous until the prune, pinned by the one running transfer). Rule 9 sizes `R` for "one checkpoint stage", not for diverged images.
- **Rule 8 covers the fetch, not the life of the image.** It ignores, at that moment, the follower's old generation and previous image, which are deleted only after the reload, and the bytes that the follower's own checkpoints and its log add during a long fetch. It samples once, so a fetch that takes minutes competes with appends that the follower cannot refuse (rule 5).
- **The restart is better bounded.** The old generations are retired before the restore, and the restore links table files from the base. Its new bytes are the replay of the retained log, which is exactly what grows when no checkpoint is published.
- **The limit failing is a liveness failure, not a safety failure.** Over the limit, a leader publishes nothing, and a follower refuses an offered image and fails stop (`INSTALL_OVER_LIMIT`, M1-08). Neither corrupts state; the group stops when the log fills the volume.

## Alternatives to evaluate

1. **Keep a fixed cap and add an admission rule.** As the store approaches the cap, the leader goes to Low (rejects Puts, admits Deletes), so the store and the log stay bounded and the group degrades visibly. This is etcd's model: when the backend of any member exceeds its space quota, etcd raises the cluster-wide `NOSPACE` alarm and accepts only reads and deletes until an operator compacts, defragments and disarms the alarm ([etcd v3.5 maintenance guide](https://etcd.io/docs/v3.5/op-guide/maintenance/#space-quota), read December 14, 2026; the page names no default size). It keeps one limit on every voter (ADR 0003 decision 10). The open question is how close to the cap admission must stop, given the flush, the compaction and the writes in flight.
2. **Derive the limit from the volume.** For example, (capacity − `R` − `H`) divided by the number of copies that the inventory above shows can coexist. It adapts to the deployment, but voters with different volumes derive different limits, which decision 10 forbids, unless the limit is committed through the log (like the cluster profile) or the start refuses unequal volumes.
3. **Remove the limit.** Then only the space levels protect the volume. That is enough only if every step in the table has a space check, which today the leader side lacks; and the transfer time grows with the store with no bound.
4. **A limit from the shard size.** M2 splits the key space into divisions. A per-division size bound (CockroachDB's range maximum, TiKV's region split size) makes every image small and makes this question local to M1's single group. M1 still needs one of the options above until then.

## Method

Two probes, both on macOS ARM64 (Darwin 27.2.0, 8 cores, 16 GB, internal APFS SSD, AC power), Java 25.0.2, RocksDB 9.10.0, Ratis 3.2.1, December 14, 2026. Both count the bytes of regular files and each hard-linked inode once, so a table file shared by an image and a store counts once.

- [CheckpointDivergenceProbe](../../scripts/research/CheckpointDivergenceProbe.java) opens a RocksDB store with the families and options of `RocksPointStore` (RocksDB defaults, synced writes), loads `S` of incompressible 64 KiB values under distinct keys, takes a RocksDB checkpoint as `checkpointTo` does, and overwrites uniformly chosen keys. It samples the live store, the image and both together. Image only = both − live: the bytes that only the image keeps.

  ```sh
  java --enable-native-access=ALL-UNNAMED -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar \
      scripts/research/CheckpointDivergenceProbe.java OUT 1024 64 6 30
  ```

- [InstallSpaceProbe](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/InstallSpaceProbe.java) runs three child voters with the reference install profile and production log sizes (32 MiB segments), loads `S` as 1 MiB values, and checkpoints every voter. **Install:** it stops a follower, overwrites every key, checkpoints the others so that they purge past it, and restarts it; the follower restores its own base, fetches the leader's image and reloads. **Restart:** it overwrites every key again without a checkpoint, so that about `S` of log is retained above the last base, stops the other follower and restarts it. A sampler walks the restarted voter's directory every 100 ms. Its Javadoc gives the command; `resume DIR SLOT` restarts the voters of an earlier run, which diagnosed the failure below with a stderr SLF4J provider on the classpath.

## Results

**An image diverges from the live store as compaction rewrites the files it shares** (64 KiB values, overwrites after the checkpoint, image only in GiB):

| `S` | 0.2 `S` written | 0.4 `S` | 0.6 `S` | 1.0 `S` | 1.4 `S` | Later | Live store during the run |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| 256 MiB | 0 | 0 | 0 | 0 | 0 | 0 after 3 `S` | 1.0–2.6 × `S` |
| 1 GiB | 0 | 0.24 | 0.47 | 0.88 | 1.00 | 1.00 to 6 `S` | 1.20–1.86 GiB |
| 2 GiB | 0.42 | 1.88 | 2.00 | 2.00 | 2.00 | 2.00 to 2.5 `S` | 2.20–2.81 GiB |

At 256 MiB the image's files sat in the bottom level and compaction never reached them, so the live store kept them instead. At 1 and 2 GiB the image held its full size of its own after 0.6 to 1.4 `S` of overwrites, and kept it until it was deleted.

**A follower's install adds exactly the fetched image:**

| `S` | Image fetched | Before | Peak | Increase | After the reload | Leader's peak |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 MiB | 134 MB | 69 MB | 204 MB | +134 MB | 134 MB | 143 MB |
| 1 GiB | 1.54 GB | 1.08 GB | 2.62 GB | +1.54 GB | 1.81 GB | 1.82 GB |
| 2 GiB | 2.62 GB | 2.18 GB | 4.80 GB | +2.62 GB | 2.89 GB | 2.89 GB |

At the peak the follower held its old image, its old generation (which shares the old image's files) and the fetched image. The restore links the fetched image into the new generation, and the reload then retires the old generation and prunes the old image. The image was 1.2 to 2.0 times `S`, because the leader's store still held versions that compaction had not yet removed.

**A restart over a retained log of about `S` adds little:**

| `S` | Retained log | Before | Peak | Increase |
| ---: | ---: | ---: | ---: | ---: |
| 64 MiB | 71 MB | 273 MB | 340 MB | +67 MB |
| 1 GiB | 1.08 GB | 4.43 GB | 4.57 GB | +134 MB |
| 2 GiB | 2.15 GB | 8.79 GB | 8.86 GB | +70 MB |

The old generation is retired before the restore, and the replay rebuilds about what it held. The increase is of the order of the memtables and WAL (64 MiB write buffers). One 2 GiB sample started from a generation whose replay had been cut short, which removed less than the replay rebuilt (+1.38 GB); it does not represent a restart of a voter that had applied its log.

**A restart over a long retained log can run out of heap.** The first 2 GiB restart failed stop ("Ratis closed the point state machine by itself") with 380 entries left to replay. With logging on, a restart of that voter alone while the two others served reproduced it: `OutOfMemoryError: Java heap space` in Ratis's `StateMachineUpdater`, while `LogSegment.loadCache` loaded a segment (default heap of the child: 4 GiB). Two restarts of all three voters at once succeeded. In the Ratis 3.2.1 bytecode, the log cache evicts a closed segment only below `safeCacheEvictIndex`, which the log worker sets to the snapshot index at start and raises only when it finalizes a segment it wrote or syncs with a snapshot. The segments read at a restart are never finalized by the worker, so the replay keeps every entry above the last base in memory until the worker rolls a new segment. When all voters restarted, the new term's entries rolled a segment early, which is likely why those restarts survived (an inference, not traced). This is a separate availability defect: [M1-12](../BACKLOG.md).

## Analysis

- **The fixed limit fails liveness and protects nothing that the space rules do not.** A checkpoint costs no space when it is created (hard links, one flush). Its cost appears later, as divergence, up to its own size per retained image, and that growth is gradual (seconds to minutes of overwrites), so the sampled levels see it. The follower's fetch, the only step that adds a whole image at once, is covered by rule 8, whose check matched the measured increase exactly. A store above the limit gains nothing from refusing its checkpoint; it loses the purge, so its log grows until Critical.
- **The limit is also measured on the wrong quantity.** An image's size is the physical size of the store at that moment, 1.2 to 2.0 times the logical data in these runs, and it varies with compaction. A store of 4 to 6 GiB of data can cross 8 GiB and recross it as compaction runs.
- **Rule 8 holds for an install.** The measured increase equals the image size. It does not cover the appends that the follower receives during a long fetch, which `R` already budgets for.
- **Rule 7 holds for a restart** while the retained log stays modest: the measured increase was at most 134 MB, inside `R` (1 GiB). The restart's real limit is memory (M1-12), not disk.
- **The retained log is bounded by entries, not bytes.** The Ratis trigger checkpoints every 400,000 entries, which at 1 MiB per Put is about 400 GiB of log. Only the Low level, which asks for a checkpoint, bounds it in bytes today. A byte bound would keep restarts and the log within predictable sizes, whatever the limit decision.
- **Volume sizing.** Per voter, the measured worst case is the live store (1.1 to 1.9 times the data at 1 and 2 GiB, up to 2.6 times at 256 MiB), plus the current image once it has diverged (up to the store's size), plus a second image pinned by a running transfer (one transfer at a time), plus the log since the last base, plus `R + H`. This is about four times the data plus the retained log. The levels turn a volume smaller than that into a visible Low or Critical state rather than a failure.

## Decision proposed (decided December 14, 2026; see the status above)

1. **Remove the image limit.** Delete `hisardb.point.checkpoint.max-image-bytes` and its 8 GiB default. Every store publishes checkpoints, so the purge always progresses. A follower checks an offered image only against rule 8 and the manifest's per-file checks; `INSTALL_OVER_LIMIT` goes away. Decision 10's requirement of one limit on every voter becomes moot. This changes a documented default and the failure behavior of large stores (ADR 0003 decision 10).
2. **Bound the retained log in bytes.** The state machine requests a checkpoint when the log applied since the last base exceeds a byte threshold, in addition to the Ratis entry trigger. Proposed default: 1 GiB, configurable, so that the retained log, a restart's replay and the heap it needs stay bounded. The threshold must stay well below the heap until M1-12 is fixed.
3. **Keep rules 7 and 8 and the levels as they are, and amend ADR 0006 rule 9:** `R` does not budget for image divergence. The levels cover it, and the deployment sizes the volume for about four times the data plus the log bound plus `R + H` (M3-01).
4. **Alternatives rejected:** a limit derived from the volume (voters with different volumes would disagree, which decision 10 forbids, and the levels already measure the volume); an etcd-style quota that rejects Puts near the limit (the physical size swings with compaction, so the state would flap, and Deletes add tombstones before compaction); keeping 8 GiB (the failure this task exists for). M2's divisions keep each image small in the long run.

**Acceptance tests for this design** (to implement after approval): sustained writes on a voter volume too small for the store, under the reference profile, keep publishing checkpoints and purging, reach Low (Puts rejected) before Critical, and return to Normal after Deletes and a checkpoint; a follower offered an image above its free space minus `R` refuses the fetch and installs once space returns; a restart over a retained log at the byte threshold completes within `R`; a store above the old 8 GiB, or a scaled-down equivalent, keeps its log bounded.

## Acceptance results without the limit (M1-11a, December 14, 2026)

`PointImageSpaceDiskFaultIT` runs on the disk fault workflow (GitHub Actions ubuntu runner, Linux x86-64, JDK 25, ext4 on a loop device). One voter keeps its whole directory, Raft log included, on a 1 GiB device; `R` is 128 MiB and `H` 256 MiB, scaled down from the 1 GiB defaults; values are random 1 MiB blobs; the space sampler runs every 200 ms and asks for a checkpoint every second below Normal; nothing else triggers a checkpoint. A watcher samples the device every 20 ms, so the minimums below are upper bounds on the true minimum. Runs 49372172881, 49373531411, 49375009251, 49376293004, 49378516912, 49380834968 and 49388287355; the last two passed both tests (the last one with the check that the first rejection came at Low), the earlier ones failed on test defects (fixed: a child watchdog of 180 s, an unsettled ballast, assertions stronger than the rules) and still produced the measurements.

| Check | Observed | Runs |
| --- | --- | --- |
| 2 GiB of overwrites on 32 keys through the leader on the 1 GiB volume | all committed; 6 to 11 Puts rejected at Low and retried; Raft log at most 205 to 214 MB; usable space never below 320 MB (above `R`) | 5 of 5 |
| New keys until the leader stays Low | Low after 478 to 483 MiB; the first rejection is a Put, with usable space still above `R` (checked in the last run) | 4 of 4 |
| Usable space while held at Low | minimum 221, 125, 186 and 123 MB: in two runs below `R`, so the leader passed through Critical after Low; the voter stayed up | 4 |
| Deletes of the new keys, then Puts | one run rejected a Delete for space (Critical); with retries, the leader returned to Normal; minimum 132.9 and 152.1 MB | 3 |
| Follower whose free space minus the image is below `R` | fetch refused, voter up, no catch-up for 20 s, usable space unchanged (234 MB) | 5 of 5 |
| Install once space returns | peak use 201.22 MB for an image of 201.18 MB; minimum usable 602 MB | 5 of 5 |
| Restart over a retained log of 67 MB | peak use 78 MB in 4 runs and 145 MB in 1 run, above `R` (134 MB) | 5 |
| Puts slower than the 20 s client deadline | 1 or 2 per run under Low with checkpoints every second; retried with the same mutation ID | 3 |

Findings:

- **The log stays bounded without the limit.** Writes of twice the volume commit; the purge after the checkpoints that Low asks for keeps the log to about a fifth of the volume.
- **Low comes before Critical, but does not prevent it.** Below Low the voter keeps taking checkpoints; each starts a new WAL, and compactions rewrite files that the held image keeps, so usable space can fall below `R`. Critical rejects every request and keeps the voter up, as ADR 0006 specifies; no run hit ENOSPC or a fail stop. Deletes, the way back, can pass through Critical too, so a client must retry them.
- **Rule 8 holds as measured on macOS:** the refusal leaves the disk untouched, and an install adds exactly the image.
- **Rule 7 does not bound a restart by itself.** The replay writes the retained log into the new store's WAL and then into table files, so a restart takes about 1.2 to 2.2 times the retained log. Rule 9 asks `R` to cover that, but nothing bounds the retained log in bytes: only the 400000-entry trigger and the checkpoints that Low asks for. With the 1 GiB default `R`, a restart fits while the retained log stays below about 450 MiB (inference from the ratio). The byte trigger of M1-11b is what can bound it, so its threshold must keep about 2.2 times the threshold within `R`.
- **The structural limits are the next wall.** A checkpoint above 4096 files or 1 TiB fails and purges nothing; with RocksDB's default 64 MiB table files the file count binds at roughly 256 GiB (inference, not measured).

## Limits

- One host, macOS on APFS. Linux, ext4 or XFS, and the disk fault runner were not measured. Space was counted as file sizes, not allocated blocks.
- 64 KiB values (divergence) and 1 MiB values (install and restart) with uniform overwrites. Small values, skewed keys and Deletes compact differently.
- One install and one restart per size; compaction timing makes single samples noisy, as the 2 GiB cut-short replay shows.
- The heap failure was reproduced twice out of four restarts at 2 GiB; its rate and exact trigger are for M1-12.
