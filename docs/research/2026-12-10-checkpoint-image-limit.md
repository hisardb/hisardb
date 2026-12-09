# Checkpoint image limit and the space rules (M1-11)

**Status:** plan and code inventory (December 10, 2026). The measurements and the decision are pending. Nothing here changes behavior.

**Question.** When the store outgrows `hisardb.point.checkpoint.max-image-bytes` (8 GiB by default), no checkpoint is published, Ratis stops purging and the log grows until the volume reaches Critical ([backlog M1-11](../BACKLOG.md)). What should replace the fixed limit? And does [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) rule 8 (a fetch needs the image size above `R` free) bound the disk use of an image over its whole life?

## Disk use of each step, from the code

`S` is the logical size of an image (the manifest's `totalBytes`), `L` the live store, `G` the retained Raft log. "New bytes" are blocks that the step allocates beyond what is already on the volume. The list was read from commit bb4a1b3 and has not been measured yet.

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

1. **Keep a fixed cap and add an admission rule.** As the store approaches the cap, the leader goes to Low (rejects Puts, admits Deletes), so the store and the log stay bounded and the group degrades visibly. This is etcd's model: a backend quota, 2 GiB by default, that raises a `NOSPACE` alarm and makes the cluster accept only reads and deletes ([etcd maintenance guide](https://etcd.io/docs/v3.5/op-guide/maintenance/#space-quota), to be re-read before the decision). It keeps one limit on every voter (ADR 0003 decision 10). The open question is how close to the cap admission must stop, given the flush, the compaction and the writes in flight.
2. **Derive the limit from the volume.** For example, (capacity − `R` − `H`) divided by the number of copies that the inventory above shows can coexist. It adapts to the deployment, but voters with different volumes derive different limits, which decision 10 forbids, unless the limit is committed through the log (like the cluster profile) or the start refuses unequal volumes.
3. **Remove the limit.** Then only the space levels protect the volume. That is enough only if every step in the table has a space check, which today the leader side lacks; and the transfer time grows with the store with no bound.
4. **A limit from the shard size.** M2 splits the key space into divisions. A per-division size bound (CockroachDB's range maximum, TiKV's region split size) makes every image small and makes this question local to M1's single group. M1 still needs one of the options above until then.

## Measurements planned

A probe in `scripts/research/` (to be written), run on macOS ARM64 and, where it needs Linux, on the disk fault runner:

1. **Checkpoint creation under compaction.** A store of 1, 2 and 4 GiB with uniform overwrites. Take a checkpoint, keep writing, and sample the allocated bytes of the voter directory (`du`, which counts each hard-linked block once) every 250 ms. Expected: the image's divergence grows toward `S` as compaction rewrites the levels. Measure the time to reach 50 % and 100 % of `S`.
2. **Transfer plus restore on a follower.** A three-voter group with install on (the reference profile) and a follower lagging past the base. Sample the follower's allocated bytes through fetch, publication, restore, reload and retirement. Expected peak: old generation + previous image + fetched image, about `3S`.
3. **Restart restore.** Stop a voter with a retained log of size `G`, restart, and sample through retirement, restore and replay. Expected peak: base + new generation's replay of `G`, with the old generation already gone.
4. **The link fallback.** Confirm by test, not measurement, that a filesystem without hard links doubles the restore, and record whether the reference deployment (M3) can rule it out.

The results set how many copies of `S` each rule must reserve. With them, the decision chooses among the alternatives above. Changing the default or adding an admission rule changes a documented guarantee, so it needs maintainer approval (ADR 0003 decision 10, ADR 0006 amendment).
