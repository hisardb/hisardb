# ADR 0011 | Rebuild a voter's damaged base from a peer at start

**Status** Accepted (maintainer decision, December 18, 2026), with two conditions on decision 7 and a request for visibility, both applied below:
- decision 2 (an automatic rebuild) and decision 8 (a checkpoint on request) are accepted as proposed;
- decision 7: the persisted-term check is relaxed only on the rebuild path and stays on the normal restart and install paths; raising the voter's persisted term to `B.term` was to be weighed and preferred if equally simple and safe (weighed in decision 7);
- a rebuild must be visible as an event and a counter, because repeated rebuilds may signal a failing disk (decision 9).

It adds a recovery path and weakens no documented guarantee. Evidence: [research note](../research/2026-12-18-ratis-snapshot-term-above-current.md).

## Context

[ADR 0008](0008-fenced-voter-by-role-and-evidence.md) fails stop every voter with class A damage, meaning local state damaged with the log intact. A restart rebuilds the live store from the voter's published base and its retained Raft log ([ADR 0006](0006-storage-failure-restart-and-disk-full.md) rule 2). That heals damage to the live store alone. It does not heal damage to the base itself:
- **Shared tables.** A checkpoint hard-links unchanged table files from the live store, and a seal reuses their digests without reading them again (`CheckpointStage`). Damage to such a file therefore reaches the base.
- **The base alone.** A damaged pointer, manifest or image file.

The restart verifies the base in full before it does anything else: `CheckpointPublisher.recover`, then a full rehash. On damage it refuses the start and changes nothing on disk, so every later start refuses the same way. The voter stays down until someone rebuilds it.

Today's code offers two pieces:
- **Fetching a base.** Any running voter serves its current published base over the peer checkpoint transfer service on its Ratis port ([ADR 0003](0003-follower-checkpoint-install.md) decision 2). `CheckpointFetcher.fetch` needs no Ratis division. It verifies the identity (group, incarnation, voter set), the manifest, every file digest and the embedded state binding. It also takes a minimum index; a peer whose base lies below it answers `FAILED_PRECONDITION`.
- **Starting from a base.** `RatisLogRecovery.verify` accepts a base under three conditions:
  - it leaves no gap with the retained log;
  - it agrees with the log's terms;
  - it covers every witness that lies outside the log, namely the ledger, old generations and installed bases.

  A base beyond the end of the log needs a matching `InstallRecord`, and today a term at or below the persisted Raft term.

The maintainer's note on M1-09 (December 16, 2026) excludes one design. A voter that discards its Raft log and returns under the same identity can meet the RATIS-2523 loop. If the leader's match index for that voter lies above the voter's new last index, the leader on an idle group never resends the missing entries ([M1-16 note](../research/2026-12-16-restarted-voter-stall.md#ratis-2523-and-the-m1-05-patch)). The [ADR 0005](0005-ratis-append-acknowledgement-patch.md) patch floors the match index at the follower's snapshot index. So the leader may hold this voter's match index at its old base `P` even after the log was purged.

## Decision

1. **Rebuild the base, nothing else.** The rebuild replaces only the voter's published base (the `checkpoints` root). It never writes to the persisted term or vote, the voter manifest or the witness ledger. It writes to the Raft log only through the restart's existing retirement of the segments a base covers. The live store is then rebuilt by the unchanged restart path from the new base and the retained log.

2. **It starts by itself, at start, on damage to the base's content only.** The publisher's checks raise a new `StorageErrors.BaseDamaged` at exactly these sites; no other failure triggers a rebuild:
   - a pointer that is cut short or fails its digest;
   - a pointer that names a missing image, or that does not match its image;
   - a manifest that fails its digest;
   - a file that is missing, extra or fails its digest against the inventory.

   A missing pointer while the retained log starts after index 0 is also damage, because nothing purges the log without a published base. Every other failure refuses as today:
   - an I/O error, which fails stop ([ADR 0007](0007-local-storage-io-errors-fail-stop.md)), including unreadable sectors;
   - a size limit or an unsupported format;
   - a filesystem layout or mount problem;
   - an identity or binding mismatch (class B);
   - damage to the ledger or the log.

   A false trigger is safe, because it only replaces the base with a committed and verified one. Its cost is load. Loops are bounded by decision 9. While it rebuilds, the voter does not serve, vote or append, since its Ratis server has not started. A start option `rebuild: never` keeps today's refusal for operators who want to inspect the damage first.

   *Alternative for the maintainer:* rebuild only on an explicit operator request, through the start option `rebuild: once`. That costs a manual step in the orchestrator for every damaged base.

3. **The minimum the voter needs.** Before it fetches, the voter computes `need`, the highest index it may have acknowledged or applied. It reads its witnesses as the restart does, without the damaged base, and takes the largest of:
   - `F - 1`, where `F` is the first index of the retained log; it is undefined when the log is empty;
   - the last index of the retained log, `L`; it is undefined when the log is empty;
   - every ledger and old-generation witness;
   - every position in the `InstallRecord`;
   - the damaged base's position, if the damaged pointer still decodes. When it does not decode, the ledger holds that base: the restart adds the base to the ledger before it retires generations.

   The fetch asks for at least `need`, unless the log reaches `need`. A base inside the retained log only has to reach `F - 1`, because the log covers everything above it. Before it writes anything, the voter runs the restart's own `RatisLogRecovery.verify` on the candidate base `B` with all those witnesses. It refuses `B` unless `verify` accepts it. That gives no gap and agreement with the log's terms. It also means the voter's effective last index, `max(L, B.index)`, is at least every index it could have acknowledged. The leader's match index for it therefore never lies above its log, so there is no RATIS-2523 precondition.

4. **Fetch from a peer, followers first.** The voter tries the other voters of its fixed group, followers before the leader, so that its fetch does not occupy the leader's single transfer slot needed for installs. Until mutual TLS ([M3-04](../BACKLOG.md)), a trusted peer is a loopback voter of the group, as for installs. The fetch has three bounds:
   - the space reserve of [ADR 0006](0006-storage-failure-restart-and-disk-full.md) rule 8;
   - an idle timeout instead of a fixed deadline, so a base of any allowed size can arrive;
   - the verification an install uses.

   A peer that refuses, serves a damaged image or offers a base that `verify` refuses is skipped, and its reason is logged.

5. **Build the new root aside, then swap it in.** The swap has three steps:
   1. The rebuild publishes the verified stage into a new root, `checkpoints-new-<uuid>`, through a `CheckpointPublisher` created there, by the steps an install uses. It then syncs that root.
   2. If `B` lies beyond the log, it rewrites the `InstallRecord` to exactly `{B}`. It rewrites rather than appends, because no published base exists that the record could protect. The record is synced. In every case it then adds `B` to the rebuild record of decision 9.
   3. It renames the damaged root to `checkpoints-damaged-<uuid>`, renames the new root to `checkpoints`, and syncs the voter directory.

   The damaged root is only diagnostic and never rolled back to. The rebuild logs which of its files failed and why. If space is short, it deletes the damaged root before the fetch; otherwise it deletes it after the swap.

6. **Then start as usual.** The start continues on the normal path:
   - it reads the witnesses;
   - it verifies the log against the new base;
   - it retires the covered segments, all of them, the open one included, when `B` lies beyond the log;
   - it restores a new store generation, replays the retained log and starts Ratis.

   Every check of that path applies.

7. **The persisted-term check, relaxed on the rebuild path only.** `RatisLogRecovery.verify` refuses a base beyond the log whose term is above the persisted Raft term. The rule applies only with a matching `InstallRecord`; without one, such a base fails the witness check anyway. A voter that was down while the group elected new leaders is offered such a base by the rebuild. The check stays for the normal restart and the install paths (a follower install also checks the offered term against the live term, `FollowerInstall`). It is relaxed only when the base equals the base of the voter's rebuild record (decision 9), which the rebuild writes durably before the swap of decision 5. The research note shows that start Raft-safe and live when the whole log is retired.

   *Weighed and not chosen: raise the persisted term to `B.term`.* A higher term with no vote is always safe in Raft, and it would keep "current term at least the last entry's term" at the start. It is equally safe, but neither as simple nor as robust:
   - Ratis 3.2.1 has no API for it. The only way is to write Ratis's metadata file from `StateMachine.initialize` through `RaftStorage.getMetadataFile().persist`. That takes effect only because `ServerState.initialize` initializes the state machine before it loads the term and vote. That is undocumented, so a Ratis change could break it silently, and the in-memory term could then lie below the file.
   - It writes Raft's own persistent state outside Ratis, a second writer of the term and vote. The baseline excludes bypass write paths.
   - The API stores "no vote" as an empty peer ID, which reads back as a vote after a restart. The voter could then not vote in that term.
   - It buys one avoided election: the first append from the leader persists the leader's term anyway.

   The relaxation removes one condition on one path and writes nothing that Ratis owns, so it is preferred.

8. **A peer captures a checkpoint on request.** On an idle group no peer base advances, and peers checkpoint on their own schedule. A voter whose `need` lies above every peer's base would therefore wait forever. When a fetch asks for a minimum above the peer's current base, and the peer's applied index reaches that minimum, the transfer service starts a background checkpoint ([ADR 0009](0009-checkpoint-off-the-apply-path.md)), answers `UNAVAILABLE` with a retry hint, and serves the new base when it is published. It starts at most one such checkpoint at a time, and only if the space reserve allows.

9. **Bounded repetition, an event and counters.** The voter keeps a rebuild record, `point-rebuilds`, in its voter directory. It is written whole through a temporary file, a sync, a rename and a directory sync, as the witness ledger is. It holds the last rebuilt base and the time, cause and source peer of each rebuild in the last 24 hours. Its uses:
   - **Repetition.** More than three rebuilds within an hour refuse the start with `Rebuilt the damaged base too often`, so a failing disk does not fetch forever.
   - **Event.** Each rebuild prints one line with a fixed prefix, as the fail stop does: `HisarDB rebuild: <started|completed|refused> cause=<damage> peer=<id> base=<term>:<index> bytes=<n> rebuilds24h=<n>`. A log pipeline can count and alert on it.
   - **Counters.** The node exposes the rebuild count since the record began, the count in the last 24 hours and the last rebuild's time and cause, for the metrics of M3-01. The record survives restarts, so a repeated rebuild stays visible after each fail stop. Repeated rebuilds may signal a failing disk.
   - **Health.** While it fetches, the voter reports `REBUILDING` on the health interface of M3-01.

10. **Crash consistency.** Every crash or power loss leaves a state the next start resolves:
    - before the swap, the old `checkpoints` root is still in place. The start finds the same damage and rebuilds again. It deletes any `checkpoints-new-*` and stale staging directories first.
    - between the two renames, no `checkpoints` root exists, and a `checkpoints-damaged-*` and a `checkpoints-new-*` do. The start completes the second rename if the new root's pointer verifies, and rebuilds otherwise.
    - after the swap, the start finds a valid pointer, deletes `checkpoints-damaged-*` and starts normally.
    - an `InstallRecord` that names a `B` that was never published is checked as today: only a published base that matches it lets a base lie beyond the log. A rebuild record that names such a `B` relaxes nothing either: decision 7 compares it with the published base.

## Why this is safe

- **Raft state.** The term, the vote and every log entry the voter keeps are the ones Ratis persisted. The voter acknowledges only entries in its own durable log ([ADR 0005](0005-ratis-append-acknowledgement-patch.md)).
- **The base is committed and verified.** A peer publishes only its applied prefix, and a voter applies only committed entries. The transfer verifies that the base belongs to this group, incarnation and voter set and that its files match their digests.
- **No gap, no loss, no RATIS-2523 precondition.** Decision 3 runs the restart's own checks on the candidate and requires it to cover every position the voter may have acknowledged or applied.
- **A base term above the persisted term** (decision 7, [research note](../research/2026-12-18-ratis-snapshot-term-above-current.md)):
  - The voter never acknowledged or voted in a term above its persisted term `T`.
  - The quorum that committed `B` holds terms and last entries of at least `B.term`, and it overlaps every electorate. So the voter cannot win an election it should not.
  - It may accept entries from a stale leader with a term in `[T, B.term)`. That is safe, because such a leader can no longer commit: each of its commit quorums meets the quorum that already holds `B` at a term of at least `B.term`.
  - The patched `SegmentedRaftLog` ([ADR 0005](0005-ratis-append-acknowledgement-patch.md)) changes nothing on an empty log.
- **No serving while rebuilding.** The rebuild runs before the Ratis server and the transfer service start.

## Consequences

- **Space.** The peak is the old store generations plus a full new image plus the reserve, and the damaged root's unique files unless the rebuild deletes it first. The volume must hold a second full base; this is the same rule as an install ([ADR 0006](0006-storage-failure-restart-and-disk-full.md) rule 8).
- **Load.** A rebuild occupies one peer's transfer slot for the whole transfer, and decision 8 may add a checkpoint on that peer.
- **What it does not rebuild:**
  - a damaged ledger;
  - a damaged log;
  - unreadable sectors, which fail stop as I/O errors;
  - an old store generation whose state key cannot be read. The witness read opens each old generation read-only, and if that read meets a damaged shared table, the start refuses with "Could not read prior point generation".

## Alternatives considered

- **Discard the voter's data and rejoin under the same identity.** Rejected because of the RATIS-2523 loop.
- **Rejoin under a new identity through a membership change.** Not adopted for M1: the group has fixed voters.
- **Use the follower install.** Not possible: the leader notifies an install only after it purged past the follower, and a damaged voter cannot start.
- **Repair only the damaged files.** Rejected: a base is verified as a whole.
- **Accept only a base whose term is at most the persisted term.** Rejected: a voter that was down across an election would wait for ever.
- **Raise the persisted term to the base's term.** Weighed in decision 7 and not chosen.
- **Remove the voter's log tail when it contradicts the base at `B.index`.** Raft would truncate those entries itself, and the research note shows the removal Raft-safe. Not adopted, because M1-09 excludes changes to the log. `verify` refuses such a base, and the voter waits for a base beyond its log, which decision 8 provides.

## Acceptance tests

1. A voter with a corrupt values table shared with its base restarts, rebuilds from a peer and then equals a healthy voter. The corruption is placed where the witness read does not meet it, and that placement is checked. The leader commits throughout.
2. The same for a base damaged alone: a pointer, a manifest and an image file.
3. The base is not rebuilt in these cases: a size limit, an unsupported format, a wrong mount, an identity mismatch and an I/O error.
4. A peer of another group or incarnation, or one that serves a damaged image, is refused, and the next peer is used.
5. On an idle group where every peer base lies below `need`, the voter rebuilds through decision 8.
6. RATIS-2523: the voter installs a base `P`, its log is retired, and the group then commits more while the voter is down. Its base is damaged and the group goes idle. The rebuild refuses every base below `P`, and the rebuilt voter catches up while the group stays idle.
7. A base term above the persisted term: the voter rebuilds from a base beyond its log, starts with an empty log and catches up. The normal restart and the install paths still refuse such a base without a matching rebuild record.
8. Kills and power-loss cuts after each step of decision 10, including a partial creation of the new root, complete the rebuild or start normally.
9. `rebuild: never` refuses as today, also with a damaged root already set aside. The record of decision 9 refuses a fourth rebuild within the hour, and each rebuild prints its event line and raises the counters, also across restarts.
10. An independent review of the implementation.
