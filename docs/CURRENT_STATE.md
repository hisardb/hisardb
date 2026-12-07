# Current state

**December 7, 2026 · M1 follower install.** The Java 25 reference profile serves point RPCs in a fixed group and restarts from a verified local checkpoint plus the committed suffix, including after prefix purge. New checkpoints bind the fixed configuration to embedded RocksDB state. Follower installation works behind two off-by-default switches; its fault matrix and deployment verification are pending.

**Accepted.** [Product scope](PRODUCT.md) and [ADR 0001](adr/0001-baseline.md) define a distributed ordered KV database, its stack, deployment targets and consistency intent. No further architectural decision has been accepted.

**Completed.** [M0 research](research/2026-12-06-m0-design.md) compares three placement strategies, examines Ratis/RocksDB boundaries and records two bounded enumerations. [ADR 0002](adr/0002-ordered-keyspace-and-replication.md) proposes a single-group starting point, fixed range ownership for initial sharding, point semantics and snapshot/recovery obligations. A small model reproduced impossible cross-group reads from independent captures. Runtime feasibility, workload representativeness and progress under churn remain open.

**M0-03 complete.** The [read/write trace](research/2026-12-06-ratis-read-write.md) motivates a freshly committed read marker. The [recovery trace and JNI probe](research/2026-12-06-ratis-recovery-jni.md) show that follower install can purge before the store reopens and verify basic RocksDB JNI checkpoint lifecycle with version 9.10.0 on macOS ARM64 and Java 25.0.2. Linux and Ratis cluster crash checks remain pending.

**M0-04 complete.** The [point API contract](specifications/point-api.md) defines binary data and presence, result/status semantics, and bounded mutation retries using an immutable operation ID and a committed admission clock.

**M0-05 complete.** The [proposed recovery contract](specifications/durable-recovery.md) uses atomic durable apply and rebuilds from an immutable checkpoint plus the committed suffix. It gives the M1 crash matrix and the gate for proving the application-managed Ratis snapshot callback, reload and purge ordering.

**M0-06 complete.** The [routing and scan draft](specifications/routing-and-scans.md) defines fixed ownership validation, bounded pinned views and a fresh quorum check for continuations in the reference profile. It proposes double collect for the first M2 experiment. Cross-group exposure depends on safety and workload results.

**M0-07 complete.** The [M1 design gate](architecture/m1-design-gate.md) records the disposition of the recovery, retry and scan review and maps each invariant to runtime checks. Follower installation, scan exposure and production claims require runtime evidence.

**M1-01a complete.** The [build evidence](development/java-build.md) records dependency pins, a clean build and six passing tests for the [v1 point schema](../protocol/src/main/proto/hisardb/v1/point.proto). The RocksDB JNI 9.10.0 checkpoint probe passed on macOS ARM64. Linux checks remain pending.

**M1-01b complete.** The [reference point profile](features/point-reference.md) uses committed markers for Get and synchronous atomic RocksDB application for point commands. The tests cover version fencing, retry conflicts, byte limits and orderly voter loss on macOS ARM64.

**M1-02a complete.** The [acknowledgement test](features/point-reference.md#acknowledgement-boundaries) held follower log flush and leader RocksDB application independently in the three-voter harness. Put remained pending at both gates, and the value, marker and retry fingerprint were present after orderly shutdown.

**M1-02b complete.** The [three-voter histories](features/point-reference.md#leadership-and-apply-failures) cover failed and lagging application, live-leader isolation, a dropped acknowledgement, election, retained retry and expiry decisions, and a bounded single-key linearizability check.

**M1-02c complete.** The [restart evidence](features/point-reference.md#restart-from-the-retained-log) covers persisted voter identity, missing or truncated Raft history, and three forced process interruptions. The restarted voter rebuilds data and retry state into a fresh RocksDB generation. It validates prior durable positions without using older generations for service.

**M1-02d1 complete.** The [staging evidence](features/point-reference.md#checkpoint-staging) covers a quiesced checkpoint with a canonical SHA-256 manifest, synced files and directories, and rejection of damaged, mismatched or incomplete stages. The stage is not yet published or used as a recovery base.

**M1-02d2 complete.** The [publication evidence](features/point-reference.md#checkpoint-publication) covers an exclusive checkpoint owner that re-verifies a stage, publishes it through a digest-bound pointer with a directory sync, rejects stale or retired publishers and fences on an uncertain switch. Cut points are in-process snapshots. Nothing in the node uses the published base yet.

**M1-02d2a complete.** A [GitHub Actions workflow](development/java-build.md#continuous-integration) runs `mvn -B -ntp clean verify` on Linux x86-64 for every push and pull request. Its successful runs show that the point, checkpoint staging and checkpoint publication tests pass on Linux. CI is advisory and supplements local verification. Power loss, other architectures and Kubernetes remain unverified.

**M1-02d3a complete.** The [restore evidence](features/point-reference.md#checkpoint-restore) covers a fresh writable generation built from the verified published base by linking or copying the tables and copying everything else. Position, incarnation and retry occupancy are validated, and the restored store plus the committed suffix equals a store that applied the whole history. Nothing in the node uses it yet.

**M1-02d3b1 complete.** The [Ratis snapshot and purge note](research/2026-12-06-ratis-snapshot-purge.md) records how a snapshot is triggered, what Ratis does with the returned index, when it purges and how it replays from the latest snapshot at start. It is based on source reading and two bytecode checks, and nothing ran live.

**M1-02d3b2 complete.** The [node checkpoint evidence](features/point-reference.md#local-checkpoints-in-the-node) covers a voter that publishes a checkpoint of its applied prefix through the Ratis snapshot path while the whole log stays retained.

**M1-02d3b3 complete.** The [restart evidence](features/point-reference.md#restart-from-the-published-base) covers a recovering voter that restores a generation from its verified base under a staging name, treats the base as a witness in the retained log, starts Ratis after the base and rebuilds state equal to a replay from the first entry. The log is still retained in full.

**M1-02d3b4a complete.** The [purge evidence](features/point-reference.md#restart-after-a-purge) covers three voters whose log prefix Ratis purged after a published base, restarting from their bases with a purge-aware log check. A purged log without a base and a gap after the base are rejected before any generation is built, and a failed or uncertain publication purges nothing. The tests purge with an aggressive setting. The Ratis defaults and lagging followers are untested.

**M1-02d3b4b complete.** The [crash evidence](features/point-reference.md#crash-tests-around-publication-and-purge) covers a voter killed with SIGKILL at each publication cut point and inside a purge, restarting from the base its pointer names, the incarnation and foreign-checkpoint fences, and a follower that cannot commit or apply beyond its own flush. Power loss, file-sync ordering and real storage errors are unverified, because SIGKILL keeps the page cache. M1-02d3b and its children are done. The same tests passed in Linux CI run 47687122696 (commit cdb5ee4). Nothing is left open for M1-02d3b4b except the unverified items named above.

**M1-02d3c complete.** [Checkpoint format compatibility](features/point-reference.md#checkpoint-format-compatibility) records the v2 embedded binding, the verified local v1 restore path, rejection of an image the pinned RocksDB cannot open and the downgrade limit. M1-02d3 and M1-02d are complete.

**M1-02d3c Linux verification.** The first attempt of [CI run 47689875249](https://github.com/sefamertkaya/hisardb/actions/runs/47689875249) (db3ea5d) failed in `PointFollowerFlushIT` before the flush gate: the test excluded a voter that could still win the election, and a second attempt of the same commit passed. Commit fb50b5a selects a follower after identifying the elected leader, and [CI run 47690870553](https://github.com/sefamertkaya/hisardb/actions/runs/47690870553) passed at its first attempt with 6 protocol, 72 server unit and 35 integration tests. One pass does not prove the test free of other races, for example a leadership change after the gated follower is chosen.

**M1-02e1 complete.** [Lagging follower and the purge bound](features/point-reference.md#lagging-follower-and-the-purge-bound) shows that the Ratis default purge bound protects a lagging follower and that purge up to the snapshot index leaves it stalled without corruption. The production profile keeps the default bound, which pins the leader's log while a follower stays down.

**Open intermittent failure (M1-02d3d).** [CI run 47697257882](https://github.com/sefamertkaya/hisardb/actions/runs/47697257882) failed one publication cut case of `PointCheckpointCrashIT` on Linux: a child voter stayed at applied index 0 for 30 seconds. The following run of the M1-02e1 branch passed ([47698125454](https://github.com/sefamertkaya/hisardb/actions/runs/47698125454), 6, 72 and 37 tests). The cause is unknown, and the failure message now carries the child state. Treat a recurrence as a correctness question until the cause is known, not as noise.

**M1-02e2 complete.** [ADR 0003](adr/0003-follower-checkpoint-install.md) (Proposed) designs follower catch-up: notification mode, a peer transfer service, one bound install attempt that publishes before it answers Ratis, reopen from the published base and fail stop on ambiguity. Three decisions wait for the maintainer and gate enabling the service outside tests: peer authentication, bandwidth and space limits, and the availability cost of fail stop.

**M1-02e3 complete.** The [follower install notification note](research/2026-12-06-follower-install-notification.md) shows, live, that Ratis notifies a lagging follower once the peer interceptor admits the InstallSnapshot RPC (it did not, so the follower of M1-02e1 stalled), that a failed answer is retried about 400 times per second, that a completed answer moves the follower's flushed and committed indexes before any reload, and that a service can share the Ratis peer endpoint. An internal switch (`hisardb.point.follower.install`, default off) admits the RPC for tests.

**M1-02e4 complete.** The peer [checkpoint transfer](features/point-reference.md#checkpoint-transfer) service and client work on the Ratis peer endpoint, off by default (`hisardb.point.checkpoint.transfer`). A pinned published base is streamed with manifest and digests, received into staging and verified before anything uses it, and refused for another group, incarnation, voter set or non-member. Nothing installs a received image yet.

**M1-02e5 complete.** A follower that Ratis notifies about a purged prefix now fetches the leader's base, publishes it, answers Ratis, and reopens a new store generation from it, behind the two off-by-default switches. `reinitialize` is driven by the updater once the state machine lifecycle is PAUSED. A lagging follower catches up, takes new writes, restarts and equals a healthy voter ([Follower install](features/point-reference.md#follower-install)).

**M1-02e6a complete.** A follower stopped after publishing an installed base, before or after Ratis consumed the answer, restarts from that base, catches up and equals a healthy voter ([Restart during a follower install](features/point-reference.md#restart-during-a-follower-install)). An `install-base` record written before publication is the only thing that lets a base lie beyond the retained log, and restart deletes the segments below it. The stop was an in-process close. Linux CI passed ([run 47718232010](https://github.com/sefamertkaya/hisardb/actions/runs/47718232010)).

**M1-02e6b complete.** A follower killed with SIGKILL at every publisher cut of an install and at each install step, also after a leader change, restarts, installs again if its pointer had not switched, and equals a healthy voter ([Kills during a follower install](features/point-reference.md#kills-during-a-follower-install)). Restart now ignores the term-0 configuration file that Ratis persists from a notification, and the `install-base` record holds several positions and is cleared once the log passes them. Linux CI passed ([run 47769658702](https://github.com/sefamertkaya/hisardb/actions/runs/47769658702)).

**M1-02e6c complete.** A damaged offered image is refused and a later intact base installed; stale offers are refused; an install never answers below the follower's last log entry, which Ratis 3.2.1 cannot survive; a follower that already holds the need answers from its own checkpoint; a follower that lags twice installs twice ([Offers and images through the install path](features/point-reference.md#offers-and-images-through-the-install-path)).

**Resume at M1-02e6d** in the [backlog](BACKLOG.md): a term or leader change between publication and reload, a leader that dies mid-transfer, and an answer that Ratis never consumes. First action: ask the maintainer for the fail-stop decision of [ADR 0003](adr/0003-follower-checkpoint-install.md) (exit the process, or stay fenced until restart) and meanwhile test the leader-death and term-change cases with the child-process harness of `PointInstallCrashIT`. The three maintainer decisions in ADR 0003 gate enabling the switches outside tests. M1-02d3d (an intermittent Linux failure) is still open.

**Open decisions.** Placement, cursor lifetime, retry parameters, deployment dependency pins and the cross-group read protocol are proposed or unresolved. Maintain the strong-read and snapshot intents while evaluating them. Escalate a change to scope, baseline or guarantee when a concrete trade-off requires it.

**Workflow availability.** All six project skills are available in `.agents/skills/`. For a fresh checkout, follow [harness setup](../HARNESS_SETUP.md) including hidden directories.
