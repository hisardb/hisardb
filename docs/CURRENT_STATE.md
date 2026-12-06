# Current state

**December 6, 2026 · M0 research and architecture planning.** The repository contains a planning harness. M0 planning is complete. No database implementation, dependency lock, public API schema, passing cluster tests or measured cluster performance is established.

**Accepted.** [Product scope](PRODUCT.md) and [ADR 0001](adr/0001-baseline.md) define a distributed ordered KV database, its stack, deployment targets and consistency intent. No further architectural decision has been accepted.

**Completed.** [M0 research](research/2026-12-06-m0-design.md) compares three placement strategies, examines Ratis/RocksDB boundaries and records two bounded enumerations. [ADR 0002](adr/0002-ordered-keyspace-and-replication.md) proposes a single-group starting point, fixed range ownership for initial sharding, point semantics and snapshot/recovery obligations. A small model reproduced impossible cross-group reads from independent captures. Runtime feasibility, workload representativeness and progress under churn remain open.

**M0-03 complete.** The [read/write trace](research/2026-12-06-ratis-read-write.md) motivates a freshly committed read marker. The [recovery trace and JNI probe](research/2026-12-06-ratis-recovery-jni.md) show that follower install can purge before the store reopens and verify basic RocksDB JNI checkpoint lifecycle with version 9.10.0 on macOS ARM64 and Java 25.0.2. Linux and Ratis cluster crash checks remain pending.

**M0-04 complete.** The [proposed point API contract](specifications/point-api.md) defines binary data and presence, result/status semantics, and bounded mutation retries using an immutable operation ID and a committed admission clock. Implementation and runtime verification are M1 work.

**M0-05 complete.** The [proposed recovery contract](specifications/durable-recovery.md) uses atomic durable apply and rebuilds from an immutable checkpoint plus the committed suffix. It gives the M1 crash matrix and the gate for proving the application-managed Ratis snapshot callback, reload and purge ordering.

**M0-06 complete.** The [routing and scan draft](specifications/routing-and-scans.md) defines fixed ownership validation, bounded pinned views and a fresh quorum check for continuations in the reference profile. It proposes double collect for the first M2 experiment. Cross-group exposure depends on safety and workload results.

**M0-07 complete.** The [M1 design gate](architecture/m1-design-gate.md) records the disposition of the recovery, retry and scan review and maps each invariant to runtime checks. M1 may start. Follower installation, scan exposure and production claims require runtime evidence.

**Resume at M1-01a** in the [backlog](BACKLOG.md). Bootstrap Maven on Java 25, define the point Protobuf messages, and verify generated bindings for present empty values and missing results. Record the chosen dependency versions and the available JNI checks. M1-01b then implements the committed point path.

**Open decisions.** Placement, cursor lifetime, retry parameters, version pins and the cross-group read protocol are proposed or unresolved. Maintain the strong-read and snapshot intents while evaluating them. Escalate a change to scope, baseline or guarantee when a concrete trade-off requires it.

**Workflow availability.** All six project skills are available in `.agents/skills/`. For a fresh checkout, follow [harness setup](../HARNESS_SETUP.md) including hidden directories.
