# HisarDB roadmap

[Product scope](PRODUCT.md) and [accepted ADR 0001](adr/0001-baseline.md) govern priorities. [BACKLOG.md](BACKLOG.md) owns task status and dependencies. Each milestone below is a target. Passing a gate requires linked evidence.

| Milestone | Deliverable | Exit evidence |
| --- | --- | --- |
| M0 · Research and architecture | Workload comparisons, proposed decisions, explicit point, recovery, routing and scan contracts with failure oracles | Source-level feasibility for one release set. Reviewed point/read/recovery invariants for M1. Named alternatives, resolution gates and a safe exposure boundary for cross-group reads. Protected changes require recorded maintainer decisions. |
| M1 · One durable replicated group | A Java/gRPC vertical slice for Put/Get/Delete and a single-group ordered scan with bounded cursors | Reproducible three-node suite, history checks under failover and minority partition, unknown-outcome retry, crash/replay, snapshot install and cleanup. Verified binary contract and SDK usage examples. |
| M2 · Distributed keyspace | Validated placement, server routing, multi-group operation and SDK behavior | Evidence across two or more independently replicated groups. Verify ownership fencing, point isolation, globally ordered and snapshot-consistent pagination, churn, failover, partial unavailability and typed retry behavior. |
| M3 · Operations and recovery | Deployable image and Helm package, metrics, runbooks, backup/restore and upgrade procedure | Restore a multi-group deployment into a clean cluster, check data and metadata, execute upgrade under load, record Kubernetes and OpenShift results and actual compatibility limits. |
| M4 · Performance and extensions | Reproducible workload baselines and evidence-ranked P1 choices | Report distributions, tail latency, saturation, resource and recovery costs under the verified guarantees. Record implement/defer decisions for CAS, batch and TTL, plus conditions to revisit rebalancing or compute. |

M1 proves the replicated write, read and recovery path with a single owner. Adding routing first would obscure whether a lost value came from consensus, persistence or ownership. M2 adds the second independent log where the common-snapshot problem actually arises. Plan resource limits and operational observability with the contracts, then verify the deployment and whole-cluster recovery in M3. Measure placement skew during research and collect baselines during implementation when possible. M4 supplies the comparable end-to-end measurements for performance claims.
