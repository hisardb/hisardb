# Product baseline

HisarDB aims to be a production-grade open-source distributed key-value database, a learning vehicle for distributed systems, and a useful deployable product. Applications should be able to store, retrieve, update and delete individual keys and scan ordered intervals. Replication, recovery, sharding and operation on Kubernetes/OpenShift are part of that product. Evaluate these capabilities under the engineering priorities in [AGENTS.md](../AGENTS.md). No performance or production-readiness claim is established yet.

Accepted technology baseline: Java 25 for the server and Java 17 for the client and protocol modules, Maven, Apache Ratis, RocksDB JNI, gRPC, Protobuf, YAML. Apache-2.0 licensing. Core is framework-independent. Bare-metal deployment is not a supported operational target initially.

**Data model** (accepted by the maintainer on December 31, 2026, [ADR 0016](adr/0016-collections.md); [implemented](features/collections.md) except for scans): a cluster has a fixed number of data groups. Applications create collections at runtime, which share them. A collection is `ordered`, with all its keys in one order, or `hashed`, with keys in order inside each partition. There is no API without a collection. Deleting a collection comes after the first release.

P0 target capabilities: collections, Put/Get/Delete, ordered range scan, replication, sharding, snapshot/recovery. P1 candidates: CAS, batch operations, TTL. Explore dynamic rebalancing, transactions, secondary indexes and compute pushdown; do not promise them. Watch and distributed locks are out of initial scope. Compute pushdown is a design consideration now, implementation later unless research shows a compelling prerequisite.

Consistency intent: strong consistency by default, reject operations that cannot meet the required guarantee during quorum loss, and define snapshot-consistent scan semantics. Optional stale reads require explicit semantics and later approval. Cross-shard snapshot consistency is an open design problem, not a Raft feature. Define precise guarantees before publishing them.

Deployment targets: container image, Helm, StatefulSet, persistent volumes, health/readiness, graceful shutdown, metrics, OpenShift compatibility, backup/restore and rolling upgrades. Operator deferred. No arbitrary throughput targets before baseline measurements.
