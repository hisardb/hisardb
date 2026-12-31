# ADR 0001: Product and technology baseline

Status: Accepted by maintainer; implementation unverified.

Use Java 25, Maven, Apache Ratis, RocksDB JNI, gRPC, Protobuf, YAML and Apache-2.0. Design for Kubernetes/OpenShift with range scan as a first-class capability. Start from a clean implementation, retaining historical ideas only as research inputs. Keep core framework-independent.

Rationale: reuse established consensus and storage primitives; explicit binary API contracts and portable deployment. Costs include native resource lifecycle, coordination complexity and compatibility management.

Not decided: partition strategy, scan consistency protocol, module layout, dependency versions, dynamic topology or compute pushdown implementation. Research may challenge this baseline; protected changes require maintainer approval.

**Amended on December 31, 2026** (maintainer decision, M3-11): the modules `hisardb-client` and `hisardb-protocol` compile for Java 17 and run on it, so that programs with an older Java can use them. The server stays on Java 25, and so does the build. The library shows no types of Protobuf or gRPC and embeds both ([ADR 0017](0017-java-client.md)).
