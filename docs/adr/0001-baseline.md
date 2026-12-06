# ADR 0001: Product and technology baseline

Status: Accepted by maintainer; implementation unverified.

Use Java 25, Maven, Apache Ratis, RocksDB JNI, gRPC, Protobuf, YAML and Apache-2.0. Design for Kubernetes/OpenShift with range scan as a first-class capability. Start from a clean implementation, retaining historical ideas only as research inputs. Keep core framework-independent.

Rationale: reuse established consensus and storage primitives; explicit binary API contracts and portable deployment. Costs include native resource lifecycle, coordination complexity and compatibility management.

Not decided: partition strategy, scan consistency protocol, module layout, dependency versions, dynamic topology or compute pushdown implementation. Research may challenge this baseline; protected changes require maintainer approval.
