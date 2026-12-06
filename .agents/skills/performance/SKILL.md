---
name: performance
description: Investigate latency, throughput, scan efficiency, memory, storage amplification or recovery performance.
---

# Performance

Define representative workload, data sizes, concurrency, key distribution, hardware, JVM, storage, replication and consistency settings. Use reproducible JMH microbenchmarks and cluster-level benchmarks where appropriate; measure warmup, repeated runs, throughput, P50/P95/P99/P99.9, scan throughput, memory, disk amplification and recovery time as relevant. Compare equivalent guarantees and report variability and raw result locations. Do not invent targets or claim improvements without measurements. Correctness tests remain mandatory.
