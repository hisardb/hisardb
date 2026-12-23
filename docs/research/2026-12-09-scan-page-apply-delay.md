# Scan page delivery and the apply delay (M1-03e1)

**Superseded in part (M1-39, December 23, 2026).** Replies no longer take the monitor, because a stalled apply held them up. The time that this note measures inside the monitor is no longer spent there.

**Question.** The scan RPC builds a page response and writes it to the gRPC stream inside `RatisPointStateMachine.replyWhileReady`, the monitor that `applyTransaction` also takes. Does this delay the apply of writes under concurrent maximum-size (2 MiB) pages, enough to move the serialization out of the monitor (maintainer decision, December 8, 2026)?

**Answer.** No. Writing a 2 MiB page inside the monitor takes 0.45 to 0.65 ms (P50) and about 1.1 ms (P99), and holds the monitor 1.5 to 1.8% of the time at 23 to 37 pages per second. Put latency is the same with 64 KiB pages and with 2 MiB pages at the same page rate. What slows writes is the Raft entry each page commits: with four scanning clients the Put P50 rose from 22 to 41 ms without scans to 64 to 133 ms, whatever the page size. The serialization stays inside the monitor, which keeps the send inside the fence check. The page rate is the cost to bound (M1-03e3).

## Method

[`PointScanApplyDelayProbe`](../../server/src/test/java/io/github/hisardb/point/PointScanApplyDelayProbe.java) starts three voters in one JVM with the scan RPC on and loads 4,096 rows of 8 KiB. For each condition it measures 500 or 1,000 sequential 1 KiB Puts through the leader's gRPC service. The conditions alternate in every round:

- `none`: no scans.
- `small`: four clients scan the loaded range in pages of 8 rows (64 KiB).
- `max`: the same clients use a limit of 1,024 rows, so each page stops before 2 MiB (255 rows, 2,094,127 bytes).

It also measures:

- The time a thread waits for the monitor, sampled every millisecond by calling `replyWhileHealthy` with an empty action.
- The time of each `ServerCall.sendMessage` for a scan response, through a server interceptor. The service calls it inside the monitor.
- The time to build and serialize one maximum-size page outside any lock.

Command, from the repository root after `mvn -B -o -q -pl server test-compile dependency:build-classpath -Dmdep.includeScope=test -Dmdep.outputFile=cp.txt`. In `cp.txt`, the `hisardb-protocol` and `hisardb-ratis-server` jars are replaced by `protocol/target/classes` and `ratis-patch/target/classes`.

```
java --enable-native-access=ALL-UNNAMED -cp server/target/test-classes:server/target/classes:$(cat cp.txt) \
  io.github.hisardb.point.PointScanApplyDelayProbe DIR 4096 8192 500 4 2
```

Environment: macOS, 8 CPUs, APFS, Java 25.0.2, December 9, 2026. Three runs: 3 rounds of 1,000 Puts, then twice 2 rounds of 500 Puts. Each sync write on this machine takes milliseconds, so absolute latencies are high and vary between runs. Only the comparisons within a run carry weight.

## Results

| Run, round | Condition | Pages/s | Page send in monitor P50 / P99 / max | Monitor held by sends | Put P50 / P99 / P99.9 |
|---|---|---|---|---|---|
| 3, 1 | none | 0 | | | 22.3 / 34.3 / 40.5 ms |
| 3, 1 | small | 44 | 0.047 / 0.232 / 0.631 ms | 0.2% | 74.5 / 112.5 / 130.3 ms |
| 3, 1 | max | 37 | 0.466 / 1.087 / 6.100 ms | 1.8% | 64.4 / 114.8 / 122.6 ms |
| 3, 2 | none | 0 | | | 24.0 / 48.2 / 53.1 ms |
| 3, 2 | small | 24 | 0.035 / 0.131 / 0.309 ms | 0.1% | 130.0 / 330.0 / 425.3 ms |
| 3, 2 | max | 23 | 0.646 / 1.056 / 11.653 ms | 1.5% | 132.9 / 241.4 / 491.0 ms |
| 2, 1 | max | 38 | 0.447 / 1.019 / 6.218 ms | 1.8% | 63.5 / 107.9 / 127.5 ms |
| 2, 2 | max | 24 | 0.643 / 1.106 / 14.588 ms | 1.5% | 131.0 / 208.6 / 390.5 ms |
| 1, 1 to 3 | none / small / max | 0 / 24 / 23 to 24 | (not timed) | | about 41 / 130 / 130 ms P50 |

Building and serializing one maximum-size page outside any lock took 0.25 to 0.33 ms (P50) and up to 6.4 ms.

The sampled monitor wait is 0.002 to 0.004 ms at the median without scans, but its P99 is already 14 to 29 ms. Apply holds the monitor across its synchronous store write, so any waiter can wait for a whole write. With scans, each page commits a marker entry that is applied under the same monitor. Across rounds the median wait was 0.003 to 10 ms with small pages and 7.5 to 15 ms with 2 MiB pages. The ranges overlap; a somewhat higher wait with large pages fits the extra 0.5 ms per send. Put latency did not follow.

## Other observations

- A terminal continuation page keeps its view until `CloseScan` or the lease ends, so that a lost reply can be replayed (M1-03d). The probe's clients never close. In round 1 of run 3 they finished about 2.3 scans per second, and within the 30-second lease all 64 pins were in use: 19,331 starts failed with `RESOURCE_EXHAUSTED` / `SCAN_CAPACITY_EXHAUSTED`. With small pages, scans of 512 pages outlived the lease and ended with `SCAN_RESTART_REQUIRED`. Both are designed outcomes. They show that the pin budget depends on clients closing, which the usage documentation (M1-03e4) and the budget work (M1-03e2, M1-03e3) must address.
- Each page is a Raft entry with a synchronous store write on every voter, so scans compete with writes for the log. Four clients at about 23 to 44 pages per second raised the Put P50 by a factor of 3 to 5.5. That is the cost to bound.

## Limits

- One host, every voter and client in one JVM, sharing the CPUs and one disk. Not repeated on Linux.
- The page size changes only the bytes per page, not the number of rows read or the iterator work. The `small` pages read 8 rows and the `max` pages 255.
- The send timer measures `sendMessage`, which serializes into the transport. Network writes that gRPC finishes later on its own threads are outside the monitor and are not counted.
