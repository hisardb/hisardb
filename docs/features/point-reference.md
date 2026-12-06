# Point RPC reference profile

The M1 reference profile runs one fixed Ratis group with loopback-only RPCs and a fresh directory for each voter. It accepts binary Put, Get and Delete through the [v1 schema](../../protocol/src/main/proto/hisardb/v1/point.proto). The integration harness provisions a new group ID and incarnation and submits the incarnation and initial admission clock as a committed bootstrap. Every point operation, including Get, then submits its own Ratis write request to the local node. A missing key returns the missing arm. An empty stored value returns the value arm with zero bytes.

The server uses Apache Ratis 3.2.1 with its default metrics provider, RocksDB JNI 9.10.0, and the gRPC Java 1.86.0 shaded Netty transport. The Ratis log uses synchronous segmented storage. Storage writes the value effect, retry state and term/index together in a WAL-enabled synchronous RocksDB batch. Get captures the value during ordered application before syncing its marker. The point service rejects invalid fields before submission and caps the inbound message at 2 MiB. Application rejections expose the [specified status and reason](../specifications/point-api.md#deadlines-results-and-sdk-retries) through the gRPC status code and the ASCII `hisardb-reason` trailer. A deadline can expire after submission while the command is still eligible to commit.

## Persisted formats

The internal command envelope is independent of the public RPC wire format. It starts with four ASCII bytes `HSDB`, a one-byte version and a one-byte kind. Version 1 uses the fields below. Lengths are four-byte big-endian integers followed by the exact bytes. Clock samples are eight-byte big-endian integers constrained to the unsigned 48-bit millisecond range. The decoder rejects unsupported versions, unknown kinds, malformed fields and trailing bytes.

| Kind | Tag | Fields in order |
| --- | --- | --- |
| Bootstrap | 0 | 16-byte incarnation, clock sample |
| Get | 1 | Length-prefixed key |
| Put | 2 | Length-prefixed key, 16-byte incarnation, 16-byte mutation ID, clock sample, length-prefixed value |
| Delete | 3 | Length-prefixed key, 16-byte incarnation, 16-byte mutation ID, clock sample |

The RocksDB `values` column family uses raw keys and values and the default unsigned bytewise comparator. The `outcomes` family stores each key followed by its 16-byte mutation ID, with the canonical SHA-256 digest as its value. The `expiry` family prefixes this outcome key with the eight-byte big-endian expiry time. The default column family's `point-state` record holds the four-byte format and policy version, 16-byte incarnation, eight-byte term, index and watermark, and four-byte occupancy, in that order. Its watermark is `-1` until a bootstrap commits.

## Verification

Run `mvn clean verify` on JDK 25. The reactor runs the wire, command, RocksDB and Ratis adapter tests, then a [loopback integration test](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointRpcIT.java) through real gRPC and three Ratis voters. The protocol-only build is `mvn -pl protocol clean verify`.

The M1-01b clean reactor build passed 18 unit tests and one integration test on Java 25.0.2 and macOS ARM64. The unit tests cover the published fingerprint vector, command version rejection, contiguous application, persistent marker inspection after orderly close, retry capacity and bounded pruning. The integration test checks omitted values, exact and oversized payloads, empty and missing results, conflicting concurrent retries, and consensus behavior with one and then two closed voters. It also verifies that the peer transport rejects an admin request.

The reference runtime rejects an existing directory and disables snapshots and membership changes. Only the fresh-group harness may initialize a voter. Recovery must establish the identity and completeness of the committed prefix before serving an existing voter. Leader isolation, storage fault injection, restart and snapshot installation remain M1-02 work. Linux and Kubernetes/OpenShift runtime validation remain pending. The integration test runs all three voters in one JVM and verifies behavior on orderly peer shutdown.

## Acknowledgement boundaries

On December 6, 2026, the M1-02a clean reactor build passed 18 unit tests and two integration tests on Java 25.0.2 and macOS ARM64. The acknowledgement test bootstrapped a fresh three-voter group, stopped one follower and verified that the remaining majority could serve Get. It then followed one Put, identified by its full persisted command and log index, across two controlled pauses.

| Held operation | Verified observation |
| --- | --- |
| Remaining follower log flush | The leader had flushed its own log entry. The follower's flush index and the leader's committed and applied indexes stayed below the Put index. The leader's apply gate had not been entered, and the gRPC client was still waiting. |
| Leader's synchronous RocksDB batch | The follower had flushed the entry and the leader had committed it. The batch and its marker were staged, the applied index stayed below the Put index, and the gRPC client was still waiting. |
| Both operations released | Put acknowledged and a fresh Get returned the written bytes. After orderly shutdown a read-only RocksDB inspection found the same value and mutation fingerprint, with a durable marker covering the Put. |

The follower gate blocks in Ratis 3.2.1's inline `DataApi.flush` callback before the synchronous log output flush. The leader gate blocks immediately before the WAL-enabled synchronous RocksDB write. The test observes the gRPC reply and the relevant indexes. Process-kill, restart and storage fault results remain pending. [Ratis log worker](https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLogWorker.java)

```sh
mvn '-Dit.test=PointRpcIT#putWaitsForFollowerFlushAndLeaderBatchSync' verify
```
