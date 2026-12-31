# Point operations and mutation retries

The [Protobuf schema](../../protocol/src/main/proto/hisardb/v1/point.proto) and [generated binding tests](../development/java-build.md) establish the v1 message shapes and binary presence rules. The [point reference profile](../features/point-reference.md) records the execution and retry behavior exercised on a local fixed group. Cluster fault, recovery and SDK behavior require further verification. [ADR 0002](../adr/0002-ordered-keyspace-and-replication.md) and the [Ratis read and write trace](../research/2026-12-06-ratis-read-write.md) explain the consensus paths.

## Collections

Every key belongs to a [collection](../features/collections.md) ([ADR 0016](../adr/0016-collections.md)). Put, Get and Delete carry these fields besides those in the table below. On a node they are required. Only a group without collections, which tests of the layer below have, takes a request without them.

| Field | Content |
| --- | --- |
| `cluster_incarnation` | Also in Get |
| `collection` | The 16-byte ID |
| `group` | The number of the group that holds the key, which the client computes as `point.proto` says |
| `partition` | Only in a hashed collection, and always there. `key` is then the sort key and may be empty |

The node builds the stored key from the collection and the parts of the key. Where this page speaks of the key of a mutation, for its identity and its fingerprint, it means the stored key. So equal keys in two collections are different, and so are two partitions that begin alike.

**Scans.** `ScanStart` carries `cluster_incarnation` and `collection`, and for `Scan` also `group`, which has to hold the whole range. Its bounds are keys of the collection:

| Range | `partition` | `lower`, `upper` | Rows |
| --- | --- | --- | --- |
| An ordered collection | Unset | Keys | By key |
| Inside a partition of a hashed one | Set | Sort keys, which may be empty | By sort key |
| A whole hashed collection | Unset | Not allowed | By the hash of the partition, each with its `partition`. Those of one partition are together and by sort key |

`Scan` lets the group learn the collection first, as Get does. `OpenScan` does not: a group that does not know the collection has an empty part. Each part has the number of its `group`. In an ordered collection the parts come in the order of the ranges with their bounds as keys, and in a hashed one they have no bounds. While `OpenScan` is off, the reason of `UNIMPLEMENTED` is `SNAPSHOTS_DISABLED`.

`hisardb.v1.CollectionService` creates, describes and lists collections. Only the leader of group 0 answers, after a committed marker. A creation is confirmed once its definition is committed there. An outcome that is unknown is settled by the same request again.

| Observation | RPC status or application reason | SDK behavior |
| --- | --- | --- |
| No such collection | `NOT_FOUND` / `COLLECTION_UNKNOWN` | Nothing was proposed. From CollectionService it is final. From Put, Get and Delete it is a hint: ask DescribeCollection with the ID, and go on if the collection exists. |
| The name belongs to a collection with another definition | `ALREADY_EXISTS` / `COLLECTION_EXISTS` | Stop. |
| 1,000 collections, or no room for the definition | `RESOURCE_EXHAUSTED` / `COLLECTION_LIMIT_REACHED` | Stop. |
| The group has not used the collection yet, and no copy of the definition is reached | `UNAVAILABLE` / `COLLECTION_NOT_REACHED` | The request was not proposed. Ask again. |
| Too many requests wait for definitions | `RESOURCE_EXHAUSTED` / `COLLECTION_LOOKUPS_BUSY` | The request was not proposed. Back off. |
| The group knows another collection under the same number, after a wrong restore | `FAILED_PRECONDITION` / `COLLECTION_REFUSED` | Stop. This collection cannot be used in this group. |
| A scan over several groups met rows of the collection in a group that has lost its definition | `FAILED_PRECONDITION` / `COLLECTION_REFUSED` | Stop, and tell the operator: the state of the group is damaged. |
| `group` is not the one that holds the key | `FAILED_PRECONDITION` / `WRONG_GROUP` | Nothing was proposed. The trailer `hisardb-group` has the right number, if the node knows it. |
| The voter here does not lead the group | `UNAVAILABLE` / `NOT_LEADER` | Nothing was proposed. `hisardb-leader` names the leader, if it is known. |
| A request other than a mutation is for another cluster | `FAILED_PRECONDITION` / `CLUSTER_MISMATCH` | Stop. |

The first request for a collection in a group also commits its definition there. That counts like a new value for the limits of space and of the log, so such a Get or Delete can be refused with `STORAGE_SPACE_LOW` or `CHECKPOINT_BACKLOG` where others are not.

## Binary API

The `hisardb.v1.PointService` schema defines seven unary gRPC operations. Scan and CloseScan serve the single-group scan of [ADR 0004](../adr/0004-single-group-scan.md) on the leader. Since M1-03e4 they are served by default; an operator can turn them off with `hisardb.point.scan.rpc`, and the server then answers them `UNIMPLEMENTED`. The [scan usage guide](../features/scan-usage.md) shows tested Java examples. The schema assigns the field numbers and generates Java messages and stubs at build time.

| RPC | Request fields | Successful response | When the operation takes effect |
| --- | --- | --- | --- |
| Put | `key`, present `value`, `cluster_incarnation`, `mutation_id` | Empty acknowledgement | At the committed command's place in the owning group's order. Reply after ordered durable application. |
| Get | `key` | Explicit result with either a present `bytes value` or a missing marker | Observe one committed prefix during the logical read. The reference path commits a fresh marker and captures the value during ordered apply. |
| Delete | `key`, `cluster_incarnation`, `mutation_id` | Empty acknowledgement even if the key was missing | Same ordering and acknowledgement rules as Put. |
| Scan | `start` (optional inclusive `lower`, optional exclusive `upper`, `limit` of 1–16,384 rows) or `continuation` | Rows in ascending key order and, unless the view is known to hold no further row, a `continuation` token. A page with a token can be empty | Every page reads one view captured when the scan's committed marker applied on the serving leader. Each continuation commits a fresh marker in the same leadership term. |
| OpenScan | `start` as for Scan | One part for each group of the interval, in key order: `group_id`, `node`, its interval and a `token`. Only with `hisardb.point.snapshots.enabled`, otherwise `UNIMPLEMENTED` | One moment between the request and the response, the same for all parts ([ADR 0013](../adr/0013-cross-group-snapshot.md)). The rows are read with Scan at the node of the part. |
| RenewScan | 1–1,024 `continuations` | For each one the time that is left, or why its view has ended | Commits nothing. The view stays for another 30 seconds, at most until 10 minutes after its start. |
| CloseScan | `continuation` | Empty acknowledgement, also for an unknown or closed view | Releases the view at once instead of at lease expiry. |

Put replaces the full value. Get of a missing key is successful with the missing arm of the response. Use a `oneof` such as `bytes value` and an empty missing message. The value arm with zero bytes is a stored value. An unset result arm is a protocol error for a client that recognizes neither arm. Use explicit presence for Put's value and reject an omitted value.

Keys contain 1–1,024 bytes. Values contain 0–1,048,576 bytes. These initial v1 limits are design defaults. Check raw byte lengths before admission and cap the decoded RPC message at 2 MiB. Cover the corresponding gRPC and Raft command budgets in M1. Compare keys using unsigned lexicographic order, placing the shorter matching prefix first. The ordered vector `00 < 0000 < 00ff < 01 < 7f < 80 < ff < ff00` covers unsigned comparison and prefixes. A zero-length key is invalid. Bytes pass through without text decoding, normalization or locale rules.

### Scan input rules

A request sets exactly one of `start` and `continuation`. A set bound holds 1–1,024 bytes; an unset bound is unbounded, and a set empty bound is invalid. Bounds compare in the unsigned order above. Equal bounds describe an empty interval and return an empty final page without consensus. A lower bound above the upper bound is invalid. The limit is required, because an omitted `uint32` reads as zero, and must lie in 1–1,024. A token is opaque to clients. Version 1 holds the scan ID, the exclusive last key and an HMAC-SHA256 under a key of the issuing process (ADR 0004 decision 6). A token that does not parse is invalid; a token of another version, process or store generation requires a new scan.

## Mutation identity and expiry

One logical mutation is identified by the tuple (cluster incarnation, exact key bytes, mutation ID). The 16-byte cluster incarnation is fixed for a live cluster history and provisioned to the SDK before mutations. A destructive rollback or independent restore provisions a fresh incarnation outside the restored history before any group serves. Fence the old deployment operationally before switching its endpoints. Normal leader changes, peer restart and in-place snapshot install preserve the incarnation. Old SDK handles remain bound to their original incarnation even if the endpoint changes. Validate incarnation and ownership at admission and when applying commands. Reconfiguration with ownership transfer must carry the relevant outcome records and expiry state or define an explicit fencing protocol before enabling it.

Use a binary RFC 9562 UUIDv7 as the mutation ID. The SDK creates it once per logical mutation, retains the complete immutable request through retries, and allows the caller to save the handle for retry across client restarts. The first six bytes are the unsigned Unix millisecond creation time T. The version and variant must match UUIDv7. Changing the ID, incarnation or key creates a different identity. Repeating the same identity with a different RPC kind or value is a conflict within its supported window. [RFC 9562 §5.7](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.7)

Each group maintains a durable, nondecreasing admission clock W, initialized by a committed bootstrap value. The owner includes a server-clock sample in each new mutation command before proposing it. The state machine uses `max(W, sample)` in commit order. Replays use the sample already in the log. Client timestamps, local wall clocks during apply and reconstructed RPC deadlines cannot advance W. Store W even when a committed admission check rejects the mutation. Normal recovery restores W and replays the committed suffix before serving. A deployment with badly skewed clocks can reject valid-looking requests early or as future-dated. A forward jump can retire IDs early but cannot make retired IDs reusable. The SDK retry deadline is a local budget. The service window is assessed against the committed clock and is not a wall-clock availability guarantee.

For the v1 proposal use a 60,000 ms retention window and a 5,000 ms future tolerance. Use integer arithmetic wide enough for the unsigned 48-bit time plus the window. Validate the structure, incarnation and ownership before advancing W for a mutation command. Compute the remaining checks against the resulting W in this order:

1. If `T + 60,000 <= W`, return `MUTATION_EXPIRED`. The outcome of an earlier attempt may be unknown. Even an identity whose result has been collected cannot enter as new.
2. If `T > W + 5,000`, reject this attempt as `MUTATION_TIMESTAMP_AHEAD`. A later attempt with the identical identity may be admitted as W advances.
3. If a result exists for the tuple, return the recorded outcome for the same input or return `MUTATION_ID_CONFLICT` for different input. Canonical binding covers operation kind and exact decoded key and value bytes with unambiguous lengths and a fixed fingerprint format. Use SHA-256 as the compact v1 representation and record its collision-resistance assumption. Keep the fingerprint stable across wire encoding and internal command versions.
4. For a fresh identity, apply the operation and persist its result alongside data, W and the applied position in one synchronous batch. Use one outcome row per admitted mutation. A deduplicated command can advance the application position and W without applying the mutation again.

Order expired records by (expiry, outcome key) for deterministic cleanup. Prune at most 256 expired records per valid committed mutation attempt, including attempts rejected at capacity. With an initial budget of 65,536 stored outcome rows per group, a fresh identity at capacity after this cleanup returns `RETRY_CAPACITY_EXHAUSTED`. Serve matching unexpired duplicates even at capacity. Never evict unexpired results to admit new writes. Use deterministic logical row counts and bounded record fields. A local disk-full error fences the replica. It does not determine semantic capacity. Persist the occupancy, expiry index and outcome changes atomically with the applied position. The policy version, W and outcome state travel together in checkpoints. M1 must measure admission availability, storage overhead and cleanup costs for the chosen profile, including behavior after wall-clock jumps. Extending eligibility after collecting a result is incompatible within the same incarnation.

The safety argument has two cases. Before expiry, a previously applied identity still has a matching outcome record or recovery is fenced. At or after expiry, admission rejects the immutable timestamp even if the result record is gone. A restart, leader change or same-incarnation install cannot roll W backward while serving a later prefix. A backup restore that rewinds history has a different incarnation and cannot accept old handles.

### Canonical v1 fingerprint

Hash the following bytes with SHA-256. The domain prefix is ASCII `hisardb-mutation-v1` followed by a zero byte. Then append the single-byte operation tag (1 for Put and 2 for Delete), the key length as an unsigned 32-bit big-endian integer, and the exact key bytes. For Put append the value length in the same format followed by the exact value bytes. A present empty value contributes four zero bytes. Missing Put values are rejected before fingerprinting. Delete has no value field in the preimage. Incarnation, mutation ID and key scope the lookup separately. A change to field ordering, lengths or domain requires a new fingerprint version with compatible verification of existing outcomes.

The byte vector for Put with key `00ff` and a present empty value is `686973617264622d6d75746174696f6e2d763100010000000200ff00000000`. Its digest is `c24839d036fb3093184773c069fc5179dbb4ce34d57892b3f97187bc3c1e38a9`.

## Deadlines, results and SDK retries

The caller supplies an overall deadline. The SDK can issue serial attempts with backoff bounded by that deadline. Establish a fresh Get marker for a new logical Get. A retry of a read whose earlier response was lost can observe a newer state within the same logical invocation. Mutations use the same identity and payload on every retry. The SDK stops automatic mutation retry once the budget ends, the identity expires locally under its timestamp window, or the service reports a terminal rejection. Unknown outcomes can be retried explicitly with the same handle while eligible. If eligibility has ended, surface unknown outcome so the caller can reconcile against application state. A current Get cannot establish the original outcome when intervening writes are possible.

| Observation | RPC status or application reason | SDK behavior |
| --- | --- | --- |
| Put/Delete durably applied or a retained matching outcome found | `OK` | Return acknowledgement for the logical mutation. |
| Get finds an empty value or misses | `OK` with present zero-byte value or missing arm | Preserve the distinction in the SDK. |
| Invalid key, malformed ID, omitted Put value or invalid field length | `INVALID_ARGUMENT` | Correct input for a new call. This attempt was rejected before mutation. |
| RPC exceeds transport or decoded-message limit | `RESOURCE_EXHAUSTED` | Fail this attempt. Do not mistake a generic transport rejection for an application outcome. |
| No usable leader, role change or transient quorum failure | `UNAVAILABLE` | Retarget within budget. Treat mutation outcome as unknown unless an explicit pre-admission reason proves this attempt had no effect. |
| RPC deadline, cancellation, lost reply or storage failure after possible submission | `DEADLINE_EXCEEDED`, `CANCELLED`, transport failure or `INTERNAL` | Preserve unknown outcome if no definite reply exists. A server can continue after a client-side deadline. Retry a transient outcome only with the same mutation handle. |
| Same identity already used with different input | `ALREADY_EXISTS` / `MUTATION_ID_CONFLICT` | Stop. The conflicting payload did not apply. |
| Identity too far ahead | `FAILED_PRECONDITION` / `MUTATION_TIMESTAMP_AHEAD` | This attempt had no effect. Stop automatic retries and allow explicit retry with the same handle. |
| Identity no longer eligible or cluster incarnation differs | `FAILED_PRECONDITION` / `MUTATION_EXPIRED` or `MUTATION_INCARNATION_MISMATCH` | Stop. This attempt had no effect. A previous outcome may remain unknown. |
| Live outcome budget is full | `RESOURCE_EXHAUSTED` / `RETRY_CAPACITY_EXHAUSTED` | This attempt had no effect. Back off within the original budget and reuse the handle. |
| Scan bounds, limit or token structure invalid, or a live view's token altered | `INVALID_ARGUMENT` | Correct the input. A scan has no effect on stored data. |
| Scan view lost: unknown scan ID or token version, another generation, a newer leadership term, NotLeader on a continuation, or a limit of time or space. The trailer `hisardb-scan-ended` names the limit: `NO_SIGN`, `MAX_AGE`, `WRITTEN_BYTES`, `LOW_SPACE` or `SNAPSHOT_LIMIT` | `FAILED_PRECONDITION` / `SCAN_RESTART_REQUIRED` | Start a new scan. Rows already returned stay valid for the old view. |
| Scan pin budget of the serving process is full | `RESOURCE_EXHAUSTED` / `SCAN_CAPACITY_EXHAUSTED` | Back off and start the scan again. |
| Every scan page slot of the serving process is in use (16 requests at once) | `RESOURCE_EXHAUSTED` / `SCAN_PAGE_CAPACITY_EXHAUSTED` | Nothing was proposed. Back off and retry the same request; a continuation keeps its view. |
| Free storage space on the leader is below its level ([ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md)) | `RESOURCE_EXHAUSTED` / `STORAGE_SPACE_LOW` | Nothing was proposed, so this attempt had no effect. Back off and retry with the same handle; any uncertainty about an earlier attempt of the same handle remains. Below reserve plus headroom only Puts are rejected; below the reserve every request that needs consensus is, reads, scan starts and continuations included (a scan of an empty interval is answered without consensus and is still served). Below the reserve the leader also releases its pinned scan views, so a continuation then fails with `SCAN_RESTART_REQUIRED` and the scan starts again once space returns. |
| The leader's replay debt, the Raft log after its last published checkpoint, is at its bound ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md)) | `RESOURCE_EXHAUSTED` / `CHECKPOINT_BACKLOG` | Nothing was proposed, so this attempt had no effect. Back off and retry with the same handle; any uncertainty about an earlier attempt of the same handle remains. At the bound Puts are rejected; past it by a small read allowance, every request that needs consensus is, Deletes, reads, scan starts and continuations included. The leader serves again once a checkpoint publishes. When the leader is also low on space, the rejection reports `STORAGE_SPACE_LOW`. |

A node with several groups ([ADR 0012](../adr/0012-placement-and-ownership.md)) adds these answers. Each carries the reason in the trailer `hisardb-reason` and the epoch of the node's map in `hisardb-map-epoch`:

| Observation | RPC status or application reason | SDK behavior |
| --- | --- | --- |
| The `route` of the request names another map epoch or digest than the node's | `FAILED_PRECONDITION` / `KEYSPACE_MAP_MISMATCH` | Nothing was proposed. Do not retry with this map. |
| The `route` names this map, but a group that does not hold the key | `FAILED_PRECONDITION` / `WRONG_GROUP` | Nothing was proposed. The sender computed the owner wrongly. |
| The leader hands over to the preferred leader of its group | `UNAVAILABLE` / `LEADERSHIP_MOVING` | Nothing was proposed, so this attempt had no effect. Retry with the same handle after a short pause; the refusal ends within about 8 seconds and usually much sooner. If the preferred node fails in that moment, the group elects another leader as after any loss of one. |
| The node has no voter of the group that holds the key | `UNAVAILABLE` / `GROUP_NOT_ON_NODE` | Nothing was proposed. Ask a node that has one; `hisardb-leader` names the preferred leader of the newest group of the range that the node knows, which may be a node outside the map. |
| The Raft group that held the range has ended, and the range goes on in another one ([ADR 0014](../adr/0014-membership-change.md)). | `UNAVAILABLE` / `GROUP_ENDED` | This attempt had no effect; any uncertainty about an earlier attempt of the same handle remains. Retry with the same handle. |
| The interval of a scan reaches over the range of one group | `FAILED_PRECONDITION` / `SCAN_CROSSES_GROUPS` | Use OpenScan. Scans of each range by itself are not one snapshot. |
| OpenScan found no moment that all groups share, in 5 seconds or the deadline of the call | `UNAVAILABLE` / `SCAN_SNAPSHOT_UNAVAILABLE` | Nothing is pinned. `hisardb-failed-group` names the group that failed last. Ask again after a pause, at any node. |

A request sets `route` (map epoch, map digest, group ID) when its sender has the map. The group ID is the one in the map. It names the range for ever, also when the range has gone on in another Raft group. Without it the node's own map decides. A mutation of another cluster gets `MUTATION_INCARNATION_MISMATCH` from a voter that serves the key, whatever its route says. A node without such a voter answers `GROUP_NOT_ON_NODE` first, and one whose voter restarts answers `UNAVAILABLE`. An endpoint without a map refuses every request with a route as `KEYSPACE_MAP_MISMATCH` and names no epoch. An `UNAVAILABLE` answer of a voter that does not lead can name the node that does in the trailer `hisardb-leader`. It is a hint: the named node may have lost the role meanwhile. A retry on another node keeps the mutation handle.

A scan has no effect on stored data, so its retries need no identity. A start or continuation that fails with `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `CANCELLED` may be retried with the same request: a continuation keeps its view while the serving node leads in the view's term and the lease lasts, which each page and each RenewScan renews, and a start that was cancelled before its marker applied leaves no view. After the terminal page the view is kept only for a terminal hold of 10 seconds within the lease, to replay a lost terminal response, and it gives way earlier to a new scan when every pin is in use; a replay after that requires a restart. Close a scan whose terminal page was not received with CloseScan when it is abandoned. A storage failure answers `INTERNAL` with no rows, releases the view and fences the serving node.

Stable application reasons are machine-readable, independent of human messages. A rejection of one attempt does not erase uncertainty about an earlier attempt. Reuse one immutable SDK request across attempts. Each new application-level retry submits its own Ratis invocation, so the Ratis transport cache cannot substitute for application-level identity, expiry and payload checks. Retransmission within one Ratis invocation keeps its command and transport identity. [gRPC status codes](https://grpc.io/docs/guides/status-codes/) · [gRPC retry](https://grpc.io/docs/guides/retry/)

## Compatibility

Reserve removed Protobuf field numbers and names. Preserve the meaning and presence rules of existing fields. Add new behavior only when both sides support it. An unknown response arm must fail decoding at the SDK contract level, never appear as a miss. For persistence, use a distinct versioned command envelope, with immutable clock sample, operation kind, identity and decoded operation data. Keep decoders for all command versions that may appear in retained logs and snapshots. Refuse unsupported commands or formats and fence the affected group. Upgrade readers on all replicas before leaders emit a new format. Preserve v1 identity and fingerprint meaning on mixed-version retry. Unknown fields ignored by an older version cannot alter a mutation's meaning without version gating. Snapshot format and command upgrades must carry the dedup policy version and monotonic admission watermark. [Protobuf wire compatibility](https://protobuf.dev/programming-guides/proto3/#updating)

## Acceptance histories for M1

| History | Expected observation |
| --- | --- |
| `Put(00ff, empty)`, Get, Delete, Get, Delete again | Get first returns present empty bytes, then returns missing. Both deletes succeed. |
| Empty key, omitted value, exact byte limits and one byte over each limit | Reject invalid inputs before mutation. Accept valid boundary sizes and preserve every byte. |
| Apply A's `Put(k,1)`, lose reply, acknowledge B's `Put(k,2)`, retry A on a new leader and after snapshot install | The same live handle returns A's prior acknowledgement. Get returns 2. |
| Change A's mutation kind or value, then retry just before and exactly at expiry after cleanup | Before expiry return conflict. At expiry return expired. Neither result changes the current value. |
| Fill the outcome budget, retry an unexpired ID, then submit a fresh ID | The duplicate resolves. The fresh operation receives a capacity error without changing the value. Advancing W on later attempts releases expired slots in bounded batches. Expired IDs cannot reenter. |
| Commit an expiry advance, retire a record, fail over to a leader with a slower clock and replay from a snapshot | Once caught up, expiry still rejects the old identity. Restore into a fresh incarnation rejects the original handle. |
| Drop or cancel the client call before reply and check a lagging or isolated endpoint | A transport failure yields unknown mutation outcome. Any successful Get observes the required committed prefix. |
| Replay a retained command and retry the same request across a compatible wire upgrade | Equivalent Protobuf encodings give the same fingerprint and match the v1 vector. The committed watermark and mutation outcome agree at all replicas. Replay a marker that advances applied position without advancing the watermark. Unknown persisted versions fence the group. |
