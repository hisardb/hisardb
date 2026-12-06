# Follower install notification, observed live (M1-02e3)

Question: in the node's profile, does Ratis 3.2.1 call `notifyInstallSnapshotFromLeader` on a follower that needs a purged prefix, with which arguments and cadence, what do a pending, a failed and a completed answer do, and can an extra service share the Ratis peer endpoint? [ADR 0003](../adr/0003-follower-checkpoint-install.md) rests on the answers.

Setup: `PointInstallNotificationIT` runs three voters with 16 KB segments and purge up to the snapshot index. One follower is isolated at index 12, 300 writes follow, the other two checkpoint, and the leader's first retained entry becomes 465. After the network heals, the follower's state machine answers each notification as the scenario says. A recording hook (`RatisPointStateMachine.InstallObserver`) logs the callbacks. `RatisPeerServiceHostingIT` answers the hosting question on a single-peer group. Java 25.0.2, macOS ARM64, one run of each scenario.

## Results

| Observation | Result |
| --- | --- |
| The node's profile before this task | The peer interceptor rejected the InstallSnapshot RPC with UNIMPLEMENTED, so no notification ever reached the follower. That, and not only the default state machine, is why the follower of M1-02e1 stalled. An internal switch (`hisardb.point.follower.install`, default off) now lets the RPC through. |
| Delivery | With the RPC allowed, the follower is notified about 3 to 6 seconds after healing. The call comes on a gRPC executor thread, not the state machine updater. Arguments: role `FOLLOWER`, the leader id in the follower info, and the leader's first retained entry as a term and index (here term 1 or 2, index 465). |
| Pending answer | One notification, no repeat in 12 seconds. The follower stayed at flushed, committed and applied 12. One notification is in flight until its future completes. |
| Failed answer | An immediate failed future is retried at once: 4988 notifications in 12 seconds, about 400 per second, on several executor threads. A failing attempt must never fail its future promptly. |
| Completed answer with term and index (first, first minus 1) | `pause()` was called on the same gRPC thread. Within the next 8 seconds `reinitialize()` was not called. The follower's flushed and committed indexes jumped to 464 while its applied index stayed 12. Ratis therefore synchronizes the follower's log and commit index to the answered position as soon as it consumes the future, before the state machine has reloaded anything. |
| Service on the peer endpoint | The services customizer runs once with the types ADMIN, CLIENT and SERVER on one builder. A service built from Ratis's shaded gRPC types, with a byte array marshaller, answered a call from the project's unshaded gRPC client on the peer port. A transfer service is feasible without a second port, and its messages have to be framed by hand as serialized Protobuf bytes. |

## Consequences for the design

1. The notification path works and needs the interceptor to admit InstallSnapshot only when installation is enabled. The profile keeps the default off until M1-02e5.
2. Completing the future is the point of no return for the follower's Raft state. The checkpoint at the answered position must already be durable and discoverable by restart, as the ADR requires. The observed `committed=464, applied=12` is exactly the state a restart must reconcile.
3. A failed attempt must not complete its future with a failure immediately. Retry inside the attempt with a bounded backoff, or leave the future pending and let the operator or a deadline act.
4. What drives `reinitialize` after a completed answer is not established. It was not called within 8 seconds even though `pause` was. The fence in `pause` is one candidate, and a wait on the updater is another. M1-02e5 must find out before it implements the reload.

Limits: one run per scenario, a single leader term change possible in the first scenario (the leader id differs between runs), no installation was performed, and the hook answers with a position that no stored checkpoint backs.

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 72 server unit and 41 integration tests. The same tests passed on Linux x86-64 in [CI run 47701181601](https://github.com/sefamertkaya/hisardb/actions/runs/47701181601) for commit c28393a.
