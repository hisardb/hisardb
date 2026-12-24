# ADR 0013 | One snapshot over several groups: withheld replies and one coordinator

**Status:** proposed (December 24, 2026). The maintainer selected the protocol, withheld replies with shared snapshots, on December 24, 2026, and asked to see this design before any code. Evidence for the choice: [the experiment](../research/2026-12-24-cross-group-snapshot.md). This ADR fills the open part of [ADR 0002](0002-ordered-keyspace-and-replication.md) decision 7.

## What it gives

A scan over any interval reads one state of the whole database, as a scan inside one group does today. Its place in the order of all operations lies between its start and the end of its acquisition. Writes to the scanned keys do not make it fail.

The price is a wait: while a snapshot is taken, the groups it reads apply requests but keep the answers back, normally for about one round trip between the nodes. That wait has a limit in length and in its share of the time.

## The design in short

1. A scan can start on any node. The node hands it to the **one coordinator** of the cluster.
2. The coordinator collects the scans that wait and takes a snapshot for all of them in one **round**. It pins every group they read, waits for all pins, and then tells the groups to let their answers go.
3. A group holds for **one round at a time**. That rule makes the result correct. It does not depend on who coordinates, or on there being only one coordinator.
4. If two coordinators exist for a while, the **older** round wins in every group. Nobody waits in a circle and nobody starves.

## Decisions

### 1. A round

1. **Pin.** The coordinator asks the leader of each group to pin. The leader reserves the pin and commits a marker, as for a scan of one group (ADR 0004 decisions 1 to 5). In the same apply step the leader pins the snapshot and begins to **hold**: the answer to an entry after the marker waits.
2. **Release.** When the coordinator knows all pins that a scan needs, it tells these groups to let go. The leader ends the hold at once, when the message arrives. This needs no commit.
3. **Confirm.** After the release the leader commits a second marker. The scan counts only if that marker commits in the term of the pin, on the same store generation. It proves that no other leader has answered for the group in between.

The experiment ended the hold with the second marker. Ending it with the message saves the others one commit in each round. The confirmation stays, but nobody waits for it except the scan.

A group is released once every scan of the round that reads it has all its pins or has failed. A scan fails if one of its groups refused, did not answer in time, ended its hold early or did not confirm. The other scans of the round go on.

### 2. What a group must do

- **One hold at a time.** A marker of another round does not pin while the group holds. Decision 4 says which of the two rounds gives way.
- **The hold begins with the pin,** in one apply step, before a later entry can be applied.
- **A release counts only for a hold that still runs.** The leader decides in one step whether the limit or the release came first. After the limit the release fails, and the scans of this round that read the group fail.
- **What waits:** the answers to Put, Delete and Get, the result of a repeated mutation, rejections that the state machine decided, and new scans of one group. In the code all of them come from one place, the completion of `RatisPointNode.propose`. The rule there: the answer to entry *i* waits while a hold runs whose marker has an index below *i*.
- **What does not wait:** answers to entries before the marker, pages of a view that was handed out earlier, the markers of rounds, and errors that say only that nothing was proposed or that the outcome is unknown.
- **A leader that loses its role** first marks its hold as failed and then lets the answers go. The new leader holds nothing.
- **A pin that comes too late does not hold.** The coordinator cancels what it no longer wants, and the leader takes no pin for a request that is older than the coordinator's wait. Otherwise a slow marker would begin a hold that nobody ends before the limit.
- **Holding only the answers for keys of the scan is not allowed.** Other keys carry the order between the groups.
- **Status and health** between nodes are not part of the order that clients may rely on. If one of them becomes public, it must not show applied positions or single keys.

### 3. Why this is correct

Give every operation and every scan one point in time:

- A scan *S* gets `L(S)`, the moment of its last pin. Every group of *S* still holds at that moment, because releases are sent only after all pins are known.
- An operation applied outside a hold gets the moment of its apply. One applied during a hold gets the end of the hold, in the order of the applies. Its answer leaves later.

Then:

- *S* has read an operation that was applied before the pin in its group. Its point lies before that pin, since an earlier hold ended before it, and so before `L(S)`.
- *S* has not read an operation applied after the pin. Its point is the end of the hold or later, and so after `L(S)`.
- Each point lies between the start of the operation and its answer. For a scan, `L(S)` lies after its start, because a scan joins a round only before the first marker is sent.
- In each group the points have the order of the applies, because holds do not overlap.

So there is one order of everything that agrees with what each client saw and with real time.

**A change of the leader.** Let the pin be in term *T*. The second marker is sent after `L(S)`. If it commits in *T*, a majority stored it in *T* after `L(S)`. A later leader needs a vote from one of these voters, and a voter that has voted for a later term stores nothing in *T* any more. So the later leader was elected after `L(S)`, and so were its answers. If the marker does not commit in *T*, the scan fails.

[A model](../../scripts/research/cross_group_hold_model.py) tries every order of the steps for six small cases (up to two rounds, three groups, one change of the leader, holds that end by their limit) and random orders for three rounds in three groups. It found no contradiction in 0.9 million states and 188,000 random runs. Each of these six rules, taken out alone, gives a contradiction that the model finds: one hold at a time, the failure of a round that had to give way, waiting for all pins, the second marker, joining only before the first marker, and the failure of a late release. It is a model of the rules and not of the code.

### 4. Coordinators do not collide

**Normally there is one.** The coordinator is the node that leads the first group of the map. Every node knows the map, and Ratis already elects that leader, so nothing new is elected and nothing is stored. A node that receives a scan sends the request there. If that group has no leader, or the leader does not answer within 200 ms, the node asks the leader of the second group, and so on. After five seconds it tries the first one again.

**The scans that wait go together.**

- Scans whose groups do not overlap run in rounds next to each other.
- A scan that needs a group of a running round waits. When these rounds end, all waiting scans that are connected through common groups go in one round.
- While a scan waits, no newer round may take a group that it needs. So it waits for the running rounds and the pause of decision 5, and never for a queue, however many nodes send scans.

**Two at a time are possible** for a moment, for example when a leader changes or a part of the network fails. The result stays correct by decision 2. For progress there is a fixed rule and no pause of random length:

- Each attempt carries its **age**: how long its oldest scan has waited so far, measured by the clock of the coordinator as a duration. Clocks of different nodes are never compared. The number stays the same in all groups for this attempt; the ID of the round decides between equal ages.
- If a marker arrives at a group that holds for a *younger* round, the hold ends as failed, the held answers go out, and the group pins for the older round. If the running round is *older*, the group refuses the marker.
- No round waits in a group for another one, so there is no circle. The oldest round wins in every group. A round that fails keeps its age, so it becomes the oldest.
- A refusal names the other coordinator. The one whose group comes later in the map then sends its scans to the other one. If its nodes cannot reach that one, both go on, and the age keeps it fair.

**Why not something simpler.** A [simulation](../../scripts/research/cross_group_coordinators.py) with 12 groups, 50 scans a second at every node and a round trip of 2 ms between nodes. Its times are assumptions; only the comparison counts.

| Rule | 3 nodes: median / p99 | 12 nodes: median / p99 | Attempts refused (3 / 12 nodes) | Groups hold (3 / 12 nodes) |
| --- | --- | --- | --- | --- |
| Every node coordinates its own scans, random pauses | 74 / 1048 ms | 623 / 3312 ms | 52% / 81% | 39% / 55% |
| The same, the older round wins | 38 / 99 ms | 177 / 310 ms | 53% / 91% | 54% / 88% |
| The same, one group after the other in a fixed order | 246 / 347 ms | 1092 / 1465 ms | 0% / 0% | 100% / 100% |
| **One coordinator, common rounds** | 24 / 65 ms | 26 / 67 ms | 0% / 0% | 29% / 30% |
| **The same with the limit of 25%** | 40 / 148 ms | 42 / 159 ms | 0% / 0% | 18% / 18% |

- *Random pauses:* the time to a snapshot grows with every node that takes scans.
- *Only the age rule, without a common coordinator:* nobody starves, but most work is thrown away and the groups hold most of the time.
- *One group after the other in a fixed order:* no refusals, but the first group holds while all others are pinned.
- *Sharing one hold between coordinators in each group:* can work, but two rounds can each wait for a hold that the other keeps open. It needs a rule like the age as well and is harder to check.

**The price:** the scan start depends on one more node, and a start costs one more round trip if it arrives elsewhere. The coordinator sends two small messages to each group in a round and reads no rows.

### 5. Limits

All numbers are starting values. The acceptance measurement confirms or changes them.

| Limit | Value | What happens there |
| --- | --- | --- |
| Length of one hold | 250 ms, set by the group's leader | The hold ends, the answers go out, the scans of the round that read the group fail and try again |
| How long the coordinator waits for the pins | 150 ms | It gives up on the group that did not answer and releases the others |
| Share of the time that a group holds | 25% | After a hold of *t* the group takes no pin for 3 *t*. The answer to the release says how long, and the coordinator plans the next round with it |
| Answers kept back by a node | 64 MiB | The hold ends as at its limit |
| Time for an acquisition with all attempts | 5 s, or the client's deadline | `UNAVAILABLE` with the reason `SCAN_SNAPSHOT_UNAVAILABLE`; the message names the group that failed last |
| Snapshots | 64 for each group, as today | One round needs one in each group, however many scans share it |
| Views | 1,024 for each group | `SCAN_CAPACITY_EXHAUSTED` |

**A group that stands still** costs the others one wait and not one for each attempt. If a group did not answer in time, the coordinator first sends it a request without a hold. Until that one is answered, scans that need the group wait outside of any round, and all others go on.

The limit is a timer. A process that stands still for longer also holds for longer. That is slow, but not wrong.

### 6. The client

- A new call, `OpenScan`, takes the bounds and the page size. It can be sent to any node. The answer is a list of **parts** in key order: group, bounds, the node that holds the view, and a token.
- The client reads each part with the present `Scan` and its token, in order or in parallel. The pages, tokens and errors stay as they are. A node still sends no client request on to another node; only the start is coordinated.
- `Scan` with a start that reaches over several groups stays refused with `SCAN_CROSSES_GROUPS`. An old client would otherwise take an answer without rows for the end.
- All parts have the 30 seconds of a view, counted from the pin. If one part is lost, for example with its leader, the client starts the whole scan again. Rows it has already read belong to the old snapshot.
- *Alternative:* the node that took the scan reads all parts and passes the rows on. The client is simpler, but every row crosses the network twice and one node carries the load. A client library can hide the parts.

### 7. What changes in storage and compatibility

Nothing in the state format or the log format. Both markers are the present `ScanMarker`. The messages between nodes are new and use the peer endpoint with its identity checks. A change of the map (M2B) must fail the second marker before a new owner answers; that belongs to the design of M2B.

## How we check it

**Correctness,** before the feature is switched on:

1. The model above, and the same steps against the real classes of a group.
2. Histories of clients on a real cluster: chains of writes over the groups, scans of one and of several groups at the same time, from all nodes, while leaders change, processes are killed and the network is cut. A snapshot that is broken, contradicts another one or is older than one that had ended before it began is a failure.
3. Each of the six rules is taken out of the server once. The histories must find it.
4. An independent review of the code against the list in decision 2: every way in which an answer can leave.

**The acceptance measurement:**

- **Processes:** every node is a process of its own, and so is the client load.
- **Network:** every node has its own network namespace, and the kernel delays every packet between them: Raft, clients and coordinator alike. Round trips of 0.5, 2 and 10 ms. This was tried on the Linux runner: TCP measured 0.54, 2.05 and 10.09 ms ([run 51528630017](https://github.com/hisardb/hisardb/actions/runs/51528630017), [script](../../scripts/research/network_nodes.sh)). The servers keep listening on loopback only, as [ADR 0003](0003-follower-checkpoint-install.md) requires until there is mutual TLS; the kernel redirects the connections.
- **Groups:** 12 with three voters on three nodes, and one series with six nodes. A modeled disk for each node, as in M2-01a.
- **Load:** none, 100 writes a second in each group, half of what the cluster can write, and writers without a pause. Scans from all nodes at once: over all groups, over 4 neighboring groups that overlap, and inside one group.
- **Faults:** kill the leader of a group during a round, kill the coordinator, cut one node off, slow one disk down.
- At least three machines for each cell. The numbers of each machine are reported, also the bad ones.

| Question | It passes if |
| --- | --- |
| Do scans complete? | At least 99.9% within 5 s without faults, under every load up to half of the write capacity, from all nodes. With writers without a pause the number is reported |
| Do coordinators collide? | Without a fault at most 0.1% of the attempts are refused because of another round. The median time to a snapshot with scans from all nodes is at most 1.5 times that with scans from one node |
| What do the others pay? | The median Put and Get grow by at most one round trip plus 1 ms. No group holds more than 25% of the time |
| What does a fault cost? | One wait of at most the limit plus 50 ms for the writers of other groups. Scans complete again within 2 s after the groups have leaders. No scan that could complete runs into its deadline because others overtake it |
| Is anything left behind? | No pin, hold or view after the last scan has ended |

If one of these fails, I bring the numbers back before the feature is switched on.

**What this measurement does not show:** three real machines in a real network, with switches, lost packets and separate processors. The runner has four processors for all processes. Kernel delays are a real network path with an artificial distance.

## Consequences

- A scan can delay the answers of every group that it reads. That is the reason for the limits.
- The cost for the others grows with the distance between nodes: a hold lasts at least one round trip between the coordinator and the farthest leader. With 10 ms that is more than most writes wait today.
- A group with slow syncs makes the others hold longer, up to the limit.
- A single node starts all scans over several groups. When it fails, they pause until the first group has a new leader or the next node takes over.
- One round over hundreds of groups is as slow as the slowest of them. This design is meant for tens of groups.

## Patents

Withholding acknowledgements to get one point in time over several volumes appears in patents on storage systems (search results only, nobody has read or assessed them). The maintainer decided on December 24, 2026 that this is settled before the first release and does not stop development ([M2-05](../BACKLOG.md)). Clients do not see the protocol, so it can be replaced by the validated double collect or by MVCC without a change for them.

## Steps

1. **M2-02a** The hold in one group: pin, release, limit, share, age; every answer goes through it.
2. **M2-02b** The coordinator: rounds, collecting scans, a slow group, taking over.
3. **M2-02c** `OpenScan`, tokens, shared views, examples for clients.
4. **M2-02d** Histories with faults, and the six broken servers.
5. **M2-02e** The acceptance measurement.

Until d and e have passed, `OpenScan` is switched off and a scan over several groups is refused as today.
