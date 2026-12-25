# ADR 0013 | One snapshot over several groups: withheld replies and one coordinator

**Status:** accepted by the maintainer on December 24, 2026, with the new call `OpenScan` (decision 6). For the acceptance measurement, separate processes on one machine with a delay made by the kernel are enough; a measurement on real machines follows in M3, before the first release ([M3-06](../BACKLOG.md)). The time that a client has to read all parts ([decision 6](#how-long-a-client-may-read-m2-06)) was accepted on the same day, with a condition for the return to the preferred leader. The maintainer had selected the protocol, withheld replies with shared snapshots, before and asked to see this design before any code. Evidence for the choice: [the experiment](../research/2026-12-24-cross-group-snapshot.md). An independent review, in three rounds, found no fault in the safety argument, but three ways in which coordinators could block scans, and a limit that shut a slow group out. Decisions 4 and 5 have the corrected rules. This ADR fills the open part of [ADR 0002](0002-ordered-keyspace-and-replication.md) decision 7.

## What it gives

A scan over any interval reads one state of the whole database, as a scan inside one group does today. Its place in the order of all operations lies between its start and the end of its acquisition. Writes to the scanned keys do not make it fail.

The price is a wait: while a snapshot is taken, the groups it reads apply requests but keep the answers back, normally for one round trip between the nodes plus the difference between the fastest and the slowest commit of these groups. In the simulation with a round trip of 2 ms a hold lasts 3.3 ms in the median, 4.9 ms on average and 29 ms at p99. That wait has a limit in length and in its share of the time.

## The design in short

1. A scan can start on any node. The node hands it to the **one coordinator** of the cluster.
2. The coordinator collects the scans that wait and takes a snapshot for all of them in one **round**. It pins every group they read, waits for all pins, and then tells the groups to let their answers go.
3. A group holds for **one round at a time**. That rule makes the result correct. It does not depend on who coordinates, or on there being only one coordinator.
4. If two coordinators exist for a while, every scan keeps **one number** for all its attempts, and every group serves the lowest number first. Nobody waits in a circle and nobody starves.

## Decisions

### 1. A round

1. **Pin.** The coordinator asks the leader of each group to pin. The leader reserves the pin and commits a marker, as for a scan of one group (ADR 0004 decisions 1 to 5). In the same apply step the leader pins the snapshot and begins to **hold**: the answer to an entry after the marker waits.
2. **Release.** When the coordinator knows all pins that a scan needs, it tells these groups to let go. The leader ends the hold at once, when the message arrives. This needs no commit.
3. **Confirm.** After the release the leader commits a second marker. The scan counts only if that marker commits in the term of the pin, on the same store generation. It proves that no other leader has answered for the group in between.

The experiment ended the hold with the second marker. Ending it with the message should save the others one commit in each round; that is not measured yet. The confirmation stays, but nobody waits for it except the scan.

Every attempt has an ID of its own. A marker, a release or an answer of an earlier attempt never counts for a later one.

A group is released once every scan of the round that reads it has all its pins or has failed. A scan fails if one of its groups refused, did not answer in time, ended its hold early or did not confirm. The other scans of the round go on.

### 2. What a group must do

- **One hold at a time.** The marker of another round is refused while the group holds. No round ends the hold of another one.
- **The hold begins with the pin,** in one apply step, before a later entry can be applied.
- **A release counts only for a hold that still runs.** The leader decides in one step whether the limit or the release came first. After the limit the release fails, and the scans of this round that read the group fail.
- **What waits:** the answers to Put, Delete and Get, the result of a repeated mutation, rejections that the state machine decided, and new scans of one group. In the code all of them come from one place, the completion of `RatisPointNode.propose`. The rule there: the answer to entry *i* waits while a hold runs whose marker has an index below *i*. The result of an entry must carry its index for that, which it does not do today.
- **Held answers leave on a thread of their own.** Otherwise the end of a hold would send them all on the thread that applies entries, or inside a lock of Ratis when the leader changes.
- **A held start of a scan gives its page slot back** and takes one again before it reads. Otherwise a few held starts would keep all later pages out, although pages do not wait. A group keeps at most 64 such starts; more are refused with `SCAN_CAPACITY_EXHAUSTED`.
- **What does not wait:** answers to entries before the marker, pages of a view that was handed out earlier, the markers of rounds, and errors that say only that nothing was proposed or that the outcome is unknown. `STORAGE_SPACE_LOW` and `CHECKPOINT_BACKLOG` are such errors: they show how busy a node is, but nothing about keys or order.
- **A leader that loses its role** first marks its hold as failed and then lets the answers go. The new leader holds nothing.
- **A pin that comes too late does not hold.** The coordinator cancels what it no longer wants, also if the cancellation arrives before the request, and the leader takes no pin for a request that is older than the coordinator's wait. Otherwise a slow marker would begin a hold that nobody ends before the limit.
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

[A model](../../scripts/research/cross_group_hold_model.py) tries every order of the steps for six small cases (up to two rounds, three groups, one change of the leader, holds that end by their limit) and random orders for three rounds in three groups. It found no contradiction in 1.58 million states and 175,000 random runs. Each of these five rules, taken out alone, gives a contradiction that the model finds: one hold at a time, waiting for all pins, the second marker, joining only before the first marker, and the failure of a late release. It is a model of the rules and not of the code. It has no repeated attempts and no coordinator that dies; for safety these are rounds that never release.

### 4. Coordinators do not collide

**Normally there is one.** The coordinator is the node that leads the first group of the map. Every node knows the map, and Ratis already elects that leader, so nothing new is elected and nothing is stored. A node that receives a scan sends the request there.

- The coordinator confirms the receipt at once and sends a sign of life every 100 ms until the result is there. Without a confirmation within 200 ms, or without a sign for 300 ms, the node asks the leader of the second group, and so on. A slow scan alone never makes it change.
- If the coordinator is alive but cannot reach a group that the scan needs, it says so, and the node asks the next one in the order of the map. So a network that is cut in part fails a scan only if no coordinator reaches all of its groups.
- After five seconds the node tries the first one again.
- The node that gets the result says so to the coordinator at once. Until then the coordinator is responsible for the views and ends them if the connection breaks; from then on the node is. If this receipt is lost with its connection, the coordinator cannot tell it from a lost result. If the connection ends within 30 s after the result, it ends the views, and the client starts its scan again. After that it leaves them alone, because a view that is still there has a reader.

**The scans that wait go together.**

- Scans whose groups do not overlap run in rounds next to each other.
- A scan that needs a group of a running round waits. When these rounds end, all waiting scans that are connected through common groups go in one round.
- While a scan waits, no newer round may take a group that it needs. So it waits for the running rounds and the pause of decision 5, and never for a queue, however many nodes send scans.

**Two at a time are possible,** for example when a leader changes or the network is cut in part. The result stays correct by decision 2. For progress there is a fixed rule that does not depend on chance:

- A scan gets a **number** when its first coordinator takes it, and keeps it for all attempts, also when another coordinator goes on with it. The number is one higher than the highest that this coordinator has heard of; the ID of the node decides between equal numbers. A round has the lowest number of its scans. No clock is involved.
- Rounds are **ordered** by this number, then by the coordinator that runs them and the ID of its start. So two rounds are never equal, even if a node has given its scan to a second coordinator while the first one goes on, or if a coordinator has started again and counts from the beginning.
- Each group remembers the highest number it has heard of and tells it in every answer. So a coordinator that starts late catches up, and only a few later scans can get a lower number than a waiting one.
- A group has been **asked** by a question or by a marker. A round has been **served** when its release arrives in time.
- Each group **keeps a place** for the lowest round that has asked and has not been served. Until then it pins for no higher one. It also refuses while it holds or pauses, for every round. It says how long.
- When a round ends or its order changes, the coordinator **gives its places back** in every group that does not go on with the same order. Otherwise a scan that has long ended would keep its place.
- A round that was refused in one group releases the others at once. Then it **asks** its groups, without a commit and without a hold, until all of them are free and keep its place. It asks again after the pause that a group named, but at least every 250 ms, and after 10 ms if a group holds or keeps a place for another round. Only then does it send markers again.
- A place is kept for 1 s after the last request for it, so a coordinator that died blocks nobody for longer. A question needs no commit, so a group that does not answer one within 150 ms counts as not reachable. The round then gives its places back, and the scans of that group go to the next coordinator. So a round that cannot succeed does not keep others out.
- A refusal names the other coordinator. The one whose group comes later in the map sends its scans to the other one, if it can reach it.

*Why this ends:* the numbers have one order for all groups. The lowest round is refused only for holds and pauses that run already, and both have limits. After that every group keeps its place, and no other round can pin in between.

*What the review found in the drafts:* first a round carried its age, measured anew for each attempt, and an older round ended the hold of a younger one. An age that was measured later looks older, so two coordinators could end each other's holds until the deadline. Then, with the numbers, a scan that had ended could still keep its place for a second, and two rounds with the same number could refuse each other again and again.

**Why not something simpler.** A [simulation](../../scripts/research/cross_group_coordinators.py) with 12 groups, 50 scans a second at every node and a round trip of 2 ms between nodes. Its times are assumptions; only the comparison counts. The command is `python3 scripts/research/cross_group_coordinators.py 60`.

| Rule | 3 nodes: median / p99 | 12 nodes: median / p99 | Attempts refused (3 / 12 nodes) | Groups hold (3 / 12 nodes) |
| --- | --- | --- | --- | --- |
| Every node coordinates its own scans, random pauses | 75 / 873 ms | 641 / 3594 ms | 52% / 81% | 40% / 55% |
| The same, the lowest number first | 73 / 136 ms | 296 / 436 ms | 51% / 56% | 32% / 32% |
| The same, one group after the other in a fixed order | 244 / 341 ms | 1084 / 1453 ms | 0% / 0% | 100% / 100% |
| **One coordinator, common rounds** | 25 / 67 ms | 26 / 67 ms | 0% / 0% | 29% / 31% |
| **The same with the limit of 25%** | 40 / 157 ms | 41 / 145 ms | 0% / 0% | 18% / 18% |

- *Random pauses:* the time to a snapshot grows with every node that takes scans.
- *Only the numbers, without a common coordinator:* nobody starves, but the time still grows with the nodes, because each of them takes its turn.
- *One group after the other in a fixed order:* no refusals, but the first group holds while all others are pinned.
- *Sharing one hold between coordinators in each group:* can work, but two rounds can each wait for a hold that the other keeps open. It needs a rule like the numbers as well and is harder to check.

**Several coordinators that hear of each other only through the groups:** a [second simulation](../../scripts/research/cross_group_two_coordinators.py) follows the rules above and the limits of decision 5. It has 20 scans a second at each coordinator, a round trip of 10 ms, commits of 12 ms, all times ±30%, and six runs for each case. With all rules every scan completed, except where the table says otherwise. Some cases also ran without the rule that they are about:

| Case | With all rules: median / p99 / longest | Most attempts | Without one rule |
| --- | --- | --- | --- |
| Two coordinators, all 12 groups | 300 / 567 / 631 ms | 3 | |
| The same, one group commits in 100 ms | 1322 / 2535 / 2796 ms | 3 | |
| The same, and 2% of all commits take 60 ms more | 1288 / 4277 / 5240 ms, 99.8% complete | 3 | |
| Two coordinators, 4 of 12 groups | 286 / 554 / 792 ms | 4 | without asking first: p99 2190 ms, up to 112 attempts |
| The same, one group commits in 100 ms | 1018 / 2353 / 2757 ms | 3 | without asking first: 89% complete |
| One coordinator, 4 of 12 groups | 147 / 255 / 378 ms | 3 | without giving places back: p99 1854 ms |
| Three coordinators, one group commits in about 130 ms (scans of the other groups) | 799 / 2615 / 3400 ms | 3 | with a single probe of 150 ms: p99 3468 ms |
| One of two coordinators dies | 308 / 1280 / 1582 ms | 4 | |
| One of two coordinators does not reach one group | 286 / 1243 / 1820 ms | 4 | |
| One scan at two coordinators, each near to another group | 105 / 119 / 121 ms | 2 | the same order for both: 99.5% complete, up to 86 attempts |

So two coordinators at once are slow, above all with a slow group, but no scan waits without end because of another. One coordinator is the normal case. The simulation has no lost messages, no change of a group's leader and no coordinator that starts again.

**The price:** the scan start depends on one more node, and a start costs one more round trip if it arrives elsewhere. The coordinator sends two small messages to each group in a round and reads no rows.

### 5. Limits

All numbers are starting values. The acceptance measurement confirms or changes them.

| Limit | Value | What happens there |
| --- | --- | --- |
| Length of one hold | 250 ms, set by the group's leader | The hold ends, the answers go out, the scans of the round that read the group fail and try again |
| How long the coordinator waits for the pins | 150 ms | It gives up on the group that did not answer and releases the others |
| Share of the time that a group holds, over 10 s | 25% | After a hold of *t* the group takes no pin for 3 *t*, and never for more than three times the limit: a hold that lasts longer than its limit shows that the process stood still. This holds for every round, also for the one with the lowest number. The answer to the release says how long, and the coordinator plans the next round with it |
| Answers kept back by a node | 64 MiB | The hold ends as at its limit |
| Time for an acquisition with all attempts | 5 s, or the client's deadline | `UNAVAILABLE` with the reason `SCAN_SNAPSHOT_UNAVAILABLE`; the message names the group that failed last |
| Snapshots | 64 for each group, as today | One round needs one in each group, however many scans share it. If all are in use, the youngest one that is older than 30 seconds [gives way](#how-long-a-client-may-read-m2-06) |
| Views | 4,096 for each group | `SCAN_CAPACITY_EXHAUSTED` |

**A group that stands still** costs the others one wait and not one for each attempt. If a group did not answer in time, the coordinator first sends it a request without a hold. That request commits a marker, as a pin does. The group comes back into rounds only after **three such requests in a row were answered within 120 ms**. A group that needs about 150 ms would otherwise pass a request now and then, and hold the others up again and again. A much shorter limit would keep out a group that needs 100 ms and was late once. Until then, scans that need the group wait outside of any round, keep no places, and all others go on.

This is a limit of the design: **scans over several groups that include a group whose commits stay near or above 120 ms mostly fail** at their deadline. In the simulation with commits of about 130 ms only 7% to 31% of them completed. Scans of the other groups go on, and so do scans inside that group.

The limit is a timer. A process that stands still for longer also holds for longer. That is slow, but not wrong.

### 6. The client

- A new call, `OpenScan`, takes the bounds and the page size. It can be sent to any node. The answer is a list of **parts** in key order: group, bounds, the node that holds the view, and a token.
- The client reads each part with the present `Scan` and its token, in order or in parallel. The pages, tokens and errors stay as they are. A node still sends no client request on to another node; only the start is coordinated.
- `Scan` with a start that reaches over several groups stays refused with `SCAN_CROSSES_GROUPS`. An old client would otherwise take an answer without rows for the end.
- A view ends 30 seconds after the last sign of its client and at the latest 10 minutes after the pin; [below](#how-long-a-client-may-read-m2-06). If one part is lost, for example with its leader, the client starts the whole scan again. Rows it has already read belong to the old snapshot.
- *Alternative:* the node that took the scan reads all parts and passes the rows on. The client is simpler, but every row crosses the network twice and one node carries the load. A client library can hide the parts.

#### How long a client may read (M2-06)

Accepted by the maintainer on December 24, 2026, after a [measurement](../research/2026-12-24-scan-view-time.md): 30 seconds from the pin are too short for a wide scan, and what a longer time costs on the disk follows the bytes written meanwhile. It replaces the fixed lease of [ADR 0004](0004-single-group-scan.md) decisions 8 and 9 for every view, also for a scan of one group. It is built in M2-02c.

1. **A view ends 30 seconds after the last sign of its client.** A sign is a page of that part or the new call `RenewScan`, which carries the tokens of the parts that wait for their turn. The call commits nothing in Raft: the time only bounds resources, and the correctness of a page comes from the marker of that page.
2. **At most 10 minutes from the pin**, configurable. No sign moves this end.
3. **A limit in bytes for each node.** A view older than 30 seconds is *extended*. The bytes written since the oldest extended view of each group, added over the groups of the node, may be 4% of the volume, configurable. Above it the node ends its oldest extended views until it fits.
4. **No extension without free space.** At the level Low the extended views end, at Critical all views end.
5. **The first 30 seconds keep their rules.** A view that is ended early gives `SCAN_RESTART_REQUIRED` with a detail that names the limit. The 10 seconds after the last page stay too.
6. **The return to the preferred leader waits for scans, but only once and for a fixed time.** The maintainer's condition: scans that follow each other must not put it off for ever. The leader fixes the moment at which the return is first possible in its term.
   - It waits only for views that were pinned before this moment. A later view does not count, whatever its client does, and ends with the return.
   - It waits no longer than the maximum age of a view from this moment, 10 minutes. Nothing moves this end: no new scan, no renewal, no preferred voter that does not qualify for a while, and no hold at the debt bound in between.
   - There is one such wait in a term. If the return fails and is tried again, it does not wait for scans again.
   - An election that the same node wins ends the views but does not move the end of the wait. Only a node that led nothing for as long as a return needs before its first try (one minute) starts anew. A group whose leadership goes from one other node to the next again and again has no bound from this rule.
   - A handover at the debt bound never waits.
7. **A new scan can take the place of an extended view** (maintainer, December 24, 2026). If all snapshots of a group are in use, the *youngest* extended one ends, and its client hears why. The 32 oldest snapshots of the group never end for a new scan. The maintainer's condition: more long scans than places must not end each other in turn so that none finishes.
   - The proposal was that the oldest gives way. That breaks the condition: it always ends the scan that is nearest to its end. In the test of M2-02c4 not one of 200 long scans finished in 80 minutes. The same happens if the youngest gives way but nothing is protected, because new scans then fill all places again and again.
   - A snapshot only moves toward the older ones. Once among the 32 oldest it stays there until its scan ends or meets another limit, so these scans finish.
   - Each group decides alone. No group of a scan is released before all of its pins are known. If the snapshot of another scan is older in a shared group, all pins of that scan were known earlier. So the first 32 scans, by the time at which their last pin was known, are among the 32 oldest in each of their groups. A scan of one group that is captured while a round holds the group can be one place further back.
   - Scans over several groups keep their place less often than scans of one group, because they need it in every group. In the simulation about 1,260 of 200 clients' scans finished in 80 minutes; 5 to 8 of them read three groups, although one of nine attempts to start asks for three; they also find room in all groups less often.
   - Some scans always finish; a scan that lost its place and starts again has no promise. A place becomes free after about 30 seconds at the latest, not after 10 minutes. The price: clients can keep the 32 places for 10 minutes, and other long scans then share the rest.
   - The limit of 4,096 views of a group follows the same rule for scans over several groups, but the 32 oldest snapshots can hold all of these views. Then nothing ends for a new scan, and new scans over several groups wait until one of them ends.

A page has at most 1,024 rows until M2-02 is complete; a higher limit is a task of its own ([M2-07](../BACKLOG.md)).

### 7. What changes in storage and compatibility

Nothing in the state format or the log format. Both markers are the present `ScanMarker`. The messages between nodes are new and use the peer endpoint with its identity checks. A change of the map (M2B) must fail the second marker before a new owner answers; that belongs to the design of M2B.

## How we check it

**Correctness,** before the feature is switched on:

1. The model above, and the same steps against the real classes of a group.
2. Histories of clients on a real cluster: chains of writes over the groups, scans of one and of several groups at the same time, from all nodes, while leaders change, processes are killed and the network is cut. A snapshot that is broken, contradicts another one or is older than one that had ended before it began is a failure.
3. Each of the five rules is taken out of the server once. The histories must find it. A missing second marker shows only if the leader changes inside a round, so the test makes that happen at a fixed point and does not wait for chance.
4. Two coordinators that meet in every order of their steps, with one slow group: both finish.
5. An independent review of the code against the list in decision 2: every way in which an answer can leave.

**The acceptance measurement:**

- **Processes:** every node is a process of its own, and so is the client load.
- **Network:** every node has its own network namespace, and the kernel delays every packet between them: Raft, clients and coordinator alike. Round trips of 0.5, 2 and 10 ms. This was tried on the Linux runner: TCP measured 0.54, 2.05 and 10.09 ms ([run 51528630017](https://github.com/hisardb/hisardb/actions/runs/51528630017), [script](../../scripts/research/network_nodes.sh)). The servers keep listening on loopback only, as [ADR 0003](0003-follower-checkpoint-install.md) requires until there is mutual TLS; the kernel redirects the connections.
- **Groups:** 12 with three voters on three nodes, and one series with six nodes. A modeled disk for each node, as in M2-01a.
- **Load:** none, 100 writes a second in each group, half of what the cluster can write, and writers without a pause. Scans from all nodes at once: over all groups, over 4 neighboring groups that overlap, and inside one group.
- **Faults:** kill the leader of a group during a round, kill the coordinator, cut one node off, cut only the way from the coordinator to one leader, slow one disk down.
- **Two coordinators:** one series in which two coordinators run all the time and cannot reach each other, but both reach all groups, without and with one slow group. In it a scan is moved to the second coordinator while the first goes on, a coordinator is killed, and a place runs out.
- **Pages and slow scans:** continuation pages run during the holds, and one group is so slow that a scan takes longer than 300 ms.
- **Stalls of the machine:** the runner has few processors. A thread in every process measures how late it wakes up. If it was more than 50 ms late, the run does not count, is reported with its cause and is repeated. If HisarDB itself caused it, for example by sending many held answers at once, the run counts. A cell without three valid runs is open, not passed.
- At least three machines for each cell. The numbers of each machine are reported, also the bad ones.

| Question | It passes if |
| --- | --- |
| Do scans complete? | At least 99.9% within 5 s without faults, under every load up to half of the write capacity, from all nodes. The p99 of the time to a snapshot is at most 500 ms. With writers without a pause the numbers are reported |
| Do scans from many nodes collide? | The median and the p99 of the time to a snapshot with scans from all nodes are at most 1.5 times those with the same number of scans from one node, with three and with six nodes |
| Do two coordinators collide? | In the series with two coordinators at least 99.9% of the scans complete within 5 s, and 99% with a slow group that commits in 100 ms. The p99 is at most 1 s, and 5 s with the slow group (the simulation says 0.6 s, and 2.5 to 4.3 s). No scan needs more than 5 attempts |
| Do the rules for the coordinator work? | With a cut between the coordinator and one leader, scans of that group still complete through another node. A slow scan alone never changes its coordinator. No page is refused because of a hold |
| What do the others pay? | The wait that a hold adds is measured for each request, and its whole distribution is reported. No group holds more than 25% of a window of 10 s, plus one hold at its end. The p99 of Put and of Get grows by at most one round trip plus the p99.9 of a commit without scans. The median alone would say nothing: at most a quarter of the requests waits at all |
| What does a fault cost? | One wait of at most the limit plus 50 ms for the writers of other groups, and none in the next round for the same slow group. Scans complete again within 2 s after the groups have leaders |
| Is anything left behind? | No pin, hold, place or view after the last scan has ended |

If one of these fails, I bring the numbers back before the feature is switched on.

**Result and decision** (maintainer, December 25, 2026): the [measurement](../research/2026-12-25-snapshot-acceptance.md) is closed with what it shows, and `OpenScan` stays off until [M3-06](../BACKLOG.md) has passed.

- **The p99 of 500 ms up to half of the write capacity** was not shown: that load fills the four processors of the runner. M3-06 measures it on real machines.
- **When the node of a coordinator dies,** the criterion is the recovery after the groups have leaders again: scans complete within 2 s from then on. The limits for the share of completed scans and for the p99 do not apply to that case, because no scan over all groups can complete while a group has no leader. With one coordinator this was kept. With two coordinators the time was not taken separately, so M3-06 takes it.

**What this measurement does not show:** three real machines in a real network, with switches, lost packets and separate processors. That is measured in M3 ([M3-06](../BACKLOG.md)). The runner has four processors for all processes. Kernel delays are a real network path with an artificial distance.

## Consequences

- A scan can delay the answers of every group that it reads. That is the reason for the limits.
- The cost for the others grows with the distance between nodes: a hold lasts about one round trip between the coordinator and the farthest leader, and longer if the commits differ. With 10 ms that is more than most writes wait today.
- A group with slow syncs makes the others hold longer, up to the limit.
- A single node starts all scans over several groups. When it fails, they pause until the first group has a new leader or the next node takes over.
- One round over hundreds of groups is as slow as the slowest of them. This design is meant for tens of groups.

## Patents

Withholding acknowledgements to get one point in time over several volumes appears in patents on storage systems (search results only, nobody has read or assessed them). The maintainer decided on December 24, 2026 that this is settled before the first release and does not stop development ([M2-05](../BACKLOG.md)). Clients do not see the protocol, so it can be replaced by the validated double collect or by MVCC without a change for them.

## Steps

1. **M2-02a** The hold in one group: pin, release, limit, share, places; every answer goes through it. Built: [feature document](../features/point-reference.md#holding-the-answers-of-a-group).
2. **M2-02b** The coordinator: rounds, collecting scans, numbers, a slow group, taking over. Built: [feature document](../features/point-reference.md#one-coordinator-for-snapshots-over-several-groups).
3. **M2-02c** `OpenScan` and `RenewScan`, tokens, shared views, the time and the limits of a view, the wait before a return to the preferred leader, examples for clients. Built: [feature document](../features/point-reference.md#scans-over-several-groups).
4. **M2-02d** Histories with faults, and the five broken servers. Built: [feature document](../features/point-reference.md#histories-of-snapshots-under-faults).
5. **M2-02e** The acceptance measurement; its open part is M3-06.

Until d and e have passed, `OpenScan` is switched off and a scan over several groups is refused as today.
