# How HisarDB takes one snapshot over several groups

**Task.** M2-05 in the [backlog](../BACKLOG.md). This is the technical description for the person who assesses the patent question. It says what the software does and what it does not do. It compares HisarDB with no patent and draws no legal conclusion.

**State of the code.** The protocol is built and **off by default** (`hisardb.point.snapshots.enabled` is `false`). Without it, no answer is held, and a scan over several groups is refused. The design is [ADR 0013](../adr/0013-cross-group-snapshot.md), accepted on December 24, 2026. The Git history of the repository shows how both came about.

## The setting

- HisarDB is an ordered key-value database in software. It runs on ordinary servers with ordinary file systems.
- The keys are divided into ranges. Each range is kept by a **group** of three processes on different nodes, which agree on an ordered log of commands with the Raft algorithm. One of them is the **leader**, which answers the clients.
- Each process applies the commands of the log, in order, to its own local store (RocksDB), which can give a read-only snapshot of itself.
- The groups are independent. There is no common log, no common clock and no version number of a key that has a meaning in more than one group.

## The problem

A client wants to read an interval of keys that lies in several groups as it was at one moment. If the groups take their snapshots at slightly different times, a client may have written to one group after its snapshot, learned that this succeeded, and then written to another group before its snapshot. The combined result would show the second write without the first.

## What happens

1. A node takes the request for the scan and hands it to one node that acts as **coordinator**. It collects the scans that wait into one **round**.
2. The coordinator asks the leader of each group for a **pin**.
3. Each leader puts a **marker** into its own log. When the marker is applied, the leader takes a snapshot of its store and, in the same step, begins to **hold**.
4. While it holds, the leader goes on to accept, replicate and apply commands, writes included. It only **keeps back the answers** to commands that come after the marker, reads and writes alike, in its memory.
5. When the coordinator has the pins of all groups that a scan needs, it sends each leader a **release**. The leader then sends the answers that it kept back.
6. Each leader puts a second marker into its log. If that marker commits while the same leader is in office, the pin counts. If not, the scan fails and is tried again.
7. The client reads the snapshots of the groups page by page. Nothing is held during that time.

**Why this gives one moment.** From the last pin to the first release all groups hold. No client can have learned of a command that came after a pin, so all of them can be ordered after that moment without contradicting what a client has seen.

**Limits.** A group holds for at most 250 ms and for one round at a time. After a hold it takes no further pin for three times as long, so over a longer time it holds for at most a quarter of it. If the limit ends a hold early, the scan of that round fails. Rounds are ordered by a number, so that two coordinators cannot keep each other from finishing.

## What it does not do

- It does not stop, delay or queue writes to a disk or to a volume, and no storage device or storage controller takes part. The commands are written and applied during the hold.
- It does not create a snapshot of a volume, a backup or a copy at another site. The result is a read-only view for one scan, which ends with the scan or after a time limit. It does not survive a restart of the process.
- It does not assign sequence numbers or timestamps across groups to writes.
- It does not order the commands of different groups in a common log.

## Where it is in the code

| Part | Class in `io.github.hisardb.point` |
| --- | --- |
| Keeping the answers back, the limit, the pause | `AnswerHold` |
| The snapshot of a group and its lifetime | `ScanRegistry`, `PinnedSnapshots` |
| The coordinator and its rounds | `SnapshotCoordinator`, `SnapshotRouter` |
| The messages between nodes | `SnapshotPeers` |

The behavior in detail is in the [feature reference](../features/point-reference.md#holding-the-answers-of-a-group).

## What else could take its place

Clients see only the call `OpenScan` and its result, so the protocol can be exchanged without a change for them. The [experiment](2026-12-24-cross-group-snapshot.md) describes both alternatives:

- **Validated double collect.** The groups are read without a hold, and then asked whether something in the interval has changed since. If so, the scan starts again. No answer is kept back. Under many writes to the interval, scans are repeated.
- **Several versions of each value** (MVCC) with a common read point. It changes the storage format and the write path, and it was not built.

A release can also leave the protocol switched off. Scans inside one group do not use it.

## What the assessment has to answer

1. May the protocol be distributed as source code and as a program, switched off?
2. May it be switched on, by a user or by default?
3. If the answer to one of them is no, does one of the alternatives avoid the problem?
