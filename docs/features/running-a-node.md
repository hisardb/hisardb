# Running a node

One process is one node. It reads one YAML file, recovers the voters in its data directory and serves the other nodes and clients. The decisions are in [ADR 0015](../adr/0015-nodes-on-separate-hosts.md).

**What is missing.** All nodes must be on one host, because peers and clients have no TLS yet (M3-04): every address has to be on `127.0.0.1`. There is no command that replaces a voter (M3-09), and no package or image.

```
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb check /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb run /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb found /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb status /etc/hisardb/node.yaml
```

`check` reads the configuration and the [keyspace map](point-reference.md) and says whether a node can start with them. It writes nothing. `run` checks the same first. `found` creates a new cluster and is given once. `status` shows what all nodes and ranges do.

## Configuration

```yaml
version: 1
node: "node-a"
data: "/var/lib/hisardb"
map:
  file: "/etc/hisardb/map.yaml"
  digest: "<64 hexadecimal digits>"
peers:
  listen: "127.0.0.1:7401"
  addresses:
    node-a: ["127.0.0.1:7401"]
    node-b: ["127.0.0.1:7402"]
    node-c: ["127.0.0.1:7403"]
clients:
  listen: "127.0.0.1:7501"
health:
  listen: "127.0.0.1:7601"
storage:
  voters: 48
memory:
  blockCacheBytes: 536870912
```

- `data` is a directory that exists or whose parent does. A second process with the same directory is refused.
- `peers.address` can hold a pattern with `{node}` for the nodes that `addresses` does not name. A node may have several places. A connection uses one of them; if the right node does not answer there, the next connection tries the next place, and the one that works is kept.
- `storage` may have `voters` (at most 48; the default is what the map gives the node), `reserveBytes` and `headroomBytes` (1 GiB each).
- `memory` may have `blockCacheBytes`, `memtableBytes` (512 MiB each) and `logCacheBytes` (256 MiB). All voters of the node share them. This is not all that the process needs.
- `health.listen` may be outside `127.0.0.1`. It has no TLS and no password, so only those who watch the cluster should reach it.
- `peers.listen` has to be one of the places of this node in `peers.addresses`.
- Nothing unknown is accepted. A reserve that is too small for the log of a voter is refused here and not when the voter starts.

## Move nodes to other addresses

What is on disk names a node only by its ID, never by a host or port. So all addresses can change without a new voter:

1. Add the new place of each node to `peers.addresses` on all nodes, behind the old one, and restart the nodes one after the other ([how](#restart-all-nodes)).
2. Set `peers.listen` of each node to its new place, and restart them again one after the other. Keep both places in the lists. A range may pause for about 5 s in this round, until the others have found a node at its new place.
3. Take the old places out of all files and restart once more. Leave the old places unused until then: a node that restarts tries them first.

A place that two nodes share is refused. So a node can get the old place of another one only in a second move, after step 3 of the first. For a move, write the nodes into `addresses` also if `address` has a pattern, because that gives one place only.

Every request says for which node it is, and each answer says which node gives it. If a place leads to another node, that one refuses, and both logs name the two IDs.

## Found a new cluster

1. Start all nodes. Each one says that it serves no clients until the cluster is founded.
2. Give the command `hisardb found <configuration file>` once, on the host of any node and as the user that runs it. It talks to the running node over the socket `control.sock` in its data directory.
3. The command says what it does. At its end all voters exist and all nodes serve clients.

- **All nodes that the map or `peers.addresses` names have to answer.** If one does not within 30 s, the command names it and ends with code 1.
- **It can be repeated.** After an interruption at any point, one more command finishes the work. Voters of an unfinished founding are thrown away first: no client was served by then.
- Give it on one node. Of two commands at once, one or both end with code 1, and one more command finishes the work.
- On a cluster that is founded it creates nothing and only opens the nodes.
- A node that was away at the end hears from the others that the cluster is founded, and opens.
- **Never give it to bring back a cluster whose disks are all lost.** Nothing is left then that could tell the command so, and it founds the ranges anew, without their data.

## Start

1. The node takes the lock of its data directory, which it creates for its own user only, and opens the endpoint for the other nodes. If one of its ports is taken, it ends with code 1.
2. It recovers all voters of `data/voters` at the same time. **It never creates one.** A node with an empty disk says that it has no data and waits.
3. It serves clients once the cluster is founded, and prints one line that says so.

A voter that does not start is named in that line and in the log, and the others serve. An I/O error ends the process ([ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md)).

## Health

`health.listen` answers plain HTTP. It shows states and numbers, and no keys or values.

| Path | Answer |
| --- | --- |
| `/live` | 200 as long as the process answers, also in a group without a majority: a restart would not help |
| `/ready` | 200 when the node has caught up since its start. Otherwise 503 with one reason per line, in fixed words. `hisardb status` shows the text of a failure |
| `/metrics` | The text format of Prometheus: whether the node is ready and serves clients, and for each voter whether it serves and leads, its group, and the last log entry that it knows as committed and has applied |

A node is ready when

- it serves clients,
- two voters of every range have said since the start that they serve in the newest group that this node knows, and
- it has a voter that serves for every range that names it, and that voter has applied what was committed when it was asked first after its start.

So no node is ready before a second one runs, and one that lost its disk is not ready until another node has taken its voters. A voter that was replaced and one that is only prepared do not count. **A ready node stays ready** when a range loses its leader or another node goes away. It stops being ready when one of its voters stops serving, when a later group names it, and as soon as it is asked to stop.

`hisardb status` asks all nodes. It prints what each node lacks and what the voters of each range do. **Its exit code is 0 only if one node may be stopped now:** every node that has a range is ready, every range has a leader, and each voter gets within 5 s to what its leader had committed. The last part finds a voter that gets nothing any more while its node stays ready. It compares log entries, so it cannot see that in a range to which nothing was written since. A leader that is just moving makes it 1 for a moment, so ask again.

## Restart all nodes

1. `hisardb status` has to end with 0. If a node is missing, repair that first.
2. Stop one node and start it again.
3. Wait until its `/ready` answers 200, and go on with step 1 for the next one.

A node that comes back applies its log since its last checkpoint, and it is not ready before that. Under full load on one shared disk of a Mac this took up to two minutes ([why](../research/2026-12-30-nodes-on-separate-hosts.md#pauses-after-a-stop-or-a-kill-on-one-machine)).

## Stop

`SIGTERM` or `SIGINT` stops the node in order:

1. `/ready` answers 503. No other node hands it a leadership any more, and it hands its own to other voters, for at most 15 s. What it cannot hand over is elected anew after the process ends.
2. It takes no new requests, and those under way have 5 s.
3. It closes its voters.

After 30 s the process ends as if killed. That loses nothing, but the next start may take longer.

**Do not stop a node while another one is away or still catches up.** A range then waits for the slower voter, or has no majority. [`hisardb status`](#restart-all-nodes) tells whether you may.

| Exit code | Meaning |
| --- | --- |
| 0 | Stopped as asked |
| 1 | The node could not start, or did not stop in order. `found` did not finish. `status`: do not stop a node now |
| 64 | Wrong command line |
| 70 | Fail stop, for example after an I/O error, also during a stop |
| 75 | The stop took more than 30 s |
| 78 | The configuration or the map cannot be used. Nothing was written |

## Verification

| Behavior | Test |
| --- | --- |
| Wrong, incomplete or unknown entries are refused and nothing is written | `NodeConfigTest`, `NodeProgramIT` |
| Three processes are stopped and killed one after the other under load: no acknowledged write is lost, and a stopped leader hands its ranges over sooner than a killed one is replaced | `NodeProgramIT` |
| One command founds all ranges and nobody serves before. Interrupted at each step, one more command finishes. Two at once found the cluster once, and never in the same term. A malformed request ends no process. A disk lost meanwhile is noticed, and nothing that has served is founded again | `ClusterFoundingIT`, `NodeProgramIT` |
| A node is ready only when it has caught up, and what makes it unready | `ReadinessTest` |
| A disk is lost, another node takes its voters, and then all nodes restart one after the other: each is ready again, and `status` says no while one is away or a follower gets nothing. A node whose voter was replaced is ready, also after a restart | `NodeStatusIT` |
| `/live`, `/ready`, `/metrics` and `status` of real processes; each node is stopped and killed as soon as all are ready | `NodeProgramIT` |
| All peer ports change in two rounds of restarts under load: no write is lost and no voter is replaced. A place that leads to another node is refused, and both logs name the IDs. Places that are closed, silent or another node are passed over | `NodeProgramIT`, `NodePlacesTest` |
| A port that is taken ends the start with code 1; a place where the node does not listen and an unknown host are refused | `NodeProgramIT` |
| An empty node creates no voter; a second process with the same directory ends and disturbs nothing | `NodeProgramIT` |
