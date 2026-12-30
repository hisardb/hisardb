# Running a node

One process is one node. It reads one YAML file, recovers the voters in its data directory and serves the other nodes and clients. The decisions are in [ADR 0015](../adr/0015-nodes-on-separate-hosts.md).

**What is missing.** All nodes must be on one host, because peers and clients have no TLS yet (M3-04): every address has to be on `127.0.0.1`. The health endpoint is configured but not served, and there is no command that shows the state (M3-08d). There is no package or image.

```
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb check /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb run /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb found /etc/hisardb/node.yaml
```

`check` reads the configuration and the [keyspace map](point-reference.md) and says whether a node can start with them. It writes nothing. `run` checks the same first. `found` creates a new cluster and is given once.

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
- `peers.address` can hold a pattern with `{node}` for the nodes that `addresses` does not name. Of several places for a node only the first is used until M3-04.
- `storage` may have `voters` (at most 48; the default is what the map gives the node), `reserveBytes` and `headroomBytes` (1 GiB each).
- `memory` may have `blockCacheBytes`, `memtableBytes` (512 MiB each) and `logCacheBytes` (256 MiB). All voters of the node share them. This is not all that the process needs.
- Nothing unknown is accepted. A reserve that is too small for the log of a voter is refused here and not when the voter starts.

## Found a new cluster

1. Start all nodes. Each one says that it serves no clients until the cluster is founded.
2. Give the command `hisardb found <configuration file>` once, on the host of any node and as the user that runs it. It talks to the running node over the socket `control.sock` in its data directory.
3. The command says what it does. At its end all voters exist and all nodes serve clients.

- **All nodes that the map or `peers.addresses` names have to answer.** If one does not within 30 s, the command names it and ends with code 1.
- **It can be repeated.** After an interruption at any point, one more command finishes the work. Voters of an unfinished founding are thrown away first: no client was served by then.
- On a cluster that is founded it creates nothing and only opens the nodes.
- A node that was away at the end hears from the others that the cluster is founded, and opens.
- **Never give it to bring back a cluster whose disks are all lost.** Nothing is left then that could tell the command so, and it founds the ranges anew, without their data.

## Start

1. The node takes the lock of its data directory and opens the endpoint for the other nodes.
2. It recovers all voters of `data/voters` at the same time. **It never creates one.** A node with an empty disk says that it has no data and waits.
3. It serves clients once the cluster is founded, and prints one line that says so.

A voter that does not start is named in that line and in the log, and the others serve. An I/O error ends the process ([ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md)).

## Stop

`SIGTERM` or `SIGINT` stops the node in order:

1. No other node hands it a leadership any more, and it hands its own to other voters, for at most 15 s. What it cannot hand over is elected anew after the process ends.
2. It takes no new requests, and those under way have 5 s.
3. It closes its voters.

After 30 s the process ends as if killed. That loses nothing, but the next start may take longer.

**Do not stop a node while another one is away or still catches up.** A range then waits for the slower voter, or has no majority. Nothing shows yet when a node has caught up (M3-08d).

| Exit code | Meaning |
| --- | --- |
| 0 | Stopped as asked |
| 1 | The node could not start, or did not stop in order. `found` did not finish |
| 64 | Wrong command line |
| 70 | Fail stop, for example after an I/O error |
| 75 | The stop took more than 30 s |
| 78 | The configuration or the map cannot be used. Nothing was written |

## Verification

| Behavior | Test |
| --- | --- |
| Wrong, incomplete or unknown entries are refused and nothing is written | `NodeConfigTest`, `NodeProgramIT` |
| Three processes are stopped and killed one after the other under load: no acknowledged write is lost, and a stopped leader hands its ranges over sooner than a killed one is replaced | `NodeProgramIT` |
| One command founds all ranges and nobody serves before. Interrupted at each step, one more command finishes. Two at once found the cluster once. A disk lost meanwhile is noticed, and nothing that has served is founded again | `ClusterFoundingIT`, `NodeProgramIT` |
| An empty node creates no voter; a second process with the same directory ends and disturbs nothing | `NodeProgramIT` |
