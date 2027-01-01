# Running a node

One process is one node. It reads one YAML file, recovers the voters in its data directory and serves the other nodes and clients. The decisions are in [ADR 0015](../adr/0015-nodes-on-separate-hosts.md).

**What is missing.** Nodes on other hosts need [certificates](#certificates-between-nodes), and so do [clients](#certificates-for-clients). There is no package or image.

```
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb check /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb run /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb found /etc/hisardb/node.yaml
java --enable-native-access=ALL-UNNAMED -cp <class path> io.github.hisardb.node.HisarDb status /etc/hisardb/node.yaml
```

`check` reads the configuration and the [keyspace map](point-reference.md#several-groups-on-a-node) and says whether a node can start with them. It writes nothing. `run` checks the same first. `found` creates a new cluster and is given once. `map` [makes the map](#make-the-map). `status` shows what all nodes and ranges do. `replace` and `delete` [give a range another voter](#replace-a-voter).

## Make the map

The map of a cluster names its groups and the three nodes that first hold each of them. Make it once, before the first start:

```
hisardb map create --nodes node-a,node-b,node-c --groups 12 --output map.yaml
```

- The command writes the file and prints its digest. Every node gets both, in [`map`](#configuration). `hisardb map digest map.yaml` prints the digest again.
- Without `--output` the map itself goes to the standard output, and the digest is in the message on the standard error.
- **It never overwrites a file,** and each call makes a map with new IDs, for another cluster. So keep the file: a node does not start with any other.
- A file that was cut off is refused, because its last line, `epoch`, is missing then.
- It spreads the voters and the preferred leaders: between two nodes their numbers differ by one at most.
- It needs at least three nodes. It warns of IDs that no [certificate](#certificates-between-nodes) can have.

**The number of groups is final.** Splitting or adding groups is not possible.

| | |
| --- | --- |
| **Start with** | Four groups for each node, which is 12 voters on each: `--groups 12` for three nodes, 20 for five |
| **More, up to 16 for each node** | If the cluster will grow. Every group has three voters, so 12 groups can use 36 nodes at most, and voters are [moved](#replace-a-voter) one by one |
| **The price of more** | Each group syncs its own log. With 48 voters on a node, a cluster wrote about half as much as with 12 on a model of fast disks, and about a quarter less on slow ones ([measurement](../research/2026-12-23-m2-placement.md#voters-per-node-on-separate-disks)). Each voter took about 12 threads and 10 MiB before it held data |
| **The price of fewer** | Each group has more data. A new voter gets all of it: 2 GiB took 11.9 to 20.7 s on a small Linux machine, before the pause for writes begins ([measurement](../research/2026-12-26-replacement-pause.md)). A real disk can be slower. The load is spread less evenly, too |
| **The limit** | A node takes 48 voters |

These numbers come from small machines and models of disks. Measurements on real machines follow with [M3-06](../BACKLOG.md).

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
- `clients` may have `connections`, the most connections of clients at once (4,096). It may be fewer because of the [limit of open files](#connections-and-open-files).
- `health.listen` may be outside `127.0.0.1`. It has no TLS and no password, so only those who watch the cluster should reach it.
- Without `peers.tls` all places of nodes have to be on `127.0.0.1`, and `peers.listen` has to be one of the places of this node.
- Without `clients.tls`, `clients.listen` has to be on `127.0.0.1`.
- Nothing unknown is accepted. A reserve that is too small for the log of a voter is refused here and not when the voter starts.

## Certificates between nodes

With `peers.tls` the nodes prove to each other who they are, and then they may be on any host:

```yaml
peers:
  listen: "0.0.0.0:7400"
  address: "{node}.hisardb-peers:7400"
  tls: {certificate: "/etc/hisardb/peer/tls.crt", key: "/etc/hisardb/peer/tls.key", ca: "/etc/hisardb/peer/ca.crt"}
```

- **The certificate is for the ID of the node, not for its host.** The ID is a DNS name in the subject alternative names. A wildcard counts for nothing. So the IDs of all nodes need lower-case letters, digits and hyphens, at most 63, and not digits alone.
- It must state both usages, for servers (`serverAuth`) and for clients (`clientAuth`), and must not be one of a CA. The file has the certificate of the node first, then those between it and its CA.
- The keys of the nodes and of the CA are EC with P-256 or P-384, or RSA with at least 2,048 bits. Connections do not work with others, such as a CA with Ed25519 or a node with P-521. `check` and `run` try a connection in memory and refuse files with which it fails.
- The file of the key is in PEM as PKCS #8 (`BEGIN PRIVATE KEY`) and not encrypted. cert-manager writes that with `privateKey.encoding: PKCS8`.
- **Use a CA of its own for the nodes of each cluster.** Whoever gets a certificate of that CA with both usages and the ID of a node is that node. The CA also keeps apart two clusters whose nodes have the same IDs.
- One certificate with the IDs of all nodes works. It proves only that the caller belongs to the cluster, and one stolen key is then enough to pass as every node.
- All nodes have `tls`, or none. To switch it on in a cluster that runs, stop all nodes, because the two kinds do not understand each other.

A node takes a message only if the certificate of the connection is for the node that the message names as its sender. `check` and `run` refuse files that the other nodes would refuse now, with exit code 78. Only TLS 1.3 is used, and no session is resumed.

### Renew certificates

**Put the new files in the place of the old ones.** A restart is not needed. The node looks at its files every 10 s and loads them if all of them can be used: the same rules count as at the start. Otherwise it goes on with what it has, and its log, `hisardb status` and a metric say why. If the certificate is there before its key, the node waits for the key.

After a change every new connection uses the new certificate. The node also replaces the connections that it has, to one node after the other. It first asks the other node over a new connection, and keeps the old one if that does not work. So certificates that come before the others trust their CA do not stop a group as long as its connections hold. A new connection fails meanwhile, also the one for a copy of a checkpoint or for a replacement, so finish the first step below soon. A node also replaces its connections to one that has a new certificate itself.

**Exchange a CA in three steps:**

1. Put both CAs into the CA file of every node.
2. Give every node a certificate of the new CA.
3. Wait until `hisardb status` shows `not needed by any node` below the old CA. Then take it out of all CA files. If a node of the map is gone for good, `status` says that nothing is known of it. It may be ignored if its voters were replaced. Look on a node that is just being prepared as a replacement yourself: `status` does not know it yet.

```text
certificate of node-0 for other nodes: ends at 2027-01-29T21:31:56Z
CA of the nodes CN=old, SHA-256 0bf5..., ends at 2027-02-01T00:00:00Z
  needed by node-1 (its certificate), node-0 (a connection from node-1)
CA of the nodes CN=new, SHA-256 8ac0..., ends at 2028-02-01T00:00:00Z
  needed by node-0 (its certificate), node-1 (a connection from node-0)
```

If the old CA leaves too early, the others refuse a node that still uses its old certificate, also on connections that are open. It comes back by itself once it has loaded a new one. The other two voters of each range go on meanwhile.

**When a certificate or its CA ends,** open connections go on and new ones fail. A group then keeps its leader, but may not get another one. The node warns in its log from 14 days before the end, once a day, and `status` says `ENDS SOON` or `ENDED`. New files heal it without a restart. `status` and `found` work with files that have ended, but a node does not start with them.

**Limits.** A node refuses a caller whose CA has left its file. But it goes on with a connection that it opened itself while the other node still shows a certificate of that CA: `status` names that node below `are not renewed`, and the connection is replaced as soon as a new one works. So after an exchange because of a stolen key, look for that line and restart the node that shows it. A removed CA does not cut the answer to a request that is under way, for example a checkpoint that is being copied. To shut out one stolen key, exchange the CA: there is no list of revoked certificates.

## Certificates for clients

With `clients.tls` clients may be on any host, and each needs a certificate. No setting turns that off:

```yaml
clients:
  listen: "0.0.0.0:7500"
  tls: {certificate: "/etc/hisardb/client/tls.crt", key: "/etc/hisardb/client/tls.key", ca: "/etc/hisardb/client/ca.crt"}
```

- **The certificate is another one than between nodes.** It has the ID of the node as a DNS name too, but is only for servers: `serverAuth`, and not `clientAuth`. The certificate of a client is only for clients. One without usages, with `anyExtendedKeyUsage`, for both, or with the right to sign others is refused on both sides. So nobody passes as a node with the certificate of a client.
- `ca` has the CAs of the **clients**. The clients have a file with the CA of the node ([connecting a client](connecting.md)).
- **Use a CA for the certificates of the nodes that signs nothing else.** Then a mistake with the certificate of a client does no harm, also if a client in another language does not check the usages.
- The CAs of the clients must be separate from those in `peers.tls`: none of one side may be one of the other, have the same key or sign for it. A client could otherwise make itself a node. The node checks this whenever one of the files changes. If both have the same root above them, leave that root out of the certificate files of the nodes, or the node refuses them.
- **Only networks that you trust should reach the ports of a node,** for example with a NetworkPolicy ([why](#connections-and-open-files)).
- **Whoever has a certificate of a CA in `ca` can read and write everything.**

New files are loaded as [between nodes](#renew-certificates), and `status`, the log and the metrics `hisardb_client_certificate_…` tell about them. The end of the CA of the node itself is not known here, because only the clients have that CA.

**Exchange the CA of the clients:** put both into `ca` on all nodes, give the clients new certificates, and take the old one out. A client goes on with its open connection and its old certificate until then. `status` shows how many connections need a CA. **It cannot know clients that are not connected now.** When the old CA is gone, a client is refused at its next call and connects anew; its calls that were under way may end with `UNAVAILABLE`.

**Exchange the CA of the nodes:** first all clients trust both, then the nodes get new certificates, then the clients drop the old CA. The nodes do not see whether all clients are ready.

## Connections and open files

Connections and the data files share the file descriptors of the process. If a file cannot be opened, [the process ends](../adr/0007-local-storage-io-errors-fail-stop.md). So each port takes only so many connections, and more than half of the descriptors are left for the disk:

| Port | Most connections at once | But at most |
| --- | --- | --- |
| Clients | 4,096, or `clients.connections` | 1/4 of the descriptors |
| Other nodes | 1,024 | 1/8 |
| Health | 256 | 1/16 |

They are counted before TLS. When connections that have not shown a certificate fill the last eighth of a port that wants one, the oldest of them has to leave for each new one. If all have shown one, new ones are refused. So **silent connections do not keep out nodes and clients with a certificate as long as enough places are left.** Every data file of every voter needs a descriptor too, so **allow the process 65,536 open files or more**. With fewer it warns at the start.

What this does not stop:

- If connections with a certificate already take most of the places, silent ones fight for the rest with new clients, and many attempts fail. Set `clients.connections` well above what the clients need.
- Many connections in a very short time, or a slow network: a connection may have to leave before it has shown its certificate. Then it has to be opened again.
- The health port has no certificates. Silent connections can fill it, so that the probes of Kubernetes fail and it restarts the node. It takes about 10 s to end them.
- A Java agent that opens an HTTP server of the JDK before the node starts takes away the limits of the health port.

The metrics `hisardb_connections`, `hisardb_connections_limit`, `hisardb_connections_refused_total` (also those that had to leave), `hisardb_open_files` and `hisardb_open_files_limit` show it, except for the health port.

## Move nodes to other addresses

What is on disk names a node only by its ID, never by a host or port. So all addresses can change without a new voter:

1. Add the new place of each node to `peers.addresses` on all nodes, behind the old one, and restart the nodes one after the other ([how](#restart-all-nodes)).
2. Set `peers.listen` of each node to its new place, and restart them again one after the other. Keep both places in the lists. Wait at least 15 s before the next node, also if `hisardb status` ends with 0 before: until then a follower may still look for a node at its old place, and a range that it leads next would pause for some seconds.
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
| `/metrics` | The text format of Prometheus: whether the node is ready and serves clients, and for each voter whether it serves and leads, its group, and the last log entry that it knows as committed and has applied. With certificates between nodes also `hisardb_peer_certificate_end_timestamp_seconds`, `hisardb_peer_certificate_files_usable` and `hisardb_peer_connections_not_renewed`. The last one also counts a node that is gone, until this node restarts. With certificates for clients also `hisardb_client_certificate_end_timestamp_seconds` and `hisardb_client_certificate_files_usable` |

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

## Replace a voter

A range has three voters. If a disk is lost for good, or a voter should be somewhere else, the range gets a new voter in the place of the old one ([ADR 0014](../adr/0014-membership-change.md)). **HisarDB never does that by itself:** it cannot tell a node that is away for an hour from one that will not come back.

1. **Choose the node** that gets the voter. It must not have a voter of the range already. After a disk was lost it can be the same node with an empty disk. A node that then has more voters than the map gives it needs [`storage.voters`](#configuration). One that the map does not name also needs a place in the configuration of all others: in `peers.addresses`, or by the pattern in `peers.address`.
2. `hisardb status` shows the ID of each range, the ID of the group that it has now, and the nodes of its voters.
3. Give the command **on the node that gets the voter**:

```text
hisardb replace <configuration file> <range ID> <group ID> <node to replace>
```

It copies the state while the range goes on, lets the range go on in a new group with the new voter, and ends with 0 when that voter serves. It says what it waits for, and how much of a large state has arrived. Writes to the range pause meanwhile, for 2.2 to 4.8 s with 2 GiB of data in our [measurement](../research/2026-12-26-replacement-pause.md).

- **It can be repeated with the same IDs** until the range changes once more. If the replacement has happened, it says so and ends with 0. That is why it needs the ID of the group: a command that was meant for an earlier group is refused and cannot replace a second voter.
- **It ends when its caller ends,** for example with Ctrl-C. Nothing is lost, and the same command goes on from there; it may first wait up to a minute for the one before. If the group has ended by then, the change comes to its end without the command. When only the connection to the host breaks, the command may go on there.
- It has no time limit. If the two voters that stay cannot both be reached, it waits and says so.
- Each command replaces one voter. For a lost disk give it once for each range of the node. Several at once on a node run one after the other.
- **A range that lost two disks cannot be repaired,** and there is no command that forces it.

**Delete what is left.** A voter that was replaced on a node that still runs keeps its data and uses space. `hisardb delete <configuration file> <range ID>` on that node deletes it, also if it did not start, and also one that was only prepared by a command that nobody wants to finish. It refuses while the range needs the voter or may need it, for example until the new group has committed an entry. Then try again a little later.

**A voter that was stopped because of a collection.** If a voter meets a committed command that does not fit the definition of its collection, it stops alone, and the other voters of the node go on. That means a mistake in the software of this voter or of others in the range. `status` shows the voter as `stopped`, with the entry and the version, and the log says the same. The voter does not start again with the same version, and a restart or a newer image changes nothing.

**Report it, and keep the directories of all three voters until the report is answered.** The stopped voter may be the only one without the mistake. So give no `delete` before that, also not after a replacement.

- **One voter stopped, and the other two serve:** run a corrected version on its node, or replace the voter as below. The node is not ready, so `status` does not end with 0. Restart the node all the same if the stopped voter is the **only** thing that `status` reports, and take the other nodes only when its voter serves.
- **It stops again with a corrected version:** the other two may be wrong. Do not restart, upgrade or replace any of the three.
- **Voters of different ranges stopped on several nodes:** take these nodes first, one after the other. While one restarts, a range whose stopped voter is on another node may be unavailable.
- **One stopped, and another one is lost for good:** `replace` waits for both that stay. So first start the stopped one with a corrected version, and then replace the lost one.
- **Two voters stopped:** the range is unavailable. Replace nothing. A corrected version on both helps only if they were wrong. If the third one was wrong, they stop again with every correct version, and HisarDB has no command yet that brings the range back.
- **`status` says that the mark is damaged:** no version starts the voter. Replace it if the other two serve.

The nodes check every command before they write it to the log. So only a mistake in HisarDB, or two versions with different rules, can bring this about. No test has met it without causing it on purpose.

**A voter that does not start.** The log of its node says why, and `status` says that the node has no voter of the range. After an I/O error the whole node ends, at every start. First deal with the reason: often no file is damaged, for example if the volume is refused or no other voter can be reached. If the voter is damaged for good, replace it on another node and then delete it on this one. If `delete` says that the directory itself is damaged, or if the node ends at every start, do steps 1 and 2 instead. To use the same node, do all four:

1. `hisardb status` must show that **the other two voters of the range serve** in its present group. Otherwise stop here: this voter may have the only other copy of the state. **Never do this on two nodes at once.**
2. Stop the node, move the directory `voters/<range ID>` in its data directory away, and start the node.
3. Give the command there, with the ID of the same node as the one to replace.
4. Keep the moved directory until all three voters serve. As long as `replace` was not given, it may be put back into the stopped node, as if the node had only been down. **After that never put it back,** and never any older copy of a disk.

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
| 1 | The node could not start, or did not stop in order. `map`: the file exists or cannot be read or written. `found`, `replace` or `delete` did not finish or was refused, and says why. `status`: do not stop a node now |
| 64 | Wrong command line, also nodes or a number of groups that no map can have |
| 70 | Fail stop, for example after an I/O error, also during a stop |
| 75 | The stop took more than 30 s |
| 78 | The configuration or the map cannot be used. Nothing was written |

## Verification

| Behavior | Test |
| --- | --- |
| A map for each possible number of groups on 3 to 9 nodes has its voters and leaders spread evenly. A file is never overwritten, an incomplete one does not stay after an error, and one that was cut off anywhere is refused | `GroupSpreadTest`, `MapCommandTest` |
| Nodes run and are founded with a map from the command | `NodeProgramIT` |
| Wrong, incomplete or unknown entries are refused and nothing is written | `NodeConfigTest`, `NodeProgramIT` |
| Three processes are stopped and killed one after the other under load: no acknowledged write is lost, and a stopped leader hands its ranges over sooner than a killed one is replaced | `NodeProgramIT` |
| One command founds all ranges and nobody serves before. Interrupted at each step, one more command finishes. Two at once found the cluster once, and never in the same term. A malformed request ends no process. A disk lost meanwhile is noticed, and nothing that has served is founded again | `ClusterFoundingIT`, `NodeProgramIT` |
| A disk is lost under load, and an operator who has only the commands replaces its four voters on the same node. A command that cannot end is cut off, and the same one goes on. Then a voter moves to a fourth node and the old one is deleted. No acknowledged write is lost, and one scan over all groups finds every row, also after restarts. Each node has a certificate of its own. Wrong ranges, groups and nodes are refused | `NodeProgramIT` |
| What a replacement and a deletion do when nodes fail at any step | `ReplaceVoterIT`, `ReplaceFullDiskIT`, `DeleteVoterIT` |
| A node is ready only when it has caught up, and what makes it unready | `ReadinessTest` |
| A disk is lost, another node takes its voters, and then all nodes restart one after the other: each is ready again, and `status` says no while one is away or a follower gets nothing. A node whose voter was replaced is ready, also after a restart | `NodeStatusIT` |
| No certificate, one of another CA, an ended one, one for clients only, one without usages, one that a node has signed, and no TLS: refused by every method of the peer port. So is a node that names another one as the sender. The test compares the methods that it tries with those that are offered | `PeerTlsIT` |
| A node sends nothing to a server with such a certificate, or with one for another node. Files that the others would refuse are refused at the start. No session is resumed, neither by a node that is called nor by one that calls, and TLS 1.2 is refused | `PeerTlsTest` |
| Three processes with a certificate each move to other host names and ports under load, without a new voter or a lost write | `NodeProgramIT` |
| All certificates and the CA are exchanged under load, first in the wrong order: no acknowledged write is lost and no range gets another leader. A CA that leaves too early cuts off one node until it has its new certificate. Certificates of all nodes end and all connections break: the ranges stop, and new files heal them without a restart | `NodeProgramIT` |
| Files that do not fit together are not loaded. A caller whose CA has left the file is refused by every method on an open connection, also in the middle of a stream. An open connection outlives its certificates | `PeerTlsTest`, `PeerTlsIT` |
| A node believes only clients: a certificate that is also for servers, without usages, for anything, that may sign others or is of another CA is refused, and so are files with such a certificate of the node, or with a CA that is not separate from those of the nodes. When a CA leaves the file, an open connection is refused at its next message and ends. A client sends nothing to a server that is not the node | `ClientTlsTest`, `NodeChannelsTest` |
| Both CAs between clients and three nodes are exchanged while clients write: no acknowledged write is lost and no range gets another leader | `NodeProgramIT` |
| 2,048 silent connections to each of the three ports of a node that may have 1,024 open files, under load: the process goes on and has descriptors left, clients and nodes that are connected go on, no range gets another leader, no acknowledged write is lost, and a client with a certificate gets in meanwhile. While others keep filling the ports of two nodes, the third one restarts and gets ready | `NodeProgramIT`, `ClientTlsTest`, `PeerEventLoopsTest` |
| Snapshots over several groups go on while all connections are replaced | `SnapshotRoundsIT` |
| `/live`, `/ready`, `/metrics` and `status` of real processes; each node is stopped and killed as soon as all are ready | `NodeProgramIT` |
| All peer ports change in two rounds of restarts under load: no write is lost and no voter is replaced. A place that leads to another node is refused, and both logs name the IDs. Places that are closed, silent or another node are passed over | `NodeProgramIT`, `NodePlacesTest` |
| A port that is taken ends the start with code 1; a place where the node does not listen and an unknown host are refused | `NodeProgramIT` |
| An empty node creates no voter; a second process with the same directory ends and disturbs nothing | `NodeProgramIT` |
