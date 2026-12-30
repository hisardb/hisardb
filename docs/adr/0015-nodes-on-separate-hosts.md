# ADR 0015 | Nodes on separate hosts: a program, names and mutual TLS

**Status:** accepted by the maintainer on December 30, 2026 (M3-07), with one addition: how a client verifies a node (decision 4). It carries out [ADR 0003](0003-follower-checkpoint-install.md) decision 9 and amends [ADR 0014](0014-membership-change.md) decisions 3 to 5. Evidence: [note](../research/2026-12-30-nodes-on-separate-hosts.md). An independent review went over three drafts and objected to each, last only to the text of decision 6. All its corrections are included.

## What it gives

- A node is a program with one configuration file.
- Nodes run on separate hosts. Each proves with a certificate which node it is, and nobody else can vote, replicate, read a checkpoint or end a group.
- Clients connect with TLS and a certificate.
- Certificates and CAs are renewed while the node runs.

**Not covered:** rights of single clients, encryption on disk, the image and the Helm chart ([M3-01](../BACKLOG.md)), access from outside a Kubernetes cluster.

## Decisions

### 1. Durable records name a node by its ID, never by a network address

The address of a voter is written to the Raft log, to the steps between groups and into the identity of every checkpoint. It cannot change while the group lives. So it holds only the ID: `hisardb:///node-a`. The configuration of each node says where the others are.

- A node finds the place through a resolver that it registers with gRPC, for Ratis and for its own channels.
- Hosts, ports and domains can change without a new voter. The configuration may name several places for a node, so the new ones are added on all nodes first and the old ones removed last. Nodes restart one after the other, twice.
- With several places, a connection uses one of them. The next connection after a failure tries the next place, and the one at which the right node answered is kept. A list that is always tried from the start does not work: a first place that accepts the connection and stays silent hid the second one for good (tried in the review).
- **Every request names the node that it is meant for, and another node refuses it** with `UNAVAILABLE`, so that the caller connects anew. Ratis messages do that already (`replyId`), but nothing compares it; the calls of HisarDB get it. Without this check a wrong place can reach a node that then counts as two, because a certificate may be valid for several nodes (decision 2). A pod that has taken over the IP of another one has the same effect.
- `127.0.0.1:port` stays allowed for tests, without TLS.
- Today an address must end in a port at these places, which change with it: `Succession.Voter`, `RatisPointNode.loopbackPort`, `PeerServer.requireRoom`, `RatisPointHost.address`.

*Why now:* it changes what is on disk. Before the first release that costs nothing.

*Rejected: a DNS name as the address.* It needs no resolver. But then another domain, namespace or port would mean replacing every voter, and with three nodes there is no fourth to replace them on.

### 2. A certificate is for a node ID

- The certificate has the ID of the node as a DNS name in its subject alternative names, and is valid for servers and for clients. IDs of nodes that use TLS consist of lower-case letters, digits and hyphens, at most 63. Names are compared exactly; a wildcard counts for nothing.
- **Who is called:** gRPC compares the certificate with the ID that was called.
- **Who calls:** the node compares the sender that a message names with the certificate of the connection, for every message. Ratis does not do this. A difference ends the call with `PERMISSION_DENIED` and is logged.
- **There is one place for this check,** in front of all methods of the peer port. Each method states how its sender is read. A method that states nothing, or a message without a sender, is refused. Today six calls pass around the check, `RangePlaces` has its sender in another field than the rest, and the question of `PeerReturn` names none.
- The address of a new voter comes from the sender that the certificate proves, not from the message.
- The peer CA is only for this. Each cluster should have its own: the CA is what separates two clusters with the same node IDs. The checks of the incarnation, the map and the group stay.

One certificate with the IDs of all nodes works as well. It is easier in Kubernetes, where the pods of a StatefulSet share their secrets. It then proves only that the caller belongs to the cluster. The documentation has to say so.

### 3. Certificates are renewed while the node runs

**Loading.** The node looks at its files every 10 s and loads the key, the certificate and the CAs when they change. It keeps what it has and reports it, unless all of this holds: the files can be read, the key belongs to the certificate, the certificate names this node and has not ended, and, on the side of the peers, it has a path to a CA in the node's own CA file. For clients that file holds the CAs of the client certificates, and the one of the node may be another. The last point stops an operator who renews the certificates before the nodes trust the new CA.

**New connections.** After a change the node renews its connections to the others, one node after the other:

1. It opens a connection with the new certificate next to the old one and asks something over it.
2. Only after an answer does it replace the old connection.
3. Without an answer it keeps the old one, reports it, tries again later and goes on with the next node.

In the experiment three voters that simply connected anew, with a certificate that the others did not trust yet, had no leader any more.

**Old keys.** Both endpoints accept only TLS 1.3 and give no session tickets. With tickets, or with TLS 1.2, an old key got in after its CA was removed, because a resumed session is not checked again. The side that connects resumes none either: gRPC keeps sessions by default, and a server with a stolen key could give tickets and go on after its CA was removed (shown by a test in M3-04d).

**A sender whose CA is no longer trusted** is refused at its next message, also on a connection that is open. The status is `UNAVAILABLE`, so that the sender connects anew. With `PERMISSION_DENIED` it stays on the old connection, and in the experiment the voters then had no leader until somebody intervened. Everything that keeps a connection for long has to follow this rule: Ratis through `PeerReturn`, `PeerChannels`, and `SnapshotPeers`, which today keeps a connection until it breaks.

**A CA is exchanged in three steps:**

1. All nodes trust both CAs.
2. All certificates are renewed.
3. All nodes trust only the new CA. This step may begin when `hisardb status` shows on every node that all its connections, in both directions, use certificates of the new one.

**When a certificate ends,** open connections go on, and new ones fail. So a group keeps its leader, but it cannot elect another one if it loses this one: its followers may have no connection to each other. New files heal it without a restart. The node warns from 14 days before the end, in its log and as a metric. The same holds for the end of the CA.

*Rejected: closing connections when their certificate ends.* It would stop all groups at the same moment.

### 4. Clients need TLS and a certificate

- Outside loopback the client endpoint accepts only TLS and only clients with a certificate of the client CA. There is no setting that turns this off.
- **A client verifies the node.** Whoever has a valid client certificate must not be able to pass as a node to another client (condition of the maintainer). Three rules together ensure that:
  - **No certificate is good for both sides.** The certificate of a node on the client endpoint has the extended key usage for servers and not the one for clients. A client certificate has the one for clients and not the one for servers. A certificate without this extension, with the usage "any", or with the right to sign others is good for neither. Each side checks this itself: a client for the certificate of a node, and a node for its own at each load and for that of a client at each connection. The check by the client is the one that protects it, because an impostor never has to show its certificate to a node. The check by the node keeps certificates out that would deceive a client without these rules. In a [test](../research/2026-12-30-nodes-on-separate-hosts.md#a-client-certificate-as-the-one-of-a-server) three TLS clients refused a certificate for clients by themselves, but all three accepted one without the extension.
  - **The name.** The configuration of a client gives the ID and the address of each node. The client accepts only a certificate that has exactly this ID among its DNS names, as between nodes. A wildcard counts for nothing. The CA must give the ID of a node to nobody else.
  - **The CA.** The client trusts only the CAs in its own configuration for this, not those of the system. Every CA in the chain has to come from there too: with the JDK a client certificate that may sign others could otherwise make one for a node (tried in the review). These CAs may differ from the CA of the client certificates, and the documentation recommends a CA for the nodes that issues nothing else. Then a mistake in issuing client certificates does not matter either. Each cluster should have its own, or a node of one cluster could pass as one of another.
- The client also accepts only TLS 1.3, and outside loopback it never falls back to a connection without TLS. The documentation says how a client in another language sets these rules, because HisarDB cannot check there whether they are followed.
- The client CA must be separate from the peer CA, or a client could act as a node. The node refuses files in which a CA of one side has a path to a CA of the other, or the same key. It checks this at each load.
- Every client with such a certificate may read and write everything. Rights for single clients are a later decision.
- An answer that names the leader names its node ID, as today. Clients have the addresses of the nodes in their own configuration.

### 5. One configuration file

YAML, as strict as the file of the keyspace map: nothing unknown, nothing twice.

```yaml
version: 1
node: "node-a"
data: "/var/lib/hisardb"
map:
  file: "/etc/hisardb/map.yaml"
  digest: "<64 hexadecimal digits>"
peers:
  listen: "0.0.0.0:7400"
  address: "{node}.hisardb-peers:7400"
  addresses: {}
  tls: {certificate: "/etc/hisardb/peer/tls.crt", key: "/etc/hisardb/peer/tls.key", ca: "/etc/hisardb/peer/ca.crt"}
clients:
  listen: "0.0.0.0:7500"
  tls: {certificate: "/etc/hisardb/client/tls.crt", key: "/etc/hisardb/client/tls.key", ca: "/etc/hisardb/client/ca.crt"}
health:
  listen: "0.0.0.0:7600"
```

- `address` is a pattern in which `{node}` stands for the ID, so that a new node needs no change on the others. `addresses` names exceptions, with one or more places for a node.
- **Must be equal on all nodes:** the map. Nodes already refuse each other if its digest differs. The switches of the storage profile are committed with the first entry and checked too.
- The internal settings (`hisardb.point.*`) stay out of the file, except those that an operator has a reason to change: the number of voters, the reserve and the headroom of storage, and the memory limits of the process. Everything else keeps its default.
- The whole file, the certificates and the map are checked before anything is written. `hisardb check` does only this.

### 6. An empty node founds nothing by itself

A node that starts without data prepares nothing, serves nothing, says so in its state and waits. `hisardb found` founds the ranges of the map. An operator runs it once, on any node. The voters of each range agree on each other as in ADR 0014 decision 4.

What is new is the founding of a whole cluster with one command, and that it can be repeated. Without more rules a repetition could found a range again whose three disks are gone, empty and next to ranges that have data. Two decisions keep this simple:

- **No node serves clients before the whole cluster is founded.** Until then nothing can be lost.
- **So a founding that was interrupted is not continued. It is thrown away and begun again.**

Every node of the map keeps a durable mark for the incarnation: *none*, *begun*, *finished* or *open*. A mark that cannot be read counts as *open*.

1. **Promise.** The command draws a number: one above those that the nodes know, then the ID of its node, then a random part of its own. Two commands never have the same one. Every node of the map promises to follow no lower number, and no other one with the same first part (two commands at once may draw it), and answers with its mark. Then the command asks each of them once more, because a lost disk forgets the promise. It needs all answers. From then on a node follows the command only while it still knows the promise to exactly this one.
2. **If no node is finished or open,** the cluster is founded anew, in steps of which each needs the answer of all nodes before the next one begins:
   1. Every node ends and deletes the voters of an earlier founding. It answers when that is durable.
   2. Every node takes the mark *begun* and creates its voters.
   3. The voters of all ranges have the first entry of their group.
   4. Every node writes *finished*.
   5. Every node writes *open* and serves clients.
3. **If a node is finished or open,** nothing is created. The others take the mark over, and every node writes *open*. A node without voters has lost its disk, and its voters are replaced.
4. **A node takes over *open*** from any node that has it, also from nodes outside the map, if it has no mark or is finished. So a command that stops during the last step leaves no node closed. A node gets the mark together with its first voter.
5. `replace` is refused on a node that is not open.

Each node checks these rules itself at every step, because a request can be late.

[A model](../../scripts/research/cluster_founding_model.py) tries the orders of these steps, with commands that overlap or stop, and with disks that are lost at any point. No range was founded twice after it had served, no voter with data was thrown away, and one more command always opened the cluster. Each of seven rules, taken out alone, gives a contradiction. It is a model of the rules and not of the code, and it checks no replacement. Its numbers are in the [note](../research/2026-12-30-nodes-on-separate-hosts.md#founding-a-cluster).

**This changes [ADR 0014](0014-membership-change.md#amendment-a-founding-that-is-thrown-away-m3-07).** Decision 4 lets no voter be created again once one has started. Now a voter that has begun may be deleted, record included, as long as its node is not *finished*. The new voters use the ID of the same Raft group. So each founding starts its groups in a term above any that an earlier one can have reached, or a late message of a deleted leader could still be taken. The term comes from the first part of the number, so no two foundings may have the same one (added with M3-08 after its review).

**The limits:**

- If the disks of all nodes of the map are lost, a founding can succeed again, although nodes outside the map may still hold ranges. The command also asks the nodes that `addresses` names. If nobody is left who remembers the cluster, the operator has to use a new incarnation.
- If a range loses two disks between *finished* and *open*, it has no majority, and nothing is founded any more. As long as no node was open, a new incarnation is the way out. `status` shows it.

A node that lost its disk later comes back empty, learns *open* and waits for the replacement of its voters.

*Rejected: continuing an interrupted founding.* The first two drafts did that. The review found cases in which it stopped for good or founded a range twice.

### 7. Start, stop and exit codes

**Start:** configuration, certificates and map; the lock of the data directory; the peer endpoint; the voters; the client endpoint.

**Stop** (`SIGTERM`), in at most 30 s:

1. The node reports that it is not ready, and takes no leadership any more. Otherwise the others would hand a group back to its preferred leader.
2. It hands the leadership of its groups to other voters, several at a time, for at most 15 s. Whatever is left is elected anew.
3. It takes no new requests and lets the running ones end.
4. It closes the voters in order.

If the time is over, the process ends as if killed. That is safe, because every start can deal with a kill; it only takes longer. The chart allows 60 s.

| Exit code | Meaning |
| --- | --- |
| 0 | Stopped as asked. The program sets it, because Java would report 143 |
| 70 | Fail stop, as today, also during a stop |
| 75 | The time for the stop was over |
| 78 | The configuration, a certificate or the map is not usable. Nothing was written |
| Other | A crash |

### 8. Health and commands

- **Health** is plain HTTP on a port of its own, because the probes of Kubernetes have no client certificate. It shows states and metrics, and no keys or values.
- `/live` is about the process only. A group without a majority must not make Kubernetes restart nodes.
- `/ready` tells whether this node has caught up. It is true when the client endpoint is open and every voter that the newest known group of a range names here serves and has applied what was committed when it started.
  - A voter that was replaced and one that is only prepared do not count, or the node would never be ready again.
  - A node that the map or a later group names for a range is not ready while it has no voter of it. This holds for a node that lost its disk, and for all nodes before the founding.
  - After a start a node is not ready before it has heard from two voters of each range where the range is now. Otherwise an empty node that only a later group names would not know what it lacks.
- **A rollout may begin only when all nodes are ready.** Kubernetes looks only at the pods that a rollout has already passed, so it would stop a healthy node while another one is missing. `hisardb status` answers this with its exit code, and also says no while a voter does not get to what its leader had committed: a node stays ready when one of its voters gets nothing any more. The runbook asks for it first. The one exception is a rollout that repairs what made the nodes not ready.
- No node is ready before a second one runs. So the chart has to start all pods at once (`podManagementPolicy: Parallel`) and publish the addresses of pods that are not ready.
- **Commands** for operators (`found`, `status`, `replace`, `delete`) reach the node through a Unix domain socket in its data directory. Only those who may open that directory can use it, in Kubernetes those who may run a command in the pod. No operator command has a network port. The node creates the socket after it has the lock of the directory, and `check` refuses a path that is too long for one.

## What can fail, and the test that shows it

| Case | Expected | Test in |
| --- | --- | --- |
| No certificate, another CA, expired, a certificate for clients on the peer port | Cannot vote, replicate, fetch or serve a checkpoint, found or end a group | M3-04 |
| A client meets a server with: a valid client certificate, one without key usages, one for another node, one of an unknown CA, one that a client certificate has signed, no TLS | The client sends nothing | M3-04 |
| A client shows the node a certificate that is also good for servers, one without key usages, or one that may sign others | Refused | M3-04 |
| A valid node names another node as the sender | Refused, for every method of the peer port. The test lists the methods that are registered | M3-04 |
| The configuration leads to the wrong node, also with one certificate for all | Refused, and the log names both IDs. With the right place the node is reached without a restart of the others | M3-04 |
| The first of two places is closed, silent or another node | The second one is used | M3-04 |
| Certificates renewed, and the CA exchanged, under load | No acknowledged write is lost; an old key is refused, also with an earlier session and with TLS 1.2, on both endpoints | M3-04 |
| New certificates come before a node, or before the others, trust their CA | The node keeps the old files, or its old connections. The leader stays | M3-04 |
| The old CA is removed before a node has connected anew | The group heals by itself, and so do scans over several groups | M3-04 |
| The new certificate does not fit its key | The node goes on with the old one and reports it | M3-04 |
| All certificates end, then the leader is lost | The group stops, says why, and goes on with new files without a restart | M3-04 |
| Other hosts and ports for all nodes | Two rounds of restarts, without a new voter and without a group that loses its majority | M3-04 |
| Wrong, incomplete or unknown configuration | Exit code 78, the data directory unchanged | M3-08 |
| A node with an empty disk | Founds nothing, is not ready, and is replaced | M3-08, M3-09 |
| `found` is interrupted at each step, repeated, run on two nodes at once, or meets a lost disk; three lost disks after the founding | No range that has served is founded again, and one more command opens the cluster | M3-08 |
| Stop and kill of each node under load | No acknowledged write is lost; a stop costs less time without a leader than a kill | M3-08 |
| A rolling restart while a voter is behind, replaced or missing, also on a node outside the map | No range loses its majority, and the restart does not wait for good | M3-08 |

## Consequences

- Without certificates HisarDB runs on one host only. Trying it out needs a script that makes them.
- A node with a valid certificate is trusted fully: it can read everything, vote and end groups. So a leaked key counts until its CA is exchanged. There are no revocation lists.
- The BoringSSL of Ratis comes for Linux with glibc, not with musl. The base image has to fit.
- This is no FIPS-validated cryptography.
- TLS costs processor time. How much is measured in M3-06.
- A name resolver is registered for the whole process.

## Decided by the maintainer (December 30, 2026)

1. **Node IDs in the durable records** (decision 1) instead of network names.
2. **Clients always need a certificate** (decision 4), without a switch, and every accepted client may do everything in the first release.
3. **The founding is a command that an operator runs once** (decision 6), and clients are served only when all ranges are founded. A Helm installation does not serve before that. All nodes of the map have to be up for it. This includes the amendment of ADR 0014.
4. **Added:** a client verifies the node, and a client certificate is never good for a node (decision 4).

## Steps

1. **M3-08** the program: configuration, start, stop, `check`, `found`, `status`, health. On loopback at first.
2. **M3-04** node IDs as addresses, mutual TLS for all peer calls and for clients, renewal.
3. **M3-09** `replace` and `delete` for operators.
4. **M3-01** the image and the chart, then **M3-06** on real machines, which does not need the chart.
