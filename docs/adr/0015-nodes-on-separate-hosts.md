# ADR 0015 | Nodes on separate hosts: a program, names and mutual TLS

**Status:** proposed on December 30, 2026 (M3-07). No code before the maintainer accepts it. It carries out [ADR 0003](0003-follower-checkpoint-install.md) decision 9 and [ADR 0014](0014-membership-change.md) decision 4. Evidence: [note](../research/2026-12-30-nodes-on-separate-hosts.md).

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
- Hosts, ports and domains can change with a restart of the nodes, one after the other.
- A wrong entry in the configuration does no harm: the node that answers has a certificate for another ID, and the connection fails.
- `127.0.0.1:port` stays allowed for tests, without TLS.

*Why now:* it changes what is on disk. Before the first release that costs nothing.

*Rejected: a DNS name as the address.* It needs no resolver. But then another domain, namespace or port would mean replacing every voter, and with three nodes there is no fourth to replace them on.

### 2. A certificate is for a node ID

- The certificate has the ID of the node as a DNS name in its subject alternative names, and is valid for servers and for clients. IDs of nodes that use TLS consist of lower-case letters, digits and hyphens, at most 63.
- **Who is called:** gRPC compares the certificate with the ID that was called.
- **Who calls:** the node compares the sender that a message names with the certificate of the connection, for every message of every peer call: votes, log entries, checkpoints, founding, replacement, places of the ranges, rounds of snapshots. Ratis does not do this. A difference ends the call with `PERMISSION_DENIED` and is logged.
- The peer CA is only for this. Each cluster should have its own: the CA is what separates two clusters with the same node IDs. The checks of the incarnation, the map and the group stay.

One certificate with the IDs of all nodes works as well. It is easier in Kubernetes, where the pods of a StatefulSet share their secrets. It then proves only that the caller belongs to the cluster. The documentation has to say so.

### 3. Certificates are renewed while the node runs

- The node looks at its files every 10 s and loads the key, the certificate and the CAs when they change. If they do not fit together or cannot be read, it keeps what it has and reports it.
- After a change it opens its connections to other nodes anew, one node after the other.
- **The server gives no TLS session tickets.** With them the experiment let an old key in after its CA was removed, and a renewed node went on showing its old certificate.
- **A sender whose CA is no longer trusted is refused at its next message,** also on a connection that is open.
- **An open connection outlives the end of its certificate.** Ending it would stop a cluster at the moment at which all certificates end. New connections fail then. The node warns from 14 days before the end, in its log and as a metric.
- A CA is exchanged in three steps: trust both, renew all certificates, trust only the new one.

### 4. Clients need TLS and a certificate

- Outside loopback the client endpoint accepts only TLS and only clients with a certificate of the client CA. There is no setting that turns this off.
- The client CA must not be the peer CA, or a client could act as a node. The node refuses to start if the two files share a CA.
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

- `address` is a pattern in which `{node}` stands for the ID, so that a new node needs no change on the others. `addresses` names exceptions.
- **Must be equal on all nodes:** the map. Nodes already refuse each other if its digest differs. The switches of the storage profile are committed with the first entry and checked too.
- The internal settings (`hisardb.point.*`) stay out of the file, except those that an operator has a reason to change: the number of voters, the reserve and the headroom of storage, and the memory limits of the process. Everything else keeps its default.
- The whole file, the certificates and the map are checked before anything is written. `hisardb check` does only this.

### 6. An empty node founds nothing by itself

- A node that starts without data prepares nothing. It serves nothing, says so in its state and waits.
- `hisardb found` founds the ranges of the map. An operator runs it once, on any node. It asks every node of the map to create its first voters, and needs all of them. Each voter then follows ADR 0014 decision 4: a node that knows a group of the range refuses, and the voters start only after they have fixed each other.
- The command can be repeated after an interruption.
- A node that lost its disk therefore comes back empty and waits for the replacement of its voters.

### 7. Start, stop and exit codes

**Start:** configuration, certificates and map; the lock of the data directory; the peer endpoint; the voters; the client endpoint.

**Stop** (`SIGTERM`), in at most 30 s:

1. The node reports that it is not ready.
2. It hands the leadership of its groups to other voters.
3. It takes no new requests and lets the running ones end.
4. It closes the voters in order.

If the time is over, the process ends as if killed. That is safe, because every start can deal with a kill; it only takes longer.

| Exit code | Meaning |
| --- | --- |
| 0 | Stopped as asked |
| 70 | Fail stop, as today |
| 78 | The configuration, a certificate or the map is not usable. Nothing was written |
| Other | A crash |

### 8. Health and commands

- **Health** is plain HTTP on a port of its own, because the probes of Kubernetes have no client certificate. It shows states and metrics, and no keys or values.
- `/live` is about the process only. A group without a majority must not make Kubernetes restart nodes.
- `/ready` is true when the client endpoint is open and every voter here serves. Peers must find a node that is not ready, or a cluster could never start.
- **Commands** for operators (`found`, `status`, `replace`) reach the node through a Unix domain socket in its data directory. Only those who may open that directory can use it, in Kubernetes those who may run a command in the pod. No network port can start a replacement.

## What can fail, and the test that shows it

| Case | Expected | Test in |
| --- | --- | --- |
| No certificate, another CA, expired, a certificate for clients on the peer port | Cannot vote, replicate, fetch or serve a checkpoint, found or end a group | M3-04 |
| A valid node names another node as the sender | Refused, for every peer call | M3-04 |
| The configuration leads to the wrong node | No connection, and the log names both IDs | M3-04 |
| Certificates renewed, and the CA exchanged, under load | No acknowledged write is lost; an old key is refused, also with an earlier TLS session | M3-04 |
| The new certificate does not fit its key | The node goes on with the old one and reports it | M3-04 |
| All certificates end while the cluster runs | It goes on; a restarted node cannot join and says why | M3-04 |
| Another host or port for a node | A restart of the nodes in turn is enough, without a new voter | M3-08 |
| Wrong, incomplete or unknown configuration | Exit code 78, the data directory unchanged | M3-08 |
| A node with an empty disk | Founds nothing, and is replaced | M3-08, M3-09 |
| `found` is interrupted at each step, repeated, or run on two nodes at once | Each range is founded once | M3-08 |
| Stop and kill of each node under load | No acknowledged write is lost; a stop costs less time without a leader than a kill | M3-08 |

## Consequences

- Without certificates HisarDB runs on one host only. Trying it out needs a script that makes them.
- A leaked key of a node gives access to all data until its CA is exchanged. There are no revocation lists.
- The BoringSSL of Ratis comes for Linux with glibc, not with musl. The base image has to fit.
- This is no FIPS-validated cryptography.
- TLS costs processor time. How much is measured in M3-06.
- A name resolver is registered for the whole process.

## Questions for the maintainer

1. **Node IDs in the durable records** (decision 1) instead of network names.
2. **Clients always need a certificate** (decision 4), without a switch, and every accepted client may do everything in the first release.
3. **The founding is a command that an operator runs once** (decision 6). A Helm installation then does not serve before that.

## Steps

1. **M3-08** the program: configuration, start, stop, `check`, `found`, `status`, health. On loopback at first.
2. **M3-04** node IDs as addresses, mutual TLS for all peer calls and for clients, renewal.
3. **M3-09** `replace` for operators.
4. **M3-01** the image and the chart, then **M3-06** on real machines, which does not need the chart.
