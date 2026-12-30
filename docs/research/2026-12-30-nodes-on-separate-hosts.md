# Nodes on separate hosts: TLS between voters

**Task.** M3-07 in the [backlog](../BACKLOG.md). **Question.** Can the voters of Ratis 3.2.1 use mutual TLS as it is, who is refused, what does a server learn about the sender, and can certificates and trusted CAs be exchanged while the voters run? The decisions are proposed in [ADR 0015](../adr/0015-nodes-on-separate-hosts.md).

## What the code does today

| Finding | Where |
| --- | --- |
| No program starts a node. Only test code opens a `RatisPointHost` | `PlacementNodeProcess` is the closest thing to it |
| The peer endpoint and the client endpoint listen on 127.0.0.1 only, and a peer address must be `127.0.0.1:port` | `RatisPointNode.loopbackPort`, `requireLoopbackBinding`, `PointRpcService.startLoopback` |
| The address of a voter is durable. It is in the Raft configuration in the log, in the step that names the voters of a next group, and in the digest that every checkpoint must carry | `Member.takes`, `Succession`, `LocalCheckpoints.identity` |
| Ratis compares no sender with a connection. HisarDB reads the sender from the message and believes it | `PeerServer.PeerProtocolOnly` |
| HisarDB opens channels of its own to other nodes in five places, all in plaintext | `PeerChannels`, `CheckpointFetcher`, `Replacement`, `SnapshotPeers`, `VoterStatusClient` |

From the third row follows that a voter whose address changes can no longer take part. A numeric address would tie it to a pod that lives until its next restart.

From the [source of Ratis 3.2.1](https://github.com/apache/ratis/tree/ratis-3.2.1/ratis-grpc/src/main/java/org/apache/ratis/grpc): `GrpcConfigKeys.TLS.setConf` takes a `KeyManager` and a `TrustManager`. The server then requires a certificate of the client (`GrpcUtil.buildSslContextForServer`). It always uses the BoringSSL that comes with Ratis. A channel to a peer uses the peer's address as its gRPC target, so gRPC compares the certificate of the server with the host name in it.

## The experiment

Three voters of Ratis in one process, each with keys of its own, elect a leader over TLS. Then strangers call one of them, and the keys and the trusted CA of all voters are exchanged while they run.

```bash
scripts/research/tls_peer_probe.sh <empty directory> -Djdk.tls.server.enableSessionTicketExtension=false
```

It uses the reloadable key and trust managers of gRPC (`AdvancedTlsX509KeyManager`, `AdvancedTlsX509TrustManager`). Run on December 30, 2026, on macOS (ARM64), Java 25, Ratis 3.2.1 with `ratis-thirdparty-misc` 1.0.10. The first four rows were the same in every run with the settings below.

| Question | Observed |
| --- | --- |
| Do three voters elect a leader? | Yes, with TLS 1.3. The server reads the certificate of each sender from the connection |
| Who is refused? | A certificate of another CA, an expired one, one that is only for servers, no certificate, plaintext, and a server whose certificate has another name than the one that was called |
| Is a node refused that has a valid certificate and names another node as the sender? | **No.** HisarDB has to compare them itself |
| Do the voters notice the exchange of keys and CA? | The leader and its term stay the same. Connections that are open go on with the old certificate, also after the old CA is no longer trusted |
| Is an old key refused on a new connection after its CA was removed? | Only without the TLS sessions from before. With them it was **accepted** |

**The last row in detail.** TLS lets a client resume an earlier session, and then nobody looks at the certificates again. Each setting ran alone:

| Setting | Old key with its earlier session | Certificate that a voter shows after it has connected anew |
| --- | --- | --- |
| Default | Accepted | The old one |
| No session tickets from the server (`jdk.tls.server.enableSessionTicketExtension=false`) | Refused | The new one |
| No session cache in the server | Accepted | The old one |
| No session cache in the client | Refused, but the client decides that | The new one |

The table is for TLS 1.3. The review found that the same old key gets in with TLS 1.2 although the server gives no tickets. The program now tries that too:

| Server | Old key with its earlier session, TLS 1.3 | The same with TLS 1.2 |
| --- | --- | --- |
| No session tickets | Refused | **Accepted** |
| Only TLS 1.3 (`-Dprobe.tls13-only=true`) | **Accepted** | Refused |
| Both | Refused | Refused |

So the server needs both settings. Otherwise a removed CA keeps its power over everyone who had connected before.

**Certificates that change in the wrong order.** The independent review of the ADR found three cases in which working voters lose their leader. `TlsRenewalProbe` is based on its program and repeats them:

```bash
renewal=early scripts/research/tls_peer_probe.sh <empty directory> -Djdk.tls.server.enableSessionTicketExtension=false
```

| `renewal` | What happens | A ready leader, one look every 0.1 s |
| --- | --- | --- |
| `early`, two runs | All have certificates of a CA that nobody trusts yet | 47 of 47 in both |
| | They connect anew | 0 of 189 and 0 of 184 |
| | They trust both CAs, after five rounds of the questions that HisarDB's `PeerReturn` asks | 141 of 141 and 139 of 139 |
| `refuse`, two runs each | The voters stop trusting the old CA, and nobody has connected anew. The refusal on open connections is `PERMISSION_DENIED` | 18 of 140, none at the end |
| | After five rounds of the same questions | 0 of 93 |
| | The refusal is `UNAVAILABLE` instead (`-Dprobe.refusal=UNAVAILABLE`) | 18 and 19 of 140, none at the end |
| | After the same five rounds | **93 of 93** |
| `end` | All certificates end | 47 of 47 |
| | The leader stops, two healthy voters run | 0 of 186 |
| | They get new certificates and connect anew | 137 of 139 |

- `PeerReturn` opens a new connection after `UNAVAILABLE` and `DEADLINE_EXCEEDED` only. So the status of the refusal decides whether the voters heal.
- For `refuse` every voter has a connection to each other one. In runs in which some followers had none, they opened new ones with the new certificate, and the voters found a leader by themselves (one run with each status).
- For `early` and `end` only the leader has connections. gRPC closes unused ones after 30 minutes by default ([source](https://github.com/grpc/grpc-java/blob/v1.77.0/core/src/main/java/io/grpc/internal/ManagedChannelImplBuilder.java), `IDLE_MODE_DEFAULT_TIMEOUT_MILLIS`; not measured here).

**Addresses that hold only the ID of a node.** With `-Dprobe.by-id=true` the address of a voter is `hisardb:///node-a`. A `NameResolver` in the gRPC of Ratis finds the host and the port, and the certificate has to be for `node-a`. All rows were the same as with names, also those for TLS 1.2 (`-Dprobe.tls13-only=true`). `TlsRenewalProbe` ran with names; the program of the review ran `early`, `refuse` (only with `PERMISSION_DENIED`) and `end` with IDs, with the same result.

## A client certificate as the one of a server

Somebody with a valid client certificate must not be able to pass as a node to another client. Which certificates does a client accept from a server, if the CA and the name are right?

```bash
python3 scripts/research/server_usage_probe.py <empty working directory>
```

| Extended key usage | JDK 25 | Python (LibreSSL 2.8.3) | curl 8.7.1 (macOS) |
| --- | --- | --- | --- |
| For servers, or for both | Accepted | Accepted | Accepted |
| For clients | Refused | Refused | Refused |
| Any | Accepted | Refused | Refused |
| Not in the certificate | Accepted | Accepted | Accepted |

So the usage protects only if a node accepts no client certificate without it or with "any". Not tried: gRPC in other languages, and a wrong name, which the first experiment covers.

## Founding a cluster

[ADR 0015](../adr/0015-nodes-on-separate-hosts.md) decision 6 founds all ranges with one command. The model tries the orders of its steps:

```bash
python3 scripts/research/cluster_founding_model.py 1500000
```

| Case | States | Result |
| --- | --- | --- |
| One range on three nodes, two commands, two lost disks | 290,598, all | No contradiction |
| The same, three commands, one lost disk | 1,500,002, stopped at the limit | No contradiction |
| Two ranges on four nodes, one command, three lost disks | 9,314, all | No contradiction |
| The same, two commands, one lost disk | 1,500,002, stopped at the limit | No contradiction |
| Two commands with the same number | | A healthy voter is thrown away |
| Two commands of the same round are both followed | | Two foundings start in the same term |
| Without the promise | | Two foundings start in the same term |
| Without the second question about the promise | | A healthy voter is thrown away |
| A node creates voters before all have thrown theirs away | | One more command does not get on |
| "Finished" before all voters have the first entry | | A node takes the mark over while a voter has no first entry |
| "Open" before all have "finished" | | One more command does not open the cluster |
| The disks of all nodes lost | | The range is founded a second time: the known limit |

- In every state it lets one more command run alone. That one has to open the cluster, and a voter may be missing only on a node that has lost its disk since it got its voters.
- A node that hears that the cluster is open takes the mark over and removes nothing. The model checks that each of its voters then has its first entry.
- A first version asked for the promise once. The model found that two commands and one lost disk could then throw away a healthy voter, before any client was served.
- The review found two more: commands with the same number, and a node that creates its voters before all others have thrown theirs away. Both are now among the variants.
- The review of the code (M3-08) found one that the model had hidden, because its commands had the rounds 1, 2 and 3: two commands at once drew the same round, and the groups of both started in the same term. Commands draw their round in the model now, and a node follows only one of a round.
- The founding of a single range is taken from ADR 0014 in a simple form: a voter sees at once what the others hold. Replacements are not in the model.

## Pauses after a stop or a kill on one machine

`NodeProgramIT` stops and kills three processes one after the other under load. On the development machine (macOS, APFS, one disk) the longest time in which a range acknowledged nothing after a kill was between 1.7 s and 27 s, and above 100 s when two such tests ran at once.

- **The election was not the cause** when the test ran alone. The test killed the next node while the one before still applied its log. The range then had to wait for it: for about 11 to 13 s to apply 3,000 to 4,500 entries, which take less than a second on an idle machine.
- **Appends without a sync wait there for the flushes of other processes.** Thread samples showed the returned node in the write of RocksDB's WAL, which is not synced ([ADR 0010](../adr/0010-state-machine-sync-policy.md)). A probe without the database shows the same:

  | Other processes that flush files of the same volume | Appends of 300 bytes per second | Median | p99 |
  | --- | --- | --- | --- |
  | 0 | 455,504 | 0.002 ms | 0.004 ms |
  | 8 | 921 | 0.036 ms | 3.2 ms |
  | 24 | 87 | 9.1 ms | 38 ms |

  ```bash
  python3 scripts/research/write_behind_flush_probe.py /tmp 24
  ```

- With two tests at once, elections failed too, because a voter stores its vote before it answers and that took up to 3.5 s.
- In one run a leader's sender to the returned node failed and made that node take a whole image that it did not need, for 30 s (M1-69 in the [backlog](../BACKLOG.md)).
- **Consequence:** the next node may be stopped only when the one before has caught up. `/ready` says that since M3-08d. With it, the pauses of one run were 0.7 to 1.7 s after a stop and 1.6 to 3.8 s after a kill. On Linux in CI ([run](https://github.com/hisardb/hisardb/actions/runs/52771593591)) they were 0.3 to 0.7 s and 1.2 to 1.6 s.
- **The wait for `/ready` can be long there.** A node applies its log since its last checkpoint again. While the clients went on at full load, the four voters of a returning node each applied about 50 entries per second, and after 5,400 entries per range it took 88 s and once more than two minutes. The test therefore writes less while a node catches up.
- Three nodes that share one disk do not show what separate machines do. Linux has not been measured with this probe, and the pauses above are from one run each. M3-06 measures the pauses on real machines.

## What this does not show

- Linux. The library is another build of the same BoringSSL, and the tests of M3-04 have to cover it.
- Separate hosts, or names from a real DNS. The names came from a file (`jdk.net.hosts.file`).
- What TLS costs in throughput and latency.
- Anything of HisarDB: the voters had an empty state machine and a log in memory.
- The channels that HisarDB opens itself. They use another build of gRPC (`grpc-netty-shaded`), whose key and trust managers have the same names.
