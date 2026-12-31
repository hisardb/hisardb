# HisarDB

HisarDB is an ordered key-value database under development. It replicates data with Raft, stores it in RocksDB and treats range scans as a first-class operation. It is written in Java 25 and is meant to run on Kubernetes and OpenShift.

> **Not ready for use.** There is no release and no deployment package. [Nodes](docs/features/running-a-node.md) can be started from a build and form a cluster, which so far ran only on one machine. Formats and APIs may change without migration.

## What works today

- **Collections:** programs create them while the cluster runs, with keys in one order or spread by a hash ([guide](docs/features/collections.md)). A Java library finds the right node and repeats calls.
- **Put, Get and Delete** over gRPC, with committed reads and retries that do not apply a mutation twice ([point API](docs/specifications/point-api.md)).
- **Several groups:** a cluster is founded with a fixed number of Raft groups of three voters, which share the data. [A command](docs/features/running-a-node.md#make-the-map) spreads them over the nodes. A node serves voters of many groups. A request that reaches the wrong node or group is refused with a hint where to go.
- **Ordered range scans** of a collection or inside a partition. Every page of a scan reads the same snapshot ([usage](docs/features/collections.md#scans)). A scan over several groups from one common snapshot is implemented and tested, but switched off until it has been measured on real machines.
- **Replication and recovery:** every write goes through a committed Raft entry. A voter restarts from its log and its latest checkpoint, a lagging voter installs a checkpoint from a peer, and a voter with a damaged checkpoint can rebuild it from one.
- **Replacing a voter:** a voter whose disk is lost, or that has to move to another node, is replaced while the range goes on. Writes to that range pause meanwhile, for 2.2 to 4.8 s with 2 GiB of data in our [measurement](docs/research/2026-12-26-replacement-pause.md) on one Linux machine.
- **Certificates for everybody:** nodes on other hosts and clients prove who they are with TLS 1.3, and a client checks that it talks to a node. Certificates are renewed without a restart ([nodes](docs/features/running-a-node.md#certificates-between-nodes), [clients](docs/features/connecting.md)).
- **Defined behavior when storage fails:** a full disk stops writes before it stops the voter, and an I/O error stops the voter rather than risking a wrong answer.

The [reference profile](docs/features/point-reference.md) describes the exact behavior, its limits and the tests behind each claim. The closing reviews of [M2](docs/research/2026-12-25-m2-closing.md) and [M2B](docs/research/2026-12-26-m2b-closing.md) list what each milestone showed and what it left open.

## What does not exist yet

- Deleting a collection.
- Client libraries for other languages than Java.
- Splitting, merging or moving ranges by itself. The boundaries are fixed when the cluster is founded, and an operator replaces one voter at a time.
- Container image, Helm chart, backup and upgrades (M3).
- Rights for single clients: whoever has a certificate can read and write everything.
- Performance results that you could compare with other databases (M4).

The [roadmap](docs/ROADMAP.md) defines each milestone and the evidence that completes it. The [backlog](docs/BACKLOG.md) tracks the tasks.

## Build and test

You need JDK 25 and Maven 3.9 or later.

```sh
mvn clean verify
```

This generates the Protobuf and gRPC classes, then runs the unit tests and the integration tests, which start clusters on your machine. All of it takes well over an hour, and some of the tests need about 15 GB of free disk space. To run only the unit tests:

```sh
mvn test
```

The tests that inject disk faults and simulate power loss need Linux, `dm-flakey` and passwordless `sudo`, so the normal build leaves them out. A separate GitHub Actions workflow runs them. See [Java build](docs/development/java-build.md).

## Repository layout

| Path | Content |
| --- | --- |
| `protocol/` | The Protobuf and gRPC API and its generated Java classes, and what clients and nodes share for certificates |
| `client/` | The library for Java programs: collections, reads, writes and scans. One jar without dependencies |
| `server/` | Storage, replication, recovery and the gRPC service |
| `ratis-patch/` | Apache Ratis server 3.2.1 with six patched classes, and [why each is patched](ratis-patch/README.md) |
| `docs/` | Specifications, design decisions (`adr/`), research notes and project status |
| `scripts/research/` | Experiments and measurements that the research notes cite |

Much of this project is developed with AI coding agents. `AGENTS.md` and `CLAUDE.md` are their instructions. The rules in them, such as evidence for every claim, apply to every change.

## License

HisarDB is licensed under the [Apache License 2.0](LICENSE). It includes modified files of Apache Ratis; see [NOTICE](NOTICE).
