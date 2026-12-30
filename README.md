# HisarDB

HisarDB is an ordered key-value database under development. It replicates data with Raft, stores it in RocksDB and treats range scans as a first-class operation. It is written in Java 25 and is meant to run on Kubernetes and OpenShift.

> **Not ready for use.** There is no release, no server you can start from the command line, and no deployment package. The database runs today inside its own test suite, as nodes with several replicated groups on one machine. Formats and APIs may change without migration.

## What works today

- **Put, Get and Delete** over gRPC, with committed reads and retries that do not apply a mutation twice ([point API](docs/specifications/point-api.md)).
- **Several ranges:** the keyspace is divided into ranges when a cluster is founded, and each range has its own Raft group of three voters. A node serves voters of many ranges. A request that reaches the wrong node or group is refused with a hint where to go.
- **Ordered range scans** within one range: every page of a scan reads the same snapshot ([usage](docs/features/scan-usage.md)). A scan over several ranges from one common snapshot is implemented and tested, but switched off until it has been measured on real machines.
- **Replication and recovery:** every write goes through a committed Raft entry. A voter restarts from its log and its latest checkpoint, a lagging voter installs a checkpoint from a peer, and a voter with a damaged checkpoint can rebuild it from one.
- **Replacing a voter:** a voter whose disk is lost, or that has to move to another node, is replaced while the range goes on. Writes to that range pause meanwhile, for 2.2 to 4.8 s with 2 GiB of data in our [measurement](docs/research/2026-12-26-replacement-pause.md) on one Linux machine.
- **Defined behavior when storage fails:** a full disk stops writes before it stops the voter, and an I/O error stops the voter rather than risking a wrong answer.

The [reference profile](docs/features/point-reference.md) describes the exact behavior, its limits and the tests behind each claim. The closing reviews of [M2](docs/research/2026-12-25-m2-closing.md) and [M2B](docs/research/2026-12-26-m2b-closing.md) list what each milestone showed and what it left open.

## What does not exist yet

- A client library. There are only [examples](docs/features/scan-usage.md) that run as tests.
- Splitting, merging or moving ranges by itself. The boundaries are fixed when the cluster is founded, and an operator replaces one voter at a time.
- A runnable server, operator tools, container image, Helm chart, backup and upgrades (M3).
- Authentication and TLS for clients, which can reach a node only from its own machine until then (M3). Nodes authenticate each other with certificates.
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
| `protocol/` | The Protobuf and gRPC API and its generated Java classes |
| `server/` | Storage, replication, recovery and the gRPC service |
| `ratis-patch/` | Apache Ratis server 3.2.1 with six patched classes, and [why each is patched](ratis-patch/README.md) |
| `docs/` | Specifications, design decisions (`adr/`), research notes and project status |
| `scripts/research/` | Experiments and measurements that the research notes cite |

Much of this project is developed with AI coding agents. `AGENTS.md` and `CLAUDE.md` are their instructions. The rules in them, such as evidence for every claim, apply to every change.

## License

HisarDB is licensed under the [Apache License 2.0](LICENSE). It includes modified files of Apache Ratis; see [NOTICE](NOTICE).
