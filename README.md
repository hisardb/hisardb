# HisarDB

HisarDB is an ordered key-value database under development. It replicates data with Raft, stores it in RocksDB and treats range scans as a first-class operation. It is written in Java 25 and is meant to run on Kubernetes and OpenShift.

> **Not ready for use.** There is no release, no server you can start from the command line, and no deployment package. The database runs today inside its own test suite, as one replicated group of three voters. Formats and APIs may change without migration.

## What works today

- **Put, Get and Delete** over gRPC, with committed reads and retries that do not apply a mutation twice ([point API](docs/specifications/point-api.md)).
- **Ordered range scans** over one group: every page of a scan reads the same snapshot ([usage](docs/features/scan-usage.md)).
- **Replication and recovery:** every write goes through a committed Raft entry. A voter restarts from its log and its latest checkpoint, a lagging voter installs a checkpoint from a peer, and a voter with a damaged checkpoint can rebuild it from one.
- **Defined behavior when storage fails:** a full disk stops writes before it stops the voter, and an I/O error stops the voter rather than risking a wrong answer.

The [reference profile](docs/features/point-reference.md) describes the exact behavior, its limits and the tests behind each claim.

## What does not exist yet

- Sharding across several groups, routing and a client library (milestone M2).
- Replacing or adding a voter (M2B). A voter that loses its disk for good leaves its group with two voters, and the group cannot survive another failure.
- A runnable server, container image, Helm chart, authentication and TLS between voters, backup and upgrades (M3).
- Performance results that you could compare with other databases (M4).

The [roadmap](docs/ROADMAP.md) defines each milestone and the evidence that completes it. The [backlog](docs/BACKLOG.md) tracks the tasks.

## Build and test

You need JDK 25 and Maven 3.9 or later.

```sh
mvn clean verify
```

This generates the Protobuf and gRPC classes, then runs the unit tests and the integration tests, which start clusters of three voters on your machine. It takes about 20 minutes or more. To run only the unit tests:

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
