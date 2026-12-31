# Java build and point bindings

Run `mvn clean verify` at the repository root with JDK 25 and Maven 3.9 or later. Maven generates the Java messages and gRPC stubs from [point.proto](../../protocol/src/main/proto/hisardb/v1/point.proto) and packages them in `protocol/target/hisardb-protocol-0.1.0-SNAPSHOT.jar`. The protocol module is independent of the server, consensus and storage. Build-time executables are selected for the build host. The official gRPC Java compiler executable for Linux uses glibc. [gRPC Java build guidance](https://github.com/grpc/grpc-java/tree/v1.86.0#generated-code)

The modules `protocol` and `client` compile for Java 17, because programs of others run them; everything else needs Java 25. `NodeProgramIT.aProgramOfAClientRunsWithJava17` starts a program that has only these two modules and their dependencies, and checks the format of all their classes. It uses the Java in `HISARDB_JAVA_17_HOME`, as CI does. Without that variable it uses the Java of the build, so it does not show that Java 17 works.

## Initial build versions

| Component | Version | Use |
| --- | --- | --- |
| Protobuf | 4.36.2 | Match the Java runtime to `protoc`. |
| gRPC Java | 1.86.0 | Match the Java stub and marshaller libraries to `protoc-gen-grpc-java`. |
| Protobuf Maven Plugin and OS Maven Plugin | 0.6.1 and 1.7.1 | Integrate code generation and select native code generators automatically. |
| JUnit Jupiter | 6.0.3 | Exercise the generated bindings. |

The gRPC generator omits the legacy `javax.annotation.Generated` annotation so the module needs no annotation API dependency. These versions establish a working code-generation and Java compile combination on the verified platform. The [server reference profile](../features/point-reference.md) uses Apache Ratis 3.2.1 and RocksDB JNI 9.10.0. The `ratis-patch` module builds `hisardb-ratis-server`, the upstream `ratis-server` 3.2.1 jar with a patched `RaftServerImpl` ([README](../../ratis-patch/README.md)); the server module bans the unpatched `org.apache.ratis:ratis-server`. Resolve the server classpath together with a compile phase (for example `mvn -pl server -am test-compile dependency:build-classpath`), because the reactor serves the patched module from its build output.

## M1-01a verification

On December 6, 2026, Maven 3.9.12 and Java 25.0.2 on macOS ARM64 generated and compiled all bindings. A clean build with strict repository checksum checking and an empty local dependency cache passed all six [wire tests](../../protocol/src/test/java/io/github/hisardb/v1/PointWireTest.java).

```sh
m1_maven_repo=$(mktemp -d)
mvn -B -ntp -C "-Dmaven.repo.local=$m1_maven_repo" clean verify
```

The tests check the binary representations below, byte preservation through gRPC marshallers, handling of an unrecognized Get result field, and the three unary method descriptors in `hisardb.v1.PointService`. The Put vectors show field presence with mutation identity omitted. Apply the full [point contract](../specifications/point-api.md) when implementing request validation.

| Message | Serialized hex | Decoded observation |
| --- | --- | --- |
| PutRequest with key `00ff` | `0a0200ff` | `hasValue()` is false. |
| PutRequest with key `00ff` and empty value | `0a0200ff1200` | `hasValue()` is true. |
| GetResponse with empty value | `0a00` | `VALUE` carries zero bytes. |
| GetResponse with missing marker | `1200` | `MISSING` identifies an absent key. |
| Default GetResponse | Zero bytes | `RESULT_NOT_SET` requires a client protocol error. |

The existing [JNI checkpoint probe](../../scripts/research/RocksDbCheckpointProbe.java) passed on macOS ARM64 with Java 25.0.2 and the unclassified RocksDB JNI 9.10.0 JAR. Its SHA-256 matched the M0 evidence (`d68a10df820c811020ca27a332718e823cf577086f2eda9512b5f8e77bd17525`). It reopened the live store with the newer value and the checkpoint with the earlier value. The [run command and platform notes](../research/2026-12-06-ratis-recovery-jni.md#java-25-and-rocksdb-jni) use the same JAR coordinate.

The wire tests exercise generated code without running an RPC server. The [point integration test](../features/point-reference.md#verification) exercises RPC requests and committed application on three local voters. Linux build behavior is recorded under [continuous integration](#continuous-integration).

## Continuous integration

The [CI workflow](../../.github/workflows/ci.yml) runs `mvn -B -ntp clean verify` on a GitHub-hosted `ubuntu-24.04` x86-64 runner with Temurin JDK 25 for every push to any branch and for every pull request, unless every changed file is under `docs/` or is a Markdown file (`docs/**`, `**.md`). The build reads neither, so the run for the latest commit that changed any other file covers such a documentation-only commit ([M1-TEST](../research/2026-12-07-integration-execution.md#skip-ci-for-documentation-only-pushes)). A fast-forward of `main` to commits already pushed on a branch also started no run when observed on December 7, 2026, so the branch run of the same SHA is the evidence; merge only after it succeeds. It has read-only repository permissions, pins each third-party action to a full commit SHA, restores the Maven repository through `setup-java`, and uploads the surefire and failsafe reports and any JVM crash logs as the `test-reports-<attempt>` artifact for 14 days. A newer push cancels the older run of the same branch or pull request, while every commit on `main` keeps its own run. CI is advisory: branch protection is unavailable for this private repository on its current plan, so a red run cannot block a merge by itself and the maintainer's policy must enforce it. It supplements local verification and does not replace it. Inspect a run with `gh run list --branch <branch>` and `gh run view <id> --log`.

The [disk fault workflow](../../.github/workflows/disk-faults.yml) runs the Linux disk fault suites (`*DiskFaultIT`, M1-04) on the same runner image, on pushes to `main` and on pull requests, except those that change only documentation or `scripts/research/`, and on demand. A feature branch does not start it; start it when the suites matter with `gh workflow run disk-faults.yml --ref <branch>`, and find the run with `gh run list --workflow disk-faults.yml --branch <branch>`. The suites take longer than CI, so the job allows 75 minutes. They put voter storage on dm-flakey devices over loop devices and need passwordless sudo, so the default build excludes them (failsafe `excludes`) and the workflow selects them with `-Dit.test='*DiskFaultIT'`; a missing module or sudo fails the job rather than skipping it. They cannot run on the macOS reference host, so their only evidence is this workflow. The M1-04a probe workflow was removed once the suites covered its checks; `scripts/research/disk_faults/probe.sh` still runs by hand on a Linux host with passwordless sudo ([research note](../research/2026-12-08-disk-fault-layer.md)). A push that changes only `disk-faults.yml` still starts a full CI run, because `ci.yml` ignores only documentation.

**Reusing a verification (M1-10).** A commit is verified once per scope, which keeps the Actions minutes for new code: the first job of each workflow (`reuse`) looks for an earlier successful run of the same workflow on the same commit, triggered by a push or, for the disk fault workflow, by a manual run of the full selection ([reusable-run.sh](../../.github/scripts/reusable-run.sh)). If it finds one, the verification job is skipped and the run summary links the reused run; a commit pushed to a branch and then fast-forwarded to `main` is therefore built once. Because the workflow file is read from the commit, the same commit means the same jobs, runner label and steps; the disk fault workflow names its test selection in the run title (`Disk faults: *DiskFaultIT`), and only a run with the full selection is reused. A pull request always verifies, because it tests a merge commit, and so does a narrower manual selection. A failed, cancelled or still running run never counts, and a lookup that fails or finds nothing runs the full verification. The runner image under the `ubuntu-24.04` label can be updated between the two runs; that is not distinguished, as with a rerun. To be reused, a branch run must succeed before `main` is moved to the commit. The repository has no branch protection or rulesets (a private repository on the free plan, where the API answers 403), so no required check depends on these jobs.

On December 6, 2026, [run 47671233749](https://github.com/hisardb/hisardb/actions/runs/47671233749) for commit `8771276` succeeded in two minutes. The log shows Linux 7.0.0-azure on x86_64 with glibc 2.39, Temurin 25.0.5+2 and the three modules passing: six protocol tests, 54 server unit tests and nine integration tests, with no failures or skips. That commit adds only the workflow and a backlog row to the code that passed locally at `0f525ae`, so the run covers the point store, the Ratis reference profile, checkpoint staging and checkpoint publication. The first run saved a 140 MB Maven cache and uploaded 25 report files. A second run on the same branch, [run 47671918234](https://github.com/hisardb/hisardb/actions/runs/47671918234), restored that cache in about three seconds and also passed with the same counts. The cache saved little wall time (two minutes in both runs), because the tests dominate the duration. It mainly reduces dependence on Maven Central. Changing any `pom.xml` gives a new cache key and a cold run. The logs show only the JDK's terminal deprecation notice for `sun.misc.Unsafe` from shaded Ratis code and a deliberate oversize-message warning in the point RPC test.

What this does not show: aarch64 Linux, other filesystems or distributions, power-loss durability, Kubernetes or OpenShift behavior, or any long failure-injection, stress or benchmark behavior. Those suites should get separate workflows with their own triggers when they exist. The repository allows any action and does not require SHA pinning at the settings level, so the pinning rests on this workflow file.

