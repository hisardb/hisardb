# M0-03 | Recovery hooks and JNI feasibility

December 6, 2026. The [initial research](2026-12-06-m0-design.md) identifies the Ratis 3.2.1 artifact and source tag. The [read and write trace](2026-12-06-ratis-read-write.md) records the reference committed-read path, persistent synchronous log profile and ordered durable apply obligations. This follow-up traces the recovery path in the same cached Ratis server JAR with Java 25.0.2 `javap`. The JNI probe ran on macOS ARM64. No Ratis cluster or crash test ran. [Apache Ratis 3.2.1 release](https://release-catalog.apache.org/ratis/3.2.1/index.html)

## Ratis startup, installation and purge

Let S be the last included term/index of the selected checkpoint. Let A be the last application position verified durable on the active RocksDB generation. A sufficiently recent live generation can avoid reapplying mutations if its identity and index/term match the Raft prefix. If using the checkpoint itself, recovery needs every committed entry after S through the catch-up point. If reusing a verified generation at A, replay after A. A surviving older checkpoint provides a fallback only while the required log suffix is available or can be fetched safely.

| 3.2.1 path | Observed ordering | Adapter obligation |
| --- | --- | --- |
| `ServerState.initialize`, `getSnapshotIndexFromStateMachine`, `initRaftLog`, `lambda$new$6` | Ratis reads persisted configuration and invokes state-machine initialization before realizing the log. The snapshot index participates in opening the log and initializing the updater. | Validate the checkpoint identity, format, files and included position before reporting it. Reconcile any ahead-of-checkpoint RocksDB state against Raft before serving. Local file existence alone cannot attest an applied prefix. |
| `SnapshotInstallationHandler` → `ServerState.installSnapshot` → `SnapshotManager.installSnapshot` | Each accepted file chunk goes through `pause`. Ratis stages files, checks file digests and moves the staged directory into the configured snapshot directory on completion. The destination can be moved aside or deleted before the incoming move. | Treat the transport directory as an inbox. Keep the active RocksDB store and independent recoverable generations outside the replaced tree. Make pause idempotent and fence reads, writes and old view handles during install. A completed transfer still requires application-level validation and durable publication. |
| `ServerState.reloadStateMachine` → `SegmentedRaftLog.onSnapshotInstalled`; `StateMachineUpdater.reload` | The server schedules updater reload and calls the log install hook without joining its future. The segmented log synchronizes to S and invokes `purgeImpl(S.index)`. The updater independently calls `reinitialize`, reads `getLatestSnapshot` and resets its indexes from that snapshot before resuming. | Publishing only inside `reinitialize` cannot guarantee publication precedes follower log purge. Never infer readiness from a final transfer response or the scheduled reload. Bind the image reported on reload to the expected term/index and keep the group fenced until the installed state and required replay have been verified. |
| `StateMachineUpdater.takeSnapshot` | After waiting on its aggregate apply future, the updater calls the adapter, checks the returned index against its own applied index, runs old-snapshot cleanup, and can call log purge. The policy chooses the snapshot index or a bound using peer commit information. | The aggregated future and updater index do not certify an error-free durable prefix. Export a nonnegative snapshot index only after durable publication and validate the included position against the adapter's own prefix. The local `purgeUptoSnapshotIndex` setting does not control follower-side `purgeImpl` on install. |

The application-managed notification path is a candidate for ordering follower publication before purge. In `SnapshotInstallationHandler.notifyStateMachineToInstallSnapshot`, Ratis calls `FollowerEventApi.notifyInstallSnapshotFromLeader` and records the returned term/index when the future succeeds. The handler subsequently uses that result to pause and schedule reload. Only complete the future with a validated, recoverable generation. M0-05 must resolve publication versus concurrent apply, membership verification, interrupted notifications and the first safe serving point. File-chunk mode remains a candidate only if an independent durable image and a complete suffix or a new peer snapshot can be obtained after interruption. A gap requires fencing and recovery from a peer.

### M1 crash checks

1. On a lagging follower, interrupt transfer before the final chunk and again after the transport directory move. Restart with old and pending generations present. Verify that startup accepts only a complete validated image, neither applies an entry twice nor skips an entry, and never serves while missing part of the committed prefix. Repeat with an inconsistent manifest or missing file.
2. Force the follower install hook to advance log cleanup while pausing application reopen. Kill and restart on both sides of durable generation publication and log deletion. The follower must recover from its verified image and contiguous suffix or remain fenced and obtain a valid image from a peer. Compare data, deduplication outcomes and durable term/index to the healthy leader when caught up.
3. Crash after a local checkpoint reports success and around log cleanup. Confirm the newly reported checkpoint can restore the announced prefix. After an injected apply failure, assert no later snapshot covers the failed entry. Run process-kill and storage fault tests separately.

### Reproduce the static trace

```sh
server_jar="$HOME/.m2/repository/org/apache/ratis/ratis-server/3.2.1/ratis-server-3.2.1.jar"
for component in impl.ServerState impl.SnapshotInstallationHandler storage.SnapshotManager \
    impl.StateMachineUpdater raftlog.segmented.SegmentedRaftLog
do
    javap -p -c -classpath "$server_jar" "org.apache.ratis.server.$component"
done
```

## Java 25 and RocksDB JNI

The [checkpoint probe](../../scripts/research/RocksDbCheckpointProbe.java) loads JNI, opens RocksDB, performs synchronous writes, takes a checkpoint, closes the native handles, and reopens both directories read-only. It requires the live store to return the new value and the checkpoint to return the old value. Use a fresh directory per run and pass the exact JAR to test. Java 25 supports enabling native access for classpath code with `--enable-native-access=ALL-UNNAMED`. [Java 25 launcher](https://docs.oracle.com/en/java/javase/25/docs/specs/man/java.html)

| Inspected coordinate | macOS ARM64, Java 25.0.2 | Artifact details |
| --- | --- | --- |
| `org.rocksdb:rocksdbjni:9.10.0` without classifier | Exit 0. Native load, write, checkpoint, close and reopen all passed. | Cached fat JAR SHA-256 `d68a10df820c811020ca27a332718e823cf577086f2eda9512b5f8e77bd17525`. Archive contains `librocksdbjni-osx-arm64.jnilib`, `librocksdbjni-linux64.so` and `librocksdbjni-linux-aarch64.so` among other native resources. Linux loading remains untested. |
| `org.rocksdb:rocksdbjni:10.4.2` without classifier | Exit 1 from native loading. The cached JAR contains wrapper classes and no matching native library. | SHA-256 is in the initial note. The published POM lists the `osx`, `linux64` and `linux64-musl` classifiers. Verify native entries for the target architecture and libc before use. Retrieving the classified artifact from Maven Central failed at DNS resolution in this environment. [Maven Central coordinates and POM](https://central.sonatype.com/artifact/org.rocksdb/rocksdbjni/10.4.2) |

```sh
rocksjni_jar="$HOME/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar"
probe_dir=$(mktemp -d)
java --enable-native-access=ALL-UNNAMED -cp "$rocksjni_jar" \
    scripts/research/RocksDbCheckpointProbe.java "$probe_dir"
```

Use 9.10.0 as the reproducible local integration specimen. Before choosing deployment dependencies, repeat the probe with the final JAR and Java flags on each target Linux architecture and libc. Inspect artifact provenance and resources, then run the crash tests with the selected Ratis and RocksDB pair. The probe measures basic JNI and checkpoint lifecycle only. Ratis runtime, production dependency pins, and deployment runtime checks remain open.
