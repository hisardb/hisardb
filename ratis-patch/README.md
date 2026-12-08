# hisardb-ratis-server

Apache Ratis server `${ratis.version}` (3.2.1) with one class replaced. Accepted in [ADR 0005](../docs/adr/0005-ratis-append-acknowledgement-patch.md).

## What changes

`org.apache.ratis.server.impl.RaftServerImpl` is the upstream 3.2.1 source with the change in [RaftServerImpl.patch](RaftServerImpl.patch). After the log append of an AppendEntries request completes, the follower computes the highest index of the request (its previous entry, then its entries in order) that the log holds with the same term and durably. Durably means at or below the flush index and below the first index of an append in progress that overlaps the log and may still be truncating it, or at or below the snapshot index. The follower replies with that index as `matchIndex` and commits no further than it, for heartbeats too.

Upstream replies with the index of the request's last entry, even when it skipped the append because another request with the same start index was in flight, and commits up to the leader's commit index within the request. A follower can then acknowledge entries it never wrote, or commit entries of an older term that the new leader replaced. While a truncation waits in the log worker, upstream also lets a heartbeat commit entries the follower does not hold durably yet ([research](../docs/research/2026-12-08-ratis-skipped-append.md)).

Every other class and resource is the unmodified content of the upstream `ratis-server-3.2.1.jar`: the build unpacks it without the `RaftServerImpl` classes and compiles the patched source in their place. The server module excludes `org.apache.ratis:ratis-server` and bans it with the enforcer, so the unpatched class cannot reach the classpath through `ratis-grpc` or `ratis-metrics-default`.

## Maintenance

* The patch is tied to `ratis.version`. Changing that version requires a new patched source from the new tag and a rerun of `RatisAppendAcknowledgementTest`, which fails on the unpatched class.
* The runtime dependencies listed in [pom.xml](pom.xml), `ratis.thirdparty.version` and `ratis.slf4j.version` repeat the upstream `ratis-server` POM of the same version and must follow it.
* To check that the source is the upstream file plus the patch:

```
curl -sfL -o /tmp/RaftServerImpl.java \
  https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java
patch -o /tmp/RaftServerImpl.patched /tmp/RaftServerImpl.java ratis-patch/RaftServerImpl.patch
diff /tmp/RaftServerImpl.patched ratis-patch/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java
```

* Remove the module once an upstream release fixes the defect and HisarDB moves to it.

The source is under the Apache License 2.0, like the rest of Ratis; the unpacked jar keeps its `META-INF/LICENSE` and `META-INF/NOTICE`.
