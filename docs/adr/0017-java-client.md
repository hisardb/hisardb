# ADR 0017 | A Java client without foreign types

**Status:** decision 1 was made by the maintainer on December 31, 2026: no Protobuf and no gRPC types in the public API, no tie to our version of Protobuf, another name for `Collection`, and scans that follow this from the start. Decisions 2 to 5 carry it out.

**Context:** until M3-14 the API of `hisardb-client` took and returned `ByteString`, the generated `Collection` and gRPC channels. A program that used it had to run with our version of Protobuf. Generated code of Protobuf refuses to run with an older runtime than the one it was made for, so another library in the same program could make ours fail, or ours could make the other one fail.

## Decisions

### 1. The public API has only types of the JDK and its own

- Everything public is in the package `io.github.hisardb.client`. A test reads all public classes and fails if a signature names anything else (`PublicApiTest`).
- `Bytes` is an immutable sequence of bytes, in the order in which HisarDB compares keys. The class of a collection is `HisarDbCollection`.
- Connections are not public any more. `HisarDbClient.open` takes the places of the nodes and the files for TLS, and owns the connections.

### 2. The jar has all that it needs, under names of its own

`hisardb-client` contains Protobuf, gRPC, Netty, Guava, Gson and PerfMark with the package `io.github.hisardb.client.internal` in front of their names. Its POM has no dependencies. A program can use any version of these libraries, or none.

| Alternative | Why not |
| --- | --- |
| Ordinary dependencies, hidden from the API | The program still runs with our Protobuf and gRPC. Maven takes the nearest version, which can be too old for our generated code. |
| Embed only Protobuf | `grpc-protobuf` hands Protobuf types to gRPC, so gRPC has to be embedded with it. Guava stays an ordinary dependency, with the same problem. |
| Another protocol without gRPC, or JSON | A second API on the nodes that has to be specified, secured and tested. |
| The client of HTTP/2 in the JDK with our own framing | It cannot check the certificate of a node before it sends (ADR 0015 decision 4) without more code of our own for TLS, and it would have to be tested as gRPC is. |

**What it costs:**

- **A security update of an embedded library needs a new release of the client.** A program cannot replace it. A scanner that looks only at the POM does not see these libraries. `META-INF/sbom/hisardb-client.cdx.json` in the jar lists them with their versions in the CycloneDX format, also the parts of Netty, tcnative and BoringSSL. Tests compare it with the class path and with the packages in the jar. Two entries are kept by hand: the version of tcnative comes from the build of gRPC, and BoringSSL has none. We have not tried it with a scanner.
- The jar has 19 MB. Most of it is Netty and its native code for TLS on Linux, macOS and Windows.
- `META-INF/NOTICE` and the licenses of all of them are in the jar.

### 3. The stubs stay available, apart from it

`hisardb-protocol` has the `.proto` files and the generated classes, for programs that want to call the nodes themselves. It depends on Protobuf and gRPC as usual. Nothing in it is part of the API of the client library, and both can be used in one program.

### 4. Scans

- `collection.scan(range, within)` returns a `HisarDbScan`: an iterator that is closed. It fetches a page when `hasNext` needs one, so a range may be larger than the memory. `within` limits each wait for rows and not the whole scan.
- **All rows are from one moment.** It lies between the first `hasNext` and its answer.
- If the nodes give up that moment before the program has a row, the scan begins again by itself. After the first row it fails with `SCAN_RESTART_REQUIRED`, because going on would mix two moments. It gives the same reason if the node with the next rows is gone and does not answer in time.
- The library uses `Scan` for a range in one group, and `OpenScan` for one over several. **It never puts several scans together in place of a snapshot.** While the nodes have `OpenScan` turned off, such a range fails with `SNAPSHOTS_DISABLED`.
- The library sends the signs that keep a scan alive while the program works on its rows. A scan that the program forgot gets none, and the nodes end it.

### 5. Errors

`HisarDbException` has a reason as text, as the nodes give it, and tells whether the outcome of a write is unknown. The exception of gRPC stays its cause, for people who read a stack trace. Its class is an internal one, and programs must not look at it. After `close` everything that waits fails with `CLIENT_CLOSED`.

## How we check it

| Claim | Test |
| --- | --- |
| No foreign type in the API | `PublicApiTest` |
| No class, service or native library outside our own names, all licenses, no dependencies in the POM | `ClientJarIT` |
| The list of embedded libraries is complete and has the right versions | `EmbeddedLibrariesTest`, `ClientJarIT` |
| A program with nothing but the jar and Java 17 writes, reads and scans over TLS while its certificates change. Damaged classes with the names of Protobuf, gRPC, Guava and our stubs come first in its class path | `NodeProgramIT` |
| The rules for scans | `HisarDbScanTest`, `CollectionScanIT` |
