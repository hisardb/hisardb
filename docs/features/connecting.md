# Connecting a client

A client uses the Java library, or stubs that are generated from [point.proto](../../protocol/src/main/proto/hisardb/v1/point.proto). This page is about the connection: how a client proves who it is, and how it knows that it talks to a node. What the calls do is in the [point API](../specifications/point-api.md). The decisions are in [ADR 0015](../adr/0015-nodes-on-separate-hosts.md#4-clients-need-tls-and-a-certificate), decision 4.

In Java, `HisarDbClient` finds the right node and repeats a call ([collections](collections.md)). It makes the connections that this page describes. The module `hisardb-client` needs Java 17 or later and has no dependencies ([ADR 0017](../adr/0017-java-client.md)).

## Certificates

A client has three PEM files:

| File | Content |
| --- | --- |
| Its certificate | Valid only for clients: the extended key usage `clientAuth` and not `serverAuth`. It must not be able to sign others. Followed by the CAs between it and the one that the nodes know. The name in it does not matter |
| Its key | PKCS #8 (`BEGIN PRIVATE KEY`), not encrypted |
| The CAs of the nodes | Those that sign the certificates of the nodes themselves. If a CA between signs them, that one has to be here |

Keys are EC with P-256 or P-384, or RSA with at least 2,048 bits. **Whoever has such a certificate can read and write everything.** There are no rights for single clients yet.

## In Java

```java
var tls = NodeTls.read(Path.of("client.crt"), Path.of("client.key"), Path.of("nodes.crt"));
try (var cluster = HisarDbClient.open(Map.of("node-a", "a.example:7500", "node-b", "b.example:7500"), tls, incarnation)) {
    // Requests go to the right node by themselves.
}
```

- The configuration gives the ID and the address of each node. The address is not in the certificate, the ID is.
- Give it all nodes of the cluster. It cannot use one that it was not told about, for example a new one that has got a voter.
- Without `NodeTls` only `127.0.0.1` is accepted. It never falls back to a connection without TLS.
- The files are looked at every 10 s. New connections use new files, and open ones stay as they are. If a CA has left the file, all connections are replaced within about 10 s, and calls that have begun go on. If the new files cannot be used, the old ones stay in use, and the log and `problem()` say why.

**With the generated stubs in Java** a program makes its own channels, and has to follow the rules of the next section as in any other language.

## In another language

**A usual TLS client is not safe enough by itself.** With the right CA and the right name it may still accept a certificate that was not made for a node, for example one without key usages, or one that a client has signed whose certificate may sign others. Set all of this:

1. **Only TLS 1.3**, and no fallback to a connection without TLS.
2. **The name:** ask for the ID of the node, not for its host. gRPC calls this the authority or the override of the target name.
3. **The CA:** only the CAs of the nodes, never those of the system. **Use a CA that signs nothing but the certificates of these nodes**, and none that also signs those of clients. If a library cannot check the next two rules, this one has to protect alone.
4. **The usage:** `serverAuth` must be stated, and `clientAuth` and `anyExtendedKeyUsage` must not be.
5. **The chain:** the CA that has signed the certificate must be in the file. Do not take one that the other side sends.
6. **No resumed sessions,** if a CA can leave the file while the program runs. A resumed session is not checked again.

7. **Renewal:** load the files again when they change. When a CA has left, open new connections and send nothing more on the old ones, because TLS does not look at them again.

These rules are for the certificate of the node. HisarDB cannot see whether a client follows them. They were tested only with the Java module here.

## When a connection is refused

| What the client sees | Why |
| --- | --- |
| `UNAVAILABLE` at the first call | One side does not accept the certificate of the other. The cause of the failure in the client says more if the client refused |
| `UNAVAILABLE` on a connection that worked, such as `Network closed for unknown reason` | The connection broke, or the CA of the client has left the file of the node. The node then ends the connection at the next call, and its log says so. gRPC connects anew by itself, with a new certificate if the client has loaded one |

`UNAVAILABLE` does not tell whether a mutation was applied. Repeat it with the same mutation ID, as the [point API](../specifications/point-api.md) says.

## Evidence

`NodeChannelsTest` shows 16 servers to a client that are not the node, among them one with a valid client certificate, and none hears a request. Four of them do hear one from a gRPC client that has only the file of the CAs. `ClientTlsTest` has the side of the node, and `NodeProgramIT` exchanges both CAs while clients write to three nodes.
