# Issue draft for grpc-java: `shutdownNow()` can miss a connection that is being accepted

**December 25, 2026 · M1-59 · Draft for the maintainer to file; not filed.** A search of the grpc-java issues for `awaitTermination shutdownNow` found no report of it.

## Text

**Title:** Server.shutdownNow() can miss a connection that is being accepted, and the server then never terminates

**Version:** 1.75.0 and 1.82.1 (shaded in `ratis-thirdparty-misc` 1.0.10 and 1.1.0). `NettyServerTransport.shutdownNow` is the same on `master` on December 25, 2026.

`NettyServerTransport.shutdownNow(Status)` writes a `ForcefulCloseCommand` to the channel. `NettyServer` registers a transport with `listener.transportCreated(transport)` before `transport.start(...)` adds the handler to the pipeline. Netty chooses the first handler of a write when `writeAndFlush` is called. For a command written in between that is the head of the pipeline, which does not know the message: the write fails, nobody looks at its promise, and the connection stays open.

Usually `ServerListenerImpl.serverShutdown()` runs first with `shutdownNowStatus == null`. It calls `transport.shutdown()`, which is `channel.close()` and works without a handler. But `ServerImpl.shutdownNow()` can store its status before that callback runs: `NettyServer.shutdown()` waits for the future of the channel group, whose waiters are woken before its listeners are called. The callback then calls only `transport.shutdownNow(status)`, and `shutdownNow()` itself skips the transports because the callback had not run yet.

The result is a server with `shutdown=true`, `transportServersTerminated=true` and one or two open transports with their handlers in place and no GOAWAY sent. It goes on serving streams, and `awaitTermination()` returns only when the connection ends from the other side.

**Expected:** `shutdownNow()` ends every connection.

**Possible fix:** let `NettyServerTransport.shutdownNow` close the channel if the write of the command fails, or remember the status and apply it at the end of `start()`.

## Evidence

- [GrpcShutdownRace.java](../../scripts/research/GrpcShutdownRace.java) forces the order with gRPC alone, on macOS. Both versions printed `terminated within 5 s: false`, and `true` after the client had closed.
- Without a forced order: a loop that starts and closes a host whose voter is refused, while two peers connect to it, got stuck on 11 of 14 Linux machines within 15 minutes ([run 51798041695](https://github.com/hisardb/hisardb/actions/runs/51798041695)). The state of the server was the one above in each of the 11.
