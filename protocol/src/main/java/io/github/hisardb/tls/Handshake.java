package io.github.hisardb.tls;

import java.nio.ByteBuffer;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;

/**
 * Connects two sides in memory. Connections have rules of their own for keys and signatures, so that the JDK can accept
 * files with which each connection would fail, such as those of a CA with Ed25519.
 */
public final class Handshake {
    /** More than two certificate files at their limit need. */
    private static final int MAX_BYTES = 4 * TlsFiles.MAX_FILE_BYTES;
    private static final int MAX_STEPS = 1_000;

    private Handshake() {}

    /**
     * With {@code both} also the server has to accept what the client shows. Otherwise it is enough that the client has
     * accepted the server.
     *
     * @throws SSLException if no connection comes about
     */
    public static void require(SSLEngine client, SSLEngine server, boolean both) throws SSLException {
        client.beginHandshake();
        server.beginHandshake();
        var toServer = ByteBuffer.allocate(MAX_BYTES).flip();
        var toClient = ByteBuffer.allocate(MAX_BYTES).flip();
        for (int step = 0; step < MAX_STEPS; step++) {
            if (isDone(client) && (!both || isDone(server) && !toServer.hasRemaining() && !toClient.hasRemaining())) {
                return;
            }
            advance(client, toClient, toServer);
            advance(server, toServer, toClient);
        }
        throw new SSLException("The handshake does not end");
    }

    private static boolean isDone(SSLEngine engine) {
        return engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING;
    }

    /** Takes what has come, and adds what this side has to say. Both buffers are ready to be read. */
    private static void advance(SSLEngine engine, ByteBuffer in, ByteBuffer out) throws SSLException {
        for (Runnable task; (task = engine.getDelegatedTask()) != null; ) {
            task.run();
        }
        // Also with nothing new: after a task the engine goes on with what it had taken before.
        if (in.hasRemaining() || engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_UNWRAP) {
            engine.unwrap(in, ByteBuffer.allocate(MAX_BYTES));
        }
        out.compact();
        try {
            if (engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                engine.wrap(ByteBuffer.allocate(0), out);
            }
        } finally {
            out.flip();
        }
    }
}
