package io.github.hisardb.point;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Takes connections at an address and never says anything. They stay open when the port is free again. */
final class Silent implements AutoCloseable {
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private ServerSocket server;

    void answerNothingAt(String address) throws IOException {
        int colon = address.lastIndexOf(':');
        server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))));
        var listening = server;
        Thread.ofPlatform().daemon().start(() -> {
            try {
                while (true) {
                    sockets.add(listening.accept());
                }
            } catch (IOException closed) {
                // The port is free.
            }
        });
    }

    int connections() {
        return sockets.size();
    }

    void leavePort() throws IOException {
        server.close();
    }

    @Override
    public void close() throws IOException {
        if (server != null) {
            server.close();
        }
        for (var socket : sockets) {
            socket.close();
        }
    }
}
