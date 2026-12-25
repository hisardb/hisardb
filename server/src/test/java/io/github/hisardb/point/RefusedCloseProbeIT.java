package io.github.hisardb.point;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Temporary: closes a host again and again whose voter was refused, and shows what its gRPC server waits for. */
class RefusedCloseProbeIT {
    @TempDir
    Path directory;

    @Test
    void refusedAndClosed() throws Exception {
        long until = System.nanoTime() + TimeUnit.MINUTES.toNanos(Integer.getInteger("probe.minutes", 15));
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            var written = new java.util.TreeMap<String, String>();
            cluster.fill(0, 1, 5, 50, written);
            cluster.requireAll(0, written);
            Thread.sleep(500);
            cluster.hosts[2].close();
            cluster.hosts[2] = null;
            Path current = cluster.voterRoot(2, 0).resolve("raft").resolve(cluster.groupId(0).getUuid().toString())
                    .resolve("current");
            // A header with a wrong byte in every open segment: the voter is refused each time.
            byte[] damaged = new byte[1 << 20];
            java.util.Arrays.fill(damaged, SegmentedRaftLogFormat.getTerminator());
            damaged[0] = 'X';
            try (var files = Files.list(current)) {
                for (Path file : files.filter(one -> one.getFileName().toString().startsWith("log_inprogress_")).toList()) {
                    Files.write(file, damaged);
                }
            }
            var closing = new AtomicLong();
            var main = Thread.currentThread();
            var watch = Thread.ofPlatform().daemon().start(() -> {
                while (true) {
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException over) {
                        return;
                    }
                    long since = closing.get();
                    if (since != 0 && System.nanoTime() - since > TimeUnit.SECONDS.toNanos(15)) {
                        System.out.println("PROBE stuck in " + java.util.Arrays.stream(main.getStackTrace()).limit(9).toList());
                        for (int i = 0; i < 2; i++) {
                            try {
                                show(cluster.hosts[2]);
                                Thread.sleep(3000);
                            } catch (Throwable failed) {
                                failed.printStackTrace(System.out);
                            }
                        }
                        main.interrupt();
                        return;
                    }
                }
            });
            int rounds = 0;
            try {
                for (; System.nanoTime() < until; rounds++) {
                    try {
                        cluster.recover(2);
                        throw new AssertionError("not refused");
                    } catch (java.io.IOException refused) {
                        if (rounds == 0) {
                            System.out.println("PROBE refused with " + refused);
                        }
                    }
                    closing.set(System.nanoTime());
                    cluster.hosts[2].close();
                    closing.set(0);
                    cluster.hosts[2] = null;
                }
            } finally {
                watch.interrupt();
                System.out.println("PROBE refused rounds " + rounds);
            }
        }
    }

    private static Object get(Object of, String name) throws Exception {
        for (Class<?> c = of.getClass(); c != null; c = c.getSuperclass()) {
            for (Field field : c.getDeclaredFields()) {
                if (field.getName().equals(name)) {
                    field.setAccessible(true);
                    return field.get(of);
                }
            }
        }
        return "no field " + name;
    }

    private static void show(Object root) throws Exception {
        var seen = Collections.newSetFromMap(new IdentityHashMap<Object, Boolean>());
        var queue = new ArrayDeque<Object>();
        queue.add(root);
        while (!queue.isEmpty()) {
            Object at = queue.poll();
            if (at == null || !seen.add(at) || seen.size() > 300_000) {
                continue;
            }
            String type = at.getClass().getName();
            if (type.endsWith(".io.grpc.internal.ServerImpl")) {
                server(at);
                continue;
            }
            if (at instanceof java.util.Map<?, ?> map) {
                queue.addAll(map.values().stream().filter(java.util.Objects::nonNull).toList());
            } else if (at instanceof Iterable<?> many && type.startsWith("java.")) {
                many.forEach(one -> {
                    if (one != null) {
                        queue.add(one);
                    }
                });
            } else if (at instanceof Object[] array) {
                for (int i = 0; i < Array.getLength(array); i++) {
                    if (array[i] != null) {
                        queue.add(array[i]);
                    }
                }
            } else if (type.startsWith("io.github.hisardb") || type.startsWith("org.apache.ratis")) {
                for (Class<?> c = at.getClass(); c != null && !c.getName().startsWith("java."); c = c.getSuperclass()) {
                    for (Field field : c.getDeclaredFields()) {
                        if (!field.getType().isPrimitive() && !Modifier.isStatic(field.getModifiers())) {
                            try {
                                field.setAccessible(true);
                                Object value = field.get(at);
                                if (value != null) {
                                    queue.add(value);
                                }
                            } catch (Exception hidden) {
                                // Not needed.
                            }
                        }
                    }
                }
            }
        }
        System.out.println("PROBE| looked at " + seen.size());
    }

    private static void server(Object server) throws Exception {
        System.out.println("PROBE| server started=" + get(server, "started") + " shutdown=" + get(server, "shutdown")
                + " status=" + get(server, "shutdownNowStatus") + " callback=" + get(server, "serverShutdownCallbackInvoked")
                + " serversTerminated=" + get(server, "transportServersTerminated") + " terminated="
                + get(server, "terminated"));
        Object netty = get(server, "transportServer");
        System.out.println("PROBE|  netty terminated=" + get(netty, "terminated") + " listening=" + get(netty, "channelGroup"));
        for (Object transport : new java.util.ArrayList<>((java.util.Collection<?>) get(server, "transports"))) {
            var channel = (org.apache.ratis.thirdparty.io.netty.channel.Channel) get(transport, "channel");
            Object handler = get(transport, "grpcHandler");
            System.out.println("PROBE|  transport " + channel + " open=" + channel.isOpen() + " active=" + channel.isActive()
                    + " registered=" + channel.isRegistered() + " closed=" + channel.closeFuture().isDone()
                    + " pipeline=" + channel.pipeline().names() + " terminated=" + get(transport, "terminated"));
            if (handler instanceof org.apache.ratis.thirdparty.io.netty.handler.codec.http2.Http2ConnectionHandler http2) {
                System.out.println("PROBE|   graceful=" + get(handler, "gracefulShutdown") + " streams="
                        + http2.connection().numActiveStreams() + " goAwaySent=" + http2.connection().goAwaySent()
                        + " goAwayReceived=" + http2.connection().goAwayReceived() + " closeListener="
                        + get(handler, "closeListener"));
            } else {
                System.out.println("PROBE|   handler " + handler);
            }
        }
    }
}
