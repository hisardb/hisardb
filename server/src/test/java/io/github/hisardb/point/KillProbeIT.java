package io.github.hisardb.point;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Temporary: how a child ends that dies while RocksDB opens, with Runtime.halt and with ProcessExit.now. */
class KillProbeIT {
    @TempDir
    Path directory;

    @Test
    void statuses() throws Exception {
        long until = System.nanoTime() + java.time.Duration.ofMinutes(Integer.getInteger("probe.minutes", 40)).toNanos();
        var counts = new TreeMap<String, Integer>();
        try (var threads = Executors.newFixedThreadPool(3)) {
            var running = new java.util.ArrayList<Future<Void>>();
            for (int t = 0; t < 3; t++) {
                Path own = Files.createDirectories(directory.resolve("t" + t));
                running.add(threads.submit(() -> {
                    try (var cluster = new HostCluster(own.resolve("cluster"), 2, HostCluster::installing)) {
                        for (int i = 0; System.nanoTime() < until; i++) {
                            boolean halt = i % 2 == 0;
                            PointHostProcess.HALT.set(halt);
                            Path control = own.resolve("start");
                            int status;
                            String console;
                            try (var child = PointHostProcess.start(cluster, 2, control, false,
                                    PointHostProcess.CREATED + "points/CURRENT")) {
                                status = child.awaitDeath();
                                console = child.console();
                            }
                            synchronized (counts) {
                                counts.merge((halt ? "halt " : "_exit ") + status, 1, Integer::sum);
                                if (status != 137) {
                                    System.out.println("PROBE " + halt + " " + status + " " + console.lines()
                                            .filter(line -> !line.startsWith("WARNING")).toList());
                                }
                            }
                            delete(control);
                            delete(cluster.hostRoot(2));
                        }
                    }
                    return null;
                }));
            }
            for (var one : running) {
                one.get();
            }
        }
        System.out.println("PROBE statuses " + counts);
    }

    private static void delete(Path root) throws java.io.IOException {
        try (var files = Files.walk(root)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
        }
    }
}
