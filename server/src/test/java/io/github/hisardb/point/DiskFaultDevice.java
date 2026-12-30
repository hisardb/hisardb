package io.github.hisardb.point;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * An ext4 filesystem on a dm-flakey device over a loop device of its own, for the Linux disk fault suites (M1-04;
 * see docs/research/2026-12-08-disk-fault-layer.md). It needs
 * Linux and passwordless {@code sudo}; {@link #requireAvailable()} fails, rather than skips, without them, because the
 * suites run only when a workflow asks for them. Faults touch only this device: the backing image is a file under the
 * test's temporary directory.
 */
final class DiskFaultDevice implements AutoCloseable {
    /** Less than the tests wait for a step that uses these commands, so that the report of the command comes first. */
    private static final long COMMAND_TIMEOUT_SECONDS = 120;
    /**
     * Shells from before the first device, which run the commands. A new process of this one has the open files of this one
     * until it runs its program. If it is the last to close one that is on a suspended device, it waits for the device, and
     * this process waits for it. If its command was to switch that device, both wait for ever.
     */
    private static final ConcurrentLinkedQueue<Process> SHELLS = new ConcurrentLinkedQueue<>();
    /** More than the commands that a test runs at the same time. */
    private static final int SHELL_COUNT = 12;
    /** A shell of root, also from before the first device, which reports what a command that hangs waits for. */
    private static Process witness;

    private final String name;
    private final String loop;
    private final long sectors;
    private final Path mountPoint;
    private final String filesystem;
    private final List<Path[]> binds = new ArrayList<>();
    private static final java.util.Set<DiskFaultDevice> OPEN = java.util.concurrent.ConcurrentHashMap.newKeySet();
    /** ext4 as a voter requires it (ADR 0006, M2-10). With fast commits that option loses data, so they keep the defaults. */
    private String options;
    private boolean mounted;
    private boolean suspended;

    private DiskFaultDevice(String name, String loop, long sectors, Path mountPoint, String filesystem) {
        this.name = name;
        this.filesystem = filesystem;
        this.loop = loop;
        this.sectors = sectors;
        this.mountPoint = mountPoint;
        this.options = filesystem.equals("ext4") ? "dioread_lock" : "defaults";
    }

    /**
     * Whether {@code directory} is on a device that a voter accepts (ADR 0006, M2-10), so that a process of a test can run
     * with the check. A part of it that is bound to the normal disk would be refused.
     */
    static boolean meetsTheRule(Path directory) {
        return OPEN.stream().anyMatch(device -> directory.startsWith(device.mountPoint) && device.binds.isEmpty()
                && device.filesystem.equals("ext4") && device.options.equals("dioread_lock"));
    }

    /** Mounts the filesystem anew with other options. */
    void mountWith(String options) throws IOException, InterruptedException {
        this.options = options;
        unmount();
        mount();
    }

    /** Changes the options of the mounted filesystem, also while files are open. */
    void remount(String options) throws IOException, InterruptedException {
        this.options = options;
        sudo("mount", "-o", "remount," + options, mountPoint.toString());
    }

    /** Turns a feature of the ext4 filesystem on, or off with {@code ^}. */
    void setFeature(String feature) throws IOException, InterruptedException {
        unmount();
        sudo("tune2fs", "-O", feature, path());
        mount();
    }

    /** Fails unless this host can create the device: Linux, passwordless sudo and the dm-flakey module. */
    static void requireAvailable() throws IOException, InterruptedException {
        if (!System.getProperty("os.name").equals("Linux")) {
            throw new IOException("The disk fault suites need Linux, not " + System.getProperty("os.name"));
        }
        sudo("true");
        sudo("modprobe", "dm_flakey");
        synchronized (DiskFaultDevice.class) {
            if (witness == null) {
                witness = new ProcessBuilder("sudo", "-n", "sh").redirectErrorStream(true).start();
                while (SHELLS.size() < SHELL_COUNT) {
                    SHELLS.add(new ProcessBuilder("sh").redirectErrorStream(true).start());
                }
            }
        }
        System.out.println("Disk fault host: " + run(List.of("uname", "-srm")).strip());
    }

    /**
     * Creates an image of {@code megabytes}, attaches it, puts a healthy dm-flakey device and a fresh ext4 filesystem
     * on it and mounts it, empty and owned by this user, at {@code mountPoint}, which must be an empty directory.
     */
    static DiskFaultDevice create(Path image, Path mountPoint, int megabytes) throws IOException, InterruptedException {
        return create(image, mountPoint, megabytes, "ext4");
    }

    /**
     * Whether this host can make the filesystem: ext4 always, also as {@code ext4-fast_commit} (with fast commits,
     * M1-21) and {@code ext4-nojournal} (without a journal, so nothing orders metadata changes, M1-22); xfs only if
     * xfsprogs is installed (M1-21).
     */
    static boolean canMake(String filesystem) throws IOException, InterruptedException {
        String tool = "mkfs." + filesystem;
        return filesystem.startsWith("ext4") || run(List.of("sh", "-c", "if test -x /usr/sbin/" + tool + " || test -x /sbin/"
                + tool + " || command -v " + tool + " >/dev/null; then echo found; fi"), true).contains("found");
    }

    /**
     * Like {@link #create(Path, Path, int)} with {@code ext4} or {@code xfs} (M1-21). Only ext4 supports
     * {@link #repair()} and {@link #remountReadOnly()}.
     */
    static DiskFaultDevice create(Path image, Path mountPoint, int megabytes, String filesystem)
            throws IOException, InterruptedException {
        if (!List.of("ext4", "ext4-fast_commit", "ext4-nojournal", "xfs").contains(filesystem)) {
            throw new IllegalArgumentException("Unsupported filesystem " + filesystem);
        }
        run(List.of("truncate", "-s", megabytes + "M", image.toString()));
        String loop = sudo("losetup", "-f", "--show", image.toString()).strip();
        long sectors = Long.parseLong(sudo("blockdev", "--getsz", loop).strip());
        var device = new DiskFaultDevice("hisardb-" + UUID.randomUUID(), loop, sectors, mountPoint, filesystem);
        try {
            sudo("dmsetup", "create", device.name, "--table", device.table(""));
            if (filesystem.equals("ext4")) {
                sudo("mkfs.ext4", "-q", "-F", device.path());
            } else if (filesystem.equals("ext4-fast_commit")) {
                sudo("mkfs.ext4", "-q", "-F", "-O", "fast_commit", device.path());
            } else if (filesystem.equals("ext4-nojournal")) {
                sudo("mkfs.ext4", "-q", "-F", "-O", "^has_journal", device.path());
            } else {
                sudo("mkfs.xfs", "-q", "-f", device.path());
            }
            device.mount();
        } catch (IOException | InterruptedException | RuntimeException failure) {
            device.closeAfter(failure);
            throw failure;
        }
        OPEN.add(device);
        return device;
    }

    /** Makes every later write to the device fail with EIO, without syncing the filesystem first. */
    void failWrites() throws IOException, InterruptedException {
        swap(table("1 error_writes"));
    }

    /**
     * Makes writes succeed again after {@link #failWrites()} without unmounting, so the page cache, and the pages a
     * failed writeback left clean, stay as they are: a container restarted on the same node sees that state (M1-20).
     */
    void healWrites() throws IOException, InterruptedException {
        swap(table(""));
    }

    /**
     * The first half of a power loss for a writer inside this process: the device drops every later write and reports
     * it as done, so what this process learns from now on means nothing. {@link #cut()} does the rest once the writer
     * has closed its files.
     */
    void dropWrites() throws IOException, InterruptedException {
        swap(table("1 drop_writes"));
    }

    /**
     * Makes the device stop answering: every later read and write that reaches it waits, without an error, until
     * {@link #resume()}, as on a volume that hangs (M1-40). A process with a thread in such a wait cannot end before.
     */
    void suspend() throws IOException, InterruptedException {
        sudo("dmsetup", "suspend", "--nolockfs", name);
        suspended = true;
    }

    void resume() throws IOException, InterruptedException {
        sudo("dmsetup", "resume", name);
        suspended = false;
    }

    /**
     * Counts the bytes of {@code file} that differ between a read through the page cache and an {@code O_DIRECT} read,
     * which bypasses the cache: what the process sees but the device does not hold (M1-20).
     */
    static long bytesNotOnDevice(Path file) throws IOException {
        int block = Math.toIntExact(Files.getFileStore(file).getBlockSize());
        int chunk = 1 << 20;
        var direct = java.nio.ByteBuffer.allocateDirect(chunk + block).alignedSlice(block);
        var cached = java.nio.ByteBuffer.allocate(chunk);
        long differing = 0;
        try (var viaCache = java.nio.channels.FileChannel.open(file, java.nio.file.StandardOpenOption.READ);
                var viaDevice = java.nio.channels.FileChannel.open(file, java.nio.file.StandardOpenOption.READ,
                        com.sun.nio.file.ExtendedOpenOption.DIRECT)) {
            long size = viaCache.size();
            for (long position = 0; position < size; position += chunk) {
                int length = (int) Math.min(chunk, size - position);
                cached.clear().limit(length);
                while (cached.hasRemaining() && viaCache.read(cached, position + cached.position()) > 0) {
                    // Read the whole chunk.
                }
                // O_DIRECT reads whole blocks: round up, then compare only the file's bytes.
                direct.clear().limit(Math.min(direct.capacity(), (length + block - 1) / block * block));
                // A short read ends at the end of the file, at a position O_DIRECT cannot read from again.
                while (direct.hasRemaining() && direct.position() % block == 0
                        && viaDevice.read(direct, position + direct.position()) > 0) {
                    // Read up to the end of the file.
                }
                for (int i = 0; i < length; i++) {
                    if (i >= direct.position() || cached.get(i) != direct.get(i)) {
                        differing++;
                    }
                }
            }
        }
        return differing;
    }

    /**
     * Makes every later read from the device fail with EIO while writes still succeed, without syncing the filesystem
     * first. A read served from the page cache does not reach the device: see {@link #dropCaches()}.
     */
    void failReads() throws IOException, InterruptedException {
        swap(table("1 error_reads"));
    }

    /**
     * Makes ext4 remount this filesystem read-only, as it does after it detects an error: every later write fails
     * with EROFS while reads still succeed and the device stays healthy. Sets the error behavior to remount-ro and
     * raises a filesystem error through ext4's {@code trigger_fs_error} attribute. {@link #repair()} undoes it.
     */
    void remountReadOnly() throws IOException, InterruptedException {
        sudo("mount", "-o", "remount,errors=remount-ro", mountPoint.toString());
        String dm = "dm-" + sudo("dmsetup", "info", "-c", "--noheadings", "-o", "minor", name).strip();
        sudo("sh", "-c", "echo hisardb-test > /sys/fs/ext4/" + dm + "/trigger_fs_error");
    }

    /**
     * Writes back the dirty pages of every filesystem and drops the clean ones from the page cache, so that the next
     * read of a file on this device reaches it. The kernel offers this only for the whole cache.
     */
    static void dropCaches() throws IOException, InterruptedException {
        sudo("sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches");
    }

    /**
     * Makes the device healthy again after {@link #failWrites()}, {@link #failReads()} or {@link #remountReadOnly()}:
     * unmounts, checks and repairs the filesystem as an operator would after the error, and mounts it again. Returns
     * the repair's report.
     */
    String repair() throws IOException, InterruptedException {
        swap(table(""));
        unmount();
        var check = new ProcessBuilder(List.of("sudo", "-n", "e2fsck", "-fy", path())).redirectErrorStream(true).start();
        String report = new String(check.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!check.waitFor(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            check.destroyForcibly();
            throw new IOException("e2fsck did not finish");
        }
        // 0: clean, 1: errors corrected. Anything else leaves the filesystem unusable.
        if (check.exitValue() > 1) {
            throw new IOException("e2fsck failed with status " + check.exitValue() + ":\n" + report);
        }
        mount();
        return "e2fsck status " + check.exitValue() + "\n" + report;
    }

    /**
     * Bind-mounts {@code source}, a directory outside this device, at {@code target}, a directory on it, so that a
     * subtree of the voter stays on the normal disk. The bind is undone before every unmount and redone after every
     * mount.
     */
    void bind(Path source, Path target) throws IOException, InterruptedException {
        sudo("mount", "--bind", source.toString(), target.toString());
        binds.add(new Path[] {source, target});
    }

    /**
     * Keeps the kernel from writing back this filesystem's dirty pages on its own until the hold is closed: periodic
     * writeback off and the dirty expiry at an hour (both host-wide), and the ext4 journal commit at an hour on this
     * filesystem. Only a sync, memory pressure or a {@link #cut()} ends a dirty page then. A cut mounts with the default
     * commit interval again; closing the hold restores the host-wide values.
     */
    AutoCloseable holdWriteback() throws IOException, InterruptedException {
        String writeback = sudo("sysctl", "-n", "vm.dirty_writeback_centisecs").strip();
        String expire = sudo("sysctl", "-n", "vm.dirty_expire_centisecs").strip();
        AutoCloseable restore = () -> {
            try {
                sudo("sysctl", "-q", "-w", "vm.dirty_writeback_centisecs=" + writeback);
            } finally {
                sudo("sysctl", "-q", "-w", "vm.dirty_expire_centisecs=" + expire);
            }
        };
        try {
            sudo("sysctl", "-q", "-w", "vm.dirty_writeback_centisecs=0");
            sudo("sysctl", "-q", "-w", "vm.dirty_expire_centisecs=360000");
            if (filesystem.equals("ext4") || filesystem.equals("ext4-fast_commit")) {
                sudo("mount", "-o", "remount,commit=3600", mountPoint.toString());
            }
        } catch (IOException | InterruptedException | RuntimeException failure) {
            try {
                restore.close();
            } catch (Exception restoreFailed) {
                failure.addSuppressed(restoreFailed);
            }
            throw failure;
        }
        return restore;
    }

    /**
     * Holds the journal of this ext4 filesystem back again after a {@link #cut()}, while a {@link #holdWriteback()} of any
     * device holds the pages of the host.
     */
    void holdJournal() throws IOException, InterruptedException {
        sudo("mount", "-o", "remount,commit=3600", mountPoint.toString());
    }

    /**
     * Lets the kernel write dirty pages back at once while {@link #holdWriteback()} still keeps the journal from
     * committing on its own, and waits two seconds for it.
     */
    void writePagesBack() throws IOException, InterruptedException {
        sudo("sysctl", "-q", "-w", "vm.dirty_expire_centisecs=1");
        sudo("sysctl", "-q", "-w", "vm.dirty_writeback_centisecs=10");
        java.util.concurrent.TimeUnit.SECONDS.sleep(2);
    }

    /** What a power-loss cut dropped. */
    record Cut(long droppedSectors, long millis) {}

    /**
     * Simulates a power loss of this device after its writer was killed: suspends the device without syncing the
     * filesystem, makes it drop every later write, unmounts (the unmount's flush is dropped), restores the normal
     * table and mounts again. Fails if any sector reached the backing loop device between the cut and the remount,
     * which would mean unsynced data was written after all.
     */
    Cut cut() throws IOException, InterruptedException {
        long started = System.nanoTime();
        sudo("dmsetup", "suspend", "--nolockfs", name);
        String dm = "dm-" + sudo("dmsetup", "info", "-c", "--noheadings", "-o", "minor", name).strip();
        String loopName = Path.of(loop).getFileName().toString();
        long loopBefore = sectorsWritten(loopName);
        long dmBefore = sectorsWritten(dm);
        sudo("dmsetup", "load", name, "--table", table("1 drop_writes"));
        sudo("dmsetup", "resume", name);
        unmount();
        long loopAfter = sectorsWritten(loopName);
        long dmAfter = sectorsWritten(dm);
        if (loopAfter != loopBefore) {
            throw new IOException((loopAfter - loopBefore) + " sectors reached the loop device after the cut");
        }
        swap(table(""));
        mount();
        return new Cut(dmAfter - dmBefore, (System.nanoTime() - started) / 1_000_000);
    }

    private static long sectorsWritten(String device) throws IOException {
        // Field 7 of /sys/block/<device>/stat counts the sectors written.
        return Long.parseLong(Files.readString(Path.of("/sys/block", device, "stat")).strip().split("\\s+")[6]);
    }

    /** Syncs this filesystem, so that what was written so far survives a later fault. */
    void sync() throws IOException, InterruptedException {
        run(List.of("sync", "-f", mountPoint.toString()));
    }

    @Override
    public void close() throws IOException {
        closeAfter(null);
    }

    private void closeAfter(Throwable primary) throws IOException {
        OPEN.remove(this);
        var failures = new ArrayList<String>();
        try {
            if (suspended) {
                resume();
            }
            if (mounted) {
                try {
                    unmount();
                } catch (IOException busy) {
                    for (var bind : binds.reversed()) {
                        run(List.of("sudo", "-n", "umount", "-l", bind[1].toString()), true);
                    }
                    sudo("umount", "-l", mountPoint.toString());
                }
            }
            try {
                sudo("dmsetup", "remove", name);
            } catch (IOException missing) {
                failures.add(missing.getMessage());
            }
            sudo("losetup", "-d", loop);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            failures.add("interrupted");
        } catch (IOException failed) {
            failures.add(failed.getMessage());
        }
        if (!failures.isEmpty()) {
            var failure = new IOException("The disk fault device was not fully removed: " + failures);
            if (primary != null) {
                primary.addSuppressed(failure);
            } else {
                throw failure;
            }
        }
    }

    private void mount() throws IOException, InterruptedException {
        if (filesystem.equals("ext4-nojournal")) {
            // The tests read this filesystem between a cut and e2fsck. Mounted unchecked, the kernel's lazy inode table
            // initialization may then zero the inodes of synced files, because the group descriptor, which nothing
            // syncs without a journal, still counts them as unused (scripts/research/disk_faults/unchecked_mount.sh).
            sudo("mount", "-o", "noinit_itable", path(), mountPoint.toString());
        } else {
            sudo("mount", "-o", options, path(), mountPoint.toString());
        }
        mounted = true;
        // The voter directory must look like any other: no lost+found next to the Raft storage.
        Path lostAndFound = mountPoint.resolve("lost+found");
        if (Files.exists(lostAndFound)) {
            // After a repair it can hold files that had lost their name.
            System.out.print(sudo("find", lostAndFound.toString(), "-mindepth", "1", "-ls"));
            sudo("find", lostAndFound.toString(), "-delete");
        }
        sudo("chown", run(List.of("id", "-u")).strip() + ":" + run(List.of("id", "-g")).strip(),
                mountPoint.toString());
        for (var bind : binds) {
            sudo("mount", "--bind", bind[0].toString(), bind[1].toString());
        }
    }

    private void unmount() throws IOException, InterruptedException {
        for (var bind : binds.reversed()) {
            sudo("umount", bind[1].toString());
        }
        sudo("umount", mountPoint.toString());
        mounted = false;
    }

    /** Swaps the live table without syncing the filesystem first (dmsetup suspend --nolockfs). */
    /**
     * Makes every read of the middle half of {@code file} fail with EIO, as a bad place on the disk does, while the rest of
     * the file and of the device stays healthy. Nobody may write to the file. A read from the page cache does not reach
     * the device: see {@link #dropCaches()}. {@link #healWrites()} ends it.
     */
    void failReadsOf(Path file) throws IOException, InterruptedException {
        sync();
        // Lines such as "   0:        0..      15:      34816..     34831:     16:             last,eof", in sectors.
        var extents = new java.util.TreeMap<Long, Long>();
        var line = java.util.regex.Pattern.compile("^\\s*\\d+:\\s*\\d+\\.\\.\\s*\\d+:\\s*(\\d+)\\.\\.\\s*(\\d+):.*$",
                java.util.regex.Pattern.MULTILINE).matcher(sudo("filefrag", "-v", "-b512", file.toString()));
        while (line.find()) {
            extents.put(Long.parseLong(line.group(1)), Long.parseLong(line.group(2)) + 1);
        }
        if (extents.isEmpty()) {
            throw new IOException("No blocks of " + file + " are known");
        }
        var table = new StringBuilder();
        long at = 0;
        // In whole pages of 8 sectors, so that no page has a part that can be read.
        for (var extent : extents.entrySet()) {
            long quarter = (extent.getValue() - extent.getKey()) / 32 * 8;
            long from = extent.getKey() + quarter;
            long to = extent.getValue() - quarter;
            healthy(table, at, from);
            table.append(from).append(' ').append(to - from).append(" error\n");
            at = to;
        }
        healthy(table, at, sectors);
        swap(table.toString());
    }

    private void healthy(StringBuilder table, long from, long to) {
        if (to > from) {
            table.append(from).append(' ').append(to - from).append(" linear ").append(loop).append(' ').append(from)
                    .append('\n');
        }
    }

    private void swap(String table) throws IOException, InterruptedException {
        sudo("dmsetup", "suspend", "--nolockfs", name);
        sudo("dmsetup", "load", name, "--table", table);
        sudo("dmsetup", "resume", name);
    }

    private String table(String features) {
        // Up for a long interval and never down: the features apply only while the device is down, so a table with
        // features is written down-only instead.
        return features.isEmpty() ? "0 " + sectors + " flakey " + loop + " 0 180 0"
                : "0 " + sectors + " flakey " + loop + " 0 0 180 " + features;
    }

    private String path() {
        return "/dev/mapper/" + name;
    }

    private static String sudo(String... command) throws IOException, InterruptedException {
        var full = new ArrayList<String>(List.of("sudo", "-n"));
        full.addAll(List.of(command));
        return run(full);
    }

    private static String run(List<String> command) throws IOException, InterruptedException {
        return run(command, false);
    }

    private static String run(List<String> command, boolean tolerateFailure)
            throws IOException, InterruptedException {
        return run(command, tolerateFailure, COMMAND_TIMEOUT_SECONDS);
    }

    /** Runs the command in a shell that was there before the devices, if one is free. */
    static String run(List<String> command, boolean tolerateFailure, long seconds)
            throws IOException, InterruptedException {
        var ran = new FutureTask<String>(() -> {
            var free = SHELLS.poll();
            var shell = free != null ? free : new ProcessBuilder("sh").redirectErrorStream(true).start();
            String end = "\n" + UUID.randomUUID() + " ";
            String quoted = command.stream().map(word -> "'" + word.replace("'", "'\\''") + "'")
                    .collect(Collectors.joining(" "));
            shell.getOutputStream().write((quoted + " </dev/null 2>&1; printf '\\n%s %s\\n' " + end.strip() + " $?\n")
                    .getBytes(StandardCharsets.UTF_8));
            shell.getOutputStream().flush();
            var bytes = new java.io.ByteArrayOutputStream();
            String all = "";
            int at = -1;
            while (at < 0 || all.indexOf('\n', at + 1) < 0) {
                byte[] more = new byte[8192];
                int count = shell.getInputStream().read(more);
                if (count < 0) {
                    throw new IOException("The shell of " + command + " ended: " + all);
                }
                bytes.write(more, 0, count);
                all = bytes.toString(StandardCharsets.UTF_8);
                at = all.indexOf(end);
            }
            // One whose command hangs does not come back.
            SHELLS.add(shell);
            String output = all.substring(0, at);
            int status = Integer.parseInt(all.substring(at + end.length()).strip());
            if (status != 0 && !tolerateFailure) {
                throw new IOException(command + " failed with status " + status + ": " + output.strip());
            }
            return output;
        });
        var thread = Thread.ofPlatform().daemon().name("disk-fault-command").start(ran);
        try {
            return ran.get(seconds, TimeUnit.SECONDS);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof IOException refused) {
                throw refused;
            }
            throw new IOException(command + " did not run", failed.getCause());
        } catch (TimeoutException late) {
            String report = "Did not end in " + seconds + " s: " + command + "\nThis process waits at "
                    + List.of(thread.getStackTrace()) + "\n" + waiting();
            System.out.println(report);
            throw new IOException(report);
        }
    }

    /** The threads of this host that wait for a device, and all of the commands, with the place in the kernel. */
    private static synchronized String waiting() throws InterruptedException {
        if (witness == null) {
            return "No witness was started";
        }
        String end = "end-" + UUID.randomUUID();
        // Without the command lines: to read one can wait for the same lock as the thread.
        String script = """
                for t in /proc/[0-9]*/task/[0-9]*; do
                  read -r name 2>/dev/null < $t/comm || continue
                  state=$(sed -n 's/^State:[[:space:]]*//p' $t/status 2>/dev/null)
                  case "$state/$name" in
                    D*|*/sudo|*/dmsetup|*/jspawnhelper|*/*udev*) echo "$t $name $state"; cat $t/stack 2>/dev/null;;
                  esac
                done
                dmesg | tail -n 40
                dmsetup info -c
                dmsetup udevcookies
                echo END
                """.replace("END", end);
        var lines = new ConcurrentLinkedQueue<String>();
        var done = new CountDownLatch(1);
        Thread.ofPlatform().daemon().name("disk-fault-witness").start(() -> {
            try {
                witness.getOutputStream().write(script.getBytes(StandardCharsets.UTF_8));
                witness.getOutputStream().flush();
                for (String line; (line = witness.inputReader(StandardCharsets.UTF_8).readLine()) != null && !line.equals(end); ) {
                    lines.add(line);
                }
            } catch (IOException failed) {
                lines.add("The witness failed: " + failed);
            }
            done.countDown();
        });
        if (!done.await(20, TimeUnit.SECONDS)) {
            lines.add("The witness did not end either");
        }
        return String.join("\n", lines);
    }
}
