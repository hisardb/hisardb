package io.github.hisardb.point;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Refuses the volumes on which ext4 can lose synced writes (ADR 0006, M2-10). On ext4 a voter needs the mount option
 * {@code dioread_lock} or {@code nodelalloc}, no {@code buffered_iomap}, and no fast commits: with either option, fast
 * commits lose synced blocks after a crash (CVE-2026-157505). This holds for every kernel version.
 *
 * <p>The options come from {@code /proc/fs/ext4/<device>/options}, which shows them all. {@code /proc/self/mountinfo}
 * leaves out those that are defaults of the volume, so it decides only if the first cannot be read, with a warning.
 *
 * <p>Fast commits are a feature of the volume, and most kernels list them in neither place. Their counters in
 * {@code fc_info} tell: a few syncs of a regular file raise the number of commits there, and only with fast commits.
 * The number of ineligible commits says nothing, because kernels before 5.17 raise it without fast commits too.
 */
final class VolumeCheck {
    /** Set to 1 for tests on machines whose disk is mounted otherwise. Not for data that matters. */
    static final String OFF_VARIABLE = "HISARDB_TEST_ANY_VOLUME";

    /** The voters of a process that start together need the syncs only once. The counters are read for each of them. */
    private static final long SYNCS_HOLD_NANOS = TimeUnit.MINUTES.toNanos(1);

    /** The first sync after a mount is a full commit, and one that meets another commit does not count. */
    private static final int SYNCS = 5;

    /** More than an inode can hold. */
    private static final int STEP_BYTES = 4096;

    /** Filesystems on a local device that are not ext4: they start as before, without a warning. */
    private static final Set<String> LOCAL = Set.of("xfs", "btrfs", "zfs", "bcachefs", "f2fs", "ext2", "ext3", "tmpfs");

    private static final System.Logger LOG = System.getLogger(VolumeCheck.class.getName());

    /** An ext4 volume of the voter with the options that ext4 can lose synced writes with. */
    static final class UnsafeVolume extends IOException implements StorageErrors.Classified {
        UnsafeVolume(String message) {
            super(message);
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.VALIDATION;
        }
    }

    /** The kernel did not show the state of a volume. That says nothing about the disk (ADR 0007). */
    static final class NotShown extends IOException implements StorageErrors.Classified {
        NotShown(String message) {
            super(message);
        }

        @Override
        public StorageErrors.Kind kind() {
            return StorageErrors.Kind.VALIDATION;
        }
    }

    /** Where the kernel shows its state. Tests give another place. */
    interface Kernel {
        Kernel LINUX = new Kernel() {
            @Override
            public Path root() {
                return Path.of("/");
            }

            @Override
            public String device(Path path) throws IOException {
                return numbers((long) Files.getAttribute(path, "unix:dev"));
            }

            @Override
            public Synced file(Path directory) throws IOException {
                // On Linux the JDK removes the name right after it opened the file, so nothing stays after a crash.
                var file = FileChannel.open(directory.resolve(".hisardb-volume-check-" + UUID.randomUUID()),
                        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, StandardOpenOption.DELETE_ON_CLOSE);
                return new Synced() {
                    @Override
                    public void sync() throws IOException {
                        // The size has to change. Else a quick sync may find nothing to commit, which does not count.
                        // Whole blocks, so that it does not depend on how ext4 commits a file inside its inode.
                        var content = ByteBuffer.allocate(STEP_BYTES);
                        while (content.hasRemaining()) {
                            file.write(content, file.size());
                        }
                        file.force(true);
                    }

                    @Override
                    public void close() throws IOException {
                        file.close();
                    }
                };
            }
        };

        /** The directory that holds {@code proc} and {@code sys}. */
        Path root();

        /** The device of {@code path} as {@code major:minor}. */
        String device(Path path) throws IOException;

        /** Makes a file without a name in {@code directory}. */
        Synced file(Path directory) throws IOException;
    }

    /** A file that exists only for the check. */
    interface Synced extends AutoCloseable {
        /** Makes the file longer and syncs. */
        void sync() throws IOException;

        @Override
        void close() throws IOException;
    }

    /** {@code makedev} of glibc and musl, undone. */
    static String numbers(long device) {
        return ((device >>> 8 & 0xfff) | (device >>> 32 & ~0xfffL)) + ":" + ((device & 0xff) | (device >>> 12 & 0xffffff00L));
    }

    /** One line of {@code mountinfo}. */
    private record Mount(String device, Path point, String type, String source, List<String> options) {
        static Mount parse(String line) {
            int dash = line.indexOf(" - ");
            var first = line.substring(0, dash).split(" ");
            var last = line.substring(dash + 3).split(" ");
            return new Mount(first[2], Path.of(unescape(first[4])), last[0], unescape(last[1]),
                    List.of(last[last.length - 1].split(",")));
        }

        /** The kernel writes space, tab, newline and backslash as three octal digits. */
        private static String unescape(String text) {
            return java.util.regex.Pattern.compile("\\\\([0-7]{3})").matcher(text).replaceAll(found ->
                    java.util.regex.Matcher.quoteReplacement(String.valueOf((char) Integer.parseInt(found.group(1), 8))));
        }
    }

    /**
     * An ext4 volume that the voter writes to. {@code name} is the kernel's name of the device. {@code listed} says that
     * the kernel shows all options of it. That does not change while the voter runs.
     */
    private record Volume(String device, String name, Path directory, String shown, boolean listed) {}

    private final Kernel kernel;
    private final List<Volume> volumes;

    private VolumeCheck(Kernel kernel, List<Volume> volumes) {
        this.kernel = kernel;
        this.volumes = volumes;
    }

    /** Whether the check is on, unless a voter's properties say otherwise. */
    static boolean onByDefault() {
        return !"1".equals(System.getenv(OFF_VARIABLE));
    }

    /**
     * Refuses {@code directory} if it, anything mounted below it, or the target of a link in the place of its
     * {@code raft} or {@code checkpoints} is on an ext4 volume that can lose synced writes. Nothing of it needs to exist.
     * Leaves no file behind. The result looks again while the voter runs.
     *
     * @param synced when this process made the syncs last, by device ({@link System#nanoTime})
     */
    static VolumeCheck require(Path directory, boolean on, Map<String, Long> synced) throws IOException {
        return require(directory, on, synced, Kernel.LINUX);
    }

    static VolumeCheck require(Path directory, boolean on, Map<String, Long> synced, Kernel kernel) throws IOException {
        if (!Files.exists(kernel.root().resolve("proc/self/mountinfo"))) {
            // Not Linux, so not ext4.
            return new VolumeCheck(kernel, List.of());
        }
        if (!on) {
            LOG.log(System.Logger.Level.WARNING, "The check of the volume of " + directory + " is off (" + OFF_VARIABLE
                    + "). ext4 can lose synced writes. This is only for tests");
            return new VolumeCheck(kernel, List.of());
        }
        var check = new VolumeCheck(kernel, volumes(directory, kernel));
        for (var volume : check.volumes) {
            if (!volume.listed()) {
                LOG.log(System.Logger.Level.WARNING, "The voter's ext4 volume is " + volume.shown() + "." + check.hidden(volume)
                        + " Make sure that it does not use fast_commit or buffered_iomap");
            }
            check.requireSafe(volume);
            Long before = synced.get(volume.device());
            if (check.commits(volume) == 0 && (before == null || System.nanoTime() - before > SYNCS_HOLD_NANOS)
                    && check.sync(volume)) {
                synced.put(volume.device(), System.nanoTime());
            }
        }
        check.look();
        return check;
    }

    /** Looks at the options and the counters again: a volume can be mounted anew with other options. */
    void look() throws IOException {
        for (var volume : volumes) {
            requireSafe(volume);
            if (commits(volume) > 0) {
                throw new UnsafeVolume("The ext4 volume " + volume.shown() + " uses fast commits, with which it can lose"
                        + " synced writes after a crash (CVE-2026-157505). Unmount it and turn them off: tune2fs -O"
                        + " ^fast_commit");
            }
        }
    }

    private static List<Volume> volumes(Path directory, Kernel kernel) throws IOException {
        Path existing = directory.toAbsolutePath();
        while (!Files.exists(existing) && existing.getParent() != null) {
            existing = existing.getParent();
        }
        var mounts = mounts(kernel);
        var found = new LinkedHashMap<String, Volume>();
        var places = new ArrayList<Path>(List.of(existing));
        // Each may be a link to another volume.
        for (String below : List.of("raft", "checkpoints")) {
            if (Files.exists(directory.resolve(below))) {
                places.add(directory.resolve(below));
            }
        }
        for (Path place : places) {
            String device = kernel.device(place);
            // The newest mount of a device comes last. All of them show the same options of the filesystem.
            var mount = mounts.reversed().stream().filter(each -> each.device().equals(device)).findFirst();
            if (mount.isEmpty()) {
                // Some filesystems, such as btrfs, give files another number than their mount.
                Path real = place.toRealPath();
                mount = mounts.stream().filter(each -> real.startsWith(each.point()))
                        .reduce((one, other) -> other.point().getNameCount() >= one.point().getNameCount() ? other : one)
                        .filter(each -> !each.type().equals("ext4"));
            }
            if (mount.isEmpty()) {
                LOG.log(System.Logger.Level.WARNING, "The kernel does not show the filesystem of " + place
                        + ", so the voter cannot tell whether it keeps synced writes");
            } else {
                add(found, mount.get(), place, kernel);
            }
        }
        if (Files.exists(directory)) {
            Path real = directory.toRealPath();
            for (var mount : mounts) {
                if (mount.point().startsWith(real) && !mount.point().equals(real)) {
                    add(found, mount, mount.point(), kernel);
                }
            }
        }
        return List.copyOf(found.values());
    }

    private static void add(LinkedHashMap<String, Volume> found, Mount mount, Path place, Kernel kernel) {
        if (found.containsKey(mount.device())) {
            return;
        }
        if (mount.type().equals("ext4")) {
            String name = name(mount, kernel);
            found.put(mount.device(), new Volume(mount.device(), name, place, mount.source() + " at " + mount.point(),
                    Files.isReadable(shown(kernel, name, "options"))));
        } else if (!LOCAL.contains(mount.type())) {
            LOG.log(System.Logger.Level.WARNING, "The filesystem of " + place + " is " + mount.type()
                    + ". The voter cannot tell what it is made of, and so not whether it keeps synced writes. An ext4 volume"
                    + " below it must be mounted with dioread_lock and must not use fast commits");
        }
    }

    /** ext4 names its directory in {@code /proc/fs/ext4} as the kernel names the device, such as {@code dm-0}. */
    private static String name(Mount mount, Kernel kernel) {
        try {
            return kernel.root().resolve("sys/dev/block").resolve(mount.device()).toRealPath().getFileName().toString();
        } catch (IOException unknown) {
            return mount.source().substring(mount.source().lastIndexOf('/') + 1);
        }
    }

    private static List<Mount> mounts(Kernel kernel) throws IOException {
        return read(kernel.root().resolve("proc/self/mountinfo")).stream().map(Mount::parse).toList();
    }

    private static List<String> read(Path shown) throws IOException {
        try {
            return Files.readAllLines(shown);
        } catch (java.nio.file.NoSuchFileException missing) {
            throw missing;
        } catch (IOException failed) {
            throw new NotShown("The voter cannot read " + shown + ": " + failed);
        }
    }

    private Path shown(Volume volume, String file) {
        return shown(kernel, volume.name(), file);
    }

    private static Path shown(Kernel kernel, String name, String file) {
        return kernel.root().resolve("proc/fs/ext4").resolve(name).resolve(file);
    }

    private String hidden(Volume volume) {
        return volume.listed() ? "" : " The voter cannot read " + shown(volume, "options")
                + ". So it does not see options that are defaults of the volume, nor fast commits.";
    }

    private void requireSafe(Volume volume) throws IOException {
        List<String> options;
        if (volume.listed()) {
            // A failed read is thrown. The other list may leave out the option that makes the volume safe.
            options = read(shown(volume, "options"));
        } else {
            options = mounts(kernel).stream().filter(each -> each.device().equals(volume.device())).findFirst()
                    .orElseThrow(() -> new NotShown("The kernel does not show " + volume.shown() + " any more")).options();
        }
        var wrong = new ArrayList<String>();
        if (options.stream().noneMatch(Set.of("dioread_lock", "nodioread_nolock", "nodelalloc")::contains)) {
            wrong.add("Mount it with dioread_lock.");
        }
        if (options.contains("buffered_iomap")) {
            wrong.add("Mount it without buffered_iomap.");
        }
        if (!wrong.isEmpty()) {
            throw new UnsafeVolume("The ext4 volume " + volume.shown() + " is mounted with options with which it can lose"
                    + " synced writes. " + String.join(" ", wrong) + hidden(volume));
        }
    }

    /** The fast commits since the volume was mounted. 0 if the kernel does not know them, or shows nothing. */
    private long commits(Volume volume) throws IOException {
        List<String> lines;
        try {
            lines = read(shown(volume, "fc_info"));
        } catch (java.nio.file.NoSuchFileException unknown) {
            return 0;
        }
        for (String line : lines) {
            if (line.endsWith(" commits")) {
                return Long.parseLong(line.substring(0, line.indexOf(' ')));
            }
        }
        throw new StorageErrors.CheckFailed("The voter does not understand " + shown(volume, "fc_info") + ": "
                + lines);
    }

    /** Returns whether the syncs were made. */
    private boolean sync(Volume volume) throws IOException {
        if (!Files.exists(shown(volume, "fc_info"))) {
            return false;
        }
        try {
            // One file for all syncs. A new one may get a security label or an ACL, and then ext4 makes a full commit.
            try (var file = kernel.file(volume.directory())) {
                for (int sync = 0; sync < SYNCS && commits(volume) == 0; sync++) {
                    file.sync();
                }
            }
            return true;
        } catch (IOException failure) {
            if (StorageErrors.classify(failure) != StorageErrors.Kind.OUT_OF_SPACE) {
                throw failure;
            }
            // A full volume must not keep a voter from starting. The samples see the commits of the voter's own syncs.
            LOG.log(System.Logger.Level.WARNING, "The volume " + volume.shown() + " is too full to look for fast commits."
                    + " The voter looks again while it runs");
            return false;
        }
    }
}
