package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Comparator;
import java.util.Objects;
import java.util.UUID;
import java.util.zip.CRC32C;

/**
 * What a node knows durably of the founding of its cluster (ADR 0015 decision 6): how far the cluster is, and the
 * highest command that it has promised to follow. It checks each step by itself, because a request can be late.
 *
 * <p>A node without data has no file. A file that is damaged, or missing next to voters, counts as {@link Mark#OPEN}: then
 * nothing is founded, which loses nothing. With the file of another cluster the node does not start.
 *
 * <p>The steps run one at a time. What a step does to the voters runs inside of it, so that no newer command is promised
 * meanwhile.
 */
final class ClusterMark {
    private static final System.Logger LOG = System.getLogger(ClusterMark.class.getName());

    static final String FILE = "cluster-mark";
    private static final int MAGIC = 0x4853434d; // HSCM
    private static final int VERSION = 1;
    private static final int MAX_BYTES = 4 * 1024;
    private static final int MAX_NODE_BYTES = 1024;

    /** How far the founding is. */
    enum Mark {
        NONE,
        /** The first voters are created, and none has served. */
        BEGUN,
        /** Every range has the first entry. The node does not know whether another one serves clients already. */
        FINISHED,
        /** The node serves clients. Nothing is founded any more. */
        OPEN
    }

    /**
     * The number of a command. No two commands have the same one: the last part is drawn at random.
     *
     * @param node on which the command runs
     */
    record Number(long round, String node, UUID draw) implements Comparable<Number> {
        private static final SecureRandom RANDOM = new SecureRandom();
        private static final Comparator<Number> ORDER = Comparator.comparingLong(Number::round)
                .thenComparing(Number::node).thenComparing(Number::draw);

        Number {
            if (round < 1 || round > MAX_ROUND) {
                throw new IllegalArgumentException("A command cannot have the round " + round);
            }
            if (node.getBytes(StandardCharsets.UTF_8).length > MAX_NODE_BYTES) {
                throw new IllegalArgumentException("The ID of the node is too long");
            }
            Objects.requireNonNull(draw, "draw");
        }

        /** A number above {@code highest}, or the first one if that is null. */
        static Number after(Number highest, String node) {
            return new Number(highest == null ? 1 : highest.round() + 1, node,
                    new UUID(RANDOM.nextLong(), RANDOM.nextLong()));
        }

        @Override
        public int compareTo(Number other) {
            return ORDER.compare(this, other);
        }

        @Override
        public String toString() {
            return round + "/" + node + "/" + draw;
        }
    }

    /** Each founding gives its groups terms of its own, see {@link #firstTerm}. */
    private static final int TERM_BITS = 32;
    private static final long MAX_ROUND = Integer.MAX_VALUE;

    /**
     * @param promised the highest number that the node follows, or null
     * @param founding the command whose voters the node has, only with {@link Mark#BEGUN}
     */
    record Held(Mark mark, Number promised, Number founding) {
        Held {
            if (founding != null != (mark == Mark.BEGUN)) {
                throw new IllegalArgumentException("Only a founding that is under way has a number");
            }
        }
    }

    /** The node does not take the step, and nothing has changed. */
    static final class Refused extends StorageErrors.CheckFailed {
        Refused(String message) {
            super(message);
        }
    }

    /** What a step does to the voters of the node. If it fails, the mark stays as it was. */
    @FunctionalInterface
    interface Work {
        void run() throws IOException, InterruptedException;
    }

    private final Path directory;
    private final ByteString incarnation;
    /** Written under this, after it is durable. */
    private volatile Held held;

    private ClusterMark(Path directory, ByteString incarnation, Held held) {
        this.directory = directory;
        this.incarnation = incarnation;
        this.held = held;
    }

    /**
     * Reads the mark in the data directory of the node, which must be locked. It writes nothing.
     *
     * @param voters whether the directory has anything of a voter
     */
    static ClusterMark open(Path directory, ByteString incarnation, boolean voters) throws IOException {
        Path file = directory.resolve(FILE);
        Held held;
        if (!RangeDirectory.exists(file)) {
            held = new Held(voters ? Mark.OPEN : Mark.NONE, null, null);
            if (voters) {
                LOG.log(System.Logger.Level.WARNING, "The node has voters and no " + file
                        + ". It takes the cluster as founded");
            }
        } else {
            held = read(file, incarnation);
            if (held == null) {
                LOG.log(System.Logger.Level.WARNING, "The file " + file + " is damaged. The node takes the cluster as founded");
                held = new Held(Mark.OPEN, null, null);
            }
        }
        return new ClusterMark(directory, incarnation, held);
    }

    Held held() {
        return held;
    }

    /** Whether the node may serve clients. */
    boolean isOpen() {
        return held.mark() == Mark.OPEN;
    }

    /**
     * A term above any that a group of an earlier founding can have reached, because each has 2^32 of them and no two
     * have the same round ({@link #promise}).
     */
    static long firstTerm(Number founding) {
        return founding.round() << TERM_BITS;
    }

    /**
     * The node follows no lower number from now on, and no other one of the same round: two commands may draw one, and
     * the groups of both would start in the same term. Every node promises before anything is created, so at most one of
     * them goes on.
     */
    synchronized Held promise(Number number) throws IOException {
        var promised = held.promised();
        if (promised != null && promised.compareTo(number) > 0) {
            throw new Refused("A later command has begun: " + promised);
        }
        if (promised != null && !number.equals(promised) && promised.round() == number.round()) {
            throw new Refused("Another command has begun at the same time: " + promised);
        }
        if (!number.equals(promised)) {
            write(new Held(held.mark(), number, held.founding()));
        }
        return held;
    }

    /** Says again what the node has. Refused if it has lost the promise, or has given a later one. */
    synchronized Held confirm(Number number) throws Refused {
        requirePromise(number);
        return held;
    }

    /** Throws away what an earlier founding left. {@code deletion} returns when that is durable. */
    synchronized void discard(Number number, Work deletion) throws IOException, InterruptedException {
        requirePromise(number);
        requireNotFounded();
        if (number.equals(held.founding())) {
            // This request is late. Without its voters the node could not finish, while others may.
            throw new Refused("The founding " + number + " has created its voters already");
        }
        deletion.run();
        write(new Held(Mark.NONE, held.promised(), null));
    }

    /** Begins a founding. The mark comes first, so voters without it are ones whose mark was lost. */
    synchronized void begin(Number number, Work creation) throws IOException, InterruptedException {
        requirePromise(number);
        requireNotFounded();
        if (held.mark() == Mark.BEGUN && !number.equals(held.founding())) {
            throw new Refused("The voters of the founding " + held.founding() + " are still here");
        }
        if (held.mark() == Mark.NONE) {
            write(new Held(Mark.BEGUN, held.promised(), number));
        }
        // Also if the request is repeated: the answer may be lost, or the creation was cut short.
        creation.run();
    }

    /** Every voter of the node has the first entry of its group, which {@code check} makes sure of. */
    synchronized void finish(Number number, Work check) throws IOException, InterruptedException {
        requirePromise(number);
        if (held.mark().compareTo(Mark.FINISHED) >= 0) {
            return;
        }
        if (!number.equals(held.founding())) {
            throw new Refused("The node has no voters of the founding " + number);
        }
        check.run();
        write(new Held(Mark.FINISHED, held.promised(), null));
    }

    /**
     * Another node is finished or open. If this one has begun, it has the voters of the same founding, and all of them had
     * the first entry before any node finished. So none is removed: one that does not have it now has only just started.
     */
    synchronized void adopt(Number number) throws IOException {
        requirePromise(number);
        if (held.mark().compareTo(Mark.FINISHED) >= 0) {
            return;
        }
        write(new Held(Mark.FINISHED, held.promised(), null));
    }

    /** Every node is finished, so the node serves clients. */
    synchronized void open(Number number) throws IOException {
        requirePromise(number);
        if (held.mark().compareTo(Mark.FINISHED) < 0) {
            throw new Refused("The founding is not finished on this node: " + held.mark());
        }
        become(Mark.OPEN);
    }

    /**
     * Another node is open. Returns whether this one is now. With a founding under way it is not, because its voters may
     * have no first entry: a command has to clean up.
     */
    synchronized boolean hearOpen() throws IOException {
        if (held.mark() != Mark.BEGUN) {
            become(Mark.OPEN);
        }
        return isOpen();
    }

    private void become(Mark mark) throws IOException {
        if (held.mark() != mark) {
            write(new Held(mark, held.promised(), null));
        }
    }

    private void requirePromise(Number number) throws Refused {
        if (!number.equals(held.promised())) {
            throw new Refused("The node does not follow the command " + number + ", but " + held.promised());
        }
    }

    private void requireNotFounded() throws Refused {
        if (held.mark().compareTo(Mark.FINISHED) >= 0) {
            throw new Refused("The cluster is founded: " + held.mark());
        }
    }

    private void write(Held next) throws IOException {
        var out = ByteBuffer.allocate(MAX_BYTES).putInt(MAGIC).putInt(VERSION).put(incarnation.toByteArray())
                .put((byte) next.mark().ordinal());
        put(out, next.promised());
        put(out, next.founding());
        var crc = new CRC32C();
        crc.update(out.array(), 0, out.position());
        out.putInt((int) crc.getValue());
        RangeDirectory.store(directory, FILE, java.util.Arrays.copyOf(out.array(), out.position()));
        held = next;
    }

    private static void put(ByteBuffer out, Number number) {
        out.put((byte) (number == null ? 0 : 1));
        if (number != null) {
            byte[] node = number.node().getBytes(StandardCharsets.UTF_8);
            out.putLong(number.round()).putInt(node.length).put(node).putLong(number.draw().getMostSignificantBits())
                    .putLong(number.draw().getLeastSignificantBits());
        }
    }

    /** Returns null if the file is damaged. */
    private static Held read(Path file, ByteString incarnation) throws IOException {
        if (Files.size(file) > MAX_BYTES) {
            return null;
        }
        byte[] bytes = Files.readAllBytes(file);
        int length = bytes.length - Integer.BYTES;
        if (length <= 0) {
            return null;
        }
        var crc = new CRC32C();
        crc.update(bytes, 0, length);
        var in = ByteBuffer.wrap(bytes);
        if (in.getInt(length) != (int) crc.getValue()) {
            return null;
        }
        in.limit(length);
        try {
            if (in.getInt() != MAGIC || in.getInt() != VERSION) {
                throw new StorageErrors.CheckFailed("The file has another format: " + file);
            }
            byte[] cluster = new byte[PointCommand.IDENTITY_BYTES];
            in.get(cluster);
            if (!incarnation.equals(ByteString.copyFrom(cluster))) {
                throw new StorageErrors.CheckFailed("The data directory belongs to another incarnation of the cluster: "
                        + file);
            }
            int mark = in.get();
            if (mark < 0 || mark >= Mark.values().length) {
                return null;
            }
            var held = new Held(Mark.values()[mark], number(in), number(in));
            return in.hasRemaining() ? null : held;
        } catch (BufferUnderflowException | IllegalArgumentException malformed) {
            return null;
        }
    }

    private static Number number(ByteBuffer in) {
        if (in.get() == 0) {
            return null;
        }
        long round = in.getLong();
        int length = in.getInt();
        if (length < 0 || length > in.remaining()) {
            throw new BufferUnderflowException();
        }
        byte[] node = new byte[length];
        in.get(node);
        return new Number(round, new String(node, StandardCharsets.UTF_8), new UUID(in.getLong(), in.getLong()));
    }
}
