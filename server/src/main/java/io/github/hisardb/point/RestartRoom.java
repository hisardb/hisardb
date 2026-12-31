package io.github.hisardb.point;

import java.io.IOException;
import java.time.Duration;
import java.util.Comparator;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import org.apache.ratis.protocol.RaftGroupId;

/**
 * What the voters of one process need of the free space of their volume to start again (ADR 0006, amendment of M2-04).
 *
 * <p>A restart of a voter replays its Raft log after the published base into a new store. It takes at most
 * {@code 2.5 × L + F}: {@code L} are the bytes of that log, {@code F} what the store takes before it holds data. The
 * reserve of the node is the sum over its voters, and it decides the space level. It does not decide whether a voter
 * starts: a node that ended at Critical has less than its reserve and must still start if it has the room. For that a
 * voter needs only its own part, beyond what the voters that started before it may still take. If the room is not enough
 * for all at once, they start one after the other: a voter that has replayed its log takes no more for it, and its next
 * checkpoint removes that log.
 *
 * <p>Nobody waits here for another node. A voter replays what it knows to be committed without the others, and what is
 * left of its log is small.
 */
final class RestartRoom {
    /** Less is free than the voter needs. Nothing was built, and the voter can start once there is more. */
    static final class NoRoom extends StorageErrors.CheckFailed {
        NoRoom(String message) {
            super(message);
        }
    }

    /**
     * @param usableBytes what was free when the voter was admitted
     * @param belowReserve whether that was less than the reserve of the node
     */
    record Admission(long usableBytes, boolean belowReserve) {}

    /** How long a voter waits while no other one starts, replays or ends. It covers the checkpoint after a replay. */
    static final Duration QUIET = Duration.ofSeconds(60);
    /** How long a voter that was announced goes before a later one although it has not asked yet. */
    static final Duration ANNOUNCED = Duration.ofSeconds(60);
    /** How long the first compactions after a start count. RocksDB begins them at once. */
    static final Duration COMPACTS = Duration.ofSeconds(60);
    /** A replay that went on by less than this is no news for those that wait. */
    private static final long PROGRESS_BYTES = 1L << 20;

    /** What is known of one voter. */
    private static final class Entry {
        /** The bytes of the log that a restart replays. */
        private long log;
        /** What the voter may still take, or -1 while it does not run. */
        private long claim = -1;
        /** What the first compactions after its start may still take, and when they were allowed. */
        private long compaction;
        private long compactsSince;
        private long leastUnapplied = Long.MAX_VALUE;
        /** What it needs to start, while it waits for that. */
        private long need;
        private boolean waits;
        private Long announcedAt;
    }

    private final int voters;
    private final long walBytes;
    private final long emptyStoreBytes;
    private final LongSupplier images;
    private final LongSupplier clock;
    /** In an order that is the same on every node, so that voters of the same range start at the same time. */
    private final TreeMap<RaftGroupId, Entry> entries = new TreeMap<>(Comparator.comparing(RaftGroupId::getUuid));
    /** Counts what lowers a claim: free space that was read before is too old then. */
    private long version;
    private long changedAt;
    private KeptLog keptLog = new KeptLog(Long.MAX_VALUE, System::nanoTime);

    /**
     * @param voters how many voters the process was opened for
     * @param images what arriving images will still take
     */
    RestartRoom(int voters, StoreMemory memory, LongSupplier images, LongSupplier clock) {
        this.voters = voters;
        this.walBytes = RocksPointStore.walBytes(memory);
        this.emptyStoreBytes = RocksPointStore.fixedGenerationBytes(memory);
        this.images = images;
        this.clock = clock;
        this.changedAt = clock.getAsLong();
    }

    /** Log that the voters keep for followers gives way to a start. */
    void useKeptLog(KeptLog keptLog) {
        this.keptLog = keptLog;
    }

    /** What the first compactions after the starts may still take. */
    synchronized long compactions() {
        return compactions(null);
    }

    /** What a start takes that replays {@code log} bytes (ADR 0009 decision C4). */
    long need(long log) {
        return replayBytes(log) + emptyStoreBytes;
    }

    private static long replayBytes(long log) {
        return (long) (ReplayDebt.RESTART_FACTOR * log);
    }

    private Entry entry(RaftGroupId voter) {
        return entries.computeIfAbsent(voter, id -> new Entry());
    }

    /**
     * A voter that this process will start. All are announced before the first one starts, so that the ones that serve
     * leave room for the others.
     */
    synchronized void announce(RaftGroupId voter, long log) {
        var entry = entry(voter);
        entry.log = log;
        entry.announcedAt = clock.getAsLong();
    }

    /** The log that a restart of the voter would replay now. */
    synchronized void holdLog(RaftGroupId voter, long log) {
        entry(voter).log = log;
    }

    /** The node has no such voter any more. */
    synchronized void forget(RaftGroupId voter) {
        if (entries.remove(voter) != null) {
            changed();
        }
    }

    /** The reserve of the node: {@code base}, or what a restart of all its voters takes if that is more. */
    synchronized long reserve(long base) {
        long log = 0;
        for (var entry : entries.values()) {
            log += replayBytes(entry.log);
        }
        return alone() ? base : Math.max(base, log + emptyStores());
    }

    /**
     * The free space above which a start that replays {@code log} bytes needs nothing removed. It is more than the
     * reserve if that was made smaller since the log was written.
     */
    long toStart(long base, long log) {
        return Math.max(reserve(base), need(log));
    }

    /** The reserve of the node when no log is left to replay. */
    synchronized long leastReserve(long base) {
        return alone() ? base : Math.max(base, emptyStores());
    }

    private boolean alone() {
        return voters == 1 && entries.size() <= 1;
    }

    private long emptyStores() {
        return Math.max(voters, entries.size()) * emptyStoreBytes;
    }

    /**
     * What must be free to create a voter: the reserve and the headroom, without the stores of voters that were created
     * before and may have taken their part since. This admits the voter, so voters may be created at the same time.
     */
    synchronized long toCreate(RaftGroupId voter, long base, long headroom) {
        var entry = entry(voter);
        entry.claim = -1;
        long others = entries.values().stream().filter(other -> other.claim >= 0).count();
        entry.log = 0;
        entry.claim = emptyStoreBytes;
        return alone() ? base + headroom
                : Math.max(emptyStoreBytes, reserve(base) - others * emptyStoreBytes) + headroom;
    }

    /**
     * Whether a voter that runs could end and start again now, with {@code margin} bytes to spare.
     *
     * @param most see {@link #admit}
     */
    boolean couldStartAgain(RaftGroupId voter, long most, long margin, LongSupplier usable) {
        final long needed;
        synchronized (this) {
            needed = Math.min(most, need(entry(voter).log)) + othersMayTake(voter) + margin;
        }
        // Kept log gives way when the voter starts.
        return usable.getAsLong() + keptLog.bytes() - images.getAsLong() >= needed;
    }

    /**
     * What must stay free when the voter takes an image that it cannot go on without. Above the reserve of the node that
     * is the reserve, because at Critical the other voters would stop to serve. A node that is below it already must only
     * be able to start again, one voter after the other. The compactions that were allowed come on top in both cases, also
     * the voter's own: the reserve does not contain them.
     *
     * @param most see {@link #admit}
     * @return what must stay free, for what is free now
     */
    LongUnaryOperator leftByImage(RaftGroupId voter, long most, long base) {
        return free -> {
            synchronized (this) {
                long reserve = reserve(base);
                return compactions(null)
                        + (free >= reserve ? reserve : Math.min(reserve, toStartAgain(most) + othersClaim(voter)));
            }
        };
    }

    /** What must stay free when a voter copies a state before it is named: nothing waits for it. */
    synchronized long leftByCopy(long base) {
        return reserve(base) + compactions(null);
    }

    /** What the node needs to start one voter after the other. */
    private long toStartAgain(long most) {
        long largest = need(0);
        for (var entry : entries.values()) {
            largest = Math.max(largest, need(entry.log));
        }
        return Math.min(most, largest);
    }

    /**
     * Whether the store of a voter that has replayed its log may compact by itself again, which takes {@code bytes} at
     * first. The node must be able to start again after that, one voter after the other. It need not reach its reserve.
     * If so, the bytes are not free for others for {@link #COMPACTS}.
     *
     * @param most see {@link #admit}
     * @param reserve the reserve of the node. More need not stay free, except for the compactions of the others.
     */
    boolean mayCompact(RaftGroupId voter, long bytes, long most, long reserve, LongSupplier usable) {
        final long seen;
        synchronized (this) {
            seen = version;
        }
        long arriving = images.getAsLong();
        long free = usable.getAsLong();
        synchronized (this) {
            var entry = entries.get(voter);
            if (seen != version || entry == null || entry.claim < 0) {
                return false;
            }
            long left = Math.min(reserve, toStartAgain(most) + othersClaim(voter) + entry.claim) + compactions(voter);
            long room = free - Math.max(arriving, images.getAsLong()) - left;
            if (room < bytes) {
                if (room + keptLog.bytes() >= bytes) {
                    // It has gone when the voter asks again.
                    keptLog.giveWay();
                }
                return false;
            }
            entry.compaction = bytes;
            entry.compactsSince = clock.getAsLong();
            return true;
        }
    }

    private long othersMayTake(RaftGroupId voter) {
        return othersClaim(voter) + compactions(voter);
    }

    /** What the others that run may still take for their logs. */
    private long othersClaim(RaftGroupId voter) {
        long bytes = 0;
        for (var other : entries.entrySet()) {
            if (!other.getKey().equals(voter)) {
                bytes += Math.max(0, other.getValue().claim);
            }
        }
        return bytes;
    }

    /** What the compactions that were allowed may still take, without those of {@code except}. */
    private long compactions(RaftGroupId except) {
        long bytes = 0;
        for (var other : entries.entrySet()) {
            if (!other.getKey().equals(except)) {
                bytes += other.getValue().compaction;
            }
        }
        return bytes;
    }

    /** What those need that go before the voter: they ask or were announced, and the room {@code left} is enough. */
    private long firstNeed(RaftGroupId voter, long left, long now) {
        long bytes = 0;
        for (var other : entries.headMap(voter).values()) {
            long need = other.waits ? other.need : need(other.log);
            boolean comes = other.claim < 0 && (other.waits || other.announcedAt != null
                    && now - other.announcedAt < ANNOUNCED.toNanos());
            if (comes && need <= left) {
                bytes += need;
            }
        }
        return bytes;
    }

    /**
     * Admits a voter that starts again and whose old store is gone, or fails with {@link NoRoom} and changes nothing. It
     * must call {@link #running} from when it replays, and {@link #ended} when it ends or fails to start.
     *
     * @param log the bytes of its log that it will replay
     * @param most an upper limit of what it asks for
     * @param waits whether it waits for the others while they may give room. Otherwise it fails at once.
     */
    Admission admit(RaftGroupId voter, long log, long most, long base, LongSupplier usable, boolean waits,
            BooleanSupplier givenUp) throws IOException {
        long asked = clock.getAsLong();
        final Entry entry;
        synchronized (this) {
            entry = entry(voter);
            entry.log = log;
            entry.claim = -1;
            entry.leastUnapplied = Long.MAX_VALUE;
            entry.need = Math.min(most, need(log));
            entry.waits = true;
        }
        int tries = 0;
        try {
            while (true) {
                final long seen;
                synchronized (this) {
                    seen = version;
                }
                // Without the monitor: a volume that does not answer must not hold up the others. What images took since
                // counts twice then, and an image that was admitted since counts too.
                long arriving = images.getAsLong();
                long free = usable.getAsLong();
                synchronized (this) {
                    if (seen != version) {
                        // The volume may answer so slowly that this happens each time. Closing must end it.
                        if (++tries % 10 != 0) {
                            continue;
                        }
                    } else {
                        long now = clock.getAsLong();
                        long others = Math.max(arriving, images.getAsLong()) + othersMayTake(voter);
                        long left = free - others;
                        long first = firstNeed(voter, left, now);
                        if (left - first >= entry.need) {
                            entry.claim = entry.need;
                            changedAt = now;
                            return new Admission(free, free < reserve(base));
                        }
                        boolean othersRun = entries.values().stream().anyMatch(other -> other.claim >= 0);
                        boolean quiet = now - Math.max(asked, changedAt) >= QUIET.toNanos();
                        // It takes a voter about a second. One that cannot remove its log must not hold up the start.
                        boolean gives = now - asked < KeptLog.GIVES_WAY_NANOS
                                && left - first + keptLog.bytes() >= entry.need && keptLog.giveWay();
                        if (!gives && (!waits || first == 0 && (!othersRun || quiet))) {
                            throw new NoRoom("Storage space below the restart reserve: " + free + " usable bytes, reserve "
                                    + entry.need + " for this voter, and other voters of the node may still take "
                                    + (others + first));
                        }
                        TimeUnit.MILLISECONDS.timedWait(this, 100);
                    }
                }
                // Only one that lacks room: a voter that may go on in a later group starts in its own one if it can.
                if (givenUp.getAsBoolean()) {
                    throw new RatisPointNode.UnavailableException("The wait for free space was given up");
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new java.io.InterruptedIOException("Interrupted while waiting for free space");
        } finally {
            synchronized (this) {
                entry.waits = false;
                entry.announcedAt = null;
                notifyAll();
            }
        }
    }

    /**
     * A started voter has {@code unapplied} bytes of its log left to apply. What it applied is on the volume already. One
     * of the two write-ahead logs that {@code F} counts is there too.
     */
    synchronized void running(RaftGroupId voter, long unapplied) {
        var entry = entries.get(voter);
        if (entry == null || entry.claim < 0) {
            // It has ended meanwhile.
            return;
        }
        long claim = replayBytes(unapplied) + walBytes;
        boolean lower = claim < entry.claim;
        entry.claim = claim;
        if (entry.compaction > 0 && clock.getAsLong() - entry.compactsSince >= COMPACTS.toNanos()) {
            entry.compaction = 0;
            lower = true;
        }
        if (lower) {
            version++;
            notifyAll();
        }
        if (entry.leastUnapplied == Long.MAX_VALUE || entry.leastUnapplied - unapplied >= PROGRESS_BYTES
                || unapplied == 0 && entry.leastUnapplied > 0) {
            entry.leastUnapplied = unapplied;
            changedAt = clock.getAsLong();
        }
    }

    /** The voter has ended or could not start. */
    synchronized void ended(RaftGroupId voter) {
        var entry = entries.get(voter);
        if (entry != null && entry.claim >= 0) {
            entry.claim = -1;
            entry.compaction = 0;
            changed();
        }
    }

    /**
     * The voter was announced and will not start in this process, so no start waits for it any more. Its log stays in the
     * reserve, because another version will replay it.
     */
    synchronized void staysDown(RaftGroupId voter) {
        ended(voter);
        var entry = entries.get(voter);
        if (entry != null && entry.announcedAt != null) {
            entry.announcedAt = null;
            changed();
        }
    }

    /** See the field. */
    synchronized long version() {
        return version;
    }

    private void changed() {
        version++;
        changedAt = clock.getAsLong();
        notifyAll();
    }
}
