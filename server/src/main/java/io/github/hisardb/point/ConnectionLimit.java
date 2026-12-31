package io.github.hisardb.point;

import com.sun.management.UnixOperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * How many connections one endpoint takes at once (M3-10). They are counted as soon as they are accepted, before anybody
 * proves anything. Sockets and the files of the disk share the descriptors of the process, and it ends when a file cannot
 * be opened (ADR 0007). So all endpoints together leave more than half of them to the disk.
 */
final class ConnectionLimit {
    /** More than usual for programs with one connection to each node. Each one needs memory too, also a silent one. */
    static final int DEFAULT_CLIENTS = 4_096;
    /** A node has a few connections to each other one. */
    private static final int PEERS = 1_024;
    private static final int PROBES = 256;
    /** Of the descriptors, one in so many. */
    private static final int CLIENTS_SHARE = 4;
    private static final int PEERS_SHARE = 8;
    private static final int PROBES_SHARE = 16;
    /** Where the system does not say how many descriptors there are. */
    private static final long UNKNOWN = 1_024;
    private static final long TELL_AGAIN_NANOS = TimeUnit.MINUTES.toNanos(1);
    private static final System.Logger LOG = System.getLogger(ConnectionLimit.class.getName());

    private final String of;
    private final int most;
    private int open;
    private long refused;
    /** Those that had proven nothing when they were last looked at, the oldest first. */
    private final Set<Place> unproven = new LinkedHashSet<>();
    private final AtomicLong tellAt = new AtomicLong(System.nanoTime());

    ConnectionLimit(String of, int most) {
        this.of = of;
        this.most = most;
    }

    /** @param wanted the most connections of clients, or null for the default. It may be fewer */
    static ConnectionLimit ofClients(Integer wanted) {
        int may = share(wanted == null ? DEFAULT_CLIENTS : wanted, CLIENTS_SHARE);
        if (wanted != null && may < wanted) {
            LOG.log(System.Logger.Level.WARNING, "Only " + may + " connections of clients are taken and not " + wanted
                    + ", because the process may have only " + mostFiles() + " open files");
        }
        return new ConnectionLimit("clients", may);
    }

    static ConnectionLimit ofPeers() {
        return new ConnectionLimit("other nodes", share(PEERS, PEERS_SHARE));
    }

    static int ofProbes() {
        return share(PROBES, PROBES_SHARE);
    }

    private static int share(int wanted, int share) {
        return (int) Math.max(1, Math.min(wanted, mostFiles() / share));
    }

    /** How many descriptors the process may have. */
    static long mostFiles() {
        long most = ManagementFactory.getOperatingSystemMXBean() instanceof UnixOperatingSystemMXBean system
                ? system.getMaxFileDescriptorCount() : UNKNOWN;
        return most > 0 ? most : UNKNOWN;
    }

    /** How many descriptors the process has. */
    static long openFiles() {
        return ManagementFactory.getOperatingSystemMXBean() instanceof UnixOperatingSystemMXBean system
                ? Math.max(0, system.getOpenFileDescriptorCount()) : 0;
    }

    /** An accepted connection, of either copy of Netty. */
    interface Caller {
        /** Whether whoever called has shown a certificate, or does not have to. */
        boolean isProven();

        /** Closes it soon, unless it has proven itself meanwhile. If so, {@link Place#ended} follows. */
        void close();
    }

    /** What one connection takes until it has ended. */
    final class Place {
        private final Caller caller;
        private boolean over;

        private Place(Caller caller) {
            this.caller = caller;
        }

        /** May be called more than once. */
        void ended() {
            synchronized (ConnectionLimit.this) {
                if (!over) {
                    over = true;
                    open--;
                    unproven.remove(this);
                }
            }
        }
    }

    /**
     * Returns the place of one more connection, or null if it may not stay. If those that have proven nothing fill the last
     * places, the oldest of them has to go. So many silent connections do not keep out those that have a certificate.
     * {@link Place#ended} has to follow, whatever becomes of the connection.
     */
    Place take(Caller caller) {
        Place taken = null;
        Place leaves = null;
        synchronized (this) {
            // One that is closed counts until its descriptor is free. This leaves room meanwhile.
            if (open >= most - most / 8) {
                leaves = leaver();
            }
            if (open < most) {
                open++;
                taken = new Place(caller);
                unproven.add(taken);
            }
            if (taken == null || leaves != null) {
                refused++;
            }
        }
        if (leaves != null) {
            try {
                leaves.caller.close();
            } catch (RejectedExecutionException ending) {
                // Its loop has ended, and with it the connection.
            }
        }
        if (taken == null || leaves != null) {
            tell();
        }
        return taken;
    }

    /**
     * The oldest one that has proven nothing, if all places are taken or such connections fill the margin by themselves.
     * Fewer of them may be clients that have just come together, and there is room for them.
     */
    private Place leaver() {
        int enough = open >= most ? 1 : Math.max(1, most / 8);
        int seen = 0;
        Place oldest = null;
        for (var each = unproven.iterator(); each.hasNext(); ) {
            var place = each.next();
            if (place.caller.isProven()) {
                // It has shown its certificate since it came, and stays proven.
                each.remove();
                continue;
            }
            oldest = oldest == null ? place : oldest;
            if (++seen >= enough) {
                unproven.remove(oldest);
                return oldest;
            }
        }
        return null;
    }

    private void tell() {
        long at = tellAt.get();
        long now = System.nanoTime();
        if (now - at >= 0 && tellAt.compareAndSet(at, now + TELL_AGAIN_NANOS)) {
            LOG.log(System.Logger.Level.WARNING, "There are too many connections of " + of + ", of which " + most
                    + " are taken. New ones are refused, or old ones without a certificate end. Somebody may open them on"
                    + " purpose");
        }
    }

    synchronized int open() {
        return open;
    }

    int most() {
        return most;
    }

    /** Also those that had to go for a new one. */
    synchronized long refused() {
        return refused;
    }
}
