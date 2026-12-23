package io.github.hisardb.point;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;

/**
 * The threads of a Ratis division that is closed. Ratis 3.2.1 names each one after the member it works for ({@code
 * voter@group-...}): the log worker, the state machine updater, the election, the follower's timer and the appenders.
 * The two request executors and the thread that closes the division carry only the server's name. Ratis marks the
 * division closed after all three ({@link PeerServer#awaitEnded}).
 */
final class DivisionThreads {
    private DivisionThreads() {}

    /** Waits until no thread of {@code member} lives. */
    static void awaitNone(String member, long until) throws InterruptedException, TimeoutException {
        while (true) {
            var alive = of(member);
            if (alive.isEmpty()) {
                return;
            }
            if (System.nanoTime() - until >= 0) {
                throw new TimeoutException("Threads of the closed division still run: "
                        + alive.stream().map(Thread::getName).sorted().toList());
            }
            for (var thread : alive) {
                // A role change that ran into the close starts this timer again, and nothing ends it. It writes nothing
                // once the division is closed, and an interrupt ends it.
                if (thread.getName().equals(member + "-FollowerState")) {
                    thread.interrupt();
                }
            }
            alive.getFirst().join(20);
        }
    }

    static List<Thread> of(String member) {
        var found = new ArrayList<Thread>();
        for (var thread : live()) {
            String name = thread.getName();
            if (name.startsWith(member) && (name.length() == member.length()
                    || !Character.isLetterOrDigit(name.charAt(member.length())))) {
                found.add(thread);
            }
        }
        return found;
    }

    /** Every live platform thread. Unlike a dump of all stacks, this does not stop the other groups' threads. */
    private static List<Thread> live() {
        var root = Thread.currentThread().getThreadGroup();
        while (root.getParent() != null) {
            root = root.getParent();
        }
        int size = Math.max(64, root.activeCount() * 2);
        while (true) {
            var threads = new Thread[size];
            int count = root.enumerate(threads, true);
            // A full array may have left threads out.
            if (count < size) {
                return List.of(java.util.Arrays.copyOf(threads, count));
            }
            size *= 2;
        }
    }
}
