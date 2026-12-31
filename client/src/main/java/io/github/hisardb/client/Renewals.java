package io.github.hisardb.client;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.RenewScanRequest;
import io.github.hisardb.v1.RenewScanResponse;
import java.lang.ref.WeakReference;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Tells the nodes regularly that the views of open scans are still read. A node ends a view 30 s after the last page or the
 * last such sign. A scan that the program has forgotten without closing it gets no more signs.
 */
final class Renewals implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(Renewals.class.getName());
    /** Three signs can be lost. */
    private static final long EVERY_MILLIS = 7_000;
    private static final long DEADLINE_MILLIS = 5_000;
    /** The API takes no more in one request. */
    private static final int AT_ONCE = 1_024;

    /** A scan that waits for its reader. */
    interface Reader {
        /** By the node of each view that is not finished: the last token of it. */
        Map<String, List<ByteString>> views();

        /** The node does not have the view any more. */
        void ended(ByteString token, String why);
    }

    private final NodeChannels nodes;
    private final Set<WeakReference<Reader>> readers = ConcurrentHashMap.newKeySet();
    private Thread thread;
    private boolean closed;

    Renewals(NodeChannels nodes) {
        this.nodes = nodes;
    }

    /** Returns what {@link #remove} needs. Nothing here keeps the reader from being collected. */
    WeakReference<Reader> add(Reader reader) {
        var known = new WeakReference<>(reader);
        synchronized (this) {
            if (closed) {
                // The next request of the reader says so.
                return known;
            }
            readers.add(known);
            if (thread == null) {
                thread = new Thread(this::run, "hisardb-client-scans");
                thread.setDaemon(true);
                thread.start();
            }
        }
        return known;
    }

    void remove(WeakReference<Reader> known) {
        readers.remove(known);
    }

    private void run() {
        try {
            while (true) {
                TimeUnit.MILLISECONDS.sleep(EVERY_MILLIS);
                try {
                    renew();
                } catch (RuntimeException unexpected) {
                    LOG.log(System.Logger.Level.WARNING, "Open scans were not renewed; the next round tries again", unexpected);
                }
            }
        } catch (InterruptedException ending) {
            // The client is closed.
        }
    }

    void renew() {
        for (var known : readers) {
            var reader = known.get();
            if (reader == null) {
                readers.remove(known);
            } else {
                reader.views().forEach((node, tokens) -> {
                    for (int from = 0; from < tokens.size(); from += AT_ONCE) {
                        renew(known, node, List.copyOf(tokens.subList(from, Math.min(tokens.size(), from + AT_ONCE))));
                    }
                });
            }
        }
    }

    /** Waits for nothing, so that a node that hangs does not cost the views on the others. */
    private void renew(WeakReference<Reader> known, String node, List<ByteString> tokens) {
        var channel = nodes.to(node).orElse(null);
        if (channel == null) {
            return;
        }
        var answer = PointServiceGrpc.newFutureStub(channel).withDeadlineAfter(DEADLINE_MILLIS, TimeUnit.MILLISECONDS)
                .renewScan(RenewScanRequest.newBuilder().addAllContinuations(tokens).build());
        answer.addListener(() -> {
            final RenewScanResponse said;
            try {
                said = answer.get();
            } catch (Exception lost) {
                // The next sign may arrive. If none does, the next page says that the view has ended.
                return;
            }
            var reader = known.get();
            for (int i = 0; reader != null && i < tokens.size() && i < said.getScansCount(); i++) {
                if (said.getScans(i).hasEnded()) {
                    reader.ended(tokens.get(i), said.getScans(i).getEnded().getReason());
                }
            }
        }, MoreExecutors.directExecutor());
    }

    @Override
    public synchronized void close() {
        closed = true;
        readers.clear();
        if (thread != null) {
            thread.interrupt();
        }
    }
}
