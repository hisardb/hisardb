package io.github.hisardb.point;

import io.github.hisardb.tls.TlsFiles;
import java.time.Duration;
import java.time.Instant;

/**
 * Loads the certificates of one endpoint again when their files change, and tells an operator what needs attention
 * (ADR 0015 decision 3). It has no thread of its own.
 */
final class CertificateWatch {
    static final Duration LOOK = Duration.ofSeconds(10);
    /** From when on the end of a certificate is reported. */
    static final Duration WARNING = Duration.ofDays(14);
    private static final Duration WARN_AGAIN = Duration.ofDays(1);
    private static final System.Logger LOG = System.getLogger(CertificateWatch.class.getName());

    private final TlsFiles files;
    private final String node;
    /** For whom the certificate is. */
    private final String others;
    private String reported;
    /** When the end was last reported, or null, and whether it was over then. */
    private Instant warned;
    private boolean warnedOfEnd;

    CertificateWatch(TlsFiles files, String node, String others) {
        this.files = files;
        this.node = node;
        this.others = others;
    }

    /** Returns whether new connections use other files from now on. */
    boolean look() {
        boolean changed = files.readAgain();
        if (changed) {
            var loaded = files.loaded();
            LOG.log(System.Logger.Level.INFO, node + " uses new files for its connections to " + others + ". Its certificate"
                    + " ends at " + loaded.ends + ", and it trusts " + loaded.authorities.size() + " CAs");
            warned = null;
        }
        String problem = files.problem();
        if (problem != null && !problem.equals(reported)) {
            LOG.log(System.Logger.Level.WARNING, node + " goes on with the certificate and the CAs that it has for " + others
                    + ". The new files cannot be used: " + problem);
        }
        reported = problem;
        warn();
        return changed;
    }

    void warn() {
        var now = Instant.now();
        var ends = files.loaded().ends;
        boolean ended = now.isAfter(ends);
        if (now.isAfter(ends.minus(WARNING))
                && (warned == null || now.isAfter(warned.plus(WARN_AGAIN)) || ended && !warnedOfEnd)) {
            warned = now;
            warnedOfEnd = ended;
            LOG.log(System.Logger.Level.WARNING, ended
                    ? node + " has a certificate for " + others + " that has ended at " + ends + ", or its CA has. Open"
                    + " connections go on, and new ones fail"
                    : node + " has a certificate for " + others + " that ends at " + ends + ", or its CA does. After that, new"
                    + " connections fail");
        }
    }

    /** Looks for as long as the process runs. For an endpoint that has no connections of its own to replace. */
    void start(String thread) {
        Thread.ofPlatform().daemon().name(thread).start(() -> {
            warn();
            while (true) {
                java.util.concurrent.locks.LockSupport.parkNanos(LOOK.toNanos());
                try {
                    look();
                } catch (RuntimeException unexpected) {
                    LOG.log(System.Logger.Level.WARNING, node + ": the certificates for " + others + " were not renewed; the"
                            + " next round tries again", unexpected);
                }
            }
        });
    }
}
