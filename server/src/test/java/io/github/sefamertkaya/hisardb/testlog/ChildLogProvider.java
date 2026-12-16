package io.github.sefamertkaya.hisardb.testlog;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.ILoggerFactory;
import org.slf4j.IMarkerFactory;
import org.slf4j.Logger;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.BasicMarkerFactory;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;
import org.slf4j.helpers.NOPMDCAdapter;
import org.slf4j.spi.MDCAdapter;
import org.slf4j.spi.SLF4JServiceProvider;

/**
 * Test-only SLF4J 2 provider: prints log calls at or above a threshold to standard error with a wall-clock time, the
 * thread and the logger. The threshold is the system property {@value #LEVEL_PROPERTY}, one of TRACE, DEBUG, INFO, WARN
 * and ERROR, or OFF, the default. Child voters (PointVoterProcess) run at INFO so that their console keeps Ratis's
 * view of a stall; the test JVM stays silent. Derived from scripts/research/stderr-slf4j.
 */
public final class ChildLogProvider implements SLF4JServiceProvider {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    public static final String LEVEL_PROPERTY = "hisardb.test.log.level";
    private static final String CONFIGURED = System.getProperty(LEVEL_PROPERTY, "OFF");
    /** Null when logging is off. */
    private static final Level THRESHOLD = "OFF".equalsIgnoreCase(CONFIGURED) ? null : Level.valueOf(CONFIGURED);

    private final ConcurrentHashMap<String, Logger> loggers = new ConcurrentHashMap<>();
    private final IMarkerFactory markers = new BasicMarkerFactory();
    private final MDCAdapter mdc = new NOPMDCAdapter();

    @Override
    public ILoggerFactory getLoggerFactory() {
        return name -> loggers.computeIfAbsent(name, ConsoleLogger::new);
    }

    @Override
    public IMarkerFactory getMarkerFactory() {
        return markers;
    }

    @Override
    public MDCAdapter getMDCAdapter() {
        return mdc;
    }

    @Override
    public String getRequestedApiVersion() {
        return "2.0.99";
    }

    @Override
    public void initialize() {
    }

    private static final class ConsoleLogger extends LegacyAbstractLogger {
        ConsoleLogger(String name) {
            this.name = name;
        }

        private static boolean on(Level level) {
            return THRESHOLD != null && level.toInt() >= THRESHOLD.toInt();
        }

        @Override
        public boolean isTraceEnabled() {
            return on(Level.TRACE);
        }

        @Override
        public boolean isDebugEnabled() {
            return on(Level.DEBUG);
        }

        @Override
        public boolean isInfoEnabled() {
            return on(Level.INFO);
        }

        @Override
        public boolean isWarnEnabled() {
            return on(Level.WARN);
        }

        @Override
        public boolean isErrorEnabled() {
            return on(Level.ERROR);
        }

        @Override
        protected String getFullyQualifiedCallerName() {
            return null;
        }

        @Override
        protected void handleNormalizedLoggingCall(Level level, Marker marker, String pattern, Object[] arguments,
                Throwable throwable) {
            String message = MessageFormatter.basicArrayFormat(pattern, arguments);
            var line = new StringBuilder().append(LocalTime.now().format(TIME)).append(' ').append(level).append(" [")
                    .append(Thread.currentThread().getName()).append("] ").append(name).append(": ").append(message);
            synchronized (System.err) {
                System.err.println(line);
                if (throwable != null) {
                    throwable.printStackTrace(System.err);
                }
            }
        }
    }
}
