package io.github.hisardb.log;

import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.slf4j.ILoggerFactory;
import org.slf4j.IMarkerFactory;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.BasicMarkerFactory;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;
import org.slf4j.helpers.NOPMDCAdapter;
import org.slf4j.spi.MDCAdapter;
import org.slf4j.spi.SLF4JServiceProvider;

/**
 * Brings what Ratis logs through SLF4J to {@code java.util.logging}, where the log of HisarDB goes too. So both have one
 * format and one place for their levels, the file {@code logging.properties} of the image.
 */
public final class RatisLog implements SLF4JServiceProvider {
    private final ConcurrentHashMap<String, org.slf4j.Logger> loggers = new ConcurrentHashMap<>();
    private final IMarkerFactory markers = new BasicMarkerFactory();
    private final MDCAdapter context = new NOPMDCAdapter();

    @Override
    public ILoggerFactory getLoggerFactory() {
        return name -> loggers.computeIfAbsent(name, Bridge::new);
    }

    @Override
    public IMarkerFactory getMarkerFactory() {
        return markers;
    }

    @Override
    public MDCAdapter getMDCAdapter() {
        return context;
    }

    @Override
    public String getRequestedApiVersion() {
        return "2.0.99";
    }

    @Override
    public void initialize() {}

    private static final class Bridge extends LegacyAbstractLogger {
        private static final long serialVersionUID = 1L;

        private final transient Logger target;

        Bridge(String name) {
            this.name = name;
            target = Logger.getLogger(name);
        }

        private static java.util.logging.Level of(Level level) {
            return switch (level) {
                case ERROR -> java.util.logging.Level.SEVERE;
                case WARN -> java.util.logging.Level.WARNING;
                case INFO -> java.util.logging.Level.INFO;
                case DEBUG -> java.util.logging.Level.FINE;
                case TRACE -> java.util.logging.Level.FINEST;
            };
        }

        @Override
        public boolean isTraceEnabled() {
            return target.isLoggable(java.util.logging.Level.FINEST);
        }

        @Override
        public boolean isDebugEnabled() {
            return target.isLoggable(java.util.logging.Level.FINE);
        }

        @Override
        public boolean isInfoEnabled() {
            return target.isLoggable(java.util.logging.Level.INFO);
        }

        @Override
        public boolean isWarnEnabled() {
            return target.isLoggable(java.util.logging.Level.WARNING);
        }

        @Override
        public boolean isErrorEnabled() {
            return target.isLoggable(java.util.logging.Level.SEVERE);
        }

        @Override
        protected String getFullyQualifiedCallerName() {
            return Bridge.class.getName();
        }

        @Override
        protected void handleNormalizedLoggingCall(Level level, Marker marker, String pattern, Object[] arguments,
                Throwable thrown) {
            // Without parameters, so that java.util.logging does not take braces in the text for places to fill.
            var line = new LogRecord(of(level), MessageFormatter.basicArrayFormat(pattern, arguments));
            line.setLoggerName(name);
            // The logger says enough. Otherwise each line would cost a walk through the stack.
            line.setSourceClassName(name);
            line.setThrown(thrown);
            target.log(line);
        }
    }
}
