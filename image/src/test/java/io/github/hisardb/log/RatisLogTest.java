package io.github.hisardb.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class RatisLogTest {
    @Test
    void whatRatisLogsGetsToTheLogOfHisarDbWithItsLevel() {
        var name = "org.apache.ratis.test";
        var target = Logger.getLogger(name);
        var lines = new ArrayList<LogRecord>();
        target.addHandler(new Handler() {
            @Override
            public void publish(LogRecord line) {
                lines.add(line);
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        });
        target.setUseParentHandlers(false);
        target.setLevel(Level.WARNING);
        var log = LoggerFactory.getLogger(name);
        var failure = new IllegalStateException("x");

        log.info("not shown");
        log.warn("{} of {}", 1, "{0} {}", failure);
        log.error("bad");

        assertFalse(log.isInfoEnabled());
        assertTrue(log.isWarnEnabled());
        assertEquals(2, lines.size());
        assertEquals("1 of {0} {}", new java.util.logging.SimpleFormatter().formatMessage(lines.getFirst()));
        assertEquals(Level.WARNING, lines.getFirst().getLevel());
        assertEquals(name, lines.getFirst().getLoggerName());
        assertSame(failure, lines.getFirst().getThrown());
        assertEquals(Level.SEVERE, lines.getLast().getLevel());
    }
}
