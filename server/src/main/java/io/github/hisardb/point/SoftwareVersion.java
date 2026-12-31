package io.github.hisardb.point;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/** The version of this build, as Maven wrote it. Two builds of one snapshot version cannot be told apart. */
final class SoftwareVersion {
    static final String BUILT = read();
    /** Test seam: null, or the version that voters of this process take themselves for from their next opening on. */
    static volatile String pretended;

    private SoftwareVersion() {}

    static String current() {
        String other = pretended;
        return other == null ? BUILT : other;
    }

    private static String read() {
        try (var in = SoftwareVersion.class.getResourceAsStream("software-version")) {
            String version = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
            if (version.isEmpty() || version.contains("${")
                    || version.getBytes(StandardCharsets.UTF_8).length > MismatchMark.MAX_VERSION_BYTES) {
                throw new IllegalStateException("The build did not write its version, or a longer one than fits: " + version);
            }
            return version;
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }
}
