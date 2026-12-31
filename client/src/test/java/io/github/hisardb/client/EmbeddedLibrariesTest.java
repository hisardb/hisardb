package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Nobody else tells users which versions are in the jar, so the list has to be right (ADR 0017). */
class EmbeddedLibrariesTest {
    private static final String GRPC = "1.86.0";
    /** Those that the packaging leaves out, and what only tests use. */
    private static final Pattern NOT_EMBEDDED = Pattern.compile("(jsr305|annotations|error_prone_annotations|"
            + "j2objc-annotations|animal-sniffer-annotations|jspecify|proto-google-common-protos|listenablefuture|"
            + "junit-.*|opentest4j|apiguardian-api|surefire-.*|hisardb-.*)-[0-9].*");

    @Test
    void theListHasEveryLibraryWithItsVersion() throws Exception {
        final String list;
        try (var in = Bytes.class.getResourceAsStream("/META-INF/sbom/hisardb-client.cdx.json")) {
            list = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        var listed = new TreeSet<String>();
        var netty = new TreeSet<String>();
        for (var purl = Pattern.compile("pkg:maven/([^/]+)/([^@]+)@([^\"]+)").matcher(list).results().iterator(); purl.hasNext();) {
            var each = purl.next();
            if (each.group(1).equals("io.netty")) {
                // gRPC does not tell the version of tcnative in its jar. Read it again in its build with a new gRPC.
                netty.add(each.group(2).startsWith("netty-tcnative-") ? "tcnative of gRPC " + GRPC : each.group(3));
            } else {
                listed.add(each.group(2) + "-" + each.group(3) + ".jar");
            }
        }
        var used = new TreeSet<String>();
        for (String path : List.of(System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"))
                .split(File.pathSeparator))) {
            String name = Path.of(path).getFileName().toString();
            if (name.endsWith(".jar") && !NOT_EMBEDDED.matcher(name).matches()) {
                used.add(name);
            }
        }
        assertEquals(used, listed);
        assertTrue(!list.contains("${"), list);

        var versions = new Properties();
        try (var in = Bytes.class.getResourceAsStream("/META-INF/io.grpc.netty.shaded.io.netty.versions.properties")) {
            versions.load(in);
        }
        assertEquals(new TreeSet<>(List.of(versions.getProperty("netty-common.version"), "tcnative of gRPC " + GRPC)), netty);
        assertTrue(listed.contains("grpc-netty-shaded-" + GRPC + ".jar"), "look at the version of tcnative");
    }
}
