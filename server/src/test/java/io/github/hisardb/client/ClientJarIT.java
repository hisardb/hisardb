package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;

/** What programs get as the client library (ADR 0017): one jar with all that it needs, under names of its own. */
class ClientJarIT {
    private static final String INTERNAL = "io/github/hisardb/client/internal/";

    @Test
    void theJarNeedsNothingAndCollidesWithNothing() throws Exception {
        var path = Path.of(HisarDbClient.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        assertTrue(path.getFileName().toString().endsWith(".jar"), path + " is not the jar that programs get");
        try (var jar = new JarFile(path.toFile())) {
            var names = jar.stream().filter(entry -> !entry.isDirectory()).map(java.util.jar.JarEntry::getName).toList();
            assertEquals(List.of(), names.stream().filter(name -> !name.startsWith("io/github/hisardb/client/")
                    && !name.startsWith("META-INF/")).toList());
            assertEquals(List.of(), names.stream().filter(name -> name.startsWith("META-INF/versions/")
                    && !name.contains("/" + INTERNAL)).toList());
            // It can be unpacked where case does not matter: no name is there twice, or once as a file and once as a directory.
            var files = new java.util.HashSet<String>();
            names.forEach(name -> assertTrue(files.add(name.toLowerCase(java.util.Locale.ROOT)), name));
            names.forEach(name -> {
                for (int end = name.indexOf('/'); end >= 0; end = name.indexOf('/', end + 1)) {
                    assertFalse(files.contains(name.substring(0, end).toLowerCase(java.util.Locale.ROOT)), name);
                }
            });
            // Whoever looks for a service by its real name must not find ours.
            var services = names.stream().filter(name -> name.startsWith("META-INF/services/")).toList();
            assertFalse(services.isEmpty());
            for (String service : services) {
                assertTrue(service.startsWith("META-INF/services/io.github.hisardb.client.internal."), service);
                try (var in = jar.getInputStream(jar.getEntry(service))) {
                    for (String provider : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).lines()
                            .map(String::strip).filter(line -> !line.isEmpty() && !line.startsWith("#")).toList()) {
                        assertNotNull(jar.getEntry(provider.replace('.', '/') + ".class"), provider);
                    }
                }
            }
            for (String needed : List.of(INTERNAL + "google/protobuf/ByteString.class", INTERNAL + "v1/PutRequest.class",
                    "META-INF/native/libio_github_hisardb_client_internal_grpc_netty_shaded_netty_tcnative_linux_x86_64.so",
                    "META-INF/LICENSE.txt", "META-INF/NOTICE", "META-INF/sbom/hisardb-client.cdx.json", "META-INF/license/LICENSE.protobuf.txt",
                    "META-INF/license/LICENSE.boringssl.txt")) {
                assertTrue(names.contains(needed), needed);
            }
            assertEquals("io.github.hisardb.client", jar.getManifest().getMainAttributes().getValue("Automatic-Module-Name"));
        }
        String pom = Files.readString(path.resolveSibling("dependency-reduced-pom.xml"));
        for (String dependency : pom.split("<dependency>")) {
            // The part before the first one has the rest of the file.
            assertTrue(dependency.contains("<scope>test</scope>") || dependency.contains("<modelVersion>"), dependency);
        }
    }
}
