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
    /** The packages of the embedded libraries. Our own have no name here. */
    private static final java.util.Map<String, String> LIBRARIES = java.util.Map.ofEntries(
            java.util.Map.entry("v1/", ""),
            java.util.Map.entry("tls/", ""),
            java.util.Map.entry("perfmark/", "perfmark-api"),
            java.util.Map.entry("google/protobuf/", "protobuf-java"),
            java.util.Map.entry("google/gson/", "gson"),
            java.util.Map.entry("google/common/", "guava"),
            java.util.Map.entry("google/thirdparty/publicsuffix/", "guava"),
            java.util.Map.entry("grpc/", "grpc-api"),
            java.util.Map.entry("grpc/internal/", "grpc-core"),
            java.util.Map.entry("grpc/util/", "grpc-util"),
            java.util.Map.entry("grpc/stub/", "grpc-stub"),
            java.util.Map.entry("grpc/protobuf/", "grpc-protobuf"),
            java.util.Map.entry("grpc/protobuf/lite/", "grpc-protobuf-lite"),
            java.util.Map.entry("grpc/netty/shaded/io/grpc/netty/", "grpc-netty-shaded"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/buffer/", "netty-buffer"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/util/", "netty-common"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/", "netty-handler"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/", "netty-codec-base"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/compression/", "netty-codec-compression"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/http/", "netty-codec-http"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/rtsp/", "netty-codec-http"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/spdy/", "netty-codec-http"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/http2/", "netty-codec-http2"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/codec/socks", "netty-codec-socks"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/handler/proxy/", "netty-handler-proxy"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/resolver/", "netty-resolver"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/bootstrap/", "netty-transport"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/channel/", "netty-transport"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/channel/epoll/", "netty-transport-classes-epoll"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/channel/unix/", "netty-transport-native-unix-common"),
            java.util.Map.entry("grpc/netty/shaded/io/netty/internal/tcnative/", "netty-tcnative-classes"));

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
            // The list of embedded libraries has the one that each class is from.
            final String sbom;
            try (var in = jar.getInputStream(jar.getEntry("META-INF/sbom/hisardb-client.cdx.json"))) {
                sbom = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            }
            for (String name : names) {
                if (name.startsWith(INTERNAL) && name.endsWith(".class")) {
                    String inside = name.substring(INTERNAL.length());
                    String library = LIBRARIES.entrySet().stream().filter(each -> inside.startsWith(each.getKey()))
                            .max(java.util.Comparator.comparingInt(each -> each.getKey().length()))
                            .orElseThrow(() -> new AssertionError("from no known library: " + name)).getValue();
                    assertTrue(library.isEmpty() || sbom.contains("/" + library + "@"), name);
                }
            }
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
