package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Executable;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Programs see only the JDK and the types of this package, so that no library of ours is a part of the contract (ADR 0017). */
class PublicApiTest {
    @Test
    void thePublicApiHasNoTypeOfALibrary() throws Exception {
        var seen = new TreeSet<String>();
        var foreign = new TreeSet<String>();
        var classes = Path.of(Bytes.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        try (var files = Files.walk(classes)) {
            for (var file : files.filter(each -> each.toString().endsWith(".class")).toList()) {
                String name = classes.relativize(file).toString().replace(java.io.File.separatorChar, '.');
                var type = Class.forName(name.substring(0, name.length() - ".class".length()), false, getClass().getClassLoader());
                if (isPublic(type)) {
                    seen.add(type.getSimpleName());
                    for (var used : used(type)) {
                        check(type, used, foreign);
                    }
                }
            }
        }
        assertEquals(new TreeSet<>(), foreign);
        assertEquals(new TreeSet<>(List.of("Bytes", "HisarDbClient", "HisarDbCollection", "HisarDbException", "HisarDbScan",
                "Key", "Mutation", "NodeTls", "Row", "ScanRange")), seen);
    }

    private static boolean isPublic(Class<?> type) {
        return type == null || Modifier.isPublic(type.getModifiers()) && isPublic(type.getDeclaringClass());
    }

    private static List<Type> used(Class<?> type) {
        var used = new ArrayList<Type>(List.of(type.getGenericInterfaces()));
        used.add(type.getGenericSuperclass());
        Stream.of(type.getDeclaredFields()).filter(each -> isVisible(each.getModifiers()))
                .forEach(each -> used.add(each.getGenericType()));
        Stream.<Executable>concat(Stream.of(type.getDeclaredConstructors()), Stream.of(type.getDeclaredMethods()))
                .filter(each -> isVisible(each.getModifiers())).forEach(each -> {
                    used.addAll(List.of(each.getGenericParameterTypes()));
                    used.addAll(List.of(each.getGenericExceptionTypes()));
                });
        Stream.of(type.getDeclaredMethods()).filter(each -> isVisible(each.getModifiers()))
                .forEach(each -> used.add(each.getGenericReturnType()));
        return used;
    }

    private static boolean isVisible(int modifiers) {
        return Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers);
    }

    private static void check(Class<?> in, Type type, TreeSet<String> foreign) {
        if (type instanceof Class<?> named) {
            var element = named;
            while (element.isArray()) {
                element = element.getComponentType();
            }
            boolean own = element.getPackage() == Bytes.class.getPackage() && isPublic(element);
            if (!element.isPrimitive() && !own && !element.getName().startsWith("java.")) {
                foreign.add(in.getSimpleName() + " shows " + element.getName());
            }
        } else if (type instanceof ParameterizedType parameterized) {
            check(in, parameterized.getRawType(), foreign);
            Stream.of(parameterized.getActualTypeArguments()).forEach(each -> check(in, each, foreign));
        } else if (type instanceof GenericArrayType array) {
            check(in, array.getGenericComponentType(), foreign);
        } else if (type instanceof WildcardType wildcard) {
            Stream.of(wildcard.getUpperBounds()).forEach(each -> check(in, each, foreign));
        } else {
            assertTrue(type instanceof TypeVariable<?>, type::toString);
        }
    }
}
