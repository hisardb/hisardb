package io.github.hisardb.config;

import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.YAMLException;

/** The entries of one YAML mapping, read strictly: nothing unknown, nothing twice, and no value of another type. */
public record YamlFields(Map<?, ?> values, String name) {
    /** @throws IllegalArgumentException if there is an entry that is not {@code known} */
    public YamlFields(Object loaded, String name, Set<String> known) {
        if (!(loaded instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(name + " is not a mapping");
        }
        for (Object key : map.keySet()) {
            if (!(key instanceof String text) || !known.contains(text)) {
                throw new IllegalArgumentException(name + " has the unknown entry '" + key + "'");
            }
        }
        this(map, name);
    }

    /**
     * Loads one YAML document without tags, aliases of collections or malformed text.
     *
     * @throws YAMLException if it is none
     */
    public static Object load(byte[] yaml) {
        var options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        options.setMaxAliasesForCollections(0);
        options.setCodePointLimit(Math.max(1, yaml.length));
        var strict = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        return new Yaml(new SafeConstructor(options)).load(new InputStreamReader(new ByteArrayInputStream(yaml), strict));
    }

    public boolean has(String key) {
        return values.containsKey(key);
    }

    public String text(String key) {
        if (!(values.get(key) instanceof String text)) {
            throw new IllegalArgumentException(name + " needs a text for '" + key + "'");
        }
        return text;
    }

    public long integer(String key) {
        return switch (values.get(key)) {
            case Integer number -> number;
            case Long number -> number;
            case null, default -> throw new IllegalArgumentException(name + " needs an integer for '" + key + "'");
        };
    }

    public List<?> list(String key) {
        if (!(values.get(key) instanceof List<?> list)) {
            throw new IllegalArgumentException(name + " needs a list for '" + key + "'");
        }
        return list;
    }

    /** The mapping under {@code key}, which has no other entries than {@code known}. */
    public YamlFields fields(String key, Set<String> known) {
        return new YamlFields(values.get(key), name + ", '" + key + "'", known);
    }
}
