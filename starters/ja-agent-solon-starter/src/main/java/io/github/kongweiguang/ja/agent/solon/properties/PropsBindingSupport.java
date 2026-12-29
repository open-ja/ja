/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.noear.solon.core.Props;
import org.noear.solon.core.util.ConvertUtil;

/**
 * Package-private Solon {@link Props} parsing helpers shared across property binding modules.
 *
 * <p>Handles camelCase and kebab-case lookups, shorthand durations including {@code ms}/{@code ns}
 * suffixes, case-insensitive enum normalization, comma/indexed string sets, and fail-fast checks
 * for removed Ja 0.x routing keys.
 *
 * @author kongweiguang
 */
final class PropsBindingSupport {
    private static final String[] OBSOLETE_ROUTING_KEYS = {
            "model.endpoint",
            "compaction.summary.model-endpoint",
            "compaction.summary.modelEndpoint"
    };

    private PropsBindingSupport() {
    }

    /** Fails fast with migration guidance when any removed routing property is configured. */
    static void rejectObsoleteRoutingProperties(Props props, String prefix) {
        for (String relativeKey : OBSOLETE_ROUTING_KEYS) {
            if (props.keySet().contains(prefix + relativeKey)) {
                throw obsoleteRoutingProperty("ja.agent." + relativeKey);
            }
        }
        for (String relativeKey : OBSOLETE_ROUTING_KEYS) {
            String lookupKey = prefix + relativeKey;
            if (props.containsKey(lookupKey) || props.get(lookupKey) != null) {
                throw obsoleteRoutingProperty("ja.agent." + relativeKey);
            }
        }
    }

    /** Creates the migration error naming the obsolete key and its replacement. */
    private static IllegalArgumentException obsoleteRoutingProperty(String reportedKey) {
        String replacement = reportedKey.startsWith("ja.agent.compaction.summary.")
                ? "ja.agent.compaction.summary.model-base-url"
                : "ja.agent.model.base-url";
        return new IllegalArgumentException(
                "Property '" + reportedKey + "' was removed in Ja 1.0; use '"
                        + replacement + "' instead");
    }

    /** Reads the first present raw string value across alternate key spellings. */
    static String readRaw(Props props, String... keys) {
        for (String key : keys) {
            String value = props.getProperty(key);
            if (value != null) {
                return value;
            }
        }
        return null;
    }

    /** Reads a string setting, preserving the current default when no key is present. */
    static String readString(Props props, String defaultValue, String... keys) {
        String value = readRaw(props, keys);
        return value == null ? defaultValue : value;
    }

    /** Reads a boolean setting across camelCase and kebab-case keys. */
    static boolean readBoolean(Props props, boolean defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Boolean.parseBoolean(value.trim());
    }

    /** Reads an optional boolean setting, leaving it unchanged when absent or blank. */
    static Boolean readNullableBoolean(Props props, Boolean defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Boolean.valueOf(value.trim());
    }

    /** Reads a required integer setting across alternate key spellings. */
    static int readInt(Props props, int defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Integer.parseInt(value.trim());
    }

    /** Reads an optional integer setting, leaving it unchanged when absent or blank. */
    static Integer readNullableInt(Props props, Integer defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Integer.valueOf(value.trim());
    }

    /** Reads a required long setting across alternate key spellings. */
    static long readLong(Props props, long defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Long.parseLong(value.trim());
    }

    /** Reads an optional long setting, leaving it unchanged when absent or blank. */
    static Long readNullableLong(Props props, Long defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Long.valueOf(value.trim());
    }

    /** Reads a required double setting across alternate key spellings. */
    static double readDouble(Props props, double defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Double.parseDouble(value.trim());
    }

    /** Reads an optional double setting, leaving it unchanged when absent or blank. */
    static Double readNullableDouble(Props props, Double defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Double.valueOf(value.trim());
    }

    /** Reads an optional ISO-8601 instant, leaving it unchanged when absent or blank. */
    static Instant readInstant(Props props, Instant defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Instant.parse(value.trim());
    }

    /** Reads an optional decimal amount, leaving it unchanged when absent or blank. */
    static BigDecimal readBigDecimal(Props props, BigDecimal defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return new BigDecimal(value.trim());
    }

    /**
     * Parses shorthand durations ({@code 500ms}, {@code 2s}, {@code 5m}, {@code 24h}, {@code 1d})
     * or ISO-8601 durations ({@code PT2S}), avoiding Solon's {@code ConvertUtil.durationOf} gap on
     * millisecond suffixes.
     */
    static Duration readDuration(Props props, Duration defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        String trimmed = value.trim();
        if (trimmed.startsWith("PT") || trimmed.startsWith("pt")
                || trimmed.startsWith("P") || trimmed.startsWith("p")) {
            return Duration.parse(trimmed);
        }
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if (lower.endsWith("ms")) {
            return Duration.ofMillis(Long.parseLong(lower.substring(0, lower.length() - 2).trim()));
        }
        if (lower.endsWith("ns")) {
            return Duration.ofNanos(Long.parseLong(lower.substring(0, lower.length() - 2).trim()));
        }
        if (lower.endsWith("s")) {
            return Duration.ofSeconds(Long.parseLong(lower.substring(0, lower.length() - 1).trim()));
        }
        if (lower.endsWith("m")) {
            return Duration.ofMinutes(Long.parseLong(lower.substring(0, lower.length() - 1).trim()));
        }
        if (lower.endsWith("h")) {
            return Duration.ofHours(Long.parseLong(lower.substring(0, lower.length() - 1).trim()));
        }
        if (lower.endsWith("d")) {
            return Duration.ofDays(Long.parseLong(lower.substring(0, lower.length() - 1).trim()));
        }
        Duration converted = ConvertUtil.durationOf(trimmed);
        if (converted == null) {
            throw new IllegalArgumentException("Invalid duration for " + keys[0] + ": " + trimmed);
        }
        return converted;
    }

    /** Parses an enum case-insensitively while treating hyphens and underscores identically. */
    static <E extends Enum<E>> E readEnum(
            Props props, Class<E> enumType, E defaultValue, String... keys) {
        String value = readRaw(props, keys);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        String normalized = value.trim().replace('-', '_').toUpperCase(Locale.ROOT);
        return Enum.valueOf(enumType, normalized);
    }

    /**
     * Reads a string set from either comma-separated syntax or Solon indexed entries
     * ({@code key[0]}, {@code key[1]}). Returns {@code null} when none of the keys are configured
     * so callers keep their default set intact.
     */
    static Set<String> readSet(Props props, String... keys) {
        for (String key : keys) {
            String raw = props.getProperty(key);
            if (raw != null) {
                return splitCommaSet(raw);
            }
            List<String> list = props.getList(key);
            if (list != null && !list.isEmpty()) {
                return normalizeSet(list);
            }
        }
        return null;
    }

    /** Splits a comma-separated property string, discarding blank items while keeping order. */
    private static Set<String> splitCommaSet(String raw) {
        if (raw.isBlank()) {
            return Set.of();
        }
        Set<String> values = new LinkedHashSet<>();
        for (String token : raw.split(",")) {
            String trimmed = token.trim();
            if (!trimmed.isEmpty()) {
                values.add(trimmed);
            }
        }
        return Set.copyOf(values);
    }

    /** Copies list entries into an immutable set while trimming blanks. */
    private static Set<String> normalizeSet(List<String> items) {
        Set<String> values = new LinkedHashSet<>();
        for (String item : items) {
            if (item != null && !item.isBlank()) {
                values.add(item.trim());
            }
        }
        return Set.copyOf(values);
    }

    /** Copies a nullable set defensively for immutable property snapshots. */
    static Set<String> copySet(Set<String> values) {
        return values == null ? Set.of() : Set.copyOf(values);
    }
}
