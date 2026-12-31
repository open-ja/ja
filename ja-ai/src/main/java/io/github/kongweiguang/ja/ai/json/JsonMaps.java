/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.json;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Pure-JDK helpers for immutable insertion-ordered JSON maps, lists, canonical numeric equality,
 * typed accessors, and deterministic sorted-key canonical JSON serialization.
 *
 * @author kongweiguang
 */
public final class JsonMaps {
    private static final int MAX_PLAIN_DECIMAL_DIGITS = 1_024;
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private JsonMaps() {
    }

    /** Returns an empty immutable JSON object map. */
    public static Map<String, Object> empty() {
        return Map.of();
    }

    /** Starts a fluent builder producing an immutable insertion-ordered JSON object map. */
    public static Builder builder() {
        return new Builder();
    }

    /** Builds a small immutable insertion-ordered JSON object map from alternating key/value pairs. */
    public static Map<String, Object> of(Object... keyValues) {
        if (keyValues.length == 0) {
            return Map.of();
        }
        if ((keyValues.length & 1) != 0) {
            throw new IllegalArgumentException("JsonMaps.of requires an even number of arguments");
        }
        LinkedHashMap<String, Object> map = LinkedHashMap.newLinkedHashMap(keyValues.length / 2);
        for (int i = 0; i < keyValues.length; i += 2) {
            Object rawKey = keyValues[i];
            if (!(rawKey instanceof String key)) {
                throw new IllegalArgumentException("JSON object key must be a String: " + rawKey);
            }
            map.put(key, copyValue(keyValues[i + 1]));
        }
        return Collections.unmodifiableMap(map);
    }

    /** Defensively copies a JSON object map preserving insertion order and allowing null values. */
    public static Map<String, Object> copyObject(Map<?, ?> source) {
        Objects.requireNonNull(source, "source");
        if (source.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, Object> copy = LinkedHashMap.newLinkedHashMap(source.size());
        source.forEach((key, value) -> copy.put(
                String.valueOf(Objects.requireNonNull(key, "JSON object key")),
                copyValue(value)));
        return Collections.unmodifiableMap(copy);
    }

    /** Defensively copies a JSON array list preserving element order and allowing null elements. */
    public static List<Object> copyList(Collection<?> source) {
        Objects.requireNonNull(source, "source");
        if (source.isEmpty()) {
            return List.of();
        }
        List<Object> copy = new ArrayList<>(source.size());
        for (Object item : source) {
            copy.add(copyValue(item));
        }
        return Collections.unmodifiableList(copy);
    }

    /** Recursively copies any JSON-compatible value into immutable pure-JDK containers. */
    public static Object copyValue(Object value) {
        if (value == null || value instanceof String || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Number number) {
            return validateNumber(number);
        }
        if (value instanceof Map<?, ?> map) {
            return copyObject(map);
        }
        if (value instanceof Collection<?> collection) {
            return copyList(collection);
        }
        return value;
    }

    /**
     * Recursively copies a JSON-compatible graph while normalizing all numbers to scale-stripped
     * {@link BigDecimal}s (with signed zero normalized to {@link BigDecimal#ZERO}) so equivalent
     * numeric representations compare equal under {@code equals} and {@code hashCode}.
     */
    public static Map<String, Object> canonicalObject(Map<?, ?> source) {
        Objects.requireNonNull(source, "source");
        if (source.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, Object> copy = LinkedHashMap.newLinkedHashMap(source.size());
        source.forEach((key, value) -> copy.put(
                String.valueOf(Objects.requireNonNull(key, "JSON object key")),
                canonicalValue(value)));
        return Collections.unmodifiableMap(copy);
    }

    /** Recursively canonicalizes any JSON-compatible value including numeric scale normalization. */
    public static Object canonicalValue(Object value) {
        if (value == null || value instanceof String || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Number number) {
            return canonicalNumber(number);
        }
        if (value instanceof Map<?, ?> map) {
            return canonicalObject(map);
        }
        if (value instanceof Collection<?> collection) {
            if (collection.isEmpty()) {
                return List.of();
            }
            List<Object> copy = new ArrayList<>(collection.size());
            for (Object item : collection) {
                copy.add(canonicalValue(item));
            }
            return Collections.unmodifiableList(copy);
        }
        return value;
    }

    /** Normalizes any finite numeric value to a canonical scale-stripped {@link BigDecimal}. */
    public static BigDecimal canonicalNumber(Number number) {
        Objects.requireNonNull(number, "number");
        BigDecimal decimal = toBigDecimal(number);
        if (decimal.compareTo(BigDecimal.ZERO) == 0) {
            return BigDecimal.ZERO;
        }
        BigDecimal stripped = decimal.stripTrailingZeros();
        return stripped.scale() < 0 ? stripped.setScale(0) : stripped;
    }

    /** Converts a finite {@link Number} to {@link BigDecimal}, rejecting NaN and infinities. */
    public static BigDecimal toBigDecimal(Number number) {
        if (number instanceof BigDecimal bigDecimal) {
            return bigDecimal;
        }
        if (number instanceof BigInteger bigInteger) {
            return new BigDecimal(bigInteger);
        }
        if (number instanceof Integer || number instanceof Long
                || number instanceof Short || number instanceof Byte) {
            return BigDecimal.valueOf(number.longValue());
        }
        if (number instanceof Double d) {
            if (!Double.isFinite(d)) {
                throw JaException.invalidArgument("JSON numeric value must be finite");
            }
            return BigDecimal.valueOf(d);
        }
        if (number instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw JaException.invalidArgument("JSON numeric value must be finite");
            }
            return new BigDecimal(Float.toString(f));
        }
        try {
            return new BigDecimal(number.toString());
        } catch (NumberFormatException error) {
            throw JaException.invalidArgument("JSON numeric value must be finite");
        }
    }

    /** Wraps a caller-relinquished mutable map as unmodifiable without copying. */
    static Map<String, Object> wrapTrusted(LinkedHashMap<String, Object> owned) {
        return owned.isEmpty() ? Map.of() : Collections.unmodifiableMap(owned);
    }

    /** Wraps a caller-relinquished mutable list as unmodifiable without copying. */
    static List<Object> wrapTrustedList(List<Object> owned) {
        return owned.isEmpty() ? List.of() : Collections.unmodifiableList(owned);
    }

    /** Returns a nullable string field, throwing {@code INVALID_ARGUMENT} on wrong JSON type. */
    public static String getString(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof String s) {
            return s;
        }
        throw wrongType(key, "string");
    }

    /** Returns a nullable exact int field, throwing {@code INVALID_ARGUMENT} on wrong type or overflow. */
    public static Integer getInt(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Number n) {
            try {
                return toBigDecimal(n).intValueExact();
            } catch (ArithmeticException error) {
                throw new JaException(
                        JaErrorCode.INVALID_ARGUMENT, false, null, null,
                        "JSON field '" + key + "' is not an exact int", error);
            }
        }
        throw wrongType(key, "number");
    }

    /** Returns a nullable exact long field, throwing {@code INVALID_ARGUMENT} on wrong type or overflow. */
    public static Long getLong(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Number n) {
            try {
                return toBigDecimal(n).longValueExact();
            } catch (ArithmeticException error) {
                throw new JaException(
                        JaErrorCode.INVALID_ARGUMENT, false, null, null,
                        "JSON field '" + key + "' is not an exact long", error);
            }
        }
        throw wrongType(key, "number");
    }

    /** Returns a nullable finite double field. */
    public static Double getDouble(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Number n) {
            double d = n.doubleValue();
            if (!Double.isFinite(d)) {
                throw wrongType(key, "finite number");
            }
            return d;
        }
        throw wrongType(key, "number");
    }

    /** Returns a nullable boolean field. */
    public static Boolean getBoolean(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        throw wrongType(key, "boolean");
    }

    /** Returns a nullable nested JSON object field. */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> getObject(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> nested) {
            return (Map<String, Object>) nested;
        }
        throw wrongType(key, "object");
    }

    /** Returns a nullable nested JSON array field. */
    @SuppressWarnings("unchecked")
    public static List<Object> getList(Map<String, Object> map, String key) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof List<?> list) {
            return (List<Object>) list;
        }
        throw wrongType(key, "array");
    }

    /**
     * Serializes a JSON-compatible value into compact deterministic RFC 8259 JSON with recursively
     * sorted object keys and bounded plain decimal formatting.
     */
    public static String canonical(Object value) {
        StringBuilder out = new StringBuilder();
        appendCanonical(out, value);
        return out.toString();
    }

    /** Quotes one Java string as a JSON string literal with lowercase hex control escapes. */
    public static String quote(String value) {
        Objects.requireNonNull(value, "value");
        StringBuilder out = new StringBuilder(value.length() + 2);
        appendQuoted(out, value);
        return out.toString();
    }

    private static void appendCanonical(StringBuilder out, Object value) {
        if (value == null) {
            out.append("null");
        } else if (value instanceof Boolean b) {
            out.append(b ? "true" : "false");
        } else if (value instanceof Number n) {
            appendCanonicalNumber(out, toBigDecimal(n));
        } else if (value instanceof String s) {
            appendQuoted(out, s);
        } else if (value instanceof Collection<?> c) {
            out.append('[');
            boolean first = true;
            for (Object item : c) {
                if (first) {
                    first = false;
                } else {
                    out.append(',');
                }
                appendCanonical(out, item);
            }
            out.append(']');
        } else if (value instanceof Map<?, ?> m) {
            out.append('{');
            List<String> keys = new ArrayList<>(m.size());
            for (Object k : m.keySet()) {
                keys.add(String.valueOf(k));
            }
            keys.sort(Comparator.naturalOrder());
            for (int i = 0; i < keys.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                String key = keys.get(i);
                appendQuoted(out, key);
                out.append(':');
                appendCanonical(out, m.get(key));
            }
            out.append('}');
        } else {
            throw JaException.invalidArgument(
                    "Unsupported canonical JSON value type: " + value.getClass().getName());
        }
    }

    private static void appendCanonicalNumber(StringBuilder out, BigDecimal number) {
        if (number.compareTo(BigDecimal.ZERO) == 0) {
            out.append('0');
            return;
        }
        BigDecimal normalized = number.stripTrailingZeros();
        int integerDigits = normalized.precision() - normalized.scale();
        if (Math.abs((long) normalized.scale()) > MAX_PLAIN_DECIMAL_DIGITS
                || Math.abs((long) integerDigits) > MAX_PLAIN_DECIMAL_DIGITS) {
            out.append(normalized.toString());
        } else {
            out.append(normalized.toPlainString());
        }
    }

    private static void appendQuoted(StringBuilder out, String value) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        out.append("\\u00")
                                .append(HEX[(ch >>> 4) & 0x0F])
                                .append(HEX[ch & 0x0F]);
                    } else {
                        out.append(ch);
                    }
                }
            }
        }
        out.append('"');
    }

    private static Number validateNumber(Number number) {
        if (number instanceof Long || number instanceof BigDecimal) {
            return number;
        }
        if (number instanceof Integer || number instanceof Short || number instanceof Byte) {
            return Long.valueOf(number.longValue());
        }
        return toBigDecimal(number);
    }

    private static JaException wrongType(String key, String expected) {
        return JaException.invalidArgument("JSON field '" + key + "' must be " + expected);
    }

    /** Fluent builder producing an immutable insertion-ordered {@code Map<String, Object>}. */
    public static final class Builder {
        private final LinkedHashMap<String, Object> fields = new LinkedHashMap<>();

        private Builder() {
        }

        /** Sets a field value (allowing {@code null} to represent JSON null). */
        public Builder put(String key, Object value) {
            fields.put(Objects.requireNonNull(key, "field name"), copyValue(value));
            return this;
        }

        /** Sets a field value only when {@code value} is non-null. */
        public Builder putIfNotNull(String key, Object value) {
            if (value != null) {
                fields.put(Objects.requireNonNull(key, "field name"), copyValue(value));
            }
            return this;
        }

        /** Copies all entries from {@code other}. */
        public Builder putAll(Map<String, ?> other) {
            Objects.requireNonNull(other, "other");
            other.forEach(this::put);
            return this;
        }

        /** Builds an immutable insertion-ordered map without extra copying. */
        public Map<String, Object> build() {
            return fields.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(fields));
        }
    }
}
