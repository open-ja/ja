/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.json;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable JSON object preserving field insertion order for deterministic requests and signatures.
 *
 * @author kongweiguang
 * @param fields ordered field map
 */
public record JsonObject(Map<String, JsonValue> fields) implements JsonValue {
    private static final JsonObject EMPTY = new JsonObject(new TrustedFieldsMap(Map.of()));

    /** Defensively copies fields and rejects Java null keys or values. */
    public JsonObject {
        Objects.requireNonNull(fields, "fields");
        if (fields instanceof TrustedFieldsMap trusted) {
            fields = trusted.unmodifiable;
        } else if (fields.isEmpty()) {
            fields = Map.of();
        } else {
            LinkedHashMap<String, JsonValue> copy = LinkedHashMap.newLinkedHashMap(fields.size());
            fields.forEach((key, value) -> copy.put(
                    Objects.requireNonNull(key, "field name"),
                    Objects.requireNonNull(value, "field value")));
            fields = Collections.unmodifiableMap(copy);
        }
    }

    /**
     * Wraps a caller-relinquished ordered map without copying or re-validating entries.
     * Callers must guarantee non-null keys/values and never mutate {@code ownedMap} afterwards.
     */
    static JsonObject ofTrusted(LinkedHashMap<String, JsonValue> ownedMap) {
        Objects.requireNonNull(ownedMap, "ownedMap");
        if (ownedMap.isEmpty()) {
            return EMPTY;
        }
        return new JsonObject(new TrustedFieldsMap(Collections.unmodifiableMap(ownedMap)));
    }

    /** Returns the shared empty object. */
    public static JsonObject empty() {
        return EMPTY;
    }

    /** Creates a mutable builder; the built object remains immutable. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns an alias emphasizing map-like access. */
    public Map<String, JsonValue> values() {
        return fields;
    }

    /** Returns a field, or {@code null} when the key is absent; JSON null is {@link JsonNull}. */
    public JsonValue get(String key) {
        return fields.get(key);
    }

    /** Returns a string field, or {@code null} when absent. */
    public String getString(String key) {
        JsonValue value = get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonString string) {
            return string.value();
        }
        throw wrongType(key, "string");
    }

    /** Returns an exact int field, or {@code null} when absent or JSON null. */
    public Integer getInt(String key) {
        JsonValue value = get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonNumber number) {
            try {
                return number.value().intValueExact();
            } catch (ArithmeticException error) {
                throw new JaException(
                        io.github.kongweiguang.ja.ai.error.JaErrorCode.INVALID_ARGUMENT,
                        false,
                        null,
                        null,
                        "JSON field '" + key + "' is not an exact int",
                        error);
            }
        }
        throw wrongType(key, "number");
    }

    /** Returns a boolean field, or {@code null} when absent or JSON null. */
    public Boolean getBoolean(String key) {
        JsonValue value = get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonBoolean bool) {
            return bool.value();
        }
        throw wrongType(key, "boolean");
    }

    /** Returns an object field, or {@code null} when absent or JSON null. */
    public JsonObject getObject(String key) {
        JsonValue value = get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonObject object) {
            return object;
        }
        throw wrongType(key, "object");
    }

    /** Returns an array field, or {@code null} when absent or JSON null. */
    public JsonArray getArray(String key) {
        JsonValue value = get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonArray array) {
            return array;
        }
        throw wrongType(key, "array");
    }

    /** Returns whether the key exists even when its value is JSON null. */
    public boolean containsKey(String key) {
        return fields.containsKey(key);
    }

    /** Returns the field count. */
    public int size() {
        return fields.size();
    }

    /**
     * Returns an unmodifiable insertion-ordered map preserving JSON nulls as Java {@code null}
     * values and converting nested elements recursively.
     */
    @Override
    public Object toJava() {
        if (fields.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, Object> copy = LinkedHashMap.newLinkedHashMap(fields.size());
        fields.forEach((key, value) -> copy.put(key, value.toJava()));
        return Collections.unmodifiableMap(copy);
    }

    /** Creates a consistent wrong-type client error. */
    private JaException wrongType(String key, String expected) {
        return JaException.invalidArgument("JSON field '" + key + "' must be " + expected);
    }

    /** Package-private marker wrapper so the compact constructor can skip defensive copying for owned maps. */
    static final class TrustedFieldsMap extends AbstractMap<String, JsonValue> {
        private final Map<String, JsonValue> unmodifiable;

        /** Holds the already-unmodifiable map that the record constructor unwraps directly. */
        private TrustedFieldsMap(Map<String, JsonValue> unmodifiable) {
            this.unmodifiable = unmodifiable;
        }

        @Override
        public Set<Entry<String, JsonValue>> entrySet() {
            return unmodifiable.entrySet();
        }
    }

    /**
     * Builder for ordered immutable objects.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private LinkedHashMap<String, JsonValue> fields;
        private boolean sharedWithBuilt;

        /** Adds or replaces a JSON value without changing the original insertion position. */
        public Builder put(String key, JsonValue value) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
            if (fields == null) {
                fields = LinkedHashMap.newLinkedHashMap(4);
            } else if (sharedWithBuilt) {
                fields = new LinkedHashMap<>(fields);
                sharedWithBuilt = false;
            }
            fields.put(key, value);
            return this;
        }

        /** Adds a string field. */
        public Builder put(String key, String value) {
            return put(key, new JsonString(value));
        }

        /** Adds an integer field. */
        public Builder put(String key, long value) {
            return put(key, JsonNumber.of(value));
        }

        /** Adds a decimal field. */
        public Builder put(String key, double value) {
            return put(key, new JsonNumber(value));
        }

        /** Adds a boolean field. */
        public Builder put(String key, boolean value) {
            return put(key, JsonBoolean.of(value));
        }

        /** Adds a JSON null field. */
        public Builder putNull(String key) {
            return put(key, JsonNull.INSTANCE);
        }

        /**
         * Builds an immutable snapshot with zero copying for single-use builders while preserving
         * accumulated entries via copy-on-write if the caller mutates this builder after building.
         */
        public JsonObject build() {
            if (fields == null || fields.isEmpty()) {
                return EMPTY;
            }
            sharedWithBuilt = true;
            return ofTrusted(fields);
        }
    }
}
