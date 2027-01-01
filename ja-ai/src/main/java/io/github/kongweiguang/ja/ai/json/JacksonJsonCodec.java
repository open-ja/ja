/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.json;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thread-safe Jackson 2 implementation of {@link JsonCodec} streaming directly into pure JDK
 * {@code Map<String, Object>} / {@code List<Object>} / scalar values with zero wrapper AST.
 *
 * @author kongweiguang
 */
public final class JacksonJsonCodec implements JsonCodec {
    private static final int STRICT_MAX_NESTING_DEPTH = 64;
    private static final int STRICT_MAX_NUMBER_LENGTH = 256;
    private static final int STRICT_MAX_STRING_LENGTH = 16_777_216;
    // Matches large base64 attachment payloads (~25 MiB binary -> ~35M chars) on persistence replay.
    private static final int DEFAULT_MAX_STRING_LENGTH = 100_000_000;
    private static final int DEFAULT_BUFFER_CHARS = 256;
    private static final int MAX_RETAINED_BUFFER_CHARS = 8_192;
    private static final char[] HEX_DIGITS = "0123456789ABCDEF".toCharArray();
    private static final ThreadLocal<StringBuilder> DIRECT_BUFFER =
            ThreadLocal.withInitial(() -> new StringBuilder(DEFAULT_BUFFER_CHARS));
    private static final JacksonJsonCodec SHARED = new JacksonJsonCodec();

    private final ObjectMapper objectMapper;
    private final ObjectMapper strictObjectMapper;
    private final boolean defaultFormatting;

    /** Creates an immutable-after-construction mapper with Java time support and exact decimals. */
    public JacksonJsonCodec() {
        this(defaultMapper(), true);
    }

    /** Uses a caller-configured mapper without mutating it. */
    public JacksonJsonCodec(ObjectMapper objectMapper) {
        this(objectMapper, false);
    }

    private JacksonJsonCodec(ObjectMapper objectMapper, boolean defaultFormatting) {
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper")
                .copy()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        this.strictObjectMapper = strictObjectMapper(this.objectMapper);
        this.defaultFormatting = defaultFormatting;
    }

    /** Returns the shared thread-safe default codec instance. */
    public static JacksonJsonCodec shared() {
        return SHARED;
    }

    /** Returns whether this codec uses default compact RFC 8259 formatting. */
    public boolean usesDefaultFormatting() {
        return defaultFormatting;
    }

    /**
     * Appends the RFC 8259 JSON-escaped body of {@code value} (without surrounding quotes) using
     * uppercase hex escapes matching Jackson's default output.
     */
    public static void appendEscapedString(StringBuilder target, String value) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(value, "value");
        int len = value.length();
        int segmentStart = 0;
        for (int i = 0; i < len; i++) {
            char c = value.charAt(i);
            if (c >= 0x20 && c != '"' && c != '\\') {
                continue;
            }
            if (i > segmentStart) {
                target.append(value, segmentStart, i);
            }
            switch (c) {
                case '"' -> target.append("\\\"");
                case '\\' -> target.append("\\\\");
                case '\b' -> target.append("\\b");
                case '\f' -> target.append("\\f");
                case '\n' -> target.append("\\n");
                case '\r' -> target.append("\\r");
                case '\t' -> target.append("\\t");
                default -> {
                    target.append("\\u00");
                    target.append(HEX_DIGITS[(c >>> 4) & 0x0F]);
                    target.append(HEX_DIGITS[c & 0x0F]);
                }
            }
            segmentStart = i + 1;
        }
        if (segmentStart < len) {
            target.append(value, segmentStart, len);
        }
    }

    /**
     * Serializes a value directly through the fast RFC 8259 {@link StringBuilder} path for default
     * pure-JSON graphs, or delegates directly to Jackson for custom mappers and domain objects.
     */
    @Override
    public String toJson(Object value) {
        if (!defaultFormatting || (value != null && !isPureJsonValue(value))) {
            try {
                return objectMapper.writeValueAsString(value);
            } catch (JacksonException error) {
                throw JaException.internalError("Failed to serialize value as JSON", error);
            }
        }
        boolean virtual = Thread.currentThread().isVirtual();
        StringBuilder buffer = virtual ? new StringBuilder(DEFAULT_BUFFER_CHARS) : DIRECT_BUFFER.get();
        if (!virtual) {
            buffer.setLength(0);
        }
        try {
            appendValue(buffer, value);
            return buffer.toString();
        } finally {
            if (!virtual) {
                if (buffer.capacity() > MAX_RETAINED_BUFFER_CHARS) {
                    DIRECT_BUFFER.remove();
                } else {
                    buffer.setLength(0);
                }
            }
        }
    }

    /** Parses any JSON value into pure JDK types without allocating an AST wrapper. */
    @Override
    public Object parse(String json) {
        Objects.requireNonNull(json, "json");
        try (JsonParser parser = objectMapper.getFactory().createParser(json)) {
            JsonToken first = parser.nextToken();
            if (first == null) {
                throw JaException.protocolError("Invalid JSON: empty input");
            }
            Object value = readValue(parser);
            if (objectMapper.isEnabled(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)) {
                JsonToken trailing = parser.nextToken();
                if (trailing != null) {
                    throw JaException.protocolError("Invalid JSON: trailing token " + trailing);
                }
            }
            return value;
        } catch (IOException error) {
            throw JaException.protocolError("Invalid JSON: " + errorMessage(error), error);
        }
    }

    /** Parses a JSON object root and rejects arrays, scalars, and null roots. */
    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> parseObject(String json) {
        Object value = parse(json);
        if (value instanceof Map<?, ?> map) {
            return (Map<String, Object>) map;
        }
        throw JaException.protocolError("Expected a JSON object root");
    }

    /** Parses a tool-argument JSON object with strict duplicate-key, trailing-token, and size limits. */
    @Override
    public Map<String, Object> parseStrictObject(String json) {
        Objects.requireNonNull(json, "json");
        try (JsonParser parser = strictObjectMapper.getFactory().createParser(json)) {
            JsonToken first = parser.nextToken();
            if (first != JsonToken.START_OBJECT) {
                throw JaException.protocolError("Expected a JSON object root");
            }
            Map<String, Object> result = readObject(parser);
            JsonToken trailing = parser.nextToken();
            if (trailing != null) {
                throw JaException.protocolError(
                        "Invalid strict JSON object: trailing token " + trailing);
            }
            return result;
        } catch (IOException error) {
            String detail = errorMessage(error);
            throw JaException.protocolError(
                    "Invalid strict JSON object: "
                            + (detail == null || detail.isBlank() ? "malformed JSON" : detail),
                    error);
        }
    }

    /** Deserializes a DTO or concrete Java type from JSON text. */
    @Override
    public <T> T fromJson(String json, Class<T> type) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(type, "type");
        if (type == Object.class) {
            return type.cast(parse(json));
        }
        if (type == Map.class) {
            return type.cast(parseObject(json));
        }
        try {
            return objectMapper.readValue(json, type);
        } catch (JacksonException error) {
            throw JaException.protocolError(
                    "Failed to deserialize JSON: " + error.getOriginalMessage(), error);
        }
    }

    private static boolean isPureJsonValue(Object value) {
        return value instanceof String
                || value instanceof Boolean
                || value instanceof Number
                || value instanceof Map<?, ?>
                || value instanceof Collection<?>;
    }

    private static ObjectMapper strictObjectMapper(ObjectMapper base) {
        ObjectMapper strict = base.copy();
        strict.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
        strict.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        strict.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxNestingDepth(STRICT_MAX_NESTING_DEPTH)
                .maxNumberLength(STRICT_MAX_NUMBER_LENGTH)
                .maxStringLength(STRICT_MAX_STRING_LENGTH)
                .build());
        return strict;
    }

    private static ObjectMapper defaultMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
        mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        // Reject glued/trailing garbage by default while custom mappers keep caller flags.
        mapper.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        mapper.setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
        mapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxStringLength(DEFAULT_MAX_STRING_LENGTH)
                .build());
        return mapper;
    }

    private static String errorMessage(IOException error) {
        return error instanceof JacksonException jacksonError
                ? jacksonError.getOriginalMessage()
                : error.getMessage();
    }

    private void appendValue(StringBuilder target, Object value) {
        if (value == null) {
            target.append("null");
        } else if (value instanceof Boolean b) {
            target.append(b ? "true" : "false");
        } else if (value instanceof Number n) {
            if (n instanceof Double d && !Double.isFinite(d)) {
                throw JaException.invalidArgument("JSON numeric value must be finite");
            }
            if (n instanceof Float f && !Float.isFinite(f)) {
                throw JaException.invalidArgument("JSON numeric value must be finite");
            }
            target.append(n.toString());
        } else if (value instanceof String s) {
            target.append('"');
            appendEscapedString(target, s);
            target.append('"');
        } else if (value instanceof Collection<?> c) {
            target.append('[');
            boolean first = true;
            for (Object item : c) {
                if (first) {
                    first = false;
                } else {
                    target.append(',');
                }
                appendValue(target, item);
            }
            target.append(']');
        } else if (value instanceof Map<?, ?> m) {
            target.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> entry : m.entrySet()) {
                if (first) {
                    first = false;
                } else {
                    target.append(',');
                }
                Object key = entry.getKey();
                if (key == null) {
                    throw JaException.invalidArgument("JSON object key cannot be null");
                }
                target.append('"');
                appendEscapedString(target, String.valueOf(key));
                target.append("\":");
                appendValue(target, entry.getValue());
            }
            target.append('}');
        } else {
            try {
                target.append(objectMapper.writeValueAsString(value));
            } catch (JacksonException error) {
                throw JaException.internalError("Failed to serialize nested value as JSON", error);
            }
        }
    }

    private Object readValue(JsonParser parser) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == null) {
            throw JaException.protocolError("Unexpected end of JSON input");
        }
        return switch (token) {
            case START_OBJECT -> readObject(parser);
            case START_ARRAY -> readArray(parser);
            case VALUE_STRING -> parser.getText();
            case VALUE_NUMBER_INT -> {
                JsonParser.NumberType numberType = parser.getNumberType();
                if (numberType == JsonParser.NumberType.INT
                        || numberType == JsonParser.NumberType.LONG) {
                    yield parser.getLongValue();
                }
                yield parser.getDecimalValue();
            }
            case VALUE_NUMBER_FLOAT -> parser.getDecimalValue();
            case VALUE_TRUE -> Boolean.TRUE;
            case VALUE_FALSE -> Boolean.FALSE;
            case VALUE_NULL -> null;
            default -> throw JaException.protocolError("Unsupported JSON token: " + token);
        };
    }

    private Map<String, Object> readObject(JsonParser parser) throws IOException {
        LinkedHashMap<String, Object> fields = null;
        while (true) {
            JsonToken token = parser.nextToken();
            if (token == null) {
                throw JaException.protocolError("Unexpected end of JSON input");
            }
            if (token == JsonToken.END_OBJECT) {
                return fields == null ? Map.of() : JsonMaps.wrapTrusted(fields);
            }
            if (token != JsonToken.FIELD_NAME) {
                throw JaException.protocolError("Expected JSON field name");
            }
            String key = parser.currentName();
            if (parser.nextToken() == null) {
                throw JaException.protocolError("Unexpected end of JSON input");
            }
            if (fields == null) {
                fields = LinkedHashMap.newLinkedHashMap(4);
            }
            fields.put(key, readValue(parser));
        }
    }

    private List<Object> readArray(JsonParser parser) throws IOException {
        List<Object> items = null;
        while (true) {
            JsonToken token = parser.nextToken();
            if (token == null) {
                throw JaException.protocolError("Unexpected end of JSON input");
            }
            if (token == JsonToken.END_ARRAY) {
                return items == null ? List.of() : JsonMaps.wrapTrustedList(items);
            }
            if (items == null) {
                items = new ArrayList<>(4);
            }
            items.add(readValue(parser));
        }
    }
}
