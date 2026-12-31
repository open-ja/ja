/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.json;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thread-safe Jackson 2 codec adapter; Jackson nodes remain private implementation details.
 *
 * @author kongweiguang
 */
public final class JacksonJsonCodec implements JsonCodec {
    private static final int STRICT_MAX_NESTING_DEPTH = 64;
    private static final int STRICT_MAX_NUMBER_LENGTH = 256;
    private static final int STRICT_MAX_STRING_LENGTH = 16_777_216;
    private static final int DEFAULT_BUFFER_CHARS = 256;
    private static final int MAX_RETAINED_BUFFER_CHARS = 8_192;
    private static final char[] HEX_DIGITS = "0123456789ABCDEF".toCharArray();
    private static final ThreadLocal<StringBuilder> DIRECT_BUFFER =
            ThreadLocal.withInitial(() -> new StringBuilder(DEFAULT_BUFFER_CHARS));
    private static final ThreadLocal<StringBuilderWriter> WRITER_BUFFER =
            ThreadLocal.withInitial(() -> new StringBuilderWriter(DEFAULT_BUFFER_CHARS));
    private static final JsonArray EMPTY_ARRAY = new JsonArray(List.of());
    private static final JacksonJsonCodec SHARED = new JacksonJsonCodec();

    private final ObjectMapper objectMapper;
    private final ObjectMapper strictObjectMapper;
    private final boolean defaultFormatting;

    /** Creates an immutable-after-construction mapper with Java time support and exact decimals. */
    public JacksonJsonCodec() {
        this(defaultMapper(), true);
    }

    /**
     * Uses a caller-configured mapper without mutating it, preserving safe concurrent publication.
     *
     * @param objectMapper fully configured Jackson 2 mapper
     */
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

    /**
     * Returns whether this codec uses default compact RFC 8259 formatting and may bypass
     * {@link JsonGenerator} for direct {@link StringBuilder} emission.
     */
    public boolean usesDefaultFormatting() {
        return defaultFormatting;
    }

    /**
     * Appends the RFC 8259 JSON-escaped body of {@code value} (without surrounding quotes) using
     * uppercase hex escapes to match Jackson's default output.
     *
     * @param target destination buffer
     * @param value non-null string whose characters are escaped and appended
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
     * Serializes any domain JSON value directly into a {@link StringBuilder} under default
     * formatting, or through Jackson's streaming generator for custom mappers so features like
     * {@code INDENT_OUTPUT} and {@code CharacterEscapes} remain intact.
     *
     * <p>Thread-local buffers are reused only on platform threads and capped at 8 KiB to prevent
     * idle virtual threads from retaining heap buffers.
     */
    @Override
    public String toJson(JsonValue value) {
        Objects.requireNonNull(value, "value");
        boolean virtual = Thread.currentThread().isVirtual();
        if (defaultFormatting) {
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
        StringBuilderWriter writer = virtual
                ? new StringBuilderWriter(DEFAULT_BUFFER_CHARS) : WRITER_BUFFER.get();
        StringBuilder buffer = writer.buffer;
        if (!virtual) {
            buffer.setLength(0);
        }
        try {
            try (JsonGenerator generator = objectMapper.createGenerator(writer)) {
                objectMapper.getSerializationConfig().initialize(generator);
                writeValue(generator, value);
            } catch (IOException error) {
                throw JaException.internalError("Failed to serialize JSON value", error);
            }
            return buffer.toString();
        } finally {
            if (!virtual) {
                if (buffer.capacity() > MAX_RETAINED_BUFFER_CHARS) {
                    WRITER_BUFFER.remove();
                } else {
                    buffer.setLength(0);
                }
            }
        }
    }

    /** Parses malformed input as a third-party protocol failure without allocating a JsonNode tree. */
    @Override
    public JsonValue parse(String json) {
        Objects.requireNonNull(json, "json");
        try (JsonParser parser = objectMapper.getFactory().createParser(json)) {
            JsonToken first = parser.nextToken();
            if (first == null) {
                throw JaException.protocolError("Invalid JSON: empty input");
            }
            JsonValue value = readValue(parser);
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

    /** Parses an object root and rejects arrays, scalars, and null roots. */
    @Override
    public JsonObject parseObject(String json) {
        JsonValue value = parse(json);
        if (value instanceof JsonObject object) {
            return object;
        }
        throw JaException.protocolError("Expected a JSON object root");
    }

    /**
     * Parses tool-call arguments with duplicate-key, trailing-token, and bounded parser constraints.
     *
     * <p>Strict parsing happens at the first raw JSON boundary so duplicate fields cannot collapse
     * and trailing tokens cannot be discarded before a structured-output fallback sees the value.
     * Streaming directly from {@link JsonParser} avoids allocating an intermediate {@code JsonNode}
     * tree while retaining parser diagnostics only, never re-serialized partial input.
     */
    @Override
    public JsonObject parseStrictObject(String json) {
        Objects.requireNonNull(json, "json");
        try (JsonParser parser = strictObjectMapper.getFactory().createParser(json)) {
            JsonToken first = parser.nextToken();
            if (first != JsonToken.START_OBJECT) {
                throw JaException.protocolError("Expected a JSON object root");
            }
            JsonObject result = readObject(parser);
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

    /** Serializes DTOs and domain values through the same mapper. */
    @Override
    public <T> String serialize(T value) {
        if (value instanceof JsonValue jsonValue) {
            return toJson(jsonValue);
        }
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JacksonException error) {
            throw JaException.internalError("Failed to serialize value as JSON", error);
        }
    }

    /** Deserializes DTOs or domain JSON subtypes without leaking nodes through the interface. */
    @Override
    public <T> T deserialize(String json, Class<T> type) {
        Objects.requireNonNull(type, "type");
        if (JsonValue.class.isAssignableFrom(type)) {
            JsonValue value = parse(json);
            if (type.isInstance(value)) {
                return type.cast(value);
            }
            throw JaException.protocolError("JSON root is not " + type.getSimpleName());
        }
        try {
            return objectMapper.readValue(json, type);
        } catch (JacksonException error) {
            throw JaException.protocolError("Failed to deserialize JSON: " + error.getOriginalMessage(), error);
        }
    }

    /** Builds an isolated mapper enforcing strict duplicate, trailing-token, and size limits. */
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

    /** Builds the default mapper before safe publication to worker threads. */
    private static ObjectMapper defaultMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        mapper.setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
        return mapper;
    }

    /** Extracts Jackson's concise parser message without including raw input fragments. */
    private static String errorMessage(IOException error) {
        if (error instanceof JacksonException jacksonError) {
            return jacksonError.getOriginalMessage();
        }
        return error.getMessage();
    }

    /** Directly emits compact RFC 8259 JSON without {@link JsonGenerator} or recycler overhead. */
    private static void appendValue(StringBuilder target, JsonValue value) {
        switch (value) {
            case JsonNull ignored -> target.append("null");
            case JsonBoolean bool -> target.append(bool.value() ? "true" : "false");
            case JsonNumber number -> target.append(number.value().toString());
            case JsonString string -> {
                target.append('"');
                appendEscapedString(target, string.value());
                target.append('"');
            }
            case JsonArray array -> {
                target.append('[');
                List<JsonValue> values = array.values();
                for (int index = 0, size = values.size(); index < size; index++) {
                    if (index > 0) {
                        target.append(',');
                    }
                    appendValue(target, values.get(index));
                }
                target.append(']');
            }
            case JsonObject object -> {
                target.append('{');
                boolean first = true;
                for (Map.Entry<String, JsonValue> entry : object.fields().entrySet()) {
                    if (first) {
                        first = false;
                    } else {
                        target.append(',');
                    }
                    target.append('"');
                    appendEscapedString(target, entry.getKey());
                    target.append("\":");
                    appendValue(target, entry.getValue());
                }
                target.append('}');
            }
        }
    }

    /** Streams domain values directly to Jackson's generator without creating intermediate nodes. */
    private void writeValue(JsonGenerator generator, JsonValue value) throws IOException {
        switch (value) {
            case JsonNull ignored -> generator.writeNull();
            case JsonBoolean bool -> generator.writeBoolean(bool.value());
            case JsonNumber number -> generator.writeNumber(number.value());
            case JsonString string -> generator.writeString(string.value());
            case JsonArray array -> {
                generator.writeStartArray();
                List<JsonValue> values = array.values();
                for (int index = 0, size = values.size(); index < size; index++) {
                    writeValue(generator, values.get(index));
                }
                generator.writeEndArray();
            }
            case JsonObject object -> {
                generator.writeStartObject();
                for (Map.Entry<String, JsonValue> entry : object.fields().entrySet()) {
                    generator.writeFieldName(entry.getKey());
                    writeValue(generator, entry.getValue());
                }
                generator.writeEndObject();
            }
        }
    }

    /** Reads the value at the parser's current token directly into immutable domain types. */
    private JsonValue readValue(JsonParser parser) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == null) {
            throw JaException.protocolError("Unexpected end of JSON input");
        }
        return switch (token) {
            case START_OBJECT -> readObject(parser);
            case START_ARRAY -> readArray(parser);
            case VALUE_STRING -> new JsonString(parser.getText());
            case VALUE_NUMBER_INT -> {
                JsonParser.NumberType numberType = parser.getNumberType();
                if (numberType == JsonParser.NumberType.INT
                        || numberType == JsonParser.NumberType.LONG) {
                    yield JsonNumber.of(parser.getLongValue());
                }
                yield JsonNumber.of(parser.getDecimalValue());
            }
            case VALUE_NUMBER_FLOAT -> JsonNumber.of(parser.getDecimalValue());
            case VALUE_TRUE -> JsonBoolean.TRUE;
            case VALUE_FALSE -> JsonBoolean.FALSE;
            case VALUE_NULL -> JsonNull.INSTANCE;
            default -> throw JaException.protocolError("Unsupported JSON token: " + token);
        };
    }

    /** Reads an object starting at {@link JsonToken#START_OBJECT} and hands ownership directly to {@link JsonObject}. */
    private JsonObject readObject(JsonParser parser) throws IOException {
        LinkedHashMap<String, JsonValue> fields = null;
        while (true) {
            JsonToken token = parser.nextToken();
            if (token == null) {
                throw JaException.protocolError("Unexpected end of JSON input");
            }
            if (token == JsonToken.END_OBJECT) {
                return fields == null ? JsonObject.empty() : JsonObject.ofTrusted(fields);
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

    /** Reads an array starting at {@link JsonToken#START_ARRAY} into an immutable domain array. */
    private JsonArray readArray(JsonParser parser) throws IOException {
        List<JsonValue> items = null;
        while (true) {
            JsonToken token = parser.nextToken();
            if (token == null) {
                throw JaException.protocolError("Unexpected end of JSON input");
            }
            if (token == JsonToken.END_ARRAY) {
                return items == null ? EMPTY_ARRAY : new JsonArray(items);
            }
            if (items == null) {
                items = new ArrayList<>(4);
            }
            items.add(readValue(parser));
        }
    }

    /** Unsynchronized reusable {@link Writer} backed by a {@link StringBuilder} to avoid {@code StringWriter} locking. */
    private static final class StringBuilderWriter extends Writer {
        private final StringBuilder buffer;

        private StringBuilderWriter(int initialCapacity) {
            this.buffer = new StringBuilder(initialCapacity);
        }

        @Override
        public void write(int c) {
            buffer.append((char) c);
        }

        @Override
        public void write(char[] cbuf, int off, int len) {
            buffer.append(cbuf, off, len);
        }

        @Override
        public void write(String str) {
            buffer.append(str);
        }

        @Override
        public void write(String str, int off, int len) {
            buffer.append(str, off, off + len);
        }

        @Override
        public void flush() {
            return;
        }

        @Override
        public void close() {
            return;
        }
    }
}
