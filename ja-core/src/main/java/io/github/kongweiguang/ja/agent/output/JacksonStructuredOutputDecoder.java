/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.core.exc.StreamReadException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Strict Jackson 2.19.4 structured-output decoder with hardened parser and binding configuration.
 *
 * <p>Duplicate keys, trailing tokens, unknown properties, null-for-primitive, scalar coercion, deep
 * nesting, and oversized strings or numbers are rejected. Java time values use ISO-8601 strings via
 * {@link JavaTimeModule}, and default polymorphic typing stays deactivated. All decoding failures are
 * translated into safe {@link StructuredOutputParseException} messages that never echo raw values.
 *
 * @author kongweiguang
 */
@SuppressWarnings("deprecation")
public final class JacksonStructuredOutputDecoder implements StructuredOutputDecoder {
    private static final int MAX_NESTING_DEPTH = 64;
    private static final int MAX_STRING_LENGTH = 1_048_576;
    private static final int MAX_NUMBER_LENGTH = 256;
    private static final JsonNodeFactory NODE_FACTORY = JsonNodeFactory.withExactBigDecimals(true);

    private final ObjectMapper objectMapper;

    /** Creates a decoder with an immutable fully configured Jackson mapper. */
    public JacksonStructuredOutputDecoder() {
        this.objectMapper = buildMapper();
    }

    /**
     * Parses raw JSON strictly, requiring an object root with no duplicate keys or trailing tokens.
     *
     * @param rawJson raw candidate JSON text
     * @return immutable domain JSON object
     */
    @Override
    public Map<String, Object> parseStrictObject(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw StructuredOutputParseException.of(
                    "empty", "/", "Structured output JSON is empty");
        }
        try (JsonParser parser = objectMapper.getFactory().createParser(rawJson)) {
            JsonNode root = objectMapper.readTree(parser);
            if (root == null || root.isMissingNode()) {
                throw StructuredOutputParseException.of(
                        "empty", "/", "Structured output JSON is empty");
            }
            if (!root.isObject()) {
                throw StructuredOutputParseException.of(
                        "not_object", "/", "Structured output JSON root must be an object");
            }
            if (parser.nextToken() != null) {
                throw StructuredOutputParseException.of(
                        "trailing_tokens", "/", "JSON must not contain trailing tokens");
            }
            Object converted = fromNode(root);
            if (converted instanceof Map<?, ?> map) {
                return JsonMaps.copyObject(map);
            }
            throw StructuredOutputParseException.of(
                    "not_object", "/", "Structured output JSON root must be an object");
        } catch (StructuredOutputParseException error) {
            throw error;
        } catch (StreamConstraintsException error) {
            throw StructuredOutputParseException.of(
                    "json_limit_exceeded",
                    "/",
                    "JSON exceeds configured nesting, string length, or number length limits");
        } catch (StreamReadException error) {
            throw translateParseFailure(error);
        } catch (JsonProcessingException error) {
            throw translateParseFailure(error);
        } catch (IOException error) {
            throw StructuredOutputParseException.of("invalid_json", "/", "Malformed JSON");
        }
    }

    /**
     * Decodes a validated JSON object strictly into a Record, POJO, or domain JSON object.
     *
     * @param jsonObject validated candidate object
     * @param resultType concrete target type
     * @param <T> target type
     * @return decoded value, or an immutable copy of the object for {@code Map.class}
     */
    @Override
    public <T> T decode(Map<String, Object> jsonObject, Class<T> resultType) {
        if (jsonObject == null) {
            throw JaException.invalidArgument("jsonObject is required");
        }
        if (resultType == null) {
            throw JaException.invalidArgument("resultType is required");
        }
        if (resultType == Map.class) {
            return resultType.cast(JsonMaps.copyObject(jsonObject));
        }
        JsonNode node = toNode(jsonObject);
        try {
            T decoded = objectMapper.treeToValue(node, resultType);
            if (decoded == null) {
                throw StructuredOutputParseException.of(
                        "null_result", "/", "Decoded structured output must not be null");
            }
            return decoded;
        } catch (StructuredOutputParseException error) {
            throw error;
        } catch (UnrecognizedPropertyException error) {
            throw StructuredOutputParseException.of(
                    "unknown_property",
                    unrecognizedPath(error),
                    "Property is not allowed by the result type " + resultType.getSimpleName());
        } catch (MismatchedInputException error) {
            String original = error.getOriginalMessage();
            if (original != null && original.startsWith("Cannot map `null` into type")) {
                throw StructuredOutputParseException.of(
                        "null_primitive",
                        exceptionPath(error),
                        "Null is not allowed for a primitive value");
            }
            throw StructuredOutputParseException.of(
                    "type_mismatch",
                    exceptionPath(error),
                    "Value does not match the expected type " + resultType.getSimpleName());
        } catch (JsonProcessingException error) {
            throw StructuredOutputParseException.of(
                    "decode_error",
                    exceptionPath(error),
                    "Value does not match the expected result type " + resultType.getSimpleName());
        } catch (IllegalArgumentException error) {
            throw StructuredOutputParseException.of(
                    "decode_error",
                    "/",
                    "Value does not satisfy the result type " + resultType.getSimpleName());
        }
    }

    /**
     * Serializes the validated object into deterministic canonical JSON with sorted keys.
     *
     * @param jsonObject validated candidate object
     * @return canonical compact JSON text
     */
    @Override
    public String toCanonicalJson(Map<String, Object> jsonObject) {
        if (jsonObject == null) {
            throw JaException.invalidArgument("jsonObject is required");
        }
        return JsonMaps.canonical(jsonObject);
    }

    /** Builds the hardened mapper once before safe publication to concurrent threads. */
    private static ObjectMapper buildMapper() {
        JsonMapper mapper = JsonMapper.builder()
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(DeserializationFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS)
                .disable(StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION)
                .nodeFactory(NODE_FACTORY)
                .addModule(new Jdk8Module())
                .addModule(new JavaTimeModule())
                .build();
        mapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxNestingDepth(MAX_NESTING_DEPTH)
                .maxStringLength(MAX_STRING_LENGTH)
                .maxNumberLength(MAX_NUMBER_LENGTH)
                .build());
        mapper.deactivateDefaultTyping();
        return mapper;
    }

    /** Maps parser exceptions to fixed safe categories without exposing source snippets or values. */
    private static StructuredOutputParseException translateParseFailure(JsonProcessingException error) {
        String original = error.getOriginalMessage();
        if (original != null && original.contains("Duplicate field")) {
            return StructuredOutputParseException.of(
                    "duplicate_key", "/", "Duplicate JSON key is not allowed");
        }
        if (original != null && original.contains("Trailing token")) {
            return StructuredOutputParseException.of(
                    "trailing_tokens", "/", "JSON must not contain trailing tokens");
        }
        JsonLocation location = error.getLocation();
        String message;
        if (location == null) {
            message = "Malformed JSON";
        } else if (location.getLineNr() > 0 || location.getColumnNr() > 0) {
            message = "Malformed JSON at line " + location.getLineNr()
                    + ", column " + location.getColumnNr();
        } else {
            message = "Malformed JSON";
        }
        return StructuredOutputParseException.of("invalid_json", "/", message);
    }

    /** Builds a JSON-pointer path from binding references without including any candidate values. */
    private static String exceptionPath(JsonProcessingException error) {
        if (!(error instanceof JsonMappingException mapping)) {
            return "/";
        }
        StringBuilder path = new StringBuilder();
        List<JsonMappingException.Reference> references = mapping.getPath();
        for (JsonMappingException.Reference reference : references) {
            if (reference.getFieldName() != null) {
                path.append('/').append(reference.getFieldName());
            } else if (reference.getIndex() >= 0) {
                path.append('/').append(reference.getIndex());
            }
        }
        return path.length() == 0 ? "/" : path.toString();
    }

    /** Appends the unexpected property name to the binding path for a precise unknown-property code. */
    private static String unrecognizedPath(UnrecognizedPropertyException error) {
        String base = exceptionPath(error);
        String property = error.getPropertyName();
        if (property == null || property.isBlank()) {
            return base;
        }
        return "/".equals(base) ? "/" + property : base + "/" + property;
    }

    /** Converts pure-JDK JSON values into exact Jackson nodes for strict tree binding. */
    private static JsonNode toNode(Object value) {
        if (value == null) {
            return NODE_FACTORY.nullNode();
        }
        if (value instanceof Boolean bool) {
            return NODE_FACTORY.booleanNode(bool);
        }
        if (value instanceof BigDecimal decimal) {
            if (decimal.scale() <= 0) {
                try {
                    return NODE_FACTORY.numberNode(decimal.toBigIntegerExact());
                } catch (ArithmeticException ignored) {
                    // Fall through to a decimal node for unexpected non-integral scales.
                }
            }
            return NODE_FACTORY.numberNode(decimal);
        }
        if (value instanceof BigInteger bigInteger) {
            return NODE_FACTORY.numberNode(bigInteger);
        }
        if (value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte) {
            return NODE_FACTORY.numberNode(((Number) value).longValue());
        }
        if (value instanceof Number number) {
            return NODE_FACTORY.numberNode(JsonMaps.toBigDecimal(number));
        }
        if (value instanceof String string) {
            return NODE_FACTORY.textNode(string);
        }
        if (value instanceof Collection<?> collection) {
            ArrayNode node = NODE_FACTORY.arrayNode();
            collection.forEach(item -> node.add(toNode(item)));
            return node;
        }
        if (value instanceof Map<?, ?> map) {
            ObjectNode node = NODE_FACTORY.objectNode();
            map.forEach((key, item) -> node.set(String.valueOf(key), toNode(item)));
            return node;
        }
        throw new IllegalStateException("Unsupported JSON value: " + value.getClass().getName());
    }

    /** Converts parsed Jackson nodes into immutable pure-JDK values preserving exact precision. */
    private static Object fromNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        if (node.isNumber()) {
            if (node.isIntegralNumber() && node.canConvertToLong()) {
                return node.longValue();
            }
            return node.decimalValue();
        }
        if (node.isTextual()) {
            return node.textValue();
        }
        if (node.isArray()) {
            List<Object> values = new ArrayList<>(node.size());
            for (JsonNode child : node) {
                values.add(fromNode(child));
            }
            return values.isEmpty() ? List.of() : Collections.unmodifiableList(values);
        }
        if (node.isObject()) {
            LinkedHashMap<String, Object> fields = LinkedHashMap.newLinkedHashMap(node.size());
            Iterator<Map.Entry<String, JsonNode>> iterator = node.fields();
            while (iterator.hasNext()) {
                Map.Entry<String, JsonNode> field = iterator.next();
                fields.put(field.getKey(), fromNode(field.getValue()));
            }
            return fields.isEmpty() ? Map.of() : Collections.unmodifiableMap(fields);
        }
        throw new IllegalStateException("Unsupported JSON node type: " + node.getNodeType());
    }
}
