/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * AIR/BCDE tests for pure-JDK JSON maps/lists, ordering, defensive copies, DTOs, and strict parsing.
 *
 * @author kongweiguang
 */
class JsonValueCodecTest {
    private final JacksonJsonCodec codec = new JacksonJsonCodec();

    /** Verifies correct round trips for all types, nesting, exact decimals, and field order. */
    @Test
    void roundTripsEveryTypeWithNestingAndFieldOrder() {
        List<Object> array = new ArrayList<>();
        array.add("x");
        array.add(Boolean.FALSE);
        array.add(JsonMaps.builder().put("nested", 9).build());
        Map<String, Object> original = JsonMaps.builder()
                .put("string", "hello\n世界")
                .put("integer", 7)
                .put("decimal", new BigDecimal("1.2300"))
                .put("boolean", true)
                .put("nothing", null)
                .put("array", array)
                .build();

        String json = codec.toJson(original);
        Map<String, Object> parsed = codec.parseObject(json);

        assertEquals(original, parsed);
        assertEquals(List.of("string", "integer", "decimal", "boolean", "nothing", "array"),
                List.copyOf(parsed.keySet()));
        assertEquals(0, new BigDecimal("1.2300").compareTo((BigDecimal) parsed.get("decimal")));
        assertEquals(json, codec.toJson(parsed));
    }

    /** Verifies malformed JSON and valid non-object roots are explicit protocol errors. */
    @Test
    void rejectsMalformedJsonAndWrongObjectRoot() {
        JaException malformed = assertThrows(JaException.class, () -> codec.parse("{"));
        JaException wrongRoot = assertThrows(JaException.class, () -> codec.parseObject("[]"));

        assertEquals(JaErrorCode.PROTOCOL_ERROR, malformed.errorCode());
        assertEquals(JaErrorCode.PROTOCOL_ERROR, wrongRoot.errorCode());
    }

    /**
     * Verifies the strict tool-argument boundary rejects duplicate keys, trailing tokens, and
     * parser streams that exceed the configured nesting and numeric limits.
     */
    @Test
    void strictObjectParsingRejectsDuplicateTrailingAndOversizedArguments() {
        Map<String, Object> valid = codec.parseStrictObject("{\"a\":1,\"nested\":{\"b\":true}}");
        assertEquals(1, JsonMaps.getInt(valid, "a"));

        JaException duplicate = assertThrows(
                JaException.class,
                () -> codec.parseStrictObject("{\"a\":1,\"a\":2}"));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, duplicate.errorCode());

        JaException trailing = assertThrows(
                JaException.class,
                () -> codec.parseStrictObject("{\"a\":1} trailing"));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, trailing.errorCode());

        JaException nestedDuplicate = assertThrows(
                JaException.class,
                () -> codec.parseStrictObject("{\"outer\":{\"x\":1,\"x\":2}}"));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, nestedDuplicate.errorCode());

        String tooDeep = "{\"a\":".repeat(65) + "1" + "}".repeat(65);
        assertEquals(
                JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> codec.parseStrictObject(tooDeep))
                        .errorCode());

        String longNumber = "{\"n\":" + "1".repeat(300) + "}";
        assertEquals(
                JaErrorCode.PROTOCOL_ERROR,
                assertThrows(JaException.class, () -> codec.parseStrictObject(longNumber))
                        .errorCode());
    }

    /** Verifies generic DTO serialization and raw Map deserialization share the minimal SPI. */
    @Test
    @SuppressWarnings("unchecked")
    void serializesDtosAndRawMaps() {
        TestDto dto = new TestDto("ja", 21);
        TestDto copy = codec.fromJson(codec.toJson(dto), TestDto.class);
        Map<String, Object> object = codec.fromJson("{\"name\":\"ja\"}", Map.class);

        assertEquals(dto, copy);
        assertEquals("ja", JsonMaps.getString(object, "name"));
        assertEquals("null", codec.toJson(null));
    }

    /** Verifies custom ObjectMapper formatting such as INDENT_OUTPUT is honored without mutation. */
    @Test
    void honorsCustomObjectMapperIndentOutput() {
        ObjectMapper prettyMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        JacksonJsonCodec prettyCodec = new JacksonJsonCodec(prettyMapper);
        assertFalse(prettyCodec.usesDefaultFormatting());
        assertTrue(codec.usesDefaultFormatting());

        Map<String, Object> payload = JsonMaps.of("a", 1, "b", "two");
        String pretty = prettyCodec.toJson(payload);
        assertTrue(pretty.contains("\n"), "Expected indented JSON output: " + pretty);
        assertEquals(payload, prettyCodec.parseObject(pretty));
    }

    /** Verifies virtual-thread serialization avoids shared ThreadLocal corruption. */
    @Test
    void serializesSafelyOnVirtualThreads() throws Exception {
        Map<String, Object> payload = JsonMaps.of("thread", "virtual", "value", 42);
        String expected = codec.toJson(payload);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            threads.add(Thread.startVirtualThread(() -> {
                try {
                    for (int j = 0; j < 20; j++) {
                        assertEquals(expected, codec.toJson(payload));
                    }
                } catch (Throwable error) {
                    failure.compareAndSet(null, error);
                }
            }));
        }
        for (Thread thread : threads) {
            thread.join();
        }
        assertNull(failure.get());
    }

    /** Verifies boundary accessors and that caller mutations cannot alter built values. */
    @Test
    void enforcesDefensiveCopiesAndAccessorBoundaries() {
        LinkedHashMap<String, Object> fields = new LinkedHashMap<>();
        fields.put("name", "before");
        Map<String, Object> object = JsonMaps.copyObject(fields);
        fields.put("name", "after");
        fields.put("later", null);

        List<Object> values = new ArrayList<>();
        values.add(1);
        List<Object> array = JsonMaps.copyList(values);
        values.clear();

        assertEquals("before", JsonMaps.getString(object, "name"));
        assertFalse(object.containsKey("later"));
        assertEquals(1, array.size());
        assertEquals(1L, array.get(0));
        assertNull(JsonMaps.getString(object, "missing"));
        assertTrue(object.containsKey("name"));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class, () -> JsonMaps.getInt(object, "name")).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class,
                () -> JsonMaps.getInt(JsonMaps.of("n", 1.5), "n"))
                .errorCode());
    }

    /** Verifies canonicalValue normalizes all numeric forms into immutable canonical JDK graphs. */
    @Test
    @SuppressWarnings("unchecked")
    void canonicalizesAllJsonCompatibleTypes() {
        assertNull(JsonMaps.canonicalValue(null));
        assertEquals(Boolean.TRUE, JsonMaps.canonicalValue(Boolean.TRUE));
        assertEquals("text", JsonMaps.canonicalValue("text"));
        assertEquals(new BigDecimal("42"), JsonMaps.canonicalNumber(new BigDecimal("42.00")));
        assertEquals(BigDecimal.ZERO, JsonMaps.canonicalNumber(new BigDecimal("-0.00")));
        assertEquals(new BigDecimal("100"), JsonMaps.canonicalNumber(new BigDecimal("1E+2")));

        List<Object> rawList = new ArrayList<>();
        rawList.add(42L);
        rawList.add(null);
        rawList.add(Boolean.FALSE);
        Map<String, Object> rawObject = new LinkedHashMap<>();
        rawObject.put("n", new BigDecimal("1.50"));
        rawObject.put("empty", null);
        rawObject.put("arr", rawList);

        Map<String, Object> canonical = JsonMaps.canonicalObject(rawObject);
        assertEquals(List.of("n", "empty", "arr"), List.copyOf(canonical.keySet()));
        assertEquals(new BigDecimal("1.5"), canonical.get("n"));
        assertTrue(canonical.containsKey("empty"));
        assertNull(canonical.get("empty"));
        List<Object> javaList = (List<Object>) canonical.get("arr");
        assertEquals(new BigDecimal("42"), javaList.get(0));
        assertNull(javaList.get(1));
        assertEquals(Boolean.FALSE, javaList.get(2));
        assertThrows(UnsupportedOperationException.class, () -> canonical.put("x", "y"));
        assertThrows(UnsupportedOperationException.class, () -> javaList.add("x"));
        assertEquals("{\"arr\":[42,null,false],\"empty\":null,\"n\":1.5}", JsonMaps.canonical(canonical));
    }

    /** Verifies non-JSON rejection, integral normalization, canonical equality, non-finite guards, and large strings. */
    @Test
    void enforcesHardenedPureJdkJsonBoundaries() {
        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class, () -> JsonMaps.copyValue(new int[] {1, 2})).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class, () -> JsonMaps.copyValue(new Object())).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class, () -> JsonMaps.canonicalValue(new Object())).errorCode());

        assertEquals(10L, JsonMaps.copyValue(BigDecimal.TEN));
        assertEquals(10L, JsonMaps.copyValue(BigInteger.TEN));
        assertTrue(JsonMaps.copyValue(new BigDecimal("10.0")) instanceof BigDecimal);
        assertTrue(JsonMaps.equalsCanonical(
                JsonMaps.of("amount", 10),
                JsonMaps.of("amount", new BigDecimal("10.00"))));
        assertFalse(JsonMaps.equalsCanonical(
                JsonMaps.of("amount", 10),
                JsonMaps.of("amount", 11)));

        Map<Object, Object> nonStringKey = new LinkedHashMap<>();
        nonStringKey.put(1, "one");
        nonStringKey.put("2", 2);
        assertEquals("{\"1\":\"one\",\"2\":2}", JsonMaps.canonical(nonStringKey));

        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class, () -> codec.toJson(Map.of("x", Double.NaN))).errorCode());
        assertEquals(JaErrorCode.INVALID_ARGUMENT, assertThrows(
                JaException.class, () -> codec.toJson(Map.of("x", Float.POSITIVE_INFINITY))).errorCode());

        String largePayload = "a".repeat(21_000_000);
        Map<String, Object> parsedLarge = codec.parseObject("{\"data\":\"" + largePayload + "\"}");
        assertEquals(21_000_000, JsonMaps.getString(parsedLarge, "data").length());

        assertEquals(JaErrorCode.PROTOCOL_ERROR, assertThrows(
                JaException.class, () -> codec.parse("{\"a\":1}{\"b\":2}")).errorCode());
        assertEquals(JaErrorCode.PROTOCOL_ERROR, assertThrows(
                JaException.class, () -> codec.parseObject("{\"a\":1} trailing")).errorCode());
    }

    /** DTO fixture for generic codec verification. */
    public record TestDto(String name, int value) {
    }
}
