/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.kongweiguang.ja.agent.tool.JaParam;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Verifies structured-output schema generation and backward-compatible tool schema generation.
 *
 * @author kongweiguang
 */
class RecordOutputSchemaTest {
    private final JavaTypeSchemaGenerator generator = new JavaTypeSchemaGenerator();

    /** Verifies nested records, enums, collections, maps, Optional, dates, and numbers. */
    @Test
    void generatesStrictSchemaForNestedRecordsAndSupportedTypes() {
        Map<String, Object> schema = generator.generateForStructuredOutput(Report.class);

        assertEquals("https://json-schema.org/draft/2020-12/schema", JsonMaps.getString(schema, "$schema"));
        assertEquals("object", JsonMaps.getString(schema, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(schema, "additionalProperties"));
        assertEquals(List.of(
                "title",
                "priority",
                "address",
                "lines",
                "tags",
                "total",
                "revision",
                "createdAt",
                "dueDate",
                "updatedAt",
                "offsetAt",
                "zonedAt",
                "counts"), requiredNames(schema));
        assertFalse(requiredNames(schema).contains("note"));

        Map<String, Object> properties = JsonMaps.getObject(schema, "properties");
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(properties, "title"), "type"));

        Map<String, Object> priority = JsonMaps.getObject(properties, "priority");
        assertEquals("string", JsonMaps.getString(priority, "type"));
        assertEquals(
                List.of("LOW", "MEDIUM", "HIGH"),
                stringValues(JsonMaps.getList(priority, "enum")));

        Map<String, Object> address = JsonMaps.getObject(properties, "address");
        assertEquals("object", JsonMaps.getString(address, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(address, "additionalProperties"));
        assertTrue(JsonMaps.getObject(address, "properties").containsKey("postal_code"));
        assertFalse(JsonMaps.getObject(address, "properties").containsKey("postalCode"));
        assertEquals(List.of("city", "postal_code"), requiredNames(address));

        Map<String, Object> lines = JsonMaps.getObject(properties, "lines");
        assertEquals("array", JsonMaps.getString(lines, "type"));
        Map<String, Object> lineItem = JsonMaps.getObject(lines, "items");
        assertEquals("object", JsonMaps.getString(lineItem, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(lineItem, "additionalProperties"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(JsonMaps.getObject(lineItem, "properties"), "sku"), "type"));
        assertEquals("integer", JsonMaps.getString(JsonMaps.getObject(JsonMaps.getObject(lineItem, "properties"), "quantity"), "type"));
        assertEquals("number", JsonMaps.getString(JsonMaps.getObject(JsonMaps.getObject(lineItem, "properties"), "unitPrice"), "type"));
        assertEquals(List.of("sku", "quantity", "unitPrice"), requiredNames(lineItem));

        Map<String, Object> tags = JsonMaps.getObject(properties, "tags");
        assertEquals("array", JsonMaps.getString(tags, "type"));
        assertEquals(
                List.of("LOW", "MEDIUM", "HIGH"),
                stringValues(JsonMaps.getList(JsonMaps.getObject(tags, "items"), "enum")));

        assertEquals(List.of("string", "null"), stringValues(JsonMaps.getList(JsonMaps.getObject(properties, "note"), "type")));
        assertEquals("number", JsonMaps.getString(JsonMaps.getObject(properties, "total"), "type"));
        assertEquals("integer", JsonMaps.getString(JsonMaps.getObject(properties, "revision"), "type"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(properties, "createdAt"), "type"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(properties, "dueDate"), "type"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(properties, "updatedAt"), "type"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(properties, "offsetAt"), "type"));
        assertEquals("string", JsonMaps.getString(JsonMaps.getObject(properties, "zonedAt"), "type"));

        Map<String, Object> counts = JsonMaps.getObject(properties, "counts");
        assertEquals("object", JsonMaps.getString(counts, "type"));
        assertEquals("integer", JsonMaps.getString(JsonMaps.getObject(counts, "additionalProperties"), "type"));
    }

    /** Verifies Optional components stay optional unless explicitly required by @JaParam. */
    @Test
    void optionalComponentsAreNotRequiredWithoutExplicitAnnotation() {
        Map<String, Object> schema = generator.generateForStructuredOutput(OptionalRecord.class);
        assertEquals(List.of("name"), requiredNames(schema));
        assertEquals(
                List.of("string", "null"),
                stringValues(JsonMaps.getList(JsonMaps.getObject(JsonMaps.getObject(schema, "properties"), "note"), "type")));

        Map<String, Object> explicit = generator.generateForStructuredOutput(ExplicitOptionalRecord.class);
        assertEquals(List.of("note"), requiredNames(explicit));
    }

    /** Verifies @JsonProperty renames record components and POJO fields in properties and required. */
    @Test
    void respectsJsonPropertyNamesOnRecordsAndPojoFields() {
        Map<String, Object> recordSchema = generator.generateForStructuredOutput(Address.class);
        assertTrue(JsonMaps.getObject(recordSchema, "properties").containsKey("postal_code"));
        assertFalse(JsonMaps.getObject(recordSchema, "properties").containsKey("postalCode"));
        assertEquals(List.of("city", "postal_code"), requiredNames(recordSchema));

        Map<String, Object> pojoSchema = generator.generateForStructuredOutput(CustomerPojo.class);
        Map<String, Object> properties = JsonMaps.getObject(pojoSchema, "properties");
        assertTrue(properties.containsKey("full_name"));
        assertTrue(properties.containsKey("age"));
        assertTrue(properties.containsKey("home_address"));
        assertFalse(properties.containsKey("fullName"));
        assertFalse(properties.containsKey("address"));
        assertEquals(List.of("full_name", "age", "home_address"), requiredNames(pojoSchema));

        Map<String, Object> nestedAddress = JsonMaps.getObject(properties, "home_address");
        assertEquals("object", JsonMaps.getString(nestedAddress, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(nestedAddress, "additionalProperties"));
        assertEquals(List.of("city", "postal_code"), requiredNames(nestedAddress));

        Map<String, Object> emptyPojo = generator.generateForStructuredOutput(EmptyPojo.class);
        assertEquals("object", JsonMaps.getString(emptyPojo, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(emptyPojo, "additionalProperties"));
        assertTrue(JsonMaps.getObject(emptyPojo, "properties").isEmpty());
    }

    /** Verifies map values use nested schemas and collections of nested records remain closed. */
    @Test
    void mapsAndCollectionsNestClosedObjectSchemas() {
        Map<String, Object> schema = generator.generateForStructuredOutput(MapHolder.class);
        Map<String, Object> byKey = JsonMaps.getObject(JsonMaps.getObject(schema, "properties"), "byKey");
        assertEquals("object", JsonMaps.getString(byKey, "type"));
        Map<String, Object> address = JsonMaps.getObject(byKey, "additionalProperties");
        assertEquals("object", JsonMaps.getString(address, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(address, "additionalProperties"));
        assertEquals(List.of("city", "postal_code"), requiredNames(address));
    }

    /** Verifies cyclic record graphs fail deterministically rather than overflowing the stack. */
    @Test
    void rejectsCyclicRecordTypes() {
        for (Class<?> cyclic : List.of(
                CyclicRecord.class,
                CyclicListRecord.class,
                OptionalCycleRecord.class,
                MutualA.class)) {
            JaException error = assertThrows(
                    JaException.class,
                    () -> generator.generateForStructuredOutput(cyclic));
            assertEquals(JaErrorCode.INVALID_ARGUMENT, error.errorCode());
            assertTrue(error.getMessage().contains("Cyclic schema type is not supported"));
        }
    }

    /** Verifies cyclic POJO graphs are also rejected without StackOverflowError. */
    @Test
    void rejectsCyclicPojoTypes() {
        for (Class<?> cyclic : List.of(CyclicPojo.class, MutualPojoA.class)) {
            JaException error = assertThrows(
                    JaException.class,
                    () -> generator.generateForStructuredOutput(cyclic));
            assertEquals(JaErrorCode.INVALID_ARGUMENT, error.errorCode());
            assertTrue(error.getMessage().contains("Cyclic schema type is not supported"));
        }
    }

    /** Verifies structured-output generation rejects non-object roots. */
    @Test
    void rejectsNonObjectStructuredRoots() {
        for (Class<?> nonObject : List.of(String.class, int.class, List.class)) {
            JaException error = assertThrows(
                    JaException.class,
                    () -> generator.generateForStructuredOutput(nonObject));
            assertEquals(JaErrorCode.INVALID_ARGUMENT, error.errorCode());
            assertTrue(error.getMessage().contains("must be an object"));
        }
        assertThrows(JaException.class, () -> generator.generateForStructuredOutput(null));
    }

    /** Verifies existing tool method generation keeps runtime injection, descriptions, and required flags. */
    @Test
    void keepsExistingGenerateForMethodBehavior() throws Exception {
        Method method = ToolBean.class.getMethod(
                "sum",
                SumRequest.class,
                ToolCallContext.class,
                CancellationToken.class,
                ToolUpdateSink.class);
        Map<String, Object> schema = generator.generateForMethod(method);

        assertEquals("https://json-schema.org/draft/2020-12/schema", JsonMaps.getString(schema, "$schema"));
        assertEquals("object", JsonMaps.getString(schema, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(schema, "additionalProperties"));
        assertEquals(List.of("request"), requiredNames(schema));
        assertEquals(1, JsonMaps.getObject(schema, "properties").size());

        Map<String, Object> request = JsonMaps.getObject(JsonMaps.getObject(schema, "properties"), "request");
        assertEquals("object", JsonMaps.getString(request, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(request, "additionalProperties"));
        assertEquals(List.of("left", "right"), requiredNames(request));
        Map<String, Object> reqProps = JsonMaps.getObject(request, "properties");
        assertEquals("integer", JsonMaps.getString(JsonMaps.getObject(reqProps, "left"), "type"));
        assertEquals(
                "Left operand",
                JsonMaps.getString(JsonMaps.getObject(reqProps, "left"), "description"));
        assertEquals(
                "Right operand",
                JsonMaps.getString(JsonMaps.getObject(reqProps, "right"), "description"));
        assertEquals(
                "Optional note",
                JsonMaps.getString(JsonMaps.getObject(reqProps, "note"), "description"));
        assertEquals("Sum request", JsonMaps.getString(request, "description"));

        Map<String, Object> generatedType = generator.generateForType(SumRequest.class);
        assertEquals("object", JsonMaps.getString(generatedType, "type"));
        assertEquals(Boolean.FALSE, JsonMaps.getBoolean(generatedType, "additionalProperties"));
        assertEquals(List.of("left", "right"), requiredNames(generatedType));
        assertTrue(JsonMaps.getObject(generatedType, "properties").containsKey("note"));
        assertTrue(generator.isRuntimeInjected(ToolCallContext.class));
        assertTrue(generator.isRuntimeInjected(CancellationToken.class));
        assertTrue(generator.isRuntimeInjected(ToolUpdateSink.class));
        assertFalse(generator.isRuntimeInjected(SumRequest.class));
    }

    /** Extracts required names from an object schema, or an empty list when absent. */
    private static List<String> requiredNames(Map<String, Object> schema) {
        List<Object> required = JsonMaps.getList(schema, "required");
        return required == null ? List.of() : stringValues(required);
    }

    /** Converts a JSON string array into Java strings for assertions. */
    private static List<String> stringValues(List<Object> array) {
        return array.stream()
                .map(String.class::cast)
                .toList();
    }

    /** Priority enum used to verify enum value generation. */
    enum Priority {
        LOW,
        MEDIUM,
        HIGH
    }

    /** Nested address record with a Jackson-renamed component. */
    record Address(String city, @JsonProperty("postal_code") String postalCode) {
    }

    /** Nested record used inside collections. */
    record OrderLine(String sku, int quantity, BigDecimal unitPrice) {
    }

    /** Record exercising every supported structured-output type family. */
    record Report(
            String title,
            Priority priority,
            Address address,
            List<OrderLine> lines,
            Set<Priority> tags,
            Optional<String> note,
            BigDecimal total,
            BigInteger revision,
            Instant createdAt,
            LocalDate dueDate,
            LocalDateTime updatedAt,
            OffsetDateTime offsetAt,
            ZonedDateTime zonedAt,
            Map<String, Integer> counts) {
    }

    /** Record with an optional component that has no @JaParam annotation. */
    record OptionalRecord(String name, Optional<String> note) {
    }

    /** Record with an explicitly required Optional component. */
    record ExplicitOptionalRecord(@JaParam(required = true) Optional<String> note) {
    }

    /** POJO with private fields and Jackson property renames. */
    static final class CustomerPojo {
        @JsonProperty("full_name")
        private String fullName;
        private int age;
        @JsonProperty("home_address")
        private Address address;
    }

    /** POJO with no fields closes to an empty object schema. */
    static final class EmptyPojo {
    }

    /** Record holding a map of nested records. */
    record MapHolder(Map<String, Address> byKey) {
    }

    /** Directly self-referential record. */
    record CyclicRecord(CyclicRecord next) {
    }

    /** Record cycling through a generic collection. */
    record CyclicListRecord(List<CyclicListRecord> children) {
    }

    /** Record cycling through an Optional container. */
    record OptionalCycleRecord(Optional<OptionalCycleRecord> next) {
    }

    /** First half of a mutual record cycle. */
    record MutualA(MutualB b) {
    }

    /** Second half of a mutual record cycle. */
    record MutualB(MutualA a) {
    }

    /** Directly self-referential POJO. */
    static final class CyclicPojo {
        private CyclicPojo next;
    }

    /** First half of a mutual POJO cycle. */
    static final class MutualPojoA {
        private MutualPojoB b;
    }

    /** Second half of a mutual POJO cycle. */
    static final class MutualPojoB {
        private MutualPojoA a;
    }

    /** Record parameter fixture asserting backward compatibility of tool schema generation. */
    record SumRequest(
            @JaParam(description = "Left operand") int left,
            @JaParam(description = "Right operand") int right,
            @JaParam(description = "Optional note", required = false) String note) {
    }

    /** Bean whose method has runtime-injected parameters. */
    public static final class ToolBean {
        /** Test tool method with runtime-injected arguments that must be omitted from the schema. */
        public String sum(
                @JaParam(description = "Sum request") SumRequest request,
                ToolCallContext context,
                CancellationToken cancellation,
                ToolUpdateSink updates) {
            return Integer.toString(request.left() + request.right());
        }
    }
}
