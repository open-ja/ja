/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ToolChoice;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Verifies strict provider schema subset rules and coordinator strategy selection/fallback behavior.
 *
 * @author kongweiguang
 */
class StructuredOutputSchemaSubsetTest {
    private final ProviderSchemaSubsetValidator subsetValidator =
            new ProviderSchemaSubsetValidator();
    private final StructuredOutputCoordinator coordinator = new StructuredOutputCoordinator();

    /** Verifies closed nested objects, arrays, enums, and local refs are accepted. */
    @Test
    void acceptsClosedNestedObjectsArraysEnumsAndLocalRefs() {
        Map<String, Object> itemDefinition = closedWithRequired(
                JsonMaps.of("name", stringType()),
                List.of("name"));
        Map<String, Object> schema = JsonMaps.builder()
                .put("$schema", "https://json-schema.org/draft/2020-12/schema")
                .put("type", "object")
                .put("$defs", JsonMaps.of("item", itemDefinition))
                .put("properties", JsonMaps.builder()
                        .put("child", closedWithRequired(
                                JsonMaps.of("flag", JsonMaps.of("type", "boolean")),
                                List.of("flag")))
                        .put("items", JsonMaps.builder()
                                .put("type", "array")
                                .put("items", JsonMaps.of("$ref", "#/$defs/item"))
                                .build())
                        .put("status", JsonMaps.builder()
                                .put("type", "string")
                                .put("enum", List.of("open", "closed"))
                                .build())
                        .put("direct", JsonMaps.of("$ref", "#/$defs/item"))
                        .put("nullable", JsonMaps.of("type", List.of("string", "null")))
                        .build())
                .put("required", List.of("child", "items", "status", "direct", "nullable"))
                .put("additionalProperties", false)
                .build();

        List<String> violations = subsetValidator.validate(schema);

        assertTrue(violations.isEmpty(), () -> "unexpected violations: " + violations);
        assertTrue(subsetValidator.isCompatible(schema));
    }

    /** Verifies closed object requirements apply to root and nested objects. */
    @Test
    void rejectsRootAndNestedClosedObjectViolations() {
        Map<String, Object> missingAdditional = JsonMaps.builder()
                .put("type", "object")
                .put("properties", JsonMaps.of("title", stringType()))
                .build();
        assertTrue(subsetValidator.validate(missingAdditional).stream()
                .anyMatch(message -> message.contains("$.additionalProperties")));

        Map<String, Object> openRoot = JsonMaps.builder()
                .put("type", "object")
                .put("properties", JsonMaps.of("title", stringType()))
                .put("additionalProperties", true)
                .build();
        assertFalse(subsetValidator.validate(openRoot).isEmpty());

        Map<String, Object> nonObjectRoot = JsonMaps.builder()
                .put("type", "string")
                .put("properties", JsonMaps.of("title", stringType()))
                .build();
        assertTrue(subsetValidator.validate(nonObjectRoot).stream()
                .anyMatch(message -> message.contains("root schema type must be object")));

        Map<String, Object> missingProperties = JsonMaps.of(
                "type", "object",
                "additionalProperties", false);
        assertTrue(subsetValidator.validate(missingProperties).stream()
                .anyMatch(message -> message.contains("$.properties: root schema must define properties")));

        Map<String, Object> nestedOpen = closed(JsonMaps.of("child", JsonMaps.of("type", "object")));
        List<String> nestedViolations = subsetValidator.validate(nestedOpen);
        assertTrue(nestedViolations.stream()
                .anyMatch(message -> message.contains("$.properties.child.additionalProperties")));
        assertTrue(nestedViolations.stream()
                .anyMatch(message -> message.contains("$.properties.child.properties")));

        Map<String, Object> mapLikeChild = closed(JsonMaps.of(
                "child", JsonMaps.builder()
                        .put("type", "object")
                        .put("properties", Map.of())
                        .put("additionalProperties", stringType())
                        .build()));
        assertTrue(subsetValidator.validate(mapLikeChild).stream()
                .anyMatch(message -> message.contains("$.properties.child.additionalProperties")));
    }

    /** Verifies unsupported draft keywords that strict providers reject are reported by name. */
    @Test
    void rejectsUnsupportedStrictKeywords() {
        List<String> keywords = List.of(
                "patternProperties",
                "unevaluatedProperties",
                "dependentSchemas",
                "propertyNames",
                "if",
                "not",
                "discriminator",
                "prefixItems");
        for (String keyword : keywords) {
            JsonMaps.Builder builder = JsonMaps.builder();
            closed(JsonMaps.of("title", stringType()))
                    .forEach(builder::put);
            builder.put(keyword, Map.of());
            List<String> violations = subsetValidator.validate(builder.build());
            assertTrue(
                    violations.stream().anyMatch(message -> message.contains("." + keyword)),
                    "expected " + keyword + " violation, got " + violations);
        }
    }

    /** Verifies array items, required declarations, enum values, and type names are checked. */
    @Test
    void validatesArraysRequiredEnumsAndTypes() {
        Map<String, Object> missingItems = closed(JsonMaps.of("list", JsonMaps.of("type", "array")));
        assertTrue(subsetValidator.validate(missingItems).stream()
                .anyMatch(message -> message.contains("$.properties.list.items")));

        Map<String, Object> tupleItems = closed(JsonMaps.of(
                "list", JsonMaps.of("type", "array", "items", List.of(stringType()))));
        assertTrue(subsetValidator.validate(tupleItems).stream()
                .anyMatch(message -> message.contains("items must be a single schema object")));

        Map<String, Object> badRequired = closedWithRequired(
                JsonMaps.of("title", stringType()), "title");
        assertTrue(subsetValidator.validate(badRequired).stream()
                .anyMatch(message -> message.contains(".required: must be an array")));

        Map<String, Object> duplicateRequired = closedWithRequired(
                JsonMaps.of("title", stringType()), List.of("title", "title", "missing"));
        List<String> requiredViolations = subsetValidator.validate(duplicateRequired);
        assertTrue(requiredViolations.stream()
                .anyMatch(message -> message.contains("duplicate property name 'title'")));
        assertTrue(requiredViolations.stream()
                .anyMatch(message -> message.contains("required property 'missing'")));

        Map<String, Object> emptyEnum = closed(JsonMaps.of(
                "status", JsonMaps.of("type", "string", "enum", List.of())));
        assertTrue(subsetValidator.validate(emptyEnum).stream()
                .anyMatch(message -> message.contains(".enum: enum must be a non-empty array")));

        Map<String, Object> complexEnum = closed(JsonMaps.of(
                "status", JsonMaps.of("type", "string", "enum", List.of(Map.of()))));
        assertTrue(subsetValidator.validate(complexEnum).stream()
                .anyMatch(message -> message.contains("enum entries must be primitive values")));

        Map<String, Object> unknownType = closed(JsonMaps.of("date", JsonMaps.of("type", "date")));
        assertTrue(subsetValidator.validate(unknownType).stream()
                .anyMatch(message -> message.contains("unsupported JSON Schema type 'date'")));
    }

    /** Verifies external refs and missing local targets are incompatibilities while local refs pass. */
    @Test
    void rejectsExternalRefsAndMissingLocalTargets() {
        Map<String, Object> externalRef = closed(
                JsonMaps.of("item", JsonMaps.of("$ref", "https://evil.example/schema.json")));
        assertTrue(subsetValidator.validate(externalRef).stream()
                .anyMatch(message -> message.contains("external or non-local $ref")));

        Map<String, Object> relativeRef = closed(
                JsonMaps.of("item", JsonMaps.of("$ref", "other.json#/$defs/item")));
        assertTrue(subsetValidator.validate(relativeRef).stream()
                .anyMatch(message -> message.contains("external or non-local $ref")));

        Map<String, Object> missingTarget = closed(
                JsonMaps.of("item", JsonMaps.of("$ref", "#/$defs/missing")));
        assertTrue(subsetValidator.validate(missingTarget).stream()
                .anyMatch(message -> message.contains("local $ref target was not found")));

        Map<String, Object> nonStringRef = closed(
                JsonMaps.of("item", JsonMaps.of("$ref", 42)));
        assertTrue(subsetValidator.validate(nonStringRef).stream()
                .anyMatch(message -> message.contains("$ref must be a string")));

        Map<String, Object> localRef = JsonMaps.builder()
                .put("type", "object")
                .put("$defs", JsonMaps.of("item", JsonMaps.of("type", "string")))
                .put("properties", JsonMaps.of("item", JsonMaps.of("$ref", "#/$defs/item")))
                .put("required", List.of("item"))
                .put("additionalProperties", false)
                .build();
        assertTrue(subsetValidator.validate(localRef).isEmpty());
    }

    /** Optional record fields fail strict required-completeness so AUTO selects TOOL_FALLBACK. */
    @Test
    void optionalRecordPropertyFallsBackInAutoAndRejectsExplicitNative() {
        OutputContract<IncidentReport> contract =
                OutputContracts.forRecord("incident", IncidentReport.class);
        List<String> violations = subsetValidator.validate(contract);
        assertFalse(violations.isEmpty());
        assertTrue(violations.stream().anyMatch(
                message -> message.contains(".required:") && message.contains("note")));

        ModelCapabilities nativeAndTools = ModelCapabilities.openAiOfficialDefaults();
        assertEquals(
                OutputStrategyMode.TOOL_FALLBACK,
                coordinator.selectStrategy(contract, nativeAndTools, false).mode());

        JaException rejected = assertThrows(
                JaException.class,
                () -> coordinator.selectStrategy(
                        contract.withStrategy(OutputStrategyMode.NATIVE_JSON_SCHEMA),
                        nativeAndTools,
                        false));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, rejected.errorCode());
        assertTrue(rejected.getMessage().contains("note"));
    }

    /** Verifies generated strict contracts pass while map contracts fall back and explicit modes fail fast. */
    @Test
    void generatedContractsRespectSubsetAndCoordinatorSelection() {
        OutputContract<StructuredReport> generated =
                OutputContracts.forRecord("structured", StructuredReport.class);
        OutputContract<MapReport> mapContract =
                OutputContracts.forRecord("map-report", MapReport.class);

        assertTrue(subsetValidator.validate(generated).isEmpty());
        List<String> mapViolations = subsetValidator.validate(mapContract);
        assertFalse(mapViolations.isEmpty());
        assertTrue(mapViolations.stream().anyMatch(message -> message.contains("additionalProperties")));

        ModelCapabilities nativeAndTools = ModelCapabilities.openAiOfficialDefaults();
        ModelCapabilities toolsOnly = ModelCapabilities.builderDefaults();
        ModelCapabilities textOnly = ModelCapabilities.textOnly();
        ModelCapabilities nativeNoTools = new ModelCapabilities(
                false,
                true,
                true,
                false,
                Set.of(MediaModality.TEXT),
                Set.of(),
                AttachmentLimits.none());
        ModelCapabilities nativeWithoutToolCoexistence = new ModelCapabilities(
                true,
                true,
                false,
                true,
                Set.of(MediaModality.TEXT),
                Set.of(),
                AttachmentLimits.none());

        assertEquals(
                OutputStrategyMode.NATIVE_JSON_SCHEMA,
                coordinator.selectStrategy(generated, nativeAndTools, false).mode());
        assertEquals(
                OutputStrategyMode.NATIVE_JSON_SCHEMA,
                coordinator.select(generated, nativeAndTools, false).mode());
        assertEquals(
                OutputStrategyMode.TOOL_FALLBACK,
                coordinator.selectStrategy(mapContract, nativeAndTools, false).mode());
        assertEquals(
                OutputStrategyMode.TOOL_FALLBACK,
                coordinator.selectStrategy(generated, toolsOnly, false).mode());

        OutputContract<StructuredReport> explicitNative =
                generated.withStrategy(OutputStrategyMode.NATIVE_JSON_SCHEMA);
        JaException subsetError = assertThrows(
                JaException.class,
                () -> coordinator.selectStrategy(
                        mapContract.withStrategy(OutputStrategyMode.NATIVE_JSON_SCHEMA),
                        nativeAndTools,
                        false));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, subsetError.errorCode());
        assertTrue(subsetError.getMessage().contains("strict native JSON Schema subset"));

        JaException unsupportedNative = assertThrows(
                JaException.class,
                () -> coordinator.selectStrategy(explicitNative, toolsOnly, false));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, unsupportedNative.errorCode());
        assertTrue(unsupportedNative.getMessage().contains("Native JSON Schema"));

        JaException businessToolsConflict = assertThrows(
                JaException.class,
                () -> coordinator.selectStrategy(
                        explicitNative, nativeWithoutToolCoexistence, true));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, businessToolsConflict.errorCode());
        assertTrue(businessToolsConflict.getMessage().contains("business tools"));

        JaException toolUnsupported = assertThrows(
                JaException.class,
                () -> coordinator.selectStrategy(
                        generated.withStrategy(OutputStrategyMode.TOOL_FALLBACK), textOnly, false));
        assertEquals(JaErrorCode.INVALID_ARGUMENT, toolUnsupported.errorCode());
        assertTrue(toolUnsupported.getMessage().contains("tool calling"));

        JaException noStrategy = assertThrows(
                JaException.class,
                () -> coordinator.selectStrategy(mapContract, nativeNoTools, false));
        assertEquals(JaErrorCode.CLIENT_ERROR, noStrategy.errorCode());
    }

    /** Verifies coordinator prepare routes native and fallback requests through the selected strategy. */
    @Test
    void coordinatorPrepareAppliesSelectedStrategy() {
        OutputContract<StructuredReport> generated =
                OutputContracts.forRecord("structured.report", StructuredReport.class);
        OutputContract<MapReport> mapContract =
                OutputContracts.forRecord("map.report", MapReport.class);
        ToolDefinition search = new ToolDefinition("search", "Search", closed(JsonMaps.of("query", stringType())));
        CompletionRequest request = CompletionRequest.builder()
                .model(ModelRef.mock("mock-model"))
                .addMessage(UserMessage.text("find report"))
                .tools(List.of(search))
                .build();
        ModelCapabilities nativeAndTools = ModelCapabilities.openAiOfficialDefaults();

        CompletionRequest nativePrepared = coordinator.prepare(
                request, generated, new OutputAttempt(0, false, List.of()), nativeAndTools);
        assertEquals("structured_report", nativePrepared.responseFormat().name());
        assertEquals(1, nativePrepared.tools().size());
        assertFalse(ToolFallbackStrategy.isSyntheticTool(
                nativePrepared.tools().getFirst().name()));

        CompletionRequest fallbackPrepared = coordinator.prepare(
                request, mapContract, new OutputAttempt(0, false, List.of()), nativeAndTools);
        assertNull(fallbackPrepared.responseFormat());
        assertEquals(2, fallbackPrepared.tools().size());
        ToolDefinition synthetic = fallbackPrepared.tools().get(1);
        assertEquals(ToolFallbackStrategy.STRUCTURED_OUTPUT_TOOL, synthetic.name());
        assertInstanceOf(ToolChoice.Auto.class, fallbackPrepared.toolChoice());
        assertEquals(1, request.tools().size());
    }

    /** Builds a closed object schema around the supplied properties. */
    private static Map<String, Object> closed(Map<String, Object> properties) {
        return JsonMaps.builder()
                .put("type", "object")
                .put("properties", properties)
                .put("additionalProperties", false)
                .build();
    }

    /** Builds a closed object schema with an explicit required value fixture. */
    private static Map<String, Object> closedWithRequired(Map<String, Object> properties, Object required) {
        return JsonMaps.builder()
                .put("type", "object")
                .put("properties", properties)
                .put("required", required)
                .put("additionalProperties", false)
                .build();
    }

    /** Returns a minimal string type schema. */
    private static Map<String, Object> stringType() {
        return JsonMaps.of("type", "string");
    }

    /** Priority enum used to exercise inline generated enums. */
    enum Priority {
        LOW,
        HIGH
    }

    /** Nested line record used by generated strict schema tests. */
    record Line(String sku, int quantity) {
    }

    /** Record whose generated schema should satisfy the strict native subset. */
    record StructuredReport(String title, List<Line> lines, Priority priority) {
    }

    /** Record containing a map whose open additional-properties schema must fall back. */
    record MapReport(Map<String, String> attributes) {
    }

    /** Record containing an optional property incompatible with strict all-required schemas. */
    record IncidentReport(String title, Optional<String> note) {
    }
}
