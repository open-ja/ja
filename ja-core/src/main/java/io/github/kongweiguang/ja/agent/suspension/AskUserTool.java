/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.suspension;

import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;

/**
 * Built-in interactive user-input tool intercepted during preflight to emit an {@link InputRequest}
 * inside the unified {@code SuspensionBatch} instead of executing inside the tool worker pool.
 *
 * <p>Schema constraints enforce strict client-rendering bounds so arbitrary or deeply nested
 * schemas cannot exhaust backend validation or force unsafe dynamic UI controls.
 *
 * @author kongweiguang
 */
public final class AskUserTool implements AgentTool {
    /** Reserved built-in tool name recognized by preflight. */
    public static final String TOOL_NAME = "ask_user";
    /** Maximum JSON Schema nesting depth accepted for interactive input forms. */
    public static final int MAX_SCHEMA_DEPTH = 4;
    /** Maximum total declared field count across an interactive input schema. */
    public static final int MAX_FIELD_COUNT = 32;
    /** Maximum UTF-8 byte length of the serialized canonical input schema (16 KiB). */
    public static final int MAX_SCHEMA_BYTES = 16 * 1024;
    /** Maximum enum entries allowed on any single interactive form field. */
    public static final int MAX_ENUM_VALUES = 128;
    /** Whitelist of JSON Schema field types permitted in interactive user-input forms. */
    public static final Set<String> ALLOWED_TYPES =
            Set.of("string", "number", "integer", "boolean", "array");

    private static final int MAX_TITLE_LENGTH = 256;
    private static final int MAX_DESCRIPTION_LENGTH = 4_096;
    private static final ToolDefinition DEFINITION = buildDefinition();
    private static final ToolFlags FLAGS = ToolFlags.builder()
            .readOnly(true)
            .concurrencySafe(false)
            .evictable(true)
            .prunable(false)
            .requiresApproval(false)
            .returnDirect(false)
            .replayPolicy(ReplayPolicy.SAFE)
            .build();
    private static final AskUserTool INSTANCE = new AskUserTool();

    /** Creates the stateless built-in {@code ask_user} tool descriptor. */
    public AskUserTool() {
    }

    /** Returns the shared stateless {@code ask_user} tool instance. */
    public static AskUserTool instance() {
        return INSTANCE;
    }

    /** Returns the static model-facing schema for {@code ask_user}. */
    @Override
    public ToolDefinition definition() {
        return DEFINITION;
    }

    /** Marks {@code ask_user} as read-only, sequential, and replay-safe. */
    @Override
    public ToolFlags flags() {
        return FLAGS;
    }

    /**
     * Always fails defensively because preflight must intercept {@code ask_user} and suspend the
     * batch before tool execution is ever dispatched.
     */
    @Override
    public CompletionStage<ToolResult> execute(
            ToolCallContext context,
            Map<String, Object> arguments,
            CancellationToken cancellation,
            ToolUpdateSink updates) {
        throw new IllegalStateException(
                "ask_user must be intercepted during preflight and cannot execute directly");
    }

    /**
     * Parses and validates raw {@code ask_user} arguments into a typed {@link InputRequest}.
     *
     * @param arguments validated tool-call arguments containing {@code title}, optional
     *     {@code description}, and {@code schema}
     * @param validator JSON Schema validator port used to verify the embedded schema compiles
     * @return validated interactive input request ready for suspension persistence
     * @throws JaException when required fields are missing or the schema violates safety bounds
     */
    public static InputRequest parseRequest(Map<String, Object> arguments, JsonSchemaValidator validator) {
        Objects.requireNonNull(arguments, "arguments");
        Objects.requireNonNull(validator, "validator");
        Object titleValue = arguments.get("title");
        if (!(titleValue instanceof String titleString) || titleString.isBlank()) {
            throw JaException.invalidArgument("ask_user requires a non-blank string 'title'");
        }
        String description = "";
        Object descriptionValue = arguments.get("description");
        if (descriptionValue instanceof String descriptionString) {
            description = descriptionString;
        }
        Object schemaValue = arguments.get("schema");
        if (!(schemaValue instanceof Map<?, ?> rawSchema)) {
            throw JaException.invalidArgument("ask_user requires a JSON object 'schema'");
        }
        Map<String, Object> schemaObject = JsonMaps.copyObject(rawSchema);
        List<String> errors = validateInputSchema(schemaObject, validator);
        if (!errors.isEmpty()) {
            throw JaException.invalidArgument(
                    "Invalid ask_user input schema: " + String.join("; ", errors));
        }
        return new InputRequest(titleString, description, schemaObject);
    }

    /**
     * Validates an interactive form schema against byte-size, depth, field-count, local-ref, and
     * whitelisted field-type constraints, then checks compilation via {@link JsonSchemaValidator}.
     *
     * @param schema candidate {@link InputRequest#schema()} object
     * @param validator replaceable JSON Schema validation port
     * @return deterministic list of violation messages; empty means the schema is accepted
     */
    public static List<String> validateInputSchema(
            Map<String, Object> schema, JsonSchemaValidator validator) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(validator, "validator");
        List<String> errors = new ArrayList<>();
        String canonical = JsonMaps.canonical(schema);
        int byteSize = canonical.getBytes(StandardCharsets.UTF_8).length;
        if (byteSize > MAX_SCHEMA_BYTES) {
            errors.add("Input schema exceeds maximum size of " + MAX_SCHEMA_BYTES + " bytes");
            return List.copyOf(errors);
        }
        Object rootType = schema.get("type");
        if (!(rootType instanceof String rootTypeString)
                || !"object".equals(rootTypeString)) {
            errors.add("Input schema root 'type' must be 'object'");
        }
        int[] fieldCount = new int[1];
        rejectForbiddenSchemaKeywords(schema, "$", errors);
        validateSchemaNode(schema, "$", 1, true, fieldCount, errors);
        if (fieldCount[0] > MAX_FIELD_COUNT) {
            errors.add("Input schema exceeds maximum field count of " + MAX_FIELD_COUNT);
        }
        if (errors.isEmpty()) {
            try {
                // Trigger schema compilation through the configured validator port; validation errors
                // against an empty probe object are expected when required fields are declared.
                validator.validate(schema, Map.of());
            } catch (RuntimeException error) {
                errors.add("Input schema failed compilation (" + error.getClass().getSimpleName() + ")");
            }
        }
        return List.copyOf(errors);
    }

    /**
     * Validates submitted interactive form values against both schema safety bounds and the
     * configured {@link JsonSchemaValidator}.
     *
     * @param schema persisted {@link InputRequest#schema()} object
     * @param values user-submitted form payload
     * @param validator replaceable JSON Schema validation port
     * @return deterministic list of violation messages; empty means accepted
     */
    public static List<String> validateInputValues(
            Map<String, Object> schema, Map<String, Object> values, JsonSchemaValidator validator) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(values, "values");
        Objects.requireNonNull(validator, "validator");
        List<String> schemaErrors = validateInputSchema(schema, validator);
        if (!schemaErrors.isEmpty()) {
            return schemaErrors;
        }
        List<String> valueErrors = validator.validate(schema, values);
        if (valueErrors == null) {
            return List.of("Schema validator returned no validation result");
        }
        return List.copyOf(valueErrors);
    }

    /**
     * Walks the entire schema tree recursively (including combinators like {@code allOf},
     * {@code anyOf}, {@code oneOf}, {@code not}, {@code $defs}, {@code additionalProperties}) so
     * external {@code $ref}, {@code $dynamicRef}, {@code $recursiveRef}, {@code $id}, and
     * {@code $schema} keywords can never reach the validator.
     */
    private static void rejectForbiddenSchemaKeywords(Object node, String path, List<String> errors) {
        if (node instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() instanceof String key) {
                    if ("$ref".equals(key)
                            || "$dynamicRef".equals(key)
                            || "$recursiveRef".equals(key)
                            || "$id".equals(key)
                            || "$schema".equals(key)) {
                        errors.add("Forbidden schema keyword '" + key + "' at " + path);
                        continue;
                    }
                    rejectForbiddenSchemaKeywords(entry.getValue(), path + "." + key, errors);
                }
            }
        } else if (node instanceof Collection<?> collection) {
            int index = 0;
            for (Object item : collection) {
                rejectForbiddenSchemaKeywords(item, path + "[" + index++ + "]", errors);
            }
        }
    }

    /** Walks schema nodes recursively while enforcing depth, refs, enums, and whitelisted types. */
    private static void validateSchemaNode(
            Map<?, ?> node,
            String path,
            int depth,
            boolean rootNode,
            int[] fieldCount,
            List<String> errors) {
        if (depth > MAX_SCHEMA_DEPTH) {
            errors.add("Schema nesting depth exceeds maximum of " + MAX_SCHEMA_DEPTH + " at " + path);
            return;
        }
        if (node.containsKey("$ref")) {
            validateLocalRef(node.get("$ref"), path, errors);
        }
        if (!rootNode) {
            validateFieldType(node.containsKey("type"), node.get("type"), path, errors);
        }
        Object enumValue = node.get("enum");
        if (enumValue instanceof Collection<?> enumArray && enumArray.size() > MAX_ENUM_VALUES) {
            errors.add("Enum at " + path + " exceeds maximum of " + MAX_ENUM_VALUES + " entries");
        }
        if (node.containsKey("properties")) {
            Object propertiesValue = node.get("properties");
            if (!(propertiesValue instanceof Map<?, ?> properties)) {
                errors.add("'properties' at " + path + " must be a JSON object");
            } else {
                for (Map.Entry<?, ?> entry : properties.entrySet()) {
                    fieldCount[0]++;
                    String childPath = path + ".properties." + entry.getKey();
                    if (entry.getValue() instanceof Map<?, ?> childObject) {
                        validateSchemaNode(childObject, childPath, depth + 1, false, fieldCount, errors);
                    } else {
                        errors.add("Property schema at " + childPath + " must be a JSON object");
                    }
                }
            }
        }
        if (node.containsKey("items")) {
            Object itemsValue = node.get("items");
            String itemPath = path + ".items";
            if (itemsValue instanceof Map<?, ?> itemObject) {
                validateSchemaNode(itemObject, itemPath, depth + 1, false, fieldCount, errors);
            } else {
                errors.add("'items' at " + itemPath + " must be a JSON object");
            }
        }
    }

    /** Restricts non-root schema field types to the safe interactive-form whitelist. */
    private static void validateFieldType(
            boolean declaredKey, Object typeValue, String path, List<String> errors) {
        if (!declaredKey) {
            errors.add("Field schema at " + path + " must declare an allowed 'type'");
            return;
        }
        if (!(typeValue instanceof String declared)) {
            errors.add("Field 'type' at " + path + " must be a string");
            return;
        }
        if (!ALLOWED_TYPES.contains(declared)) {
            errors.add("Unsupported field type '" + declared + "' at " + path
                    + "; allowed types are " + ALLOWED_TYPES);
        }
    }

    /** Rejects external or non-pointer JSON references to prevent SSRF or unbounded resolution. */
    private static void validateLocalRef(Object refValue, String path, List<String> errors) {
        if (!(refValue instanceof String target)) {
            errors.add("'$ref' at " + path + " must be a string");
            return;
        }
        if (target.contains("://") || !target.startsWith("#/")) {
            errors.add("'$ref' at " + path + " must be a local JSON pointer (#/...)");
        }
    }

    /** Constructs the canonical model-facing tool definition for {@code ask_user}. */
    private static ToolDefinition buildDefinition() {
        Map<String, Object> parameters = JsonMaps.builder()
                .put("type", "object")
                .put("properties", JsonMaps.builder()
                        .put("title", JsonMaps.builder()
                                .put("type", "string")
                                .put("minLength", 1)
                                .put("maxLength", MAX_TITLE_LENGTH)
                                .build())
                        .put("description", JsonMaps.builder()
                                .put("type", "string")
                                .put("maxLength", MAX_DESCRIPTION_LENGTH)
                                .build())
                        .put("schema", JsonMaps.builder()
                                .put("type", "object")
                                .build())
                        .build())
                .put("required", List.of("title", "schema"))
                .put("additionalProperties", false)
                .build();
        return new ToolDefinition(
                TOOL_NAME,
                "Request structured interactive input from the user using a constrained JSON Schema.",
                parameters);
    }
}
