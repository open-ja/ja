/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.output;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Checks whether a contract schema stays inside the conservative strict native JSON Schema subset.
 *
 * <p>OpenAI and Anthropic strict structured output both require closed objects, and several draft
 * 2020-12 keywords are unsupported or interpreted inconsistently. Returning the incompatibilities
 * instead of throwing lets {@code AUTO} mode fall back to the synthetic-tool strategy while explicit
 * native contracts fail fast with a precise diagnostic.
 *
 * @author kongweiguang
 */
public final class ProviderSchemaSubsetValidator {
    private static final Set<String> UNSUPPORTED_KEYWORDS = Set.of(
            "patternProperties",
            "unevaluatedProperties",
            "unevaluatedItems",
            "dependentSchemas",
            "dependentRequired",
            "dependencies",
            "propertyNames",
            "if",
            "then",
            "else",
            "not",
            "$dynamicRef",
            "$dynamicAnchor",
            "$recursiveRef",
            "$recursiveAnchor",
            "prefixItems",
            "contains",
            "minContains",
            "maxContains",
            "contentEncoding",
            "contentMediaType",
            "contentSchema",
            "discriminator",
            "nullable",
            "additionalItems");
    private static final Set<String> ALLOWED_TYPES = Set.of(
            "object", "array", "string", "number", "integer", "boolean", "null");

    /** Creates a stateless validator. */
    public ProviderSchemaSubsetValidator() {
    }

    /**
     * Validates a structured-output contract schema against the strict native subset.
     *
     * @param contract contract whose schema is checked
     * @return incompatibility descriptions, empty when the schema is compatible
     */
    public List<String> validate(OutputContract<?> contract) {
        if (contract == null) {
            throw JaException.invalidArgument("contract is required");
        }
        return validate(contract.schema());
    }

    /**
     * Validates a schema object against the strict native subset.
     *
     * @param schema root object schema
     * @return deterministic list of incompatibility descriptions
     */
    public List<String> validate(Map<String, Object> schema) {
        if (schema == null) {
            throw JaException.invalidArgument("schema is required");
        }
        List<String> violations = new ArrayList<>();
        validateRoot(schema, violations);
        validateSchemaNode(schema, "$", schema, violations);
        return List.copyOf(violations);
    }

    /**
     * Returns whether the supplied schema has no strict-subset incompatibilities.
     *
     * @param schema root object schema
     * @return {@code true} when native strict schema output can accept the schema
     */
    public boolean isCompatible(Map<String, Object> schema) {
        return validate(schema).isEmpty();
    }

    /** Requires an object root; nested object rules are handled by the shared node walker. */
    private static void validateRoot(Map<String, Object> schema, List<String> violations) {
        Object typeValue = schema.get("type");
        if (typeValue != null && !"object".equals(typeValue)) {
            violations.add("$.type: root schema type must be object");
        }
        if (!schema.containsKey("properties")) {
            violations.add("$.properties: root schema must define properties");
        }
    }

    /** Recursively checks type declarations, closed objects, arrays, refs, and forbidden keywords. */
    private static void validateSchemaNode(
            Object value, String path, Map<String, Object> root, List<String> violations) {
        if (!(value instanceof Map<?, ?> schema)) {
            violations.add(path + ": schema must be an object");
            return;
        }
        for (String keyword : UNSUPPORTED_KEYWORDS) {
            if (schema.containsKey(keyword)) {
                violations.add(path + "." + keyword
                        + ": keyword is not supported by the strict native JSON Schema subset");
            }
        }
        if (schema.containsKey("$ref")) {
            validateRef(schema.get("$ref"), path, root, violations);
        }
        Set<String> types = extractTypes(schema, path, violations);
        boolean hasRef = schema.containsKey("$ref");
        boolean hasComposition = schema.containsKey("anyOf")
                || schema.containsKey("oneOf")
                || schema.containsKey("allOf");
        if (!schema.containsKey("type") && !hasRef && !hasComposition) {
            violations.add(path + ".type: schema must declare a type");
        }
        if (types.contains("object")) {
            validateObjectSchema(schema, path, root, violations);
        } else if (schema.containsKey("properties")) {
            violations.add(path + ".properties: properties is only allowed on object schemas");
        }
        if (types.contains("array")) {
            validateArraySchema(schema, path, root, violations);
        }
        validateComposition(schema, "anyOf", path, root, violations);
        validateComposition(schema, "oneOf", path, root, violations);
        validateComposition(schema, "allOf", path, root, violations);
        validateDefinitions(schema, "$defs", path, root, violations);
        validateDefinitions(schema, "definitions", path, root, violations);
        validateEnum(schema, path, violations);
    }

    /** Collects and validates declared JSON Schema type names. */
    private static Set<String> extractTypes(Map<?, ?> schema, String path, List<String> violations) {
        Set<String> types = new LinkedHashSet<>();
        Object typeValue = schema.get("type");
        if (typeValue == null) {
            return types;
        }
        if (typeValue instanceof String stringType) {
            if (!ALLOWED_TYPES.contains(stringType)) {
                violations.add(path + ".type: unsupported JSON Schema type '" + stringType + "'");
            } else {
                types.add(stringType);
            }
            return types;
        }
        if (typeValue instanceof List<?> array) {
            if (array.isEmpty()) {
                violations.add(path + ".type: type array must not be empty");
                return types;
            }
            for (Object item : array) {
                if (!(item instanceof String stringType)) {
                    violations.add(path + ".type: type array entries must be strings");
                    continue;
                }
                if (!ALLOWED_TYPES.contains(stringType)) {
                    violations.add(path + ".type: unsupported JSON Schema type '" + stringType + "'");
                } else {
                    types.add(stringType);
                }
            }
            return types;
        }
        violations.add(path + ".type: type must be a string or array of strings");
        return types;
    }

    /** Requires closed objects with explicit properties and validates required-name declarations. */
    private static void validateObjectSchema(
            Map<?, ?> schema, String path, Map<String, Object> root, List<String> violations) {
        Object additional = schema.get("additionalProperties");
        if (!(additional instanceof Boolean bool && !bool)) {
            violations.add(path + ".additionalProperties: object schema must set additionalProperties to false");
        }
        Object propertiesValue = schema.get("properties");
        Map<?, ?> properties = null;
        if (!(propertiesValue instanceof Map<?, ?> propertiesObject)) {
            violations.add(path + ".properties: object schema must define properties");
        } else {
            properties = propertiesObject;
            for (Map.Entry<?, ?> entry : properties.entrySet()) {
                validateSchemaNode(
                        entry.getValue(),
                        path + ".properties." + entry.getKey(),
                        root,
                        violations);
            }
        }
        Set<String> declaredRequired = Set.of();
        boolean checkAllRequired = false;
        if (schema.containsKey("required")) {
            Object requiredValue = schema.get("required");
            declaredRequired = validateRequired(requiredValue, properties, path, violations);
            checkAllRequired = requiredValue instanceof List<?>;
        } else if (properties != null && !properties.isEmpty()) {
            checkAllRequired = true;
        }
        // OpenAI strict=true rejects object schemas unless every declared property is required.
        if (checkAllRequired && properties != null && !properties.isEmpty()) {
            List<String> missing = new ArrayList<>();
            for (Object rawKey : properties.keySet()) {
                String propertyName = String.valueOf(rawKey);
                if (!declaredRequired.contains(propertyName)) {
                    missing.add(propertyName);
                }
            }
            if (!missing.isEmpty()) {
                violations.add(path + ".required: strict object schema must list all properties in"
                        + " required; missing: " + String.join(", ", missing));
            }
        }
    }

    /** Validates that arrays declare exactly one item schema supported by strict providers. */
    private static void validateArraySchema(
            Map<?, ?> schema, String path, Map<String, Object> root, List<String> violations) {
        Object items = schema.get("items");
        if (items == null) {
            violations.add(path + ".items: array schema must define items");
            return;
        }
        if (!(items instanceof Map<?, ?>)) {
            violations.add(path + ".items: items must be a single schema object");
            return;
        }
        validateSchemaNode(items, path + ".items", root, violations);
    }

    /** Checks composition arrays recursively without rejecting provider-supported unions upfront. */
    private static void validateComposition(
            Map<?, ?> schema, String keyword, String path, Map<String, Object> root, List<String> violations) {
        if (!schema.containsKey(keyword)) {
            return;
        }
        Object value = schema.get(keyword);
        if (!(value instanceof List<?> array) || array.isEmpty()) {
            violations.add(path + "." + keyword + ": must be a non-empty array of schema objects");
            return;
        }
        for (int index = 0; index < array.size(); index++) {
            Object item = array.get(index);
            if (!(item instanceof Map<?, ?>)) {
                violations.add(path + "." + keyword + "[" + index + "]: composition entry must be a schema object");
                continue;
            }
            validateSchemaNode(item, path + "." + keyword + "[" + index + "]", root, violations);
        }
    }

    /** Walks definitions so referenced schemas obey the same closed-object strictness. */
    private static void validateDefinitions(
            Map<?, ?> schema, String keyword, String path, Map<String, Object> root, List<String> violations) {
        if (!schema.containsKey(keyword)) {
            return;
        }
        Object value = schema.get(keyword);
        if (!(value instanceof Map<?, ?> definitions)) {
            violations.add(path + "." + keyword + ": must be an object of schema definitions");
            return;
        }
        for (Map.Entry<?, ?> entry : definitions.entrySet()) {
            validateSchemaNode(
                    entry.getValue(),
                    path + "." + keyword + "." + entry.getKey(),
                    root,
                    violations);
        }
    }

    /** Requires required lists to contain unique strings naming declared properties. */
    private static Set<String> validateRequired(
            Object value, Map<?, ?> properties, String path, List<String> violations) {
        if (!(value instanceof List<?> array)) {
            violations.add(path + ".required: must be an array of property names");
            return Set.of();
        }
        Set<String> seen = new LinkedHashSet<>();
        for (Object item : array) {
            if (!(item instanceof String property)) {
                violations.add(path + ".required: entries must be strings");
                continue;
            }
            if (property.isBlank()) {
                violations.add(path + ".required: property names must not be blank");
                continue;
            }
            if (!seen.add(property)) {
                violations.add(path + ".required: duplicate property name '" + property + "'");
                continue;
            }
            if (properties != null && !properties.containsKey(property)) {
                violations.add(path + ".required: required property '" + property
                        + "' is not defined in properties");
            }
        }
        return seen;
    }

    /** Validates enum declarations are non-empty primitive arrays accepted by strict providers. */
    private static void validateEnum(Map<?, ?> schema, String path, List<String> violations) {
        if (!schema.containsKey("enum")) {
            return;
        }
        Object value = schema.get("enum");
        if (!(value instanceof List<?> array) || array.isEmpty()) {
            violations.add(path + ".enum: enum must be a non-empty array");
            return;
        }
        for (Object item : array) {
            if (item instanceof Map<?, ?> || item instanceof List<?>) {
                violations.add(path + ".enum: enum entries must be primitive values");
                return;
            }
        }
    }

    /** Accepts only local JSON-pointer references whose targets exist in the same schema document. */
    private static void validateRef(
            Object refValue, String path, Map<String, Object> root, List<String> violations) {
        if (!(refValue instanceof String target)) {
            violations.add(path + ".$ref: $ref must be a string");
            return;
        }
        if (!target.startsWith("#/")) {
            violations.add(path + ".$ref: external or non-local $ref is not supported: " + target);
            return;
        }
        if (!pointerExists(root, target.substring(2))) {
            violations.add(path + ".$ref: local $ref target was not found: " + target);
        }
    }

    /** Resolves a JSON pointer relative to the root schema without loading external resources. */
    private static boolean pointerExists(Map<String, Object> root, String pointer) {
        Object current = root;
        for (String rawSegment : pointer.split("/", -1)) {
            String segment = rawSegment.replace("~1", "/").replace("~0", "~");
            if (current instanceof Map<?, ?> object) {
                current = object.get(segment);
                if (current == null) {
                    return false;
                }
            } else if (current instanceof List<?> array) {
                try {
                    int index = Integer.parseInt(segment);
                    if (index < 0 || index >= array.size()) {
                        return false;
                    }
                    current = array.get(index);
                } catch (NumberFormatException error) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return current instanceof Map<?, ?>;
    }
}
