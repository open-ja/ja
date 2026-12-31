/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import java.util.List;
import java.util.Map;

/**
 * Dependency-inversion port for JSON Schema validation against a tool definition.
 *
 * @author kongweiguang
 */
public interface JsonSchemaValidator {
    /**
     * Returns all validation messages in deterministic order; an empty list means valid arguments.
     *
     * @param schema tool parameter schema
     * @param arguments candidate arguments object
     */
    List<String> validate(Map<String, Object> schema, Map<String, Object> arguments);

    /** Returns whether the candidate has no schema violations. */
    default boolean isValid(Map<String, Object> schema, Map<String, Object> arguments) {
        return validate(schema, arguments).isEmpty();
    }
}
