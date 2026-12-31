/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.mcp;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable model-facing description of a tool advertised by an MCP server.
 *
 * @author kongweiguang
 * @param name remote MCP tool name, retained unchanged for tools/call
 * @param description model-facing description; an omitted server description becomes empty text
 * @param inputSchema JSON Schema accepted by the remote tool
 * @param annotations optional advisory tool annotations; {@code null} normalizes to
 *     {@link McpToolAnnotations#empty()}
 */
public record McpToolDescriptor(
        String name,
        String description,
        Map<String, Object> inputSchema,
        McpToolAnnotations annotations) {
    /** Rejects incomplete descriptors before they enter the agent tool catalog. */
    public McpToolDescriptor {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw JaException.invalidArgument("MCP tool name cannot be blank");
        }
        description = description == null ? "" : description;
        Objects.requireNonNull(inputSchema, "inputSchema");
        inputSchema = JsonMaps.copyObject(inputSchema);
        annotations = annotations == null ? McpToolAnnotations.empty() : annotations;
    }
}
