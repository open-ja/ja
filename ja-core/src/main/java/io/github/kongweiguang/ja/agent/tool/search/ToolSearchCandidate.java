/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolFlags;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable searchable metadata projection of an authorized deferred tool.
 *
 * <p>Exposing only immutable metadata rather than live {@link AgentTool} handles keeps custom
 * {@link ToolSearchStrategy} implementations pure and prevents accidental execution during search.
 *
 * @author kongweiguang
 * @param name unique non-blank model-facing tool name
 * @param description tool description normalized to empty text when absent
 * @param parametersSchema JSON Schema describing tool parameters; defaults to empty object
 * @param origin authoritative tool origin; defaults to {@link ToolOrigin#local()}
 * @param tags immutable normalized discovery tags (trimmed, lowercase, encounter order preserved)
 */
public record ToolSearchCandidate(
        String name,
        String description,
        Map<String, Object> parametersSchema,
        ToolOrigin origin,
        Set<String> tags) {
    /** Validates required identity and freezes all optional metadata defensively. */
    public ToolSearchCandidate {
        if (name == null || name.isBlank()) {
            throw JaException.invalidArgument("name cannot be blank");
        }
        description = description == null ? "" : description;
        parametersSchema = parametersSchema == null ? Map.of() : JsonMaps.copyObject(parametersSchema);
        origin = origin == null ? ToolOrigin.local() : origin;
        if (tags == null || tags.isEmpty()) {
            tags = Set.of();
        } else {
            LinkedHashSet<String> normalized = new LinkedHashSet<>();
            for (String tag : tags) {
                if (tag != null) {
                    String cleaned = tag.trim().toLowerCase(Locale.ROOT);
                    if (!cleaned.isEmpty()) {
                        normalized.add(cleaned);
                    }
                }
            }
            tags = normalized.isEmpty() ? Set.of() : Collections.unmodifiableSet(normalized);
        }
    }

    /** Projects an {@link AgentTool} into an immutable search candidate snapshot. */
    public static ToolSearchCandidate from(AgentTool tool) {
        Objects.requireNonNull(tool, "tool");
        ToolDefinition definition = tool.definition();
        ToolFlags flags = tool.flags();
        return new ToolSearchCandidate(
                definition.name(),
                definition.description(),
                definition.parameters(),
                tool.origin(),
                flags.tags());
    }
}
