/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.ai.error.JaException;

/**
 * Ranked deferred tool match returned by a {@link ToolSearchStrategy}.
 *
 * @author kongweiguang
 * @param toolName non-blank matched tool name
 * @param score finite relevance score used for ranking and diagnostics
 * @param summary concise human- and model-readable tool summary normalized to empty text when null
 */
public record ToolSearchMatch(String toolName, double score, String summary) {
    /** Rejects blank tool names or non-finite relevance scores and trims summary text. */
    public ToolSearchMatch {
        if (toolName == null || toolName.isBlank()) {
            throw JaException.invalidArgument("toolName cannot be blank");
        }
        if (!Double.isFinite(score)) {
            throw JaException.invalidArgument("score must be finite");
        }
        summary = summary == null ? "" : summary.trim();
    }
}
