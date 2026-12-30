/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.ai.error.JaException;

/**
 * Validated deferred tool search request carrying the model's query text and result cap.
 *
 * @author kongweiguang
 * @param query non-blank trimmed keywords or capability description
 * @param limit positive maximum number of matches to return
 */
public record ToolSearchQuery(String query, int limit) {
    /** Rejects blank queries and non-positive limits before invoking any search strategy. */
    public ToolSearchQuery {
        if (query == null || query.isBlank()) {
            throw JaException.invalidArgument("query cannot be blank");
        }
        query = query.trim();
        if (limit < 1) {
            throw JaException.invalidArgument("limit must be at least 1");
        }
    }
}
