/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import java.util.List;

/**
 * Pluggable ranking strategy for discovering authorized deferred tools matching a query.
 *
 * <p>Callers enforce authorization boundaries around the returned names, so implementations may
 * focus strictly on relevance scoring over the provided candidate slice.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface ToolSearchStrategy {
    /**
     * Ranks matching candidates for {@code query} and returns at most {@code query.limit()} items.
     *
     * @param query validated query text and result cap
     * @param candidates pre-authorized deferred tool candidates visible to the current run
     * @return ordered list of best matches; empty when no candidate matches
     */
    List<ToolSearchMatch> search(ToolSearchQuery query, List<ToolSearchCandidate> candidates);
}
