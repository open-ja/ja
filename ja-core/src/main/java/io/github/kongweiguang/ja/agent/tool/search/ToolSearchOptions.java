/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool.search;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.Objects;

/**
 * Immutable configuration governing deferred tool discovery and the built-in {@code tool_search}
 * tool.
 *
 * @author kongweiguang
 * @param enabled whether deferred tool discovery is active for the runtime
 * @param defaultLimit positive default match cap when the model omits {@code limit}
 * @param maxLimit hard upper bound on matches returned per {@code tool_search} call
 * @param strategy ranking implementation used to match queries against deferred candidates
 */
public record ToolSearchOptions(
        boolean enabled,
        int defaultLimit,
        int maxLimit,
        ToolSearchStrategy strategy) {
    /** Default number of tools loaded when the model omits an explicit {@code limit}. */
    public static final int DEFAULT_LIMIT = 8;
    /** Default hard upper bound on tools loaded by a single {@code tool_search} invocation. */
    public static final int DEFAULT_MAX_LIMIT = 20;

    /** Enforces positive limit bounds and a non-null search strategy. */
    public ToolSearchOptions {
        if (defaultLimit < 1) {
            throw JaException.invalidArgument("defaultLimit must be at least 1");
        }
        if (maxLimit < defaultLimit) {
            throw JaException.invalidArgument("maxLimit must be greater than or equal to defaultLimit");
        }
        Objects.requireNonNull(strategy, "strategy");
    }

    /** Returns options with deferred tool discovery disabled and default bounds/BM25 strategy. */
    public static ToolSearchOptions disabled() {
        return new ToolSearchOptions(
                false, DEFAULT_LIMIT, DEFAULT_MAX_LIMIT, Bm25ToolSearchStrategy.defaults());
    }

    /** Returns options with deferred tool discovery enabled using default limits and BM25 ranking. */
    public static ToolSearchOptions defaults() {
        return new ToolSearchOptions(
                true, DEFAULT_LIMIT, DEFAULT_MAX_LIMIT, Bm25ToolSearchStrategy.defaults());
    }

    /** Creates a mutable builder initialized to {@link #defaults()}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Creates a mutable builder pre-populated with every setting of this options snapshot. */
    public Builder toBuilder() {
        return new Builder()
                .enabled(enabled)
                .defaultLimit(defaultLimit)
                .maxLimit(maxLimit)
                .strategy(strategy);
    }

    /**
     * Fluent builder for {@link ToolSearchOptions}.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private boolean enabled = true;
        private int defaultLimit = DEFAULT_LIMIT;
        private int maxLimit = DEFAULT_MAX_LIMIT;
        private ToolSearchStrategy strategy = Bm25ToolSearchStrategy.defaults();

        /** Sets whether deferred tool discovery is active. */
        public Builder enabled(boolean value) {
            enabled = value;
            return this;
        }

        /** Sets the positive default match limit used when the model omits {@code limit}. */
        public Builder defaultLimit(int value) {
            defaultLimit = value;
            return this;
        }

        /** Sets the hard maximum match limit accepted by {@code tool_search}. */
        public Builder maxLimit(int value) {
            maxLimit = value;
            return this;
        }

        /** Sets the ranking strategy used to match queries against deferred candidates. */
        public Builder strategy(ToolSearchStrategy value) {
            strategy = Objects.requireNonNull(value, "strategy");
            return this;
        }

        /** Builds and validates an immutable {@link ToolSearchOptions}. */
        public ToolSearchOptions build() {
            return new ToolSearchOptions(enabled, defaultLimit, maxLimit, strategy);
        }
    }
}
