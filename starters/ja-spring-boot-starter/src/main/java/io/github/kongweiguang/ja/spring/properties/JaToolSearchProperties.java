/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import io.github.kongweiguang.ja.agent.tool.search.Bm25ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchStrategy;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * External Spring Boot configuration for deferred tool search bound under
 * {@code ja.agent.tool-search.*}.
 *
 * <p>Disabled by default so existing runtimes keep exposing all registered tools eagerly until
 * hosts opt into on-demand deferred tool discovery.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent.tool-search")
public class JaToolSearchProperties {
    private boolean enabled;
    private int defaultLimit = ToolSearchOptions.DEFAULT_LIMIT;
    private int maxLimit = ToolSearchOptions.DEFAULT_MAX_LIMIT;

    /**
     * Converts bound settings into immutable core {@link ToolSearchOptions} using the default
     * {@link Bm25ToolSearchStrategy}.
     */
    public ToolSearchOptions toToolSearchOptions() {
        return toToolSearchOptions(null);
    }

    /**
     * Converts bound settings into immutable core {@link ToolSearchOptions}, falling back to
     * {@link Bm25ToolSearchStrategy#defaults()} when {@code strategy} is {@code null}.
     */
    public ToolSearchOptions toToolSearchOptions(ToolSearchStrategy strategy) {
        ToolSearchStrategy effectiveStrategy =
                strategy == null ? Bm25ToolSearchStrategy.defaults() : strategy;
        return ToolSearchOptions.builder()
                .enabled(enabled)
                .defaultLimit(defaultLimit)
                .maxLimit(maxLimit)
                .strategy(effectiveStrategy)
                .build();
    }

    /** Returns whether deferred tool discovery is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether deferred tool discovery is enabled. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns the default number of tools returned when the model omits {@code limit}. */
    public int getDefaultLimit() {
        return defaultLimit;
    }

    /** Sets the default number of tools returned when the model omits {@code limit}. */
    public void setDefaultLimit(int defaultLimit) {
        this.defaultLimit = defaultLimit;
    }

    /** Returns the hard upper bound on matches returned per {@code tool_search} call. */
    public int getMaxLimit() {
        return maxLimit;
    }

    /** Sets the hard upper bound on matches returned per {@code tool_search} call. */
    public void setMaxLimit(int maxLimit) {
        this.maxLimit = maxLimit;
    }
}
