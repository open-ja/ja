/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import io.github.kongweiguang.ja.agent.tool.search.Bm25ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchStrategy;
import org.noear.solon.core.Props;

/**
 * External Solon configuration for deferred tool search bound under {@code ja.agent.tool-search.*}.
 *
 * <p>Disabled by default so existing runtimes keep exposing all registered tools eagerly until
 * hosts opt into on-demand deferred tool discovery. Mirrors Spring Boot's
 * {@code JaToolSearchProperties} 1:1 and supports both kebab-case and camelCase keys.
 *
 * @author kongweiguang
 */
public class JaToolSearchProperties {
    private boolean enabled;
    private int defaultLimit = ToolSearchOptions.DEFAULT_LIMIT;
    private int maxLimit = ToolSearchOptions.DEFAULT_MAX_LIMIT;

    /**
     * Binds {@code ja.agent.tool-search.*} (and camelCase {@code ja.agent.toolSearch.*}) keys
     * from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound tool-search properties instance
     */
    public static JaToolSearchProperties bind(Props rootProps) {
        JaToolSearchProperties properties = new JaToolSearchProperties();
        if (rootProps == null) {
            return properties;
        }
        bindSlice(rootProps.getProp("ja.agent.tool-search"), properties);
        bindSlice(rootProps.getProp("ja.agent.toolSearch"), properties);
        return properties;
    }

    /** Binds keys from an already-scoped tool-search properties slice. */
    private static void bindSlice(Props props, JaToolSearchProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(PropsBindingSupport.readBoolean(props, target.isEnabled(), "enabled"));
        target.setDefaultLimit(PropsBindingSupport.readInt(
                props, target.getDefaultLimit(), "defaultLimit", "default-limit"));
        target.setMaxLimit(PropsBindingSupport.readInt(
                props, target.getMaxLimit(), "maxLimit", "max-limit"));
    }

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
