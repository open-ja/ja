/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;

/**
 * Provider-neutral prompt caching hints mapped by each protocol adapter.
 *
 * @author kongweiguang
 */
public class JaPromptCachePropertiesBase {
    private PromptCachePolicy.Mode mode = PromptCachePolicy.Mode.OFF;
    private String cacheKey;
    private String retention;
    private boolean cacheSystemPrompt;
    private boolean cacheTools;
    private boolean cacheHistoryBreakpoint;

    /** Builds an immutable {@link PromptCachePolicy}, ensuring {@code OFF} clears all flags. */
    public PromptCachePolicy toPromptCachePolicy() {
        if (mode == null || mode == PromptCachePolicy.Mode.OFF) {
            return PromptCachePolicy.off();
        }
        return new PromptCachePolicy(
                mode,
                cacheKey,
                retention,
                cacheSystemPrompt,
                cacheTools,
                cacheHistoryBreakpoint,
                PromptCachePolicy.DEFAULT_STABLE_TOOL_PREFIX_COUNT);
    }

    /** Returns the caching strategy mode. */
    public PromptCachePolicy.Mode getMode() {
        return mode;
    }

    /** Sets the caching strategy mode. */
    public void setMode(PromptCachePolicy.Mode mode) {
        this.mode = mode;
    }

    /** Returns the optional routing cache key. */
    public String getCacheKey() {
        return cacheKey;
    }

    /** Sets the optional routing cache key. */
    public void setCacheKey(String cacheKey) {
        this.cacheKey = cacheKey;
    }

    /** Returns the optional provider retention hint (such as {@code 5m} or {@code 1h}). */
    public String getRetention() {
        return retention;
    }

    /** Sets the optional provider retention hint. */
    public void setRetention(String retention) {
        this.retention = retention;
    }

    /** Returns whether the stable system prompt prefix is cached. */
    public boolean isCacheSystemPrompt() {
        return cacheSystemPrompt;
    }

    /** Sets whether the stable system prompt prefix is cached. */
    public void setCacheSystemPrompt(boolean cacheSystemPrompt) {
        this.cacheSystemPrompt = cacheSystemPrompt;
    }

    /** Returns whether the stable tool definition block is cached. */
    public boolean isCacheTools() {
        return cacheTools;
    }

    /** Sets whether the stable tool definition block is cached. */
    public void setCacheTools(boolean cacheTools) {
        this.cacheTools = cacheTools;
    }

    /** Returns whether a breakpoint is placed on conversation history. */
    public boolean isCacheHistoryBreakpoint() {
        return cacheHistoryBreakpoint;
    }

    /** Sets whether a breakpoint is placed on conversation history. */
    public void setCacheHistoryBreakpoint(boolean cacheHistoryBreakpoint) {
        this.cacheHistoryBreakpoint = cacheHistoryBreakpoint;
    }
}
