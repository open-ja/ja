/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import java.time.Duration;

/**
 * Tool invocation timeout, batch execution mode, concurrency, and safe-replay bounds.
 *
 * @author kongweiguang
 */
public class JaToolExecutionPropertiesBase {
    private Duration timeout = Duration.ofSeconds(30L);
    private ToolExecutionMode mode = ToolExecutionMode.PARALLEL;
    private int maxConcurrent = 8;
    private int maxReplayAttempts = 1;

    /** Builds an immutable {@link ToolExecutionPolicy}. */
    public ToolExecutionPolicy toToolExecutionPolicy() {
        return new ToolExecutionPolicy(timeout, mode, maxConcurrent, maxReplayAttempts);
    }

    /** Returns the per-tool invocation timeout. */
    public Duration getTimeout() {
        return timeout;
    }

    /** Sets the per-tool invocation timeout. */
    public void setTimeout(Duration timeout) {
        this.timeout = timeout;
    }

    /** Returns the batch tool execution mode. */
    public ToolExecutionMode getMode() {
        return mode;
    }

    /** Sets the batch tool execution mode. */
    public void setMode(ToolExecutionMode mode) {
        this.mode = mode;
    }

    /** Returns the maximum number of concurrent tool calls per batch. */
    public int getMaxConcurrent() {
        return maxConcurrent;
    }

    /** Sets the maximum number of concurrent tool calls per batch. */
    public void setMaxConcurrent(int maxConcurrent) {
        this.maxConcurrent = maxConcurrent;
    }

    /** Returns the maximum automated safe-replay attempts per tool intent. */
    public int getMaxReplayAttempts() {
        return maxReplayAttempts;
    }

    /** Sets the maximum automated safe-replay attempts per tool intent. */
    public void setMaxReplayAttempts(int maxReplayAttempts) {
        this.maxReplayAttempts = maxReplayAttempts;
    }
}
