/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;

/**
 * Runtime governance property groups extracted from {@link JaAgentProperties}.
 *
 * <p>Grouping budget, tool execution, loop guard, prompt cache, admission, and pending-queue
 * properties here keeps {@link JaAgentProperties} concise while preserving every nested type name
 * via thin subclasses.
 *
 * @author kongweiguang
 */
public final class JaGovernanceProperties {
    private JaGovernanceProperties() {
    }

    /**
     * Default cumulative run budget caps converted to {@link RunBudget}.
     *
     * @author kongweiguang
     */
    public static class BudgetBase {
        private Integer maxModelCalls;
        private Integer maxToolCalls;
        private Long maxInputTokens;
        private Long maxOutputTokens;
        private Long maxTotalTokens;
        private Duration maxActiveDuration;
        private Instant deadline;
        private BigDecimal maxCostAmount;
        private String maxCostCurrency;
        private CostPolicy costPolicy = CostPolicy.TRACK_IF_AVAILABLE;

        /** Converts configured caps to an immutable {@link RunBudget}. */
        public RunBudget toRunBudget() {
            MoneyAmount maxCost = null;
            if (maxCostAmount != null) {
                if (maxCostCurrency == null || maxCostCurrency.isBlank()) {
                    throw new IllegalArgumentException(
                            "ja.agent.budget.max-cost-currency must be set when max-cost-amount is configured");
                }
                maxCost = new MoneyAmount(maxCostAmount, maxCostCurrency);
            }
            return RunBudget.builder()
                    .maxModelCalls(maxModelCalls)
                    .maxToolCalls(maxToolCalls)
                    .maxInputTokens(maxInputTokens)
                    .maxOutputTokens(maxOutputTokens)
                    .maxTotalTokens(maxTotalTokens)
                    .maxActiveDuration(maxActiveDuration)
                    .deadline(deadline)
                    .maxCost(maxCost)
                    .costPolicy(costPolicy)
                    .build();
        }

        /** Returns the maximum model calls per run, or {@code null} when uncapped. */
        public Integer getMaxModelCalls() {
            return maxModelCalls;
        }

        /** Sets the maximum model calls per run. */
        public void setMaxModelCalls(Integer maxModelCalls) {
            this.maxModelCalls = maxModelCalls;
        }

        /** Returns the maximum tool calls per run, or {@code null} when uncapped. */
        public Integer getMaxToolCalls() {
            return maxToolCalls;
        }

        /** Sets the maximum tool calls per run. */
        public void setMaxToolCalls(Integer maxToolCalls) {
            this.maxToolCalls = maxToolCalls;
        }

        /** Returns the maximum input tokens per run, or {@code null} when uncapped. */
        public Long getMaxInputTokens() {
            return maxInputTokens;
        }

        /** Sets the maximum input tokens per run. */
        public void setMaxInputTokens(Long maxInputTokens) {
            this.maxInputTokens = maxInputTokens;
        }

        /** Returns the maximum output tokens per run, or {@code null} when uncapped. */
        public Long getMaxOutputTokens() {
            return maxOutputTokens;
        }

        /** Sets the maximum output tokens per run. */
        public void setMaxOutputTokens(Long maxOutputTokens) {
            this.maxOutputTokens = maxOutputTokens;
        }

        /** Returns the maximum total tokens per run, or {@code null} when uncapped. */
        public Long getMaxTotalTokens() {
            return maxTotalTokens;
        }

        /** Sets the maximum total tokens per run. */
        public void setMaxTotalTokens(Long maxTotalTokens) {
            this.maxTotalTokens = maxTotalTokens;
        }

        /** Returns the maximum active duration excluding suspension waits. */
        public Duration getMaxActiveDuration() {
            return maxActiveDuration;
        }

        /** Sets the maximum active duration excluding suspension waits. */
        public void setMaxActiveDuration(Duration maxActiveDuration) {
            this.maxActiveDuration = maxActiveDuration;
        }

        /** Returns the absolute wall-clock deadline. */
        public Instant getDeadline() {
            return deadline;
        }

        /** Sets the absolute wall-clock deadline. */
        public void setDeadline(Instant deadline) {
            this.deadline = deadline;
        }

        /** Returns the maximum estimated monetary cost amount. */
        public BigDecimal getMaxCostAmount() {
            return maxCostAmount;
        }

        /** Sets the maximum estimated monetary cost amount. */
        public void setMaxCostAmount(BigDecimal maxCostAmount) {
            this.maxCostAmount = maxCostAmount;
        }

        /** Returns the three-letter ISO currency code for {@link #getMaxCostAmount()}. */
        public String getMaxCostCurrency() {
            return maxCostCurrency;
        }

        /** Sets the three-letter ISO currency code for {@link #getMaxCostAmount()}. */
        public void setMaxCostCurrency(String maxCostCurrency) {
            this.maxCostCurrency = maxCostCurrency;
        }

        /** Returns the pricing-strictness policy controlling missing-pricing behavior. */
        public CostPolicy getCostPolicy() {
            return costPolicy;
        }

        /** Sets the pricing-strictness policy controlling missing-pricing behavior. */
        public void setCostPolicy(CostPolicy costPolicy) {
            this.costPolicy = costPolicy == null ? CostPolicy.TRACK_IF_AVAILABLE : costPolicy;
        }
    }

    /**
     * Tool execution timeout, mode, concurrency, and replay settings.
     *
     * @author kongweiguang
     */
    public static class ToolExecutionBase {
        private Duration timeout = Duration.ofSeconds(30L);
        private ToolExecutionMode mode = ToolExecutionMode.PARALLEL;
        private int maxConcurrent = 8;
        private int maxReplayAttempts = 1;

        /** Converts bound settings to core's immutable {@link ToolExecutionPolicy}. */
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

        /** Returns the maximum concurrent tool calls per batch. */
        public int getMaxConcurrent() {
            return maxConcurrent;
        }

        /** Sets the maximum concurrent tool calls per batch. */
        public void setMaxConcurrent(int maxConcurrent) {
            this.maxConcurrent = maxConcurrent;
        }

        /** Returns the maximum automated replay attempts for safe intents. */
        public int getMaxReplayAttempts() {
            return maxReplayAttempts;
        }

        /** Sets the maximum automated replay attempts for safe intents. */
        public void setMaxReplayAttempts(int maxReplayAttempts) {
            this.maxReplayAttempts = maxReplayAttempts;
        }
    }

    /**
     * Repeated-call and consecutive-failure loop detection settings.
     *
     * @author kongweiguang
     */
    public static class LoopGuardBase {
        private boolean enabled = true;
        private int windowSize = 8;
        private int repeatThreshold = 3;
        private int consecutiveFailureThreshold = 3;
        private Set<String> exemptTools = Set.of("ask_user", "wait_subtasks");

        /** Converts bound settings to core's immutable {@link LoopGuardPolicy}. */
        public LoopGuardPolicy toLoopGuardPolicy() {
            if (!enabled) {
                return LoopGuardPolicy.disabled();
            }
            return new LoopGuardPolicy(
                    true, windowSize, repeatThreshold, consecutiveFailureThreshold, exemptTools);
        }

        /** Returns whether loop detection is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether loop detection is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the sliding observation window size. */
        public int getWindowSize() {
            return windowSize;
        }

        /** Sets the sliding observation window size. */
        public void setWindowSize(int windowSize) {
            this.windowSize = windowSize;
        }

        /** Returns the repeated identical call threshold. */
        public int getRepeatThreshold() {
            return repeatThreshold;
        }

        /** Sets the repeated identical call threshold. */
        public void setRepeatThreshold(int repeatThreshold) {
            this.repeatThreshold = repeatThreshold;
        }

        /** Returns the consecutive tool failure threshold. */
        public int getConsecutiveFailureThreshold() {
            return consecutiveFailureThreshold;
        }

        /** Sets the consecutive tool failure threshold. */
        public void setConsecutiveFailureThreshold(int consecutiveFailureThreshold) {
            this.consecutiveFailureThreshold = consecutiveFailureThreshold;
        }

        /** Returns tool names excluded from loop detection as an immutable snapshot. */
        public Set<String> getExemptTools() {
            return Set.copyOf(exemptTools);
        }

        /** Sets tool names excluded from loop detection. */
        public void setExemptTools(Set<String> exemptTools) {
            this.exemptTools = PropsBindingSupport.copySet(exemptTools);
        }
    }

    /**
     * Provider-neutral prompt caching configuration.
     *
     * @author kongweiguang
     */
    public static class PromptCacheBase {
        private PromptCachePolicy.Mode mode = PromptCachePolicy.Mode.OFF;
        private String cacheKey;
        private String retention;
        private Boolean cacheSystemPrompt;
        private Boolean cacheTools;
        private Boolean cacheHistoryBreakpoint;

        /** Converts bound settings to core's immutable {@link PromptCachePolicy}. */
        public PromptCachePolicy toPromptCachePolicy() {
            if (mode == null || mode == PromptCachePolicy.Mode.OFF) {
                return PromptCachePolicy.off();
            }
            PromptCachePolicy preset = switch (mode) {
                case AUTO -> PromptCachePolicy.auto(cacheKey);
                case EPHEMERAL -> PromptCachePolicy.ephemeral(cacheKey);
                case EXTENDED -> PromptCachePolicy.extended(cacheKey, retention);
                case OFF -> PromptCachePolicy.off();
                default -> throw new IllegalArgumentException("Unsupported prompt cache mode: " + mode);
            };
            return new PromptCachePolicy(
                    preset.mode(),
                    cacheKey,
                    retention,
                    cacheSystemPrompt != null ? cacheSystemPrompt : preset.cacheSystemPrompt(),
                    cacheTools != null ? cacheTools : preset.cacheTools(),
                    cacheHistoryBreakpoint != null
                            ? cacheHistoryBreakpoint
                            : preset.cacheHistoryBreakpoint());
        }

        /** Returns the prompt-cache mode. */
        public PromptCachePolicy.Mode getMode() {
            return mode;
        }

        /** Sets the prompt-cache mode. */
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

        /** Returns the optional cache retention hint. */
        public String getRetention() {
            return retention;
        }

        /** Sets the optional cache retention hint. */
        public void setRetention(String retention) {
            this.retention = retention;
        }

        /** Returns the optional override for caching system prompts. */
        public Boolean getCacheSystemPrompt() {
            return cacheSystemPrompt;
        }

        /** Sets the optional override for caching system prompts. */
        public void setCacheSystemPrompt(Boolean cacheSystemPrompt) {
            this.cacheSystemPrompt = cacheSystemPrompt;
        }

        /** Returns the optional override for caching tool definitions. */
        public Boolean getCacheTools() {
            return cacheTools;
        }

        /** Sets the optional override for caching tool definitions. */
        public void setCacheTools(Boolean cacheTools) {
            this.cacheTools = cacheTools;
        }

        /** Returns the optional override for placing a history cache breakpoint. */
        public Boolean getCacheHistoryBreakpoint() {
            return cacheHistoryBreakpoint;
        }

        /** Sets the optional override for placing a history cache breakpoint. */
        public void setCacheHistoryBreakpoint(Boolean cacheHistoryBreakpoint) {
            this.cacheHistoryBreakpoint = cacheHistoryBreakpoint;
        }
    }

    /**
     * Concurrency admission limits converted to {@link ExecutionAdmissionPolicy}.
     *
     * @author kongweiguang
     */
    public static class AdmissionBase {
        private int maxGlobalConcurrentRuns = 64;
        private int maxTenantConcurrentRuns = 16;
        private int maxConcurrentToolsPerRun = 4;
        private int maxGlobalConcurrentTools = 32;
        private Duration acquireTimeout = Duration.ofSeconds(10L);

        /** Converts bound settings to core's immutable {@link ExecutionAdmissionPolicy}. */
        public ExecutionAdmissionPolicy toAdmissionPolicy() {
            return new ExecutionAdmissionPolicy(
                    maxGlobalConcurrentRuns,
                    maxTenantConcurrentRuns,
                    maxConcurrentToolsPerRun,
                    maxGlobalConcurrentTools,
                    acquireTimeout);
        }

        /** Returns the maximum global concurrent runs. */
        public int getMaxGlobalConcurrentRuns() {
            return maxGlobalConcurrentRuns;
        }

        /** Sets the maximum global concurrent runs. */
        public void setMaxGlobalConcurrentRuns(int maxGlobalConcurrentRuns) {
            this.maxGlobalConcurrentRuns = maxGlobalConcurrentRuns;
        }

        /** Returns the maximum concurrent runs per tenant. */
        public int getMaxTenantConcurrentRuns() {
            return maxTenantConcurrentRuns;
        }

        /** Sets the maximum concurrent runs per tenant. */
        public void setMaxTenantConcurrentRuns(int maxTenantConcurrentRuns) {
            this.maxTenantConcurrentRuns = maxTenantConcurrentRuns;
        }

        /** Returns the maximum concurrent tool calls per run. */
        public int getMaxConcurrentToolsPerRun() {
            return maxConcurrentToolsPerRun;
        }

        /** Sets the maximum concurrent tool calls per run. */
        public void setMaxConcurrentToolsPerRun(int maxConcurrentToolsPerRun) {
            this.maxConcurrentToolsPerRun = maxConcurrentToolsPerRun;
        }

        /** Returns the maximum global concurrent tool calls. */
        public int getMaxGlobalConcurrentTools() {
            return maxGlobalConcurrentTools;
        }

        /** Sets the maximum global concurrent tool calls. */
        public void setMaxGlobalConcurrentTools(int maxGlobalConcurrentTools) {
            this.maxGlobalConcurrentTools = maxGlobalConcurrentTools;
        }

        /** Returns the admission permit wait timeout. */
        public Duration getAcquireTimeout() {
            return acquireTimeout;
        }

        /** Sets the admission permit wait timeout. */
        public void setAcquireTimeout(Duration acquireTimeout) {
            this.acquireTimeout = acquireTimeout;
        }
    }

    /**
     * Memory bounds enforced on per-session steering and follow-up message queues.
     *
     * @author kongweiguang
     */
    public static class PendingQueueBase {
        private int maxItems = PendingQueuePolicy.defaults().maxItems();
        private long maxBytes = PendingQueuePolicy.defaults().maxBytes();

        /** Converts bound settings to core's immutable {@link PendingQueuePolicy}. */
        public PendingQueuePolicy toPendingQueuePolicy() {
            return new PendingQueuePolicy(maxItems, maxBytes);
        }

        /** Returns the maximum number of queued pending messages. */
        public int getMaxItems() {
            return maxItems;
        }

        /** Sets the maximum number of queued pending messages. */
        public void setMaxItems(int maxItems) {
            this.maxItems = maxItems;
        }

        /** Returns the maximum cumulative payload bytes permitted in a pending queue. */
        public long getMaxBytes() {
            return maxBytes;
        }

        /** Sets the maximum cumulative payload bytes permitted in a pending queue. */
        public void setMaxBytes(long maxBytes) {
            this.maxBytes = maxBytes;
        }
    }
}
