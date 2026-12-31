/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.properties;

import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readBigDecimal;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readBoolean;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readDouble;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readDuration;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readEnum;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readInstant;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readInt;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readLong;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readNullableBoolean;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readNullableDouble;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readNullableInt;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readNullableLong;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readRaw;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readSet;
import static io.github.kongweiguang.ja.solon.properties.PropsBindingSupport.readString;

import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.guardrail.PromptInjectionGuardrail;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.starter.common.properties.JaAdmissionProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaApprovalProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaAttachmentProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaBlobProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaBudgetProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaCompactionProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaContextProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaGuardrailProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaHttpProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaLoopGuardProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaModelProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaObservabilityProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaPendingQueueProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaPromptCacheProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaProtocolProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRedisProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaRetryProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaS3BlobProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaSseProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaSubrunProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaToolExecutionProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaToolOutputProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaToolSearchProperties;
import java.util.Set;
import org.noear.solon.core.Props;

/**
 * Explicit Solon {@link Props} binder populating framework-neutral {@code ja-starter-common}
 * property roots directly with zero Solon wrapper subclasses.
 *
 * <p>Preserves camelCase/kebab-case compatibility across all five roots ({@code ja.agent},
 * {@code ja.storage}, {@code ja.agent.context}, {@code ja.agent.protocol}, and
 * {@code ja.agent.tool-search}).
 *
 * @author kongweiguang
 */
public final class JaPropertiesBinder {
    private JaPropertiesBinder() {
    }

    /**
     * Binds {@code ja.agent.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound properties instance
     */
    public static JaProperties bind(Props rootProps) {
        if (rootProps == null) {
            return new JaProperties();
        }
        return bindPrefix(rootProps.getProp("ja.agent"));
    }

    /**
     * Binds keys relative to an already-scoped {@code ja.agent} {@link Props} slice.
     *
     * @param jaProps scoped properties slice; may be {@code null} for defaults
     * @return bound properties instance
     */
    public static JaProperties bindPrefix(Props jaProps) {
        JaProperties properties = new JaProperties();
        if (jaProps == null || jaProps.isEmpty()) {
            return properties;
        }
        properties.setEnabled(readBoolean(jaProps, properties.isEnabled(), "enabled"));
        properties.setSystemPrompt(readString(jaProps, properties.getSystemPrompt(),
                "systemPrompt", "system-prompt"));
        properties.setDefaultProfile(readString(jaProps, properties.getDefaultProfile(),
                "defaultProfile", "default-profile"));
        properties.setMaxTurns(readInt(jaProps, properties.getMaxTurns(),
                "maxTurns", "max-turns"));
        properties.setShutdownTimeout(readDuration(jaProps, properties.getShutdownTimeout(),
                "shutdownTimeout", "shutdown-timeout"));
        properties.setExecutingClaimLease(readDuration(jaProps, properties.getExecutingClaimLease(),
                "executingClaimLease", "executing-claim-lease"));
        properties.setAutoRecovery(readNullableBoolean(jaProps, properties.getAutoRecovery(),
                "autoRecovery", "auto-recovery"));
        properties.setRecoveryInterval(readDuration(jaProps, properties.getRecoveryInterval(),
                "recoveryInterval", "recovery-interval"));
        properties.setMaxCachedSessions(readInt(jaProps, properties.getMaxCachedSessions(),
                "maxCachedSessions", "max-cached-sessions"));
        properties.setToolExecutionMode(readEnum(jaProps, ToolExecutionMode.class,
                properties.getToolExecutionMode(), "toolExecutionMode", "tool-execution-mode"));
        properties.setSteeringMode(readEnum(jaProps, QueueDrainMode.class,
                properties.getSteeringMode(), "steeringMode", "steering-mode"));
        properties.setFollowUpMode(readEnum(jaProps, QueueDrainMode.class,
                properties.getFollowUpMode(), "followUpMode", "follow-up-mode"));

        bindModel(jaProps.getProp("model"), properties.getModel());
        bindCompaction(jaProps.getProp("compaction"), properties.getCompaction());
        bindBudget(jaProps.getProp("budget"), properties.getBudget());
        bindToolExecution(jaProps.getProp("tool-execution"), properties.getToolExecution());
        bindToolExecution(jaProps.getProp("toolExecution"), properties.getToolExecution());
        bindLoopGuard(jaProps.getProp("loop-guard"), properties.getLoopGuard());
        bindLoopGuard(jaProps.getProp("loopGuard"), properties.getLoopGuard());
        bindPromptCache(jaProps.getProp("prompt-cache"), properties.getPromptCache());
        bindPromptCache(jaProps.getProp("promptCache"), properties.getPromptCache());
        bindAdmission(jaProps.getProp("admission"), properties.getAdmission());
        bindPendingQueue(jaProps.getProp("pending-queue"), properties.getPendingQueue());
        bindPendingQueue(jaProps.getProp("pendingQueue"), properties.getPendingQueue());
        bindHttp(jaProps.getProp("http"), properties.getHttp());
        bindSse(jaProps.getProp("sse"), properties.getSse());
        bindRetry(jaProps.getProp("retry"), properties.getRetry());
        bindObservability(jaProps.getProp("observability"), properties.getObservability());
        bindApproval(jaProps.getProp("approval"), properties.getApproval());
        bindSubrun(jaProps.getProp("subrun"), properties.getSubrun());
        bindAttachments(jaProps.getProp("attachments"), properties.getAttachments());
        bindGuardrail(jaProps.getProp("guardrail"), properties.getGuardrail());
        bindToolOutput(jaProps.getProp("tool-output"), properties.getToolOutput());
        bindToolOutput(jaProps.getProp("toolOutput"), properties.getToolOutput());
        bindBlob(jaProps.getProp("blob"), properties.getBlob());
        bindRedis(jaProps.getProp("redis"), properties.getRedis());
        return properties;
    }

    /**
     * Binds {@code ja.storage.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound storage properties instance
     */
    public static JaStorageProperties bindStorage(Props rootProps) {
        JaStorageProperties properties = new JaStorageProperties();
        if (rootProps == null) {
            return properties;
        }
        Props storageProps = rootProps.getProp("ja.storage");
        if (storageProps == null || storageProps.isEmpty()) {
            return properties;
        }
        properties.setMode(readEnum(
                storageProps, JaStorageProperties.Mode.class, properties.getMode(), "mode"));
        Props localProps = storageProps.getProp("local");
        if (localProps != null && !localProps.isEmpty()) {
            properties.getLocal().setDir(readString(
                    localProps, properties.getLocal().getDir(), "dir"));
            properties.getLocal().setDurabilityMode(readString(
                    localProps,
                    properties.getLocal().getDurabilityMode(),
                    "durabilityMode",
                    "durability-mode"));
        }
        Props jdbcProps = storageProps.getProp("jdbc");
        if (jdbcProps != null && !jdbcProps.isEmpty()) {
            properties.getJdbc().setAutoInstallSchema(readBoolean(
                    jdbcProps,
                    properties.getJdbc().isAutoInstallSchema(),
                    "autoInstallSchema",
                    "auto-install-schema"));
        }
        return properties;
    }

    /**
     * Binds {@code ja.agent.context.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound context properties instance
     */
    public static JaContextProperties bindContext(Props rootProps) {
        JaContextProperties properties = new JaContextProperties();
        if (rootProps == null) {
            return properties;
        }
        Props props = rootProps.getProp("ja.agent.context");
        if (props == null || props.isEmpty()) {
            return properties;
        }
        properties.setContributorTimeout(readDuration(
                props,
                properties.getContributorTimeout(),
                "contributorTimeout",
                "contributor-timeout"));
        return properties;
    }

    /**
     * Binds {@code ja.agent.protocol.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound protocol properties instance
     */
    public static JaProtocolProperties bindProtocol(Props rootProps) {
        JaProtocolProperties properties = new JaProtocolProperties();
        if (rootProps == null) {
            return properties;
        }
        Props props = rootProps.getProp("ja.agent.protocol");
        if (props == null || props.isEmpty()) {
            return properties;
        }
        properties.setEnabled(readBoolean(props, properties.isEnabled(), "enabled"));
        properties.setIncludeReasoning(readBoolean(
                props, properties.isIncludeReasoning(), "includeReasoning", "include-reasoning"));
        properties.setIncludeUsage(readBoolean(
                props, properties.isIncludeUsage(), "includeUsage", "include-usage"));
        properties.setEmitToolResultsAsText(readBoolean(
                props,
                properties.isEmitToolResultsAsText(),
                "emitToolResultsAsText",
                "emit-tool-results-as-text"));
        properties.setAllowRemoteMediaUrls(readBoolean(
                props,
                properties.isAllowRemoteMediaUrls(),
                "allowRemoteMediaUrls",
                "allow-remote-media-urls"));
        properties.setMaxInlineBytes(readLong(
                props, properties.getMaxInlineBytes(), "maxInlineBytes", "max-inline-bytes"));
        return properties;
    }

    /**
     * Binds {@code ja.agent.tool-search.*} (and camelCase {@code ja.agent.toolSearch.*}) keys
     * from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound tool-search properties instance
     */
    public static JaToolSearchProperties bindToolSearch(Props rootProps) {
        JaToolSearchProperties properties = new JaToolSearchProperties();
        if (rootProps == null) {
            return properties;
        }
        bindToolSearchSlice(rootProps.getProp("ja.agent.tool-search"), properties);
        bindToolSearchSlice(rootProps.getProp("ja.agent.toolSearch"), properties);
        return properties;
    }

    /** Binds keys from an already-scoped tool-search properties slice. */
    private static void bindToolSearchSlice(Props props, JaToolSearchProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setDefaultLimit(readInt(
                props, target.getDefaultLimit(), "defaultLimit", "default-limit"));
        target.setMaxLimit(readInt(props, target.getMaxLimit(), "maxLimit", "max-limit"));
    }

    /** Binds {@code ja.agent.model.*} settings without exposing credentials. */
    private static void bindModel(Props props, JaModelProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setProvider(readString(props, target.getProvider(), "provider"));
        target.setName(readString(props, target.getName(), "name"));
        target.setApi(readString(props, target.getApi(), "api"));
        String baseUrl = readRaw(props, "baseUrl", "base-url");
        if (baseUrl != null && !baseUrl.isBlank()) {
            target.setBaseUrl(baseUrl.trim());
        }
        target.setCredentialId(readString(props, target.getCredentialId(),
                "credentialId", "credential-id"));
        target.setAnonymous(readBoolean(props, target.isAnonymous(), "anonymous"));
        String apiKey = readRaw(props, "apiKey", "api-key");
        if (apiKey != null) {
            target.setApiKey(apiKey);
        }
        target.setThinkingLevel(readEnum(props, ThinkingLevel.class,
                target.getThinkingLevel(), "thinkingLevel", "thinking-level"));
        target.setTemperature(readNullableDouble(props, target.getTemperature(), "temperature"));
        target.setMaxTokens(readNullableInt(props, target.getMaxTokens(),
                "maxTokens", "max-tokens"));
        target.setTtftTimeout(readDuration(props, target.getTtftTimeout(),
                "ttftTimeout", "ttft-timeout"));
    }

    /** Binds {@code ja.agent.compaction.*} settings. */
    private static void bindCompaction(Props props, JaCompactionProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setContextWindowTokens(readInt(props, target.getContextWindowTokens(),
                "contextWindowTokens", "context-window-tokens"));
        target.setOutputReserveTokens(readInt(props, target.getOutputReserveTokens(),
                "outputReserveTokens", "output-reserve-tokens"));
        target.setAutoCompactThreshold(readDouble(props, target.getAutoCompactThreshold(),
                "autoCompactThreshold", "auto-compact-threshold"));
        target.setKeepRecentTurns(readInt(props, target.getKeepRecentTurns(),
                "keepRecentTurns", "keep-recent-turns"));
        target.setKeepRecentTokens(readInt(props, target.getKeepRecentTokens(),
                "keepRecentTokens", "keep-recent-tokens"));
        target.setTargetUtilization(readDouble(props, target.getTargetUtilization(),
                "targetUtilization", "target-utilization"));
        target.setSafetyMarginTokens(readInt(props, target.getSafetyMarginTokens(),
                "safetyMarginTokens", "safety-margin-tokens"));
        bindCompactionPruning(props.getProp("pruning"), target.getPruning());
        bindCompactionSummary(props.getProp("summary"), target.getSummary());
        bindCompactionOverflowRecovery(props.getProp("overflow-recovery"), target.getOverflowRecovery());
        bindCompactionOverflowRecovery(props.getProp("overflowRecovery"), target.getOverflowRecovery());
    }

    /** Binds {@code ja.agent.compaction.pruning.*} settings. */
    private static void bindCompactionPruning(
            Props props, JaCompactionProperties.PruningProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setProtectRecentTokens(readInt(props, target.getProtectRecentTokens(),
                "protectRecentTokens", "protect-recent-tokens"));
        target.setMaxPreviewChars(readInt(props, target.getMaxPreviewChars(),
                "maxPreviewChars", "max-preview-chars"));
    }

    /** Binds {@code ja.agent.compaction.summary.*} settings. */
    private static void bindCompactionSummary(
            Props props, JaCompactionProperties.SummaryProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMode(readEnum(props, JaCompactionProperties.SummaryMode.class,
                target.getMode(), "mode"));
        target.setMaxTokens(readInt(props, target.getMaxTokens(),
                "maxTokens", "max-tokens"));
        target.setMaxCalls(readInt(props, target.getMaxCalls(),
                "maxCalls", "max-calls"));
        target.setModelProvider(readString(props, target.getModelProvider(),
                "modelProvider", "model-provider"));
        target.setModelName(readString(props, target.getModelName(),
                "modelName", "model-name"));
        target.setModelApi(readString(props, target.getModelApi(),
                "modelApi", "model-api"));
        String modelBaseUrl = readRaw(props, "modelBaseUrl", "model-base-url");
        if (modelBaseUrl != null && !modelBaseUrl.isBlank()) {
            target.setModelBaseUrl(modelBaseUrl.trim());
        }
        target.setModelCredentialId(readString(props, target.getModelCredentialId(),
                "modelCredentialId", "model-credential-id"));
        target.setModelAnonymous(readBoolean(props, target.isModelAnonymous(),
                "modelAnonymous", "model-anonymous"));
    }

    /** Binds {@code ja.agent.compaction.overflow-recovery.*} settings. */
    private static void bindCompactionOverflowRecovery(
            Props props, JaCompactionProperties.OverflowRecoveryProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setMaxAttempts(readInt(props, target.getMaxAttempts(),
                "maxAttempts", "max-attempts"));
    }

    /** Binds {@code ja.agent.budget.*} settings. */
    private static void bindBudget(Props props, JaBudgetProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMaxModelCalls(readNullableInt(props, target.getMaxModelCalls(),
                "maxModelCalls", "max-model-calls"));
        target.setMaxToolCalls(readNullableInt(props, target.getMaxToolCalls(),
                "maxToolCalls", "max-tool-calls"));
        target.setMaxInputTokens(readNullableLong(props, target.getMaxInputTokens(),
                "maxInputTokens", "max-input-tokens"));
        target.setMaxOutputTokens(readNullableLong(props, target.getMaxOutputTokens(),
                "maxOutputTokens", "max-output-tokens"));
        target.setMaxTotalTokens(readNullableLong(props, target.getMaxTotalTokens(),
                "maxTotalTokens", "max-total-tokens"));
        target.setMaxActiveDuration(readDuration(props, target.getMaxActiveDuration(),
                "maxActiveDuration", "max-active-duration"));
        target.setDeadline(readInstant(props, target.getDeadline(), "deadline"));
        target.setMaxCostAmount(readBigDecimal(props, target.getMaxCostAmount(),
                "maxCostAmount", "max-cost-amount"));
        target.setMaxCostCurrency(readString(props, target.getMaxCostCurrency(),
                "maxCostCurrency", "max-cost-currency"));
        target.setCostPolicy(readEnum(props, CostPolicy.class, target.getCostPolicy(),
                "costPolicy", "cost-policy"));
    }

    /** Binds {@code ja.agent.tool-execution.*} settings. */
    private static void bindToolExecution(Props props, JaToolExecutionProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setTimeout(readDuration(props, target.getTimeout(), "timeout"));
        target.setMode(readEnum(props, ToolExecutionMode.class, target.getMode(), "mode"));
        target.setMaxConcurrent(readInt(props, target.getMaxConcurrent(),
                "maxConcurrent", "max-concurrent"));
        target.setMaxReplayAttempts(readInt(props, target.getMaxReplayAttempts(),
                "maxReplayAttempts", "max-replay-attempts"));
    }

    /** Binds {@code ja.agent.loop-guard.*} settings. */
    private static void bindLoopGuard(Props props, JaLoopGuardProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setWindowSize(readInt(props, target.getWindowSize(),
                "windowSize", "window-size"));
        target.setRepeatThreshold(readInt(props, target.getRepeatThreshold(),
                "repeatThreshold", "repeat-threshold"));
        target.setConsecutiveFailureThreshold(readInt(props, target.getConsecutiveFailureThreshold(),
                "consecutiveFailureThreshold", "consecutive-failure-threshold"));
        Set<String> exempt = readSet(props, "exemptTools", "exempt-tools");
        if (exempt != null) {
            target.setExemptTools(exempt);
        }
    }

    /** Binds {@code ja.agent.prompt-cache.*} settings. */
    private static void bindPromptCache(Props props, JaPromptCacheProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMode(readEnum(props, PromptCachePolicy.Mode.class, target.getMode(), "mode"));
        target.setCacheKey(readString(props, target.getCacheKey(), "cacheKey", "cache-key"));
        target.setRetention(readString(props, target.getRetention(), "retention"));
        target.setCacheSystemPrompt(readBoolean(props, target.isCacheSystemPrompt(),
                "cacheSystemPrompt", "cache-system-prompt"));
        target.setCacheTools(readBoolean(props, target.isCacheTools(),
                "cacheTools", "cache-tools"));
        target.setCacheHistoryBreakpoint(readBoolean(props, target.isCacheHistoryBreakpoint(),
                "cacheHistoryBreakpoint", "cache-history-breakpoint"));
    }

    /** Binds {@code ja.agent.admission.*} settings. */
    private static void bindAdmission(Props props, JaAdmissionProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMaxGlobalConcurrentRuns(readInt(props, target.getMaxGlobalConcurrentRuns(),
                "maxGlobalConcurrentRuns", "max-global-concurrent-runs"));
        target.setMaxTenantConcurrentRuns(readInt(props, target.getMaxTenantConcurrentRuns(),
                "maxTenantConcurrentRuns", "max-tenant-concurrent-runs"));
        target.setMaxConcurrentToolsPerRun(readInt(props, target.getMaxConcurrentToolsPerRun(),
                "maxConcurrentToolsPerRun", "max-concurrent-tools-per-run"));
        target.setMaxGlobalConcurrentTools(readInt(props, target.getMaxGlobalConcurrentTools(),
                "maxGlobalConcurrentTools", "max-global-concurrent-tools"));
        target.setAcquireTimeout(readDuration(props, target.getAcquireTimeout(),
                "acquireTimeout", "acquire-timeout"));
    }

    /** Binds {@code ja.agent.pending-queue.*} settings. */
    private static void bindPendingQueue(Props props, JaPendingQueueProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMaxItems(readInt(props, target.getMaxItems(), "maxItems", "max-items"));
        target.setMaxBytes(readLong(props, target.getMaxBytes(), "maxBytes", "max-bytes"));
    }

    /** Binds {@code ja.agent.http.*} settings. */
    private static void bindHttp(Props props, JaHttpProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setConnectTimeout(readDuration(props, target.getConnectTimeout(),
                "connectTimeout", "connect-timeout"));
        target.setReadTimeout(readDuration(props, target.getReadTimeout(),
                "readTimeout", "read-timeout"));
        target.setWriteTimeout(readDuration(props, target.getWriteTimeout(),
                "writeTimeout", "write-timeout"));
        target.setCallTimeout(readDuration(props, target.getCallTimeout(),
                "callTimeout", "call-timeout"));
        target.setMaxRequests(readInt(props, target.getMaxRequests(),
                "maxRequests", "max-requests"));
        target.setMaxRequestsPerHost(readInt(props, target.getMaxRequestsPerHost(),
                "maxRequestsPerHost", "max-requests-per-host"));
        target.setMaxIdleConnections(readInt(props, target.getMaxIdleConnections(),
                "maxIdleConnections", "max-idle-connections"));
        target.setKeepAliveDuration(readDuration(props, target.getKeepAliveDuration(),
                "keepAliveDuration", "keep-alive-duration"));
    }

    /** Binds {@code ja.agent.sse.*} settings. */
    private static void bindSse(Props props, JaSseProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setBufferSize(readInt(props, target.getBufferSize(), "bufferSize", "buffer-size"));
        target.setHeartbeatInterval(readDuration(props, target.getHeartbeatInterval(),
                "heartbeatInterval", "heartbeat-interval"));
        target.setMaxTimeout(readDuration(props, target.getMaxTimeout(),
                "maxTimeout", "max-timeout"));
        target.setJournalPollInterval(readDuration(props, target.getJournalPollInterval(),
                "journalPollInterval", "journal-poll-interval"));
    }

    /** Binds {@code ja.agent.retry.*} settings. */
    private static void bindRetry(Props props, JaRetryProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMaxAttempts(readInt(props, target.getMaxAttempts(),
                "maxAttempts", "max-attempts"));
        target.setInitialDelay(readDuration(props, target.getInitialDelay(),
                "initialDelay", "initial-delay"));
        target.setMaxDelay(readDuration(props, target.getMaxDelay(),
                "maxDelay", "max-delay"));
    }

    /** Binds {@code ja.agent.observability.*} settings. */
    private static void bindObservability(Props props, JaObservabilityProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setMetricsEnabled(readBoolean(props, target.isMetricsEnabled(),
                "metricsEnabled", "metrics-enabled"));
        target.setTracingEnabled(readBoolean(props, target.isTracingEnabled(),
                "tracingEnabled", "tracing-enabled"));
        target.setHistogramEnabled(readBoolean(props, target.isHistogramEnabled(),
                "histogramEnabled", "histogram-enabled"));
        Set<String> providers = readSet(props, "allowedProviders", "allowed-providers");
        if (providers != null) {
            target.setAllowedProviders(providers);
        }
        Set<String> models = readSet(props, "allowedModels", "allowed-models");
        if (models != null) {
            target.setAllowedModels(models);
        }
        Set<String> toolNames = readSet(props, "allowedToolNames", "allowed-tool-names");
        if (toolNames != null) {
            target.setAllowedToolNames(toolNames);
        }
    }

    /** Binds {@code ja.agent.approval.*} settings. */
    private static void bindApproval(Props props, JaApprovalProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setTimeout(readDuration(props, target.getTimeout(), "timeout"));
        target.setPolicyRevision(readString(props, target.getPolicyRevision(),
                "policyRevision", "policy-revision"));
        Set<String> requiredTools = readSet(props, "requiredTools", "required-tools");
        if (requiredTools != null) {
            target.setRequiredTools(requiredTools);
        }
    }

    /** Binds {@code ja.agent.subrun.*} settings. */
    private static void bindSubrun(Props props, JaSubrunProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMaxDepth(readInt(props, target.getMaxDepth(), "maxDepth", "max-depth"));
        target.setMaxConcurrentChildren(readInt(props, target.getMaxConcurrentChildren(),
                "maxConcurrentChildren", "max-concurrent-children"));
        target.setInheritAttachments(readBoolean(props, target.isInheritAttachments(),
                "inheritAttachments", "inherit-attachments"));
        target.setEnableSubtaskTool(readBoolean(props, target.isEnableSubtaskTool(),
                "enableSubtaskTool", "enable-subtask-tool"));
        Set<String> allowedTools = readSet(props, "allowedTools", "allowed-tools");
        if (allowedTools != null) {
            target.setAllowedTools(allowedTools);
        }
    }

    /** Binds {@code ja.agent.attachments.*} settings. */
    private static void bindAttachments(Props props, JaAttachmentProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setMaxFileBytes(readLong(props, target.getMaxFileBytes(),
                "maxFileBytes", "max-file-bytes"));
        target.setMaxRequestBytes(readLong(props, target.getMaxRequestBytes(),
                "maxRequestBytes", "max-request-bytes"));
        target.setMaxAttachmentsPerMessage(readInt(props, target.getMaxAttachmentsPerMessage(),
                "maxAttachmentsPerMessage", "max-attachments-per-message"));
        target.setMaxAttachmentsPerRequest(readInt(props, target.getMaxAttachmentsPerRequest(),
                "maxAttachmentsPerRequest", "max-attachments-per-request"));
    }

    /** Binds {@code ja.agent.guardrail.*} settings. */
    private static void bindGuardrail(Props props, JaGuardrailProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setPromptInjectionEnabled(readBoolean(props, target.isPromptInjectionEnabled(),
                "promptInjectionEnabled", "prompt-injection-enabled"));
        target.setPromptInjectionMode(readEnum(props, PromptInjectionGuardrail.Mode.class,
                target.getPromptInjectionMode(), "promptInjectionMode", "prompt-injection-mode"));
        target.setPiiRedactionEnabled(readBoolean(props, target.isPiiRedactionEnabled(),
                "piiRedactionEnabled", "pii-redaction-enabled"));
        target.setMaxInputChars(readNullableInt(props, target.getMaxInputChars(),
                "maxInputChars", "max-input-chars"));
        target.setMaxOutputChars(readNullableInt(props, target.getMaxOutputChars(),
                "maxOutputChars", "max-output-chars"));
        target.setMaxOutputGuardRetries(readInt(props, target.getMaxOutputGuardRetries(),
                "maxOutputGuardRetries", "max-output-guard-retries"));
    }

    /** Binds {@code ja.agent.tool-output.*} settings. */
    private static void bindToolOutput(Props props, JaToolOutputProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        bindToolOutputOffload(props.getProp("offload"), target.getOffload());
    }

    /** Binds {@code ja.agent.tool-output.offload.*} settings. */
    private static void bindToolOutputOffload(
            Props props, JaToolOutputProperties.OffloadProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setMaxBytes(readInt(props, target.getMaxBytes(), "maxBytes", "max-bytes"));
        target.setMaxLines(readInt(props, target.getMaxLines(), "maxLines", "max-lines"));
        target.setPreviewLines(readInt(props, target.getPreviewLines(),
                "previewLines", "preview-lines"));
        target.setPreviewBytes(readInt(props, target.getPreviewBytes(),
                "previewBytes", "preview-bytes"));
        target.setMaxEntries(readInt(props, target.getMaxEntries(),
                "maxEntries", "max-entries"));
        target.setMaxTotalBytes(readLong(props, target.getMaxTotalBytes(),
                "maxTotalBytes", "max-total-bytes"));
    }

    /** Binds {@code ja.agent.blob.*} settings. */
    private static void bindBlob(Props props, JaBlobProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        bindBlobS3(props.getProp("s3"), target.getS3());
    }

    /** Binds {@code ja.agent.blob.s3.*} settings without logging or exposing credentials. */
    private static void bindBlobS3(Props props, JaS3BlobProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        target.setBucket(readString(props, target.getBucket(), "bucket"));
        target.setPrefix(readString(props, target.getPrefix(), "prefix"));
        target.setRegion(readString(props, target.getRegion(), "region"));
        String endpointOverride = readRaw(props, "endpointOverride", "endpoint-override");
        if (endpointOverride != null && !endpointOverride.isBlank()) {
            target.setEndpointOverride(endpointOverride.trim());
        }
        target.setForcePathStyle(readBoolean(props, target.isForcePathStyle(),
                "forcePathStyle", "force-path-style"));
        String accessKeyId = readRaw(props, "accessKeyId", "access-key-id");
        if (accessKeyId != null) {
            target.setAccessKeyId(accessKeyId);
        }
        String secretAccessKey = readRaw(props, "secretAccessKey", "secret-access-key");
        if (secretAccessKey != null) {
            target.setSecretAccessKey(secretAccessKey);
        }
        target.setRequestTimeout(readDuration(props, target.getRequestTimeout(),
                "requestTimeout", "request-timeout"));
        target.setMaxObjectBytes(readLong(props, target.getMaxObjectBytes(),
                "maxObjectBytes", "max-object-bytes"));
    }

    /** Binds {@code ja.agent.redis.*} settings without logging or exposing credentials. */
    private static void bindRedis(Props props, JaRedisProperties target) {
        if (props == null || props.isEmpty()) {
            return;
        }
        target.setEnabled(readBoolean(props, target.isEnabled(), "enabled"));
        String uri = readRaw(props, "uri");
        if (uri != null && !uri.isBlank()) {
            target.setUri(uri.trim());
        }
        target.setHost(readString(props, target.getHost(), "host"));
        target.setPort(readInt(props, target.getPort(), "port"));
        String password = readRaw(props, "password");
        if (password != null) {
            target.setPassword(password);
        }
        target.setDatabase(readInt(props, target.getDatabase(), "database"));
        target.setSsl(readBoolean(props, target.isSsl(), "ssl"));
        target.setKeyPrefix(readString(props, target.getKeyPrefix(), "keyPrefix", "key-prefix"));
        target.setConnectTimeout(readDuration(props, target.getConnectTimeout(),
                "connectTimeout", "connect-timeout"));
        target.setSocketTimeout(readDuration(props, target.getSocketTimeout(),
                "socketTimeout", "socket-timeout"));
        target.setPermitTtl(readDuration(props, target.getPermitTtl(),
                "permitTtl", "permit-ttl"));
        target.setMaxTotalConnections(readInt(props, target.getMaxTotalConnections(),
                "maxTotalConnections", "max-total-connections"));
        target.setLiveEventsEnabled(readBoolean(props, target.isLiveEventsEnabled(),
                "liveEventsEnabled", "live-events-enabled"));
        target.setAdmissionEnabled(readBoolean(props, target.isAdmissionEnabled(),
                "admissionEnabled", "admission-enabled"));
    }
}
