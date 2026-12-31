/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import java.time.Duration;

/**
 * Framework-neutral external configuration for the Ja 1.0 agent runtime bound under
 * {@code ja.agent.*}.
 *
 * <p>Shared directly by both Spring Boot ({@code @Bean @ConfigurationProperties}) and Solon
 * ({@code JaPropertiesBinder}) starters so defaults, nested groups, and
 * {@link #toRuntimeSettings()} stay in one place with zero wrapper subclasses.
 *
 * @author kongweiguang
 */
public class JaProperties {
    /** Fallback maximum output token bound when {@code model.maxTokens} is unset. */
    public static final int DEFAULT_MAX_TOKENS = 4_096;

    private boolean enabled = true;
    private String systemPrompt = "";
    private String defaultProfile;
    private int maxTurns = 16;
    private Duration shutdownTimeout = Duration.ofSeconds(15L);
    private Duration executingClaimLease = Duration.ofSeconds(60L);
    private Boolean autoRecovery;
    private Duration recoveryInterval = AgentRuntime.DEFAULT_RECOVERY_INTERVAL;
    private int maxCachedSessions = AgentRuntime.DEFAULT_MAX_CACHED_SESSIONS;
    private QueueDrainMode steeringMode = QueueDrainMode.ONE_AT_A_TIME;
    private QueueDrainMode followUpMode = QueueDrainMode.ONE_AT_A_TIME;

    private final JaModelProperties model = new JaModelProperties();
    private final JaCompactionProperties compaction = new JaCompactionProperties();
    private final JaRetryProperties retry = new JaRetryProperties();
    private final JaBudgetProperties budget = new JaBudgetProperties();
    private final JaToolExecutionProperties toolExecution = new JaToolExecutionProperties();
    private final JaLoopGuardProperties loopGuard = new JaLoopGuardProperties();
    private final JaPromptCacheProperties promptCache = new JaPromptCacheProperties();
    private final JaAdmissionProperties admission = new JaAdmissionProperties();
    private final JaPendingQueueProperties pendingQueue = new JaPendingQueueProperties();
    private final JaHttpProperties http = new JaHttpProperties();
    private final JaSseProperties sse = new JaSseProperties();
    private final JaObservabilityProperties observability = new JaObservabilityProperties();
    private final JaApprovalProperties approval = new JaApprovalProperties();
    private final JaSubrunProperties subrun = new JaSubrunProperties();
    private final JaAttachmentProperties attachments = new JaAttachmentProperties();
    private final JaGuardrailProperties guardrail = new JaGuardrailProperties();
    private final JaToolOutputProperties toolOutput = new JaToolOutputProperties();
    private final JaBlobProperties blob = new JaBlobProperties();
    private final JaRedisProperties redis = new JaRedisProperties();

    /**
     * Converts bound starter properties into an immutable, validated core
     * {@link RuntimeSettings} snapshot.
     *
     * <p>Centralizing the conversion prevents Spring Boot and Solon starters from drifting on
     * defaults, policy validation, or secret redaction.
     *
     * @return immutable framework-neutral runtime settings
     */
    public RuntimeSettings toRuntimeSettings() {
        ContextBudget contextBudget = compaction.toContextBudget();
        ContextPolicy contextPolicy = compaction.toContextPolicy(contextBudget);
        int resolvedMaxTokens = model.getMaxTokens() == null
                ? DEFAULT_MAX_TOKENS
                : model.getMaxTokens();
        return RuntimeSettings.builder()
                .provider(model.getProvider())
                .model(model.getName())
                .baseUrl(model.getBaseUrl())
                .credentialId(model.getCredentialId())
                .anonymous(model.isAnonymous())
                .apiKey(model.getApiKey())
                .apiProtocol(model.getApi())
                .systemPrompt(systemPrompt)
                .thinkingLevel(model.getThinkingLevel())
                .temperature(model.getTemperature())
                .maxTokens(resolvedMaxTokens)
                .ttftTimeout(model.getTtftTimeout())
                .maxTurns(maxTurns)
                .contextBudget(contextBudget)
                .contextPolicy(contextPolicy)
                .runBudget(budget.toRunBudget())
                .toolExecutionPolicy(toolExecution.toToolExecutionPolicy())
                .loopGuardPolicy(loopGuard.toLoopGuardPolicy())
                .promptCachePolicy(promptCache.toPromptCachePolicy())
                .admissionPolicy(admission.toExecutionAdmissionPolicy())
                .httpOptions(http.toTransportOptions())
                .shutdownTimeout(shutdownTimeout)
                .executingClaimLease(executingClaimLease)
                .sseBufferSize(sse.getBufferSize())
                .sseHeartbeatInterval(sse.getHeartbeatInterval())
                .sseMaxTimeout(sse.getMaxTimeout())
                .build();
    }

    /** Builds the unified {@link ContextPolicy} while clamping reserves for small test windows. */
    public ContextPolicy toContextPolicy() {
        return compaction.toContextPolicy(compaction.toContextBudget());
    }

    /** Returns whether auto-configuration is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether auto-configuration is enabled. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns the base system prompt. */
    public String getSystemPrompt() {
        return systemPrompt;
    }

    /** Sets the base system prompt. */
    public void setSystemPrompt(String systemPrompt) {
        this.systemPrompt = systemPrompt;
    }

    /** Returns the optional default profile identifier selected when a run omits {@code profileId}. */
    public String getDefaultProfile() {
        return defaultProfile;
    }

    /** Sets the optional default profile identifier. */
    public void setDefaultProfile(String defaultProfile) {
        this.defaultProfile = defaultProfile;
    }

    /** Returns the maximum number of model turns in one run. */
    public int getMaxTurns() {
        return maxTurns;
    }

    /** Sets the maximum number of model turns in one run. */
    public void setMaxTurns(int maxTurns) {
        this.maxTurns = maxTurns;
    }

    /** Returns the finite deadline applied when closing the runtime and its sessions. */
    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    /** Sets the finite deadline applied when closing the runtime and its sessions. */
    public void setShutdownTimeout(Duration shutdownTimeout) {
        this.shutdownTimeout = shutdownTimeout;
    }

    /** Returns the active execution lease duration used for ownership fencing. */
    public Duration getExecutingClaimLease() {
        return executingClaimLease;
    }

    /** Sets the active execution lease duration used for ownership fencing. */
    public void setExecutingClaimLease(Duration executingClaimLease) {
        this.executingClaimLease = executingClaimLease;
    }

    /**
     * Returns the explicit auto-recovery setting, or {@code null} when resolved automatically
     * from the active {@code AgentStore} implementation ({@code true} for JDBC, {@code false}
     * otherwise).
     */
    public Boolean getAutoRecovery() {
        return autoRecovery;
    }

    /**
     * Sets whether background recovery scanning starts automatically with the runtime ({@code null}
     * defaults to {@code true} for JDBC stores and {@code false} otherwise).
     */
    public void setAutoRecovery(Boolean autoRecovery) {
        this.autoRecovery = autoRecovery;
    }

    /** Returns the sweep interval used when background recovery scanning is enabled. */
    public Duration getRecoveryInterval() {
        return recoveryInterval;
    }

    /** Sets the sweep interval used when background recovery scanning is enabled. */
    public void setRecoveryInterval(Duration recoveryInterval) {
        this.recoveryInterval = recoveryInterval;
    }

    /** Returns the maximum number of idle session facades cached in memory. */
    public int getMaxCachedSessions() {
        return maxCachedSessions;
    }

    /** Sets the maximum number of idle session facades cached in memory. */
    public void setMaxCachedSessions(int maxCachedSessions) {
        this.maxCachedSessions = maxCachedSessions;
    }

    /** Returns the tool execution mode, delegating to {@link #getToolExecution()} as the single source. */
    public ToolExecutionMode getToolExecutionMode() {
        return toolExecution.getMode();
    }

    /** Sets the tool execution mode on {@link #getToolExecution()} so top-level and nested keys stay aligned. */
    public void setToolExecutionMode(ToolExecutionMode toolExecutionMode) {
        toolExecution.setMode(toolExecutionMode);
    }

    /** Returns the inner-loop steering queue policy. */
    public QueueDrainMode getSteeringMode() {
        return steeringMode;
    }

    /** Sets the inner-loop steering queue policy. */
    public void setSteeringMode(QueueDrainMode steeringMode) {
        this.steeringMode = steeringMode;
    }

    /** Returns the outer-loop follow-up queue policy. */
    public QueueDrainMode getFollowUpMode() {
        return followUpMode;
    }

    /** Sets the outer-loop follow-up queue policy. */
    public void setFollowUpMode(QueueDrainMode followUpMode) {
        this.followUpMode = followUpMode;
    }

    /** Returns model route and request settings. */
    public JaModelProperties getModel() {
        return model;
    }

    /** Returns compaction settings. */
    public JaCompactionProperties getCompaction() {
        return compaction;
    }

    /** Returns provider retry settings. */
    public JaRetryProperties getRetry() {
        return retry;
    }

    /** Returns default cumulative run budget settings. */
    public JaBudgetProperties getBudget() {
        return budget;
    }

    /** Returns tool execution timeout, concurrency, and replay settings. */
    public JaToolExecutionProperties getToolExecution() {
        return toolExecution;
    }

    /** Returns loop-detection guard settings. */
    public JaLoopGuardProperties getLoopGuard() {
        return loopGuard;
    }

    /** Returns provider-neutral prompt-cache settings. */
    public JaPromptCacheProperties getPromptCache() {
        return promptCache;
    }

    /** Returns concurrency admission control settings. */
    public JaAdmissionProperties getAdmission() {
        return admission;
    }

    /** Returns memory bounds enforced on pending steering and follow-up queues. */
    public JaPendingQueueProperties getPendingQueue() {
        return pendingQueue;
    }

    /** Returns OkHttp provider transport timeout, dispatcher, and connection-pool settings. */
    public JaHttpProperties getHttp() {
        return http;
    }

    /** Returns SSE delivery buffer, heartbeat, poll interval, and maximum lifetime settings. */
    public JaSseProperties getSse() {
        return sse;
    }

    /** Returns optional observability middleware settings. */
    public JaObservabilityProperties getObservability() {
        return observability;
    }

    /** Returns approval policy settings. */
    public JaApprovalProperties getApproval() {
        return approval;
    }

    /** Returns sub-run policy settings. */
    public JaSubrunProperties getSubrun() {
        return subrun;
    }

    /** Returns attachment budget settings. */
    public JaAttachmentProperties getAttachments() {
        return attachments;
    }

    /** Returns input/output content guardrail settings under {@code ja.agent.guardrail.*}. */
    public JaGuardrailProperties getGuardrail() {
        return guardrail;
    }

    /** Returns tool-output offloading and projection settings under {@code ja.agent.tool-output.*}. */
    public JaToolOutputProperties getToolOutput() {
        return toolOutput;
    }

    /** Returns external attachment blob storage settings under {@code ja.agent.blob.*}. */
    public JaBlobProperties getBlob() {
        return blob;
    }

    /** Returns optional Redis cluster extension settings under {@code ja.agent.redis.*}. */
    public JaRedisProperties getRedis() {
        return redis;
    }
}
