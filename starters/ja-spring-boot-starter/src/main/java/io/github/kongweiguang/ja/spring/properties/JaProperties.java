/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.properties;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * External Spring Boot configuration for the Ja 1.0 agent runtime.
 *
 * <p>All framework-neutral defaults, limits, and redaction invariants converge through
 * {@link #toRuntimeSettings()} so Spring Boot and Solon starters bind onto the exact same core
 * {@link RuntimeSettings} contract. Cohesive nested groups live in dedicated top-level classes in
 * this package while thin nested subclasses preserve full source compatibility for existing callers.
 *
 * @author kongweiguang
 */
@ConfigurationProperties(prefix = "ja.agent")
public class JaProperties {
    private static final int DEFAULT_MAX_TOKENS = 4_096;

    private boolean enabled = true;
    @NestedConfigurationProperty
    private final ModelProperties model = new ModelProperties();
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
    @NestedConfigurationProperty
    private final StoreProperties store = new StoreProperties();
    @NestedConfigurationProperty
    private final CompactionProperties compaction = new CompactionProperties();
    @NestedConfigurationProperty
    private final RetryProperties retry = new RetryProperties();
    @NestedConfigurationProperty
    private final BudgetProperties budget = new BudgetProperties();
    @NestedConfigurationProperty
    private final ToolExecutionProperties toolExecution = new ToolExecutionProperties();
    @NestedConfigurationProperty
    private final LoopGuardProperties loopGuard = new LoopGuardProperties();
    @NestedConfigurationProperty
    private final PromptCacheProperties promptCache = new PromptCacheProperties();
    @NestedConfigurationProperty
    private final AdmissionProperties admission = new AdmissionProperties();
    @NestedConfigurationProperty
    private final PendingQueueProperties pendingQueue = new PendingQueueProperties();
    @NestedConfigurationProperty
    private final HttpProperties http = new HttpProperties();
    @NestedConfigurationProperty
    private final SseProperties sse = new SseProperties();
    @NestedConfigurationProperty
    private final ObservabilityProperties observability = new ObservabilityProperties();
    @NestedConfigurationProperty
    private final ApprovalProperties approval = new ApprovalProperties();
    @NestedConfigurationProperty
    private final SubrunProperties subrun = new SubrunProperties();
    @NestedConfigurationProperty
    private final AttachmentProperties attachments = new AttachmentProperties();
    @NestedConfigurationProperty
    private final JaGuardrailProperties guardrail = new JaGuardrailProperties();
    @NestedConfigurationProperty
    private final JaToolOutputProperties toolOutput = new JaToolOutputProperties();
    @NestedConfigurationProperty
    private final JaBlobProperties blob = new JaBlobProperties();

    /**
     * Converts these mutable Spring-bound properties into an immutable, validated core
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
        int resolvedMaxTokens = model.getMaxTokens() == null ? DEFAULT_MAX_TOKENS : model.getMaxTokens();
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

    /** Returns whether auto-configuration is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether auto-configuration is enabled. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns model route and request settings. */
    public ModelProperties getModel() {
        return model;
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
     * from {@link #getStore()}.
     */
    public Boolean getAutoRecovery() {
        return autoRecovery;
    }

    /**
     * Sets whether background recovery scanning starts automatically with the runtime ({@code null}
     * defaults to {@code true} for {@link StoreType#JDBC} and {@code false} otherwise).
     */
    public void setAutoRecovery(Boolean autoRecovery) {
        this.autoRecovery = autoRecovery;
    }

    /**
     * Resolves the effective auto-recovery flag using store-aware defaults when unspecified:
     * durable {@link StoreType#JDBC} defaults to {@code true}, while local stores default to
     * {@code false}.
     */
    public boolean resolveAutoRecovery() {
        return autoRecovery != null ? autoRecovery : store.getType() == StoreType.JDBC;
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

    /** Returns session storage settings. */
    public StoreProperties getStore() {
        return store;
    }

    /** Returns compaction settings. */
    public CompactionProperties getCompaction() {
        return compaction;
    }

    /** Returns provider retry settings. */
    public RetryProperties getRetry() {
        return retry;
    }

    /** Returns default cumulative run budget settings. */
    public BudgetProperties getBudget() {
        return budget;
    }

    /** Returns tool execution timeout, concurrency, and replay settings. */
    public ToolExecutionProperties getToolExecution() {
        return toolExecution;
    }

    /** Returns loop-detection guard settings. */
    public LoopGuardProperties getLoopGuard() {
        return loopGuard;
    }

    /** Returns provider-neutral prompt-cache settings. */
    public PromptCacheProperties getPromptCache() {
        return promptCache;
    }

    /** Returns concurrency admission control settings. */
    public AdmissionProperties getAdmission() {
        return admission;
    }

    /** Returns memory bounds enforced on pending steering and follow-up queues. */
    public PendingQueueProperties getPendingQueue() {
        return pendingQueue;
    }

    /** Returns OkHttp provider transport timeout, dispatcher, and connection-pool settings. */
    public HttpProperties getHttp() {
        return http;
    }

    /** Returns SSE delivery buffer, heartbeat, poll interval, and maximum lifetime settings. */
    public SseProperties getSse() {
        return sse;
    }

    /** Returns optional observability middleware settings. */
    public ObservabilityProperties getObservability() {
        return observability;
    }

    /** Returns approval policy settings. */
    public ApprovalProperties getApproval() {
        return approval;
    }

    /** Returns sub-run policy settings. */
    public SubrunProperties getSubrun() {
        return subrun;
    }

    /** Returns attachment budget settings. */
    public AttachmentProperties getAttachments() {
        return attachments;
    }

    /** Returns input/output content guardrail settings. */
    public JaGuardrailProperties getGuardrail() {
        return guardrail;
    }

    /** Returns tool-output offloading and projection settings. */
    public JaToolOutputProperties getToolOutput() {
        return toolOutput;
    }

    /** Returns external attachment blob storage settings. */
    public JaBlobProperties getBlob() {
        return blob;
    }

    /** Supported built-in agent store types (legacy {@code ja.agent.store.type}). */
    public enum StoreType {
        /** Keep sessions in process memory. */
        MEMORY,
        /** Persist one JSONL file per session. */
        JSONL,
        /** Persist via {@code ja-store-local} ({@code LocalStorageBundle}). */
        LOCAL,
        /** Persist sessions, runs, checkpoints, and journals via optional {@code ja-store-jdbc}. */
        JDBC
    }

    /** Compatibility subtype preserving {@code JaProperties.ModelProperties}. */
    public static class ModelProperties extends JaModelProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.StoreProperties}. */
    public static class StoreProperties extends JaStoreProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.BudgetProperties}. */
    public static class BudgetProperties extends JaBudgetProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.ToolExecutionProperties}. */
    public static class ToolExecutionProperties extends JaToolExecutionProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.LoopGuardProperties}. */
    public static class LoopGuardProperties extends JaLoopGuardProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.PromptCacheProperties}. */
    public static class PromptCacheProperties extends JaPromptCacheProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.AdmissionProperties}. */
    public static class AdmissionProperties extends JaAdmissionProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.PendingQueueProperties}. */
    public static class PendingQueueProperties extends JaPendingQueueProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.HttpProperties}. */
    public static class HttpProperties extends JaHttpProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.SseProperties}. */
    public static class SseProperties extends JaSseProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.CompactionProperties}. */
    public static class CompactionProperties extends JaCompactionProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.RetryProperties}. */
    public static class RetryProperties extends JaRetryProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.ObservabilityProperties}. */
    public static class ObservabilityProperties extends JaObservabilityProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.ApprovalProperties}. */
    public static class ApprovalProperties extends JaApprovalProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.SubrunProperties}. */
    public static class SubrunProperties extends JaSubrunProperties {
    }

    /** Compatibility subtype preserving {@code JaProperties.AttachmentProperties}. */
    public static class AttachmentProperties extends JaAttachmentProperties {
    }
}
