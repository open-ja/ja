/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionMode;
import java.time.Duration;
import org.noear.solon.core.Props;

/**
 * External configuration for the Ja 1.0 agent runtime in Solon applications.
 *
 * <p>Binding runs explicitly over Solon {@link Props} via {@link JaAgentPropertiesBinder} so
 * camelCase and kebab-case keys work identically even when applications depend only on bare
 * {@code org.noear:solon}. Nested classes preserve full source and binary compatibility with
 * previous releases while cohesive implementations live in sibling property classes.
 *
 * @author kongweiguang
 */
public class JaAgentProperties {
    private static final int DEFAULT_MAX_TOKENS = 4_096;

    private boolean enabled = true;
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
    private final StoreProperties store = new StoreProperties();
    private final CompactionProperties compaction = new CompactionProperties();
    private final BudgetProperties budget = new BudgetProperties();
    private final ToolExecutionProperties toolExecution = new ToolExecutionProperties();
    private final LoopGuardProperties loopGuard = new LoopGuardProperties();
    private final PromptCacheProperties promptCache = new PromptCacheProperties();
    private final AdmissionProperties admission = new AdmissionProperties();
    private final PendingQueueProperties pendingQueue = new PendingQueueProperties();
    private final HttpProperties http = new HttpProperties();
    private final SseProperties sse = new SseProperties();
    private final RetryProperties retry = new RetryProperties();
    private final ObservabilityProperties observability = new ObservabilityProperties();
    private final ApprovalProperties approval = new ApprovalProperties();
    private final SubrunProperties subrun = new SubrunProperties();
    private final AttachmentProperties attachments = new AttachmentProperties();
    private final GuardrailProperties guardrail = new GuardrailProperties();
    private final ToolOutputProperties toolOutput = new ToolOutputProperties();
    private final BlobProperties blob = new BlobProperties();

    /**
     * Binds {@code ja.agent.*} keys from the root Solon {@link Props} container.
     *
     * @param rootProps root application properties; may be {@code null} for defaults
     * @return bound properties instance
     */
    public static JaAgentProperties bind(Props rootProps) {
        if (rootProps == null) {
            return new JaAgentProperties();
        }
        PropsBindingSupport.rejectObsoleteRoutingProperties(rootProps, "ja.agent.");
        return bindPrefix(rootProps.getProp("ja.agent"));
    }

    /**
     * Binds keys relative to an already-scoped {@code ja.agent} {@link Props} slice.
     *
     * @param jaProps scoped properties slice; may be {@code null} for defaults
     * @return bound properties instance
     */
    public static JaAgentProperties bindPrefix(Props jaProps) {
        return JaAgentPropertiesBinder.bindPrefix(jaProps);
    }

    /**
     * Converts bound Solon properties into core's immutable validated {@link RuntimeSettings}.
     *
     * @return validated runtime settings snapshot with redacted {@code toString()}
     */
    public RuntimeSettings toRuntimeSettings() {
        ContextPolicy contextPolicy = toContextPolicy();
        int effectiveMaxTokens = model.getMaxTokens() != null
                ? model.getMaxTokens()
                : DEFAULT_MAX_TOKENS;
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
                .maxTokens(effectiveMaxTokens)
                .ttftTimeout(model.getTtftTimeout())
                .maxTurns(maxTurns)
                .contextBudget(contextPolicy.budget())
                .contextPolicy(contextPolicy)
                .runBudget(budget.toRunBudget())
                .toolExecutionPolicy(toolExecution.toToolExecutionPolicy())
                .loopGuardPolicy(loopGuard.toLoopGuardPolicy())
                .promptCachePolicy(promptCache.toPromptCachePolicy())
                .admissionPolicy(admission.toAdmissionPolicy())
                .httpOptions(http.toTransportOptions())
                .shutdownTimeout(shutdownTimeout)
                .executingClaimLease(executingClaimLease)
                .sseBufferSize(sse.getBufferSize())
                .sseHeartbeatInterval(sse.getHeartbeatInterval())
                .sseMaxTimeout(sse.getMaxTimeout())
                .build();
    }

    /**
     * Builds the unified {@link ContextPolicy} while clamping token reserves so small test windows
     * satisfy compaction invariants without throwing.
     */
    public ContextPolicy toContextPolicy() {
        ContextBudget contextBudget = new ContextBudget(
                compaction.getContextWindowTokens(),
                compaction.getOutputReserveTokens(),
                compaction.getAutoCompactThreshold(),
                compaction.getKeepRecentTurns());
        int usable = contextBudget.usableInputTokens();
        int safetyMargin = compaction.getSafetyMarginTokens() < 0
                ? compaction.getSafetyMarginTokens()
                : Math.min(compaction.getSafetyMarginTokens(), usable / 10);
        int keepRecent = compaction.getKeepRecentTokens() <= 0
                ? compaction.getKeepRecentTokens()
                : Math.min(compaction.getKeepRecentTokens(), Math.max(1, usable / 2));
        double rawTarget = compaction.getTargetUtilization();
        double targetUtil = Double.isFinite(rawTarget) && rawTarget > 0.0 && rawTarget <= 1.0
                ? Math.min(rawTarget, contextBudget.autoCompactThreshold())
                : rawTarget;
        int rawProtected = compaction.getPruning().getProtectRecentTokens();
        int protectedTools = rawProtected < 0
                ? rawProtected
                : Math.min(rawProtected, usable / 4);
        int rawMaxSummary = compaction.getSummary().getMaxTokens();
        int maxSummaryCap = Math.max(1, Math.max(contextBudget.outputReserveTokens(), usable / 4));
        int maxSummary = rawMaxSummary <= 0
                ? rawMaxSummary
                : Math.max(1, Math.min(rawMaxSummary, maxSummaryCap));
        return new ContextPolicy(
                contextBudget,
                compaction.isEnabled(),
                safetyMargin,
                keepRecent,
                targetUtil,
                protectedTools,
                maxSummary,
                compaction.getSummary().getMaxCalls(),
                compaction.getPruning().isEnabled(),
                compaction.getOverflowRecovery().isEnabled(),
                compaction.getOverflowRecovery().getMaxAttempts());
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

    /** Returns the optional default registered profile identifier. */
    public String getDefaultProfile() {
        return defaultProfile;
    }

    /** Sets the optional default registered profile identifier. */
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

    /** Returns the lease duration for active execution claims. */
    public Duration getExecutingClaimLease() {
        return executingClaimLease;
    }

    /** Sets the lease duration for active execution claims. */
    public void setExecutingClaimLease(Duration executingClaimLease) {
        this.executingClaimLease = executingClaimLease;
    }

    /**
     * Returns the explicit auto-recovery setting, or {@code null} when resolved automatically from
     * {@link #getStore()}.
     */
    public Boolean getAutoRecovery() {
        return autoRecovery;
    }

    /**
     * Sets whether automatic background recovery scanning starts on build ({@code null} defaults to
     * {@code true} for {@link StoreType#JDBC} and {@code false} otherwise).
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

    /** Returns the sweep interval for automatic recovery scanning. */
    public Duration getRecoveryInterval() {
        return recoveryInterval;
    }

    /** Sets the sweep interval for automatic recovery scanning. */
    public void setRecoveryInterval(Duration recoveryInterval) {
        this.recoveryInterval = recoveryInterval;
    }

    /** Returns the maximum number of idle session facades retained in memory. */
    public int getMaxCachedSessions() {
        return maxCachedSessions;
    }

    /** Sets the maximum number of idle session facades retained in memory. */
    public void setMaxCachedSessions(int maxCachedSessions) {
        this.maxCachedSessions = maxCachedSessions;
    }

    /** Returns the tool execution mode, delegating to {@link #getToolExecution()}. */
    public ToolExecutionMode getToolExecutionMode() {
        return toolExecution.getMode();
    }

    /** Sets the tool execution mode, delegating to {@link #getToolExecution()}. */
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

    /** Returns default cumulative run budget settings. */
    public BudgetProperties getBudget() {
        return budget;
    }

    /** Returns tool execution timeout, concurrency, and replay settings. */
    public ToolExecutionProperties getToolExecution() {
        return toolExecution;
    }

    /** Returns loop-guard detection settings. */
    public LoopGuardProperties getLoopGuard() {
        return loopGuard;
    }

    /** Returns provider-neutral prompt-cache settings. */
    public PromptCacheProperties getPromptCache() {
        return promptCache;
    }

    /** Returns concurrency admission settings. */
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

    /** Returns SSE buffer, heartbeat, poll interval, and timeout settings. */
    public SseProperties getSse() {
        return sse;
    }

    /** Returns provider retry settings. */
    public RetryProperties getRetry() {
        return retry;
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

    /** Returns built-in content guardrail settings under {@code ja.agent.guardrail.*}. */
    public GuardrailProperties getGuardrail() {
        return guardrail;
    }

    /** Returns tool-output settings under {@code ja.agent.tool-output.*}. */
    public ToolOutputProperties getToolOutput() {
        return toolOutput;
    }

    /** Returns attachment blob storage settings under {@code ja.agent.blob.*}. */
    public BlobProperties getBlob() {
        return blob;
    }

    /** Supported built-in session store types. */
    public enum StoreType {
        /** Keep sessions in process memory. */
        MEMORY,
        /** Persist one JSONL file per session. */
        JSONL,
        /** Persist sessions, runs, checkpoints, and journals via optional {@code ja-agent-store-jdbc}. */
        JDBC
    }

    /**
     * Model route and optional request defaults.
     *
     * @author kongweiguang
     */
    public static class ModelProperties extends JaModelProperties {
    }

    /**
     * Session store selection.
     *
     * @author kongweiguang
     */
    public static class StoreProperties {
        private StoreType type = StoreType.MEMORY;
        private String directory;
        private boolean autoInstallSchema;

        /** Returns the selected store type. */
        public StoreType getType() {
            return type;
        }

        /** Sets the selected store type. */
        public void setType(StoreType type) {
            this.type = type;
        }

        /** Returns the JSONL directory, or {@code null} to use the local temporary default. */
        public String getDirectory() {
            return directory;
        }

        /** Sets the JSONL directory. */
        public void setDirectory(String directory) {
            this.directory = directory;
        }

        /**
         * Returns whether {@code JdbcAgentSchema.install(DataSource)} runs automatically at startup;
         * defaults to {@code false} so production deployments verify schemas instead of mutating DDL.
         */
        public boolean isAutoInstallSchema() {
            return autoInstallSchema;
        }

        /** Sets whether startup installs the JDBC schema automatically instead of only verifying it. */
        public void setAutoInstallSchema(boolean autoInstallSchema) {
            this.autoInstallSchema = autoInstallSchema;
        }
    }

    /**
     * Default cumulative run budget caps.
     *
     * @author kongweiguang
     */
    public static class BudgetProperties extends JaGovernanceProperties.BudgetBase {
    }

    /**
     * Tool execution timeout, mode, concurrency, and replay settings.
     *
     * @author kongweiguang
     */
    public static class ToolExecutionProperties extends JaGovernanceProperties.ToolExecutionBase {
    }

    /**
     * Repeated-call and consecutive-failure loop detection settings.
     *
     * @author kongweiguang
     */
    public static class LoopGuardProperties extends JaGovernanceProperties.LoopGuardBase {
    }

    /**
     * Provider-neutral prompt caching configuration.
     *
     * @author kongweiguang
     */
    public static class PromptCacheProperties extends JaGovernanceProperties.PromptCacheBase {
    }

    /**
     * Concurrency admission limits.
     *
     * @author kongweiguang
     */
    public static class AdmissionProperties extends JaGovernanceProperties.AdmissionBase {
    }

    /**
     * Memory bounds enforced on per-session steering and follow-up message queues.
     *
     * @author kongweiguang
     */
    public static class PendingQueueProperties extends JaGovernanceProperties.PendingQueueBase {
    }

    /**
     * OkHttp provider transport timeout, dispatcher, and connection-pool settings.
     *
     * @author kongweiguang
     */
    public static class HttpProperties extends JaTransportProperties.HttpBase {
    }

    /**
     * SSE delivery buffering, heartbeat, journal poll interval, and maximum lifetime settings.
     *
     * @author kongweiguang
     */
    public static class SseProperties extends JaTransportProperties.SseBase {
    }

    /**
     * Bounded exponential retry policy for provider requests.
     *
     * @author kongweiguang
     */
    public static class RetryProperties extends JaTransportProperties.RetryBase {
    }

    /**
     * Optional observability auto-configuration and low-cardinality allowlists.
     *
     * @author kongweiguang
     */
    public static class ObservabilityProperties extends JaTransportProperties.ObservabilityBase {
    }

    /**
     * Approval policy timeout, policy revision identity, and extra required-approval tool names.
     *
     * @author kongweiguang
     */
    public static class ApprovalProperties extends JaTransportProperties.ApprovalBase {
    }

    /**
     * Sub-run depth, concurrency, attachment inheritance, and delegated tool settings.
     *
     * @author kongweiguang
     */
    public static class SubrunProperties extends JaTransportProperties.SubrunBase {
    }

    /**
     * Attachment byte, count, and format budget applied before provider mapping.
     *
     * @author kongweiguang
     */
    public static class AttachmentProperties extends JaTransportProperties.AttachmentBase {
    }

    /**
     * Built-in input/output content guardrail switches under {@code ja.agent.guardrail.*}.
     *
     * @author kongweiguang
     */
    public static class GuardrailProperties extends JaPhase11Properties.GuardrailBase {
    }

    /**
     * Tool-output settings grouping {@code ja.agent.tool-output.offload.*}.
     *
     * @author kongweiguang
     */
    public static class ToolOutputProperties {
        private final OffloadProperties offload = new OffloadProperties();

        /** Returns oversized tool-output offloading settings. */
        public OffloadProperties getOffload() {
            return offload;
        }

        /**
         * Tool-output offloading thresholds and bounded store sizing.
         *
         * @author kongweiguang
         */
        public static class OffloadProperties extends JaPhase11Properties.ToolOutputOffloadBase {
        }
    }

    /**
     * External attachment blob storage settings grouping {@code ja.agent.blob.s3.*}.
     *
     * @author kongweiguang
     */
    public static class BlobProperties {
        private final S3Properties s3 = new S3Properties();

        /** Returns S3-compatible attachment blob storage settings. */
        public S3Properties getS3() {
            return s3;
        }

        /**
         * S3-compatible attachment blob storage settings with redacted credentials.
         *
         * @author kongweiguang
         */
        public static class S3Properties extends JaPhase11Properties.S3BlobBase {
        }
    }

    /**
     * Context-window and automatic compaction policy.
     *
     * @author kongweiguang
     */
    public static class CompactionProperties {
        private boolean enabled = true;
        private int contextWindowTokens = 128_000;
        private int outputReserveTokens = 4_096;
        private double autoCompactThreshold = 0.80;
        private int keepRecentTurns = 4;
        private int keepRecentTokens = 16_384;
        private double targetUtilization = 0.55;
        private int safetyMarginTokens = 2_048;
        private final PruningProperties pruning = new PruningProperties();
        private final SummaryProperties summary = new SummaryProperties();
        private final OverflowRecoveryProperties overflowRecovery = new OverflowRecoveryProperties();

        /** Returns whether automatic threshold compaction is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether automatic threshold compaction is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the total context window in tokens. */
        public int getContextWindowTokens() {
            return contextWindowTokens;
        }

        /** Sets the total context window in tokens. */
        public void setContextWindowTokens(int contextWindowTokens) {
            this.contextWindowTokens = contextWindowTokens;
        }

        /** Returns the tokens reserved for assistant output. */
        public int getOutputReserveTokens() {
            return outputReserveTokens;
        }

        /** Sets the tokens reserved for assistant output. */
        public void setOutputReserveTokens(int outputReserveTokens) {
            this.outputReserveTokens = outputReserveTokens;
        }

        /** Returns the automatic compaction threshold. */
        public double getAutoCompactThreshold() {
            return autoCompactThreshold;
        }

        /** Sets the automatic compaction threshold. */
        public void setAutoCompactThreshold(double autoCompactThreshold) {
            this.autoCompactThreshold = autoCompactThreshold;
        }

        /** Returns the number of recent turns retained during compaction. */
        public int getKeepRecentTurns() {
            return keepRecentTurns;
        }

        /** Sets the number of recent turns retained during compaction. */
        public void setKeepRecentTurns(int keepRecentTurns) {
            this.keepRecentTurns = keepRecentTurns;
        }

        /** Returns the target token budget of recent history retained verbatim. */
        public int getKeepRecentTokens() {
            return keepRecentTokens;
        }

        /** Sets the target token budget of recent history retained verbatim. */
        public void setKeepRecentTokens(int keepRecentTokens) {
            this.keepRecentTokens = keepRecentTokens;
        }

        /** Returns the fraction of effective input limit targeted after compaction. */
        public double getTargetUtilization() {
            return targetUtilization;
        }

        /** Sets the fraction of effective input limit targeted after compaction. */
        public void setTargetUtilization(double targetUtilization) {
            this.targetUtilization = targetUtilization;
        }

        /** Returns the safety margin subtracted from usable input to absorb estimator drift. */
        public int getSafetyMarginTokens() {
            return safetyMarginTokens;
        }

        /** Sets the safety margin subtracted from usable input to absorb estimator drift. */
        public void setSafetyMarginTokens(int safetyMarginTokens) {
            this.safetyMarginTokens = safetyMarginTokens;
        }

        /** Returns stale tool observation pruning settings. */
        public PruningProperties getPruning() {
            return pruning;
        }

        /** Returns compaction summary generation settings. */
        public SummaryProperties getSummary() {
            return summary;
        }

        /** Returns reactive provider overflow recovery settings. */
        public OverflowRecoveryProperties getOverflowRecovery() {
            return overflowRecovery;
        }

        /** Summarization mode used when building the default summary generator. */
        public enum SummaryMode {
            /** Always use the offline deterministic summary generator. */
            DETERMINISTIC,
            /** Always call the resolved model provider for rolling summaries with deterministic fallback. */
            MODEL,
            /** Use model summarization on non-mock routes and deterministic summarization on mock routes. */
            AUTO
        }

        /**
         * Settings for pruning stale large tool observations before summarization.
         *
         * @author kongweiguang
         */
        public static class PruningProperties extends JaCompactionPropertiesSupport.PruningBase {
        }

        /**
         * Summary generation mode, bounds, and optional dedicated model route override.
         *
         * @author kongweiguang
         */
        public static class SummaryProperties {
            private SummaryMode mode = SummaryMode.DETERMINISTIC;
            private int maxTokens = 3_072;
            private int maxCalls = 4;
            private String modelProvider;
            private String modelName;
            private String modelApi;
            private String modelBaseUrl;
            private String modelCredentialId;
            private boolean modelAnonymous;

            /** Returns the summarization mode. */
            public SummaryMode getMode() {
                return mode;
            }

            /** Sets the summarization mode. */
            public void setMode(SummaryMode mode) {
                this.mode = mode;
            }

            /** Returns the maximum output tokens requested for each summarization call. */
            public int getMaxTokens() {
                return maxTokens;
            }

            /** Sets the maximum output tokens requested for each summarization call. */
            public void setMaxTokens(int maxTokens) {
                this.maxTokens = maxTokens;
            }

            /** Returns the maximum sequential summarization calls allowed per compaction. */
            public int getMaxCalls() {
                return maxCalls;
            }

            /** Sets the maximum sequential summarization calls allowed per compaction. */
            public void setMaxCalls(int maxCalls) {
                this.maxCalls = maxCalls;
            }

            /** Returns the optional dedicated summary provider identifier. */
            public String getModelProvider() {
                return modelProvider;
            }

            /** Sets the optional dedicated summary provider identifier. */
            public void setModelProvider(String modelProvider) {
                this.modelProvider = modelProvider;
            }

            /** Returns the optional dedicated summary model name. */
            public String getModelName() {
                return modelName;
            }

            /** Sets the optional dedicated summary model name. */
            public void setModelName(String modelName) {
                this.modelName = modelName;
            }

            /** Returns the optional dedicated summary protocol identifier. */
            public String getModelApi() {
                return modelApi;
            }

            /** Sets the optional dedicated summary protocol identifier. */
            public void setModelApi(String modelApi) {
                this.modelApi = modelApi;
            }

            /** Returns the optional dedicated summary protocol base URL. */
            public String getModelBaseUrl() {
                return modelBaseUrl;
            }

            /** Sets the optional dedicated summary protocol base URL. */
            public void setModelBaseUrl(String modelBaseUrl) {
                this.modelBaseUrl = modelBaseUrl;
            }

            /** Returns the optional dedicated summary credential lookup id. */
            public String getModelCredentialId() {
                return modelCredentialId;
            }

            /** Sets the optional dedicated summary credential lookup id. */
            public void setModelCredentialId(String modelCredentialId) {
                this.modelCredentialId = modelCredentialId;
            }

            /** Returns whether the dedicated summary route intentionally sends no credential. */
            public boolean isModelAnonymous() {
                return modelAnonymous;
            }

            /** Sets whether the dedicated summary route intentionally sends no credential. */
            public void setModelAnonymous(boolean modelAnonymous) {
                this.modelAnonymous = modelAnonymous;
            }
        }

        /**
         * Settings for reactive compaction triggered by provider context-length overflow.
         *
         * @author kongweiguang
         */
        public static class OverflowRecoveryProperties
                extends JaCompactionPropertiesSupport.OverflowRecoveryBase {
        }
    }
}
