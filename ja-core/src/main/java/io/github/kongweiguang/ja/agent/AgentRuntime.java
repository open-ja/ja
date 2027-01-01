/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextManager;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.context.TokenEstimator;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.internal.RecoveryValidator;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.execution.internal.RunRecoveryScanner;
import io.github.kongweiguang.ja.agent.execution.internal.ToolBatchExecutor;
import io.github.kongweiguang.ja.agent.execution.internal.ToolBatchPreflight;
import io.github.kongweiguang.ja.agent.extension.AgentExtension;
import io.github.kongweiguang.ja.agent.extension.ExtensionRegistry;
import io.github.kongweiguang.ja.agent.governance.CostEstimator;
import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.LoopGuardPolicy;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.middleware.ToolGuardrail;
import io.github.kongweiguang.ja.agent.middleware.TurnPlanner;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.BudgetReserver;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RequestPlanner;
import io.github.kongweiguang.ja.agent.profile.RunFingerprints;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RuntimeDescription;
import io.github.kongweiguang.ja.agent.profile.ValidationReport;
import io.github.kongweiguang.ja.agent.run.DrainResult;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RuntimeState;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.subrun.SubRunExecutor;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import io.github.kongweiguang.ja.ai.media.AttachmentPolicy;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.ModelRouter;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;

/**
 * Immutable shared composition root wiring the Ja 0.3.7 execution engine, unified store ports,
 * dual-cursor event delivery, atomic extension registry, governance policies, and bounded
 * session lifecycle across concurrent isolated sessions.
 *
 * <p>Assembly, lifecycle transitions, idle session caching/LRU eviction, deadline scheduling,
 * reconciliation/pending-work pumping, sub-run bridging, and diagnostics live in dedicated
 * package-private collaborators so this facade stays compact and cohesive.
 *
 * @author kongweiguang
 */
public final class AgentRuntime implements AutoCloseable {
    /** Runtime version reported by diagnostic snapshots. */
    public static final String VERSION = "0.3.7";
    /** Identifier assigned to the auto-synthesized default profile when none is registered. */
    public static final String DEFAULT_PROFILE_ID = "default";
    /** Default upper bound on cached idle session facades. */
    public static final int DEFAULT_MAX_CACHED_SESSIONS = 1_024;
    /** Default recovery scanner sweep interval when {@link Builder#autoRecovery(boolean)} is enabled. */
    public static final Duration DEFAULT_RECOVERY_INTERVAL = Duration.ofSeconds(30L);

    private final RuntimeAssembler.AssembledRuntime rt;
    /** Test hook observed between dequeue and permit probe in pending child dispatch draining. */
    private volatile Runnable pendingChildPollHook;

    void pendingChildPollHook(Runnable hook) {
        this.pendingChildPollHook = hook;
    }

    /** Wires shared services via {@link RuntimeAssembler} and starts background loops after assignment. */
    AgentRuntime(
            AgentRuntimeBuilder<?> builder, AgentRuntimeBuilder.ProfileResolution resolution) {
        this.rt = RuntimeAssembler.assemble(builder, resolution, () -> pendingChildPollHook);
        try {
            rt.lifecycleManager().registerOpenInstance();
            rt.reconciliationService().startReconcileLoop();
            if (rt.autoRecovery()) {
                rt.recoveryScanner().start();
            }
        } catch (Throwable error) {
            rt.rollbackStartup();
            throw error;
        }
    }

    /** Creates a runtime builder populated with deterministic local defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /** Computes a deterministic SHA-256 fingerprint for a {@link RunProfile}. */
    public static String profileFingerprint(RunProfile profile) {
        return RunFingerprints.profile(profile);
    }

    public AgentSession openSession() {
        return openSession(SessionKey.of(UUID.randomUUID().toString()));
    }

    public AgentSession openSession(SessionKey key) {
        return rt.sessionCache().openSession(key);
    }

    AgentSession openSessionForAdmittedChild(SessionKey key) {
        return rt.sessionCache().openSessionForAdmittedChild(key);
    }

    AgentSession openPinnedSessionForAdmittedChild(SessionKey key) {
        return rt.sessionCache().openPinnedSessionForAdmittedChild(key);
    }

    public AgentSession getSession(SessionKey key) {
        return rt.sessionCache().getSession(key);
    }

    public AgentSession getSession(String sessionId) {
        return getSession(SessionKey.of(sessionId));
    }

    public Optional<AgentSession> findSession(SessionKey key) {
        return rt.sessionCache().findSession(key);
    }

    public Optional<AgentSession> findSession(String sessionId) {
        return findSession(SessionKey.of(sessionId));
    }

    public List<SessionSnapshot> listSessions(String tenantId, String userId, int limit, int offset) {
        rt.lifecycleManager().ensureOpen();
        return rt.store().listSessions(tenantId, userId, limit, offset);
    }

    public List<SessionSnapshot> listAllSessions(int limit, int offset) {
        rt.lifecycleManager().ensureOpen();
        return rt.store().listAllSessions(limit, offset);
    }

    public void deleteSession(SessionKey key) {
        rt.sessionCache().deleteSession(key);
    }

    public void deleteSession(String sessionId) {
        deleteSession(SessionKey.of(sessionId));
    }

    public void refreshExtension(String extensionId) {
        rt.lifecycleManager().ensureOpen();
        rt.extensionRegistry().refresh(extensionId);
    }

    public void refreshAllExtensions() {
        rt.lifecycleManager().ensureOpen();
        rt.extensionRegistry().refreshAll();
    }

    public RuntimeDescription describe() {
        return rt.diagnostics().describe();
    }

    public ValidationReport validate() {
        return rt.diagnostics().validate();
    }

    public RequestPlanner newRequestPlanner(ContextManager contextManager, BudgetReserver budgetReserver) {
        return rt.newRequestPlanner(contextManager, budgetReserver);
    }

    public ToolCatalog tools() {
        return rt.extensionRegistry().currentToolCatalog(rt.baseTools());
    }

    public ToolCatalog baseTools() {
        return rt.baseTools();
    }

    public List<ToolDefinition> effectiveToolDefinitions(int depth) {
        ToolCatalog snapshot = tools();
        if (depth <= 0) {
            return snapshot.definitions();
        }
        SubRunPolicy policy = rt.subRunPolicy();
        return snapshot.tools().stream()
                .filter(tool -> policy.isToolAllowed(tool.definition().name()))
                .map(AgentTool::definition)
                .toList();
    }

    public boolean isToolAllowedForDepth(String toolName, int depth) {
        return depth <= 0 || rt.subRunPolicy().isToolAllowed(toolName);
    }

    public ExtensionRegistry extensionRegistry() { return rt.extensionRegistry(); }
    public List<AgentExtension> extensions() { return rt.extensionRegistry().extensions(); }
    public RuntimeSettings settings() { return rt.settings(); }
    public Map<String, RunProfile> profiles() { return rt.profiles(); }
    public String defaultProfileId() { return rt.defaultProfileId(); }
    public RunProfile defaultProfile() { return rt.profiles().get(rt.defaultProfileId()); }

    public Optional<RunProfile> findProfile(String profileId) {
        return profileId == null || profileId.isBlank()
                ? Optional.empty()
                : Optional.ofNullable(rt.profiles().get(profileId));
    }

    public Optional<RunProfile> resolveProfile(SessionKey sessionKey, String profileId) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        String effectiveId = profileId == null || profileId.isBlank()
                ? rt.defaultProfileId()
                : profileId;
        return rt.profileResolver().resolve(sessionKey, effectiveId);
    }

    public Optional<RunProfile> resolveProfileForRecovery(
            SessionKey sessionKey, String profileId, String version, String expectedFingerprint) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        if (profileId == null || profileId.isBlank()
                || version == null || version.isBlank()
                || expectedFingerprint == null || expectedFingerprint.isBlank()) {
            throw JaException.invalidArgument(
                    "profileId, version, and expectedFingerprint are required for recovery");
        }
        return rt.profileResolver().resolveForRecovery(
                sessionKey, profileId, version, expectedFingerprint);
    }

    public ProfileCeiling profileCeiling() { return rt.profileCeiling(); }

    public Optional<RuntimeDescription.ProfileSummary> describeProfile(SessionKey sessionKey, String profileId) {
        return rt.diagnostics().describeProfile(sessionKey, profileId);
    }

    public ValidationReport validateProfile(SessionKey sessionKey, String profileId) {
        return rt.diagnostics().validateProfile(sessionKey, profileId);
    }

    public ModelRef model() { return rt.model(); }
    public ProviderRegistry providerRegistry() { return rt.providerRegistry(); }
    public CredentialResolver credentialResolver() { return rt.credentialResolver(); }
    public String systemPrompt() { return rt.systemPrompt(); }
    public List<PromptSection> promptSections() { return rt.extensionRegistry().currentPromptSections(rt.basePromptSections()); }
    public List<PromptSection> basePromptSections() { return rt.basePromptSections(); }
    public List<AgentMiddleware> middlewares() { return rt.middlewares(); }
    public List<ToolGuardrail> guardrails() { return rt.guardrails(); }
    public List<InputGuardrail> inputGuardrails() { return rt.inputGuardrails(); }
    public List<OutputGuardrail> outputGuardrails() { return rt.outputGuardrails(); }
    public int maxOutputGuardRetries() { return rt.maxOutputGuardRetries(); }
    public List<ContextContributor> contextContributors() { return rt.contextContributors(); }
    public Duration contributorTimeout() { return rt.contributorTimeout(); }
    public Optional<TurnPlanner> turnPlanner() { return Optional.ofNullable(rt.turnPlanner()); }
    public ModelRouter modelRouter() { return rt.modelRouter(); }
    public CostEstimator costEstimator() { return rt.costEstimator(); }
    public CostPolicy costPolicy() { return rt.costPolicy(); }
    public OkHttpTransportOptions transportOptions() { return rt.transportOptions(); }
    public long streamEpoch() { return rt.streamEpoch(); }
    public Duration journalPollInterval() { return rt.journalPollInterval(); }
    public Duration maxSubscriptionLifetime() { return rt.maxSubscriptionLifetime(); }
    public PendingQueuePolicy pendingQueuePolicy() { return rt.pendingQueuePolicy(); }
    public Double temperature() { return rt.temperature(); }
    public RuntimeState state() { return rt.lifecycleManager().state(); }
    public ExecutionTraceBridge traceBridge() { return rt.traceBridge(); }
    public OperationalMetrics operationalMetrics() { return rt.operationalMetrics(); }
    public Duration ttftTimeout() { return rt.ttftTimeout(); }
    public AgentStore store() { return rt.store(); }
    public LiveEventChannel liveEventChannel() { return rt.liveEventChannel(); }
    public AgentEventWireCodec wireCodec() { return rt.wireCodec(); }
    public EventDelivery eventDelivery() { return rt.eventDelivery(); }
    public ContextBudget contextBudget() { return rt.contextBudget(); }
    public ContextPolicy contextPolicy() { return rt.contextPolicy(); }
    public TokenEstimator tokenEstimator() { return rt.tokenEstimator(); }
    public Integer maxTokens() { return rt.maxTokens(); }
    public CompactionStrategy compactionStrategy() { return rt.compactionStrategy(); }
    public RunBudget defaultBudget() { return rt.defaultBudget(); }
    public ToolExecutionPolicy toolExecutionPolicy() { return rt.toolExecutionPolicy(); }
    public LoopGuardPolicy loopGuardPolicy() { return rt.loopGuardPolicy(); }
    public PromptCachePolicy promptCachePolicy() { return rt.promptCachePolicy(); }
    public ExecutionAdmissionPolicy admissionPolicy() { return rt.admissionPolicy(); }
    public ExecutionAdmission executionAdmission() { return rt.executionAdmission(); }
    public QueueDrainMode steeringMode() { return rt.steeringMode(); }
    public QueueDrainMode followUpMode() { return rt.followUpMode(); }
    public int maxTurns() { return rt.maxTurns(); }
    public ToolSearchOptions toolSearchOptions() { return rt.toolSearchOptions(); }
    public ToolOutputProjector toolOutputProjector() { return rt.toolOutputProjector(); }
    public ToolOutputStore toolOutputStore() { return rt.toolOutputStore(); }
    public ThinkingLevel thinkingLevel() { return rt.thinkingLevel(); }
    public JsonSchemaValidator schemaValidator() { return rt.schemaValidator(); }
    public ApprovalPolicy approvalPolicy() { return rt.approvalPolicy(); }
    public Clock clock() { return rt.clock(); }
    public AttachmentLimits attachmentLimits() { return rt.attachmentLimits(); }
    public AttachmentPolicy attachmentPolicy() { return rt.attachmentPolicy(); }
    public Map<String, OutputContract<?>> outputContracts() { return rt.outputContracts(); }

    public Optional<OutputContract<?>> findOutputContract(String contractId) {
        return contractId == null ? Optional.empty() : Optional.ofNullable(rt.outputContracts().get(contractId));
    }

    public SubRunPolicy subRunPolicy() { return rt.subRunPolicy(); }
    public boolean askUserToolEnabled() { return rt.askUserToolEnabled(); }
    public boolean subtaskToolEnabled() { return rt.subtaskToolEnabled(); }
    public boolean autoRecovery() { return rt.autoRecovery(); }
    public Duration recoveryInterval() { return rt.recoveryInterval(); }
    public int maxCachedSessions() { return rt.maxCachedSessions(); }
    public SubRunExecutor subRunExecutor() { return rt.subRunExecutor(); }
    public SuspensionService suspensionService() { return rt.suspensionService(); }
    RecoveryValidator recoveryValidator() { return rt.recoveryValidator(); }
    RunRecoveryScanner recoveryScanner() { return rt.recoveryScanner(); }
    ToolBatchPreflight toolBatchPreflight() { return rt.toolBatchPreflight(); }
    ToolBatchExecutor toolBatchExecutor() { return rt.toolBatchExecutor(); }

    public int recoverOnce() {
        return rt.recoveryScanner() == null ? 0 : rt.recoveryScanner().scanOnce().claimedRuns();
    }

    public List<AgentSession> cachedSessions() { return rt.sessionCache().snapshot(); }
    public Duration shutdownTimeout() { return rt.shutdownTimeout(); }
    public String instanceId() { return rt.instanceId(); }
    public Duration executingClaimLease() { return rt.executingClaimLease(); }

    public static boolean isInstanceOpen(String ownerId) {
        return RuntimeLifecycleManager.isInstanceOpen(ownerId);
    }

    public static boolean isInstanceClosed(String ownerId) {
        return RuntimeLifecycleManager.isInstanceClosed(ownerId);
    }

    public DrainResult drain(Duration timeout) {
        return rt.lifecycleManager().drain(
                timeout,
                rt.recoveryScanner()::pause,
                rt.reconciliationService()::outstandingPendingChildDispatches,
                rt.reconciliationService()::drainPendingWork);
    }

    @Override
    public void close() {
        close(rt.shutdownTimeout());
    }

    public void close(Duration timeout) {
        rt.lifecycleManager().close(
                timeout,
                new RuntimeLifecycleManager.ShutdownHooks(
                        rt.recoveryScanner()::pause,
                        rt.reconciliationService()::outstandingPendingChildDispatches,
                        rt.reconciliationService()::drainPendingWork,
                        rt.reconciliationService()::clearOnShutdown,
                        rt.recoveryScanner()::close,
                        rt.deadlineCoordinator()::cancelAll,
                        rt.deadlineScheduler(),
                        rt.reconcileScheduler(),
                        rt.compactionDeadlineScheduler(),
                        rt.leaseScheduler(),
                        rt.executor(),
                        rt.toolExecutor(),
                        rt.ownsEventDelivery(),
                        rt.eventDelivery()::close,
                        rt.extensionRegistry()::closeOwned,
                        rt.ownsProviderRegistry(),
                        rt.providerRegistry()::close,
                        rt.sessionCache()::detachAll));
    }

    public int reconcileOpenChildWaits() { return rt.reconciliationService().reconcileOpenChildWaits(); }
    RunEngine runEngine() { return rt.runEngine(); }
    ExecutorService executor() { return rt.executor(); }
    ExecutorService toolExecutor() { return rt.toolExecutor(); }
    void cancelScheduledDeadlinesForRun(RunKey runKey) { rt.deadlineCoordinator().cancelScheduledDeadlinesForRun(runKey); }
    boolean hasScheduledDeadline(RunKey runKey, String itemId) { return rt.deadlineCoordinator().hasScheduledDeadline(runKey, itemId); }
    void scheduleInInstanceSuspensionDeadlines(RunKey runKey, int errorAttempt) { rt.deadlineCoordinator().scheduleInInstanceSuspensionDeadlines(runKey, errorAttempt); }
    void publishLiveEnvelope(RunKey runKey, Long journalCursor, AgentEvent event) { rt.publishLiveEnvelope(runKey, journalCursor, event); }

    /**
     * Concrete fluent builder preserving full source compatibility for {@code AgentRuntime.Builder}.
     *
     * @author kongweiguang
     */
    public static final class Builder extends AgentRuntimeBuilder<Builder> {
        private Builder() {
        }
    }
}
