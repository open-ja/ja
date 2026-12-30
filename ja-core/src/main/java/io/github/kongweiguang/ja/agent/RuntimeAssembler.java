/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextManager;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.context.TokenEstimator;
import io.github.kongweiguang.ja.agent.delivery.DefaultWireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.RuntimeSettings;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.internal.RecoveryValidator;
import io.github.kongweiguang.ja.agent.execution.internal.RunDispatcher;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.execution.internal.RunReconciler;
import io.github.kongweiguang.ja.agent.execution.internal.RunRecoveryScanner;
import io.github.kongweiguang.ja.agent.execution.internal.StoredRunResultResolver;
import io.github.kongweiguang.ja.agent.execution.internal.ToolBatchExecutor;
import io.github.kongweiguang.ja.agent.execution.internal.ToolBatchPreflight;
import io.github.kongweiguang.ja.agent.extension.AgentExtension;
import io.github.kongweiguang.ja.agent.extension.ExtensionRegistry;
import io.github.kongweiguang.ja.agent.governance.CostEstimator;
import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmission;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionPolicy;
import io.github.kongweiguang.ja.agent.governance.LocalExecutionAdmission;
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
import io.github.kongweiguang.ja.agent.output.StructuredOutputCoordinator;
import io.github.kongweiguang.ja.agent.profile.BudgetReserver;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RequestPlanner;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileResolver;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.StoredAttachment;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.subrun.CancelSubtaskTool;
import io.github.kongweiguang.ja.agent.subrun.DefaultSubRunExecutor;
import io.github.kongweiguang.ja.agent.subrun.DelegateSubtaskTool;
import io.github.kongweiguang.ja.agent.subrun.GetSubtaskResultTool;
import io.github.kongweiguang.ja.agent.subrun.SubRunPolicy;
import io.github.kongweiguang.ja.agent.subrun.WaitSubtasksTool;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.AskUserTool;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.JsonSchemaValidator;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ReadToolOutputTool;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchCandidate;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchTool;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.http.OkHttpTransportOptions;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.media.AttachmentPolicy;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.PromptCachePolicy;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.FallbackModelRouter;
import io.github.kongweiguang.ja.ai.spi.ModelRouter;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Assembles and cross-wires all immutable runtime services, executors, stores, and collaborators
 * with rollback cleanup if any initialization step fails.
 *
 * <p>Extracting assembly keeps {@link AgentRuntime} concise while guaranteeing no background
 * thread or recovery scanner starts before all final fields are fully initialized.
 *
 * @author kongweiguang
 */
final class RuntimeAssembler {
    private static final Logger LOGGER = LoggerFactory.getLogger(RuntimeAssembler.class);
    private static final Duration DEFAULT_SSE_HEARTBEAT_INTERVAL = Duration.ofSeconds(15L);
    private static final Duration DEFAULT_MAX_SUBSCRIPTION_LIFETIME = Duration.ofMinutes(10L);
    private static final int LEASE_SCHEDULER_CORE_THREADS = 2;

    private RuntimeAssembler() {
    }

    /** Immutable snapshot of all wired runtime components returned to {@link AgentRuntime}. */
    record AssembledRuntime(
            RuntimeSettings settings, ModelRef model, OkHttpTransportOptions transportOptions,
            ProviderRegistry providerRegistry, boolean ownsProviderRegistry,
            CredentialResolver credentialResolver, String systemPrompt,
            List<PromptSection> basePromptSections, Map<String, RunProfile> profiles,
            String defaultProfileId, RunProfileResolver profileResolver,
            ProfileCeiling profileCeiling, ExtensionRegistry extensionRegistry,
            ToolCatalog baseTools, List<AgentMiddleware> middlewares,
            List<ToolGuardrail> guardrails, List<InputGuardrail> inputGuardrails,
            List<OutputGuardrail> outputGuardrails, int maxOutputGuardRetries,
            List<ContextContributor> contextContributors, Duration contributorTimeout,
            TurnPlanner turnPlanner, ModelRouter modelRouter, CostEstimator costEstimator,
            CostPolicy costPolicy, ExecutionTraceBridge traceBridge,
            OperationalMetrics operationalMetrics, Duration ttftTimeout, AgentStore store,
            LiveEventChannel liveEventChannel, long streamEpoch, Duration journalPollInterval,
            Duration maxSubscriptionLifetime, AgentEventWireCodec wireCodec,
            EventDelivery eventDelivery, boolean ownsEventDelivery,
            ContextBudget contextBudget, ContextPolicy contextPolicy,
            TokenEstimator tokenEstimator, Integer maxTokens, Double temperature,
            CompactionStrategy compactionStrategy, RunBudget defaultBudget,
            ToolExecutionPolicy toolExecutionPolicy, LoopGuardPolicy loopGuardPolicy,
            PromptCachePolicy promptCachePolicy, ExecutionAdmissionPolicy admissionPolicy,
            ExecutionAdmission executionAdmission, PendingQueuePolicy pendingQueuePolicy,
            QueueDrainMode steeringMode, QueueDrainMode followUpMode, int maxTurns,
            ToolSearchOptions toolSearchOptions,
            ToolOutputProjector toolOutputProjector, ToolOutputStore toolOutputStore,
            ThinkingLevel thinkingLevel,
            JsonSchemaValidator schemaValidator, ApprovalPolicy approvalPolicy, Clock clock,
            AttachmentLimits attachmentLimits, AttachmentPolicy attachmentPolicy,
            Map<String, OutputContract<?>> outputContracts, SubRunPolicy subRunPolicy,
            boolean askUserToolEnabled, boolean subtaskToolEnabled, boolean autoRecovery,
            Duration recoveryInterval, int maxCachedSessions, Duration shutdownTimeout,
            String instanceId, Duration executingClaimLease, ExecutorService executor,
            ExecutorService toolExecutor, ScheduledExecutorService deadlineScheduler,
            ScheduledExecutorService reconcileScheduler,
            ScheduledThreadPoolExecutor compactionDeadlineScheduler,
            ScheduledThreadPoolExecutor leaseScheduler,
            DefaultSubRunExecutor subRunExecutor, ToolBatchPreflight toolBatchPreflight,
            ToolBatchExecutor toolBatchExecutor, SuspensionService suspensionService,
            RecoveryValidator recoveryValidator, StoredRunResultResolver resultResolver,
            RunReconciler runReconciler, RunDispatcher runDispatcher,
            RunRecoveryScanner recoveryScanner, RunEngine runEngine,
            RuntimeLifecycleManager lifecycleManager, RuntimeSessionCache sessionCache,
            RuntimeDeadlineScheduler deadlineCoordinator,
            RuntimeReconciliationService reconciliationService, RuntimeDiagnostics diagnostics) {
        /** Releases all resources created during assembly if post-assemble startup fails. */
        void rollbackStartup() {
            lifecycleManager.unregisterOpenInstance();
            if (recoveryScanner != null) {
                RuntimeLifecycleManager.closeQuietly(
                        "recoveryScanner", () -> recoveryScanner.close(Duration.ZERO));
            }
            compactionDeadlineScheduler.shutdownNow();
            leaseScheduler.shutdownNow();
            reconcileScheduler.shutdownNow();
            deadlineScheduler.shutdownNow();
            toolExecutor.shutdownNow();
            executor.shutdownNow();
            RuntimeLifecycleManager.closeQuietly("extensionRegistry", extensionRegistry::closeOwned);
            if (ownsEventDelivery) {
                RuntimeLifecycleManager.closeQuietly("eventDelivery", eventDelivery::close);
            }
            if (ownsProviderRegistry) {
                RuntimeLifecycleManager.closeQuietly("providerRegistry", providerRegistry::close);
            }
        }

        /** Publishes a live envelope through the authoritative {@link EventDelivery} owner. */
        void publishLiveEnvelope(RunKey runKey, Long journalCursor, AgentEvent event) {
            if (liveEventChannel == null) {
                return;
            }
            eventDelivery.publishLive(runKey, journalCursor, event);
        }

        /** Publishes a runtime-originated lifecycle event through the session or live channel. */
        void publishRunEvent(RunKey runKey, AgentEvent event) {
            AgentSession cached = sessionCache.getCached(runKey.sessionKey());
            if (cached != null) {
                cached.publishRunEvent(runKey, event);
                return;
            }
            if (liveEventChannel == null) {
                return;
            }
            try {
                publishLiveEnvelope(runKey, null, event);
            } catch (RuntimeException error) {
                LOGGER.debug(
                        "Failed fallback live event publish for {}: {}",
                        runKey,
                        RuntimeLifecycleManager.safeMessage(error));
            } finally {
                try {
                    if (event instanceof AgentEvent.RunCompleted
                            || event instanceof AgentEvent.RunFailed
                            || (event instanceof AgentEvent.SubRunEnded
                                    && isRunTerminalForSequenceCleanup(runKey))) {
                        eventDelivery.releaseLiveSequence(runKey);
                    }
                } catch (RuntimeException ignored) {
                    // Auxiliary sequence cleanup must never suppress child-wait wakeup.
                }
            }
        }

        /** Creates a {@link RequestPlanner} bound to a session context manager and budget reserver. */
        RequestPlanner newRequestPlanner(ContextManager contextManager, BudgetReserver budgetReserver) {
            Objects.requireNonNull(contextManager, "contextManager");
            return new RequestPlanner(
                    providerRegistry,
                    attachmentPolicy,
                    tokenEstimator,
                    contextManager,
                    contextPolicy,
                    sessionKey -> reference -> {
                        StoredAttachment stored = store
                                .findAttachment(sessionKey, reference.attachmentId())
                                .orElseThrow(() -> JaException.protocolError(
                                        "Stored attachment is missing: " + reference.attachmentId()));
                        String base64 = Base64.getEncoder().encodeToString(stored.content());
                        return switch (reference.modality()) {
                            case IMAGE -> new ImageContent(base64, reference.mimeType());
                            case PDF, TEXT_DOCUMENT ->
                                    new DocumentContent(base64, reference.mimeType(), reference.fileName());
                            default -> throw JaException.protocolError(
                                    "Unsupported stored attachment modality: " + reference.modality());
                        };
                    },
                    turnPlanner,
                    () -> extensionRegistry.currentContextContributors(contextContributors),
                    middlewares,
                    modelRouter,
                    budgetReserver,
                    contributorTimeout);
        }

        /** Returns whether {@code runKey} is already terminal or absent for fallback sequence cleanup. */
        private boolean isRunTerminalForSequenceCleanup(RunKey runKey) {
            try {
                return store.findRun(runKey)
                        .map(run -> run.state().isTerminal())
                        .orElse(true);
            } catch (RuntimeException ignored) {
                return false;
            }
        }
    }

    /** Wires and returns all runtime collaborators, rolling back created resources on failure. */
    static AssembledRuntime assemble(
            AgentRuntimeBuilder<?> builder,
            AgentRuntimeBuilder.ProfileResolution resolution,
            Supplier<Runnable> pollHookSupplier) {
        RuntimeSettings settings = builder.settings;
        ModelRef model = resolution.defaultModel();
        Map<String, RunProfile> profiles = resolution.profiles();
        String defaultProfileId = resolution.defaultProfileId();
        boolean pureDynamicProfiles = builder.profileResolver != null;
        RunProfileResolver profileResolver = pureDynamicProfiles
                ? builder.profileResolver
                : staticProfileResolver(profiles);
        ProfileCeiling profileCeiling = builder.profileCeiling;
        CredentialResolver credentialResolver = resolution.credentialResolver();
        OkHttpTransportOptions transportOptions = builder.transportOptions;
        boolean ownsProviderRegistry = builder.providerRegistry == null;
        String resolvedInstanceId = builder.instanceId != null
                ? builder.instanceId
                : "rt-" + UUID.randomUUID();

        ProviderRegistry createdProviderRegistry = null;
        EventDelivery createdEventDelivery = null;
        ExtensionRegistry createdExtensionRegistry = null;
        ExecutorService createdExecutor = null;
        ExecutorService createdToolExecutor = null;
        ScheduledThreadPoolExecutor createdDeadlineScheduler = null;
        ScheduledExecutorService createdReconcileScheduler = null;
        ScheduledThreadPoolExecutor createdCompactionDeadlineScheduler = null;
        ScheduledThreadPoolExecutor createdLeaseScheduler = null;
        RunRecoveryScanner createdRecoveryScanner = null;
        try {
            ProviderRegistry providerRegistry = ownsProviderRegistry
                    ? ProviderRegistry.createDefault(credentialResolver, transportOptions)
                    : builder.providerRegistry;
            if (ownsProviderRegistry) {
                createdProviderRegistry = providerRegistry;
            }
            String systemPrompt = builder.systemPrompt;
            List<PromptSection> basePromptSections = sortedPromptSections(builder.promptSections);
            List<AgentMiddleware> middlewares = sortedMiddlewares(builder.middlewares);
            List<ToolGuardrail> guardrails = List.copyOf(builder.guardrails);
            List<InputGuardrail> inputGuardrails = List.copyOf(builder.inputGuardrails);
            List<OutputGuardrail> outputGuardrails = List.copyOf(builder.outputGuardrails);
            int maxOutputGuardRetries = builder.maxOutputGuardRetries;
            List<ContextContributor> contextContributors = List.copyOf(builder.contextContributors);
            Duration contributorTimeout = builder.contributorTimeout;
            ToolSearchOptions toolSearchOptions = builder.toolSearchOptions;
            ConcurrentMap<RunKey, List<ToolSearchCandidate>> activeDeferredCandidates =
                    new ConcurrentHashMap<>();
            TurnPlanner turnPlanner = builder.turnPlanner;
            ModelRouter modelRouter = builder.modelRouter == null
                    ? FallbackModelRouter.defaults()
                    : builder.modelRouter;
            CostEstimator costEstimator = builder.costEstimator == null
                    ? CostEstimator.none()
                    : builder.costEstimator;
            CostPolicy costPolicy = builder.costPolicy;
            ExecutionTraceBridge traceBridge = builder.traceBridge == null
                    ? ExecutionTraceBridge.noop()
                    : builder.traceBridge;
            OperationalMetrics operationalMetrics = builder.operationalMetrics == null
                    ? OperationalMetrics.noop()
                    : builder.operationalMetrics;
            Duration ttftTimeout = builder.ttftTimeout;
            AgentStore store = builder.store != null ? builder.store : new InMemoryAgentStore(builder.clock);

            LiveEventChannel liveEventChannel;
            long streamEpoch;
            if (builder.eventDelivery != null) {
                if (builder.eventDelivery.runStore() != store
                        || builder.eventDelivery.journal() != store) {
                    throw new IllegalArgumentException(
                            "Borrowed eventDelivery must share the runtime store for both runStore and journal");
                }
                if (builder.liveEventChannel != null
                        && builder.liveEventChannel != builder.eventDelivery.liveEventChannel()) {
                    throw new IllegalArgumentException(
                            "Borrowed eventDelivery must share the runtime liveEventChannel");
                }
                if (builder.streamEpoch != null
                        && builder.streamEpoch != builder.eventDelivery.streamEpoch()) {
                    throw JaException.invalidArgument(
                            "streamEpoch (" + builder.streamEpoch
                                    + ") does not match borrowed eventDelivery.streamEpoch() ("
                                    + builder.eventDelivery.streamEpoch() + ")");
                }
                liveEventChannel = builder.eventDelivery.liveEventChannel();
                streamEpoch = builder.eventDelivery.streamEpoch();
            } else {
                liveEventChannel = builder.liveEventChannel == null
                        ? new InMemoryLiveEventChannel()
                        : builder.liveEventChannel;
                streamEpoch = builder.streamEpoch != null
                        ? builder.streamEpoch
                        : Math.max(1L, System.currentTimeMillis());
            }

            Duration journalPollInterval = builder.journalPollInterval;
            Duration maxSubscriptionLifetime = builder.maxSubscriptionLifetime != null
                    ? builder.maxSubscriptionLifetime
                    : (settings != null ? settings.sseMaxTimeout() : DEFAULT_MAX_SUBSCRIPTION_LIFETIME);
            AgentEventWireCodec wireCodec = new AgentEventWireCodec(new JacksonJsonCodec());
            int bufferSize = settings != null
                    ? settings.sseBufferSize()
                    : EventDelivery.DEFAULT_SUBSCRIBER_BUFFER_SIZE;
            Duration heartbeatInterval = settings != null
                    ? settings.sseHeartbeatInterval()
                    : DEFAULT_SSE_HEARTBEAT_INTERVAL;
            EventDeliveryOptions deliveryOptions = new EventDeliveryOptions(
                    bufferSize,
                    EventDelivery.DEFAULT_REPLAY_PAGE_SIZE,
                    journalPollInterval,
                    heartbeatInterval,
                    maxSubscriptionLifetime);
            boolean ownsEventDelivery = builder.eventDelivery == null;
            EventDelivery eventDelivery = ownsEventDelivery
                    ? new EventDelivery(
                            store,
                            store,
                            liveEventChannel,
                            new DefaultWireEventTranslator(wireCodec),
                            deliveryOptions,
                            streamEpoch)
                    : builder.eventDelivery;
            if (ownsEventDelivery) {
                createdEventDelivery = eventDelivery;
            }

            ContextBudget contextBudget = builder.contextBudget;
            ContextPolicy contextPolicy = builder.contextPolicy == null
                    ? ContextPolicy.fromBudget(builder.contextBudget)
                    : builder.contextPolicy;
            TokenEstimator tokenEstimator = builder.tokenEstimator;
            Integer maxTokens = builder.maxTokens;
            Double temperature = builder.temperature;
            CompactionStrategy compactionStrategy = builder.compactionStrategy;
            RunBudget defaultBudget = builder.defaultBudget;
            ToolExecutionPolicy toolExecutionPolicy = builder.toolExecutionPolicy;
            LoopGuardPolicy loopGuardPolicy = builder.loopGuardPolicy;
            PromptCachePolicy promptCachePolicy = builder.promptCachePolicy;
            ExecutionAdmissionPolicy admissionPolicy = builder.admissionPolicy;
            ExecutionAdmission executionAdmission = builder.executionAdmission != null
                    ? builder.executionAdmission
                    : new LocalExecutionAdmission(admissionPolicy, operationalMetrics);
            PendingQueuePolicy pendingQueuePolicy = builder.pendingQueuePolicy;
            QueueDrainMode steeringMode = builder.steeringMode;
            QueueDrainMode followUpMode = builder.followUpMode;
            int maxTurns = builder.maxTurns;
            boolean offloadActive = builder.toolOutputOffloadEnabled || builder.toolOutputStore != null;
            ToolOutputStore toolOutputStore = offloadActive
                    ? (builder.toolOutputStore != null
                            ? builder.toolOutputStore
                            : new InMemoryToolOutputStore(
                                    InMemoryToolOutputStore.DEFAULT_MAX_ENTRIES,
                                    InMemoryToolOutputStore.DEFAULT_MAX_TOTAL_BYTES,
                                    builder.clock))
                    : null;
            ToolOutputProjector toolOutputProjector =
                    offloadActive && !builder.customToolOutputProjector
                            ? new OffloadingToolOutputProjector(toolOutputStore)
                            : builder.toolOutputProjector;
            ThinkingLevel thinkingLevel = builder.thinkingLevel;
            JsonSchemaValidator schemaValidator = builder.schemaValidator;
            ApprovalPolicy approvalPolicy = builder.approvalPolicy;
            Clock clock = builder.clock;
            AttachmentLimits attachmentLimits = builder.attachmentLimits;
            AttachmentPolicy attachmentPolicy = new AttachmentPolicy(attachmentLimits);
            Map<String, OutputContract<?>> outputContracts = Map.copyOf(builder.outputContracts);
            SubRunPolicy subRunPolicy = builder.subRunPolicy;
            boolean autoRecovery = builder.autoRecovery;
            Duration recoveryInterval = builder.recoveryInterval;
            int maxCachedSessions = builder.maxCachedSessions;
            Duration shutdownTimeout = builder.shutdownTimeout;
            Duration executingClaimLease = builder.executingClaimLease;

            ExecutorService executor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("ja-run-", 0L).factory());
            createdExecutor = executor;
            ExecutorService toolExecutor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("ja-tool-invoke-", 0L).factory());
            createdToolExecutor = toolExecutor;
            ScheduledThreadPoolExecutor deadlineScheduler = new ScheduledThreadPoolExecutor(
                    1,
                    Thread.ofPlatform().daemon(true).name("ja-deadline-", 0L).factory());
            deadlineScheduler.setRemoveOnCancelPolicy(true);
            createdDeadlineScheduler = deadlineScheduler;
            ScheduledExecutorService reconcileScheduler = Executors.newSingleThreadScheduledExecutor(
                    Thread.ofVirtual().name("ja-reconcile-", 0L).factory());
            createdReconcileScheduler = reconcileScheduler;
            ScheduledThreadPoolExecutor compactionDeadlineScheduler = new ScheduledThreadPoolExecutor(
                    1,
                    Thread.ofPlatform().daemon(true).name("ja-compaction-deadline-", 0L).factory());
            compactionDeadlineScheduler.setRemoveOnCancelPolicy(true);
            createdCompactionDeadlineScheduler = compactionDeadlineScheduler;
            // Share a small daemon pool across active segment leases instead of spawning one
            // scheduler executor per run.
            ScheduledThreadPoolExecutor leaseScheduler = new ScheduledThreadPoolExecutor(
                    LEASE_SCHEDULER_CORE_THREADS,
                    Thread.ofPlatform().daemon(true).name("ja-lease-shared-", 0L).factory());
            leaseScheduler.setRemoveOnCancelPolicy(true);
            createdLeaseScheduler = leaseScheduler;

            RuntimeLifecycleManager lifecycleManager = new RuntimeLifecycleManager(
                    resolvedInstanceId, executionAdmission, shutdownTimeout);
            AtomicReference<RuntimeReconciliationService> reconciliationRef = new AtomicReference<>();
            AtomicReference<RuntimeDeadlineScheduler> deadlineRef = new AtomicReference<>();
            AtomicReference<AssembledRuntime> assembledRef = new AtomicReference<>();

            RuntimeSessionCache sessionCache = new RuntimeSessionCache(
                    store,
                    toolOutputStore,
                    lifecycleManager,
                    maxCachedSessions,
                    () -> RuntimeSessionSupport.sessionDependencies(assembledRef.get()));
            StoredRunResultResolver resultResolver = new StoredRunResultResolver(
                    store,
                    contractId -> contractId == null
                            ? Optional.empty()
                            : Optional.ofNullable(outputContracts.get(contractId)));
            RunReconciler runReconciler = new RunReconciler(store, resultResolver);
            RuntimeSubRunBridge subRunBridge = new RuntimeSubRunBridge(
                    store,
                    clock,
                    lifecycleManager,
                    sessionCache,
                    profileCeiling,
                    resultResolver,
                    (parentRun, childRun, terminalState, errorCode) -> {
                        RuntimeReconciliationService svc = reconciliationRef.get();
                        if (svc != null) {
                            svc.onChildRunEnded(parentRun, childRun, terminalState, errorCode);
                        }
                    },
                    new RuntimeSubRunBridge.ProfileResolverFacade() {
                        @Override
                        public Optional<RunProfile> resolve(SessionKey sessionKey, String profileId) {
                            Objects.requireNonNull(sessionKey, "sessionKey");
                            String effectiveId = profileId == null || profileId.isBlank()
                                    ? defaultProfileId
                                    : profileId;
                            return profileResolver.resolve(sessionKey, effectiveId);
                        }

                        @Override
                        public Optional<RunProfile> find(String profileId) {
                            return profileId == null || profileId.isBlank()
                                    ? Optional.empty()
                                    : Optional.ofNullable(profiles.get(profileId));
                        }

                        @Override
                        public Optional<RunProfile> resolveForRecovery(
                                SessionKey sessionKey,
                                String profileId,
                                String version,
                                String expectedFingerprint) {
                            Objects.requireNonNull(sessionKey, "sessionKey");
                            if (profileId == null || profileId.isBlank()
                                    || version == null || version.isBlank()
                                    || expectedFingerprint == null || expectedFingerprint.isBlank()) {
                                throw JaException.invalidArgument(
                                        "profileId, version, and expectedFingerprint are required for recovery");
                            }
                            return profileResolver.resolveForRecovery(
                                    sessionKey, profileId, version, expectedFingerprint);
                        }
                    },
                    liveEventChannel,
                    (parentRunKey, event) -> {
                        AssembledRuntime rt = assembledRef.get();
                        if (rt != null) {
                            rt.publishRunEvent(parentRunKey, event);
                        }
                    });
            DefaultSubRunExecutor subRunExecutor = new DefaultSubRunExecutor(
                    store,
                    store,
                    subRunBridge.createSubRunAdapter(),
                    clock,
                    resolvedInstanceId,
                    executingClaimLease);
            ToolCatalog baseTools = buildFrozenBaseTools(
                    builder,
                    store,
                    subRunExecutor,
                    subRunBridge,
                    toolOutputStore,
                    toolSearchOptions,
                    activeDeferredCandidates);
            // Seed base tool and prompt section names before registering extensions so startup and
            // live refreshes validate against base definitions atomically without a race window.
            ExtensionRegistry extensionRegistry = new ExtensionRegistry(
                    extractToolNames(baseTools), extractPromptSectionNames(basePromptSections));
            createdExtensionRegistry = extensionRegistry;
            for (AgentExtension extension : builder.extensions) {
                extensionRegistry.register(extension);
            }
            extensionRegistry.currentToolCatalog(baseTools);
            extensionRegistry.currentPromptSections(basePromptSections);

            ToolBatchPreflight toolBatchPreflight = ToolBatchPreflight.withScopedChildWait(
                    schemaValidator,
                    approvalPolicy,
                    guardrails,
                    middlewares,
                    clock,
                    subRunBridge::resolveChildWait);
            ToolBatchExecutor toolBatchExecutor = new ToolBatchExecutor(
                    toolOutputProjector,
                    approvalPolicy,
                    middlewares,
                    traceBridge,
                    executionAdmission::acquireTool,
                    clock,
                    executionAdmission::acquireTool);
            RecoveryValidator recoveryValidator = new RecoveryValidator(
                    profileResolver,
                    profileCeiling,
                    contractId -> contractId == null
                            ? Optional.empty()
                            : Optional.ofNullable(outputContracts.get(contractId)),
                    modelRef -> isModelRegistered(providerRegistry, modelRef),
                    toolName -> isToolRegistered(extensionRegistry, baseTools, toolName),
                    () -> extensionRegistry.currentToolCatalog(baseTools),
                    (runKey, contractId) -> findPinnedOutputContract(sessionCache, runKey, contractId));
            SuspensionService suspensionService = new SuspensionService(
                    store,
                    schemaValidator,
                    clock,
                    runKey -> {
                        RuntimeReconciliationService svc = reconciliationRef.get();
                        if (svc != null) {
                            svc.onSuspensionReady(runKey);
                        }
                    },
                    (runKey, event) -> {
                        AssembledRuntime rt = assembledRef.get();
                        if (rt != null) {
                            rt.publishRunEvent(runKey, event);
                        }
                    },
                    subRunExecutor::evaluateChildWaitForTimeout,
                    timerKey -> {
                        RuntimeDeadlineScheduler sched = deadlineRef.get();
                        if (sched != null) {
                            sched.cancelScheduledDeadline(timerKey);
                        }
                    });
            RuntimeDeadlineScheduler deadlineCoordinator = new RuntimeDeadlineScheduler(
                    store, suspensionService, deadlineScheduler, clock, lifecycleManager);
            deadlineRef.set(deadlineCoordinator);

            ContextManager runContextManager = new ContextManager(tokenEstimator);
            RequestPlanner enginePlanner = new RequestPlanner(
                    providerRegistry,
                    attachmentPolicy,
                    tokenEstimator,
                    runContextManager,
                    contextPolicy,
                    sessionKey -> reference -> {
                        StoredAttachment stored = store
                                .findAttachment(sessionKey, reference.attachmentId())
                                .orElseThrow(() -> JaException.protocolError(
                                        "Stored attachment is missing: " + reference.attachmentId()));
                        String base64 = Base64.getEncoder().encodeToString(stored.content());
                        return switch (reference.modality()) {
                            case IMAGE -> new ImageContent(base64, reference.mimeType());
                            case PDF, TEXT_DOCUMENT ->
                                    new DocumentContent(base64, reference.mimeType(), reference.fileName());
                            default -> throw JaException.protocolError(
                                    "Unsupported stored attachment modality: " + reference.modality());
                        };
                    },
                    turnPlanner,
                    () -> extensionRegistry.currentContextContributors(contextContributors),
                    middlewares,
                    modelRouter,
                    null,
                    contributorTimeout);
            RunEngine runEngine = new RunEngine(
                    new RunEngine.Dependencies(
                            store,
                            store,
                            store,
                            providerRegistry,
                            modelRouter,
                            enginePlanner,
                            runContextManager,
                            compactionStrategy,
                            contextPolicy,
                            toolBatchPreflight,
                            toolBatchExecutor,
                            new StructuredOutputCoordinator(),
                            middlewares,
                            approvalPolicy,
                            costEstimator,
                            executionAdmission,
                            traceBridge,
                            clock,
                            executingClaimLease,
                            maxTurns,
                            steeringMode,
                            followUpMode,
                            pendingQueuePolicy,
                            profileResolver,
                            profileCeiling,
                            () -> extensionRegistry.currentToolCatalog(baseTools),
                            toolOutputProjector,
                            outputGuardrails,
                            maxOutputGuardRetries,
                            leaseScheduler,
                            toolSearchOptions,
                            (runKey, candidates) -> {
                                if (candidates == null || candidates.isEmpty()) {
                                    activeDeferredCandidates.remove(runKey);
                                } else {
                                    activeDeferredCandidates.put(runKey, List.copyOf(candidates));
                                }
                            }),
                    ttftTimeout,
                    operationalMetrics);
            RunDispatcher runDispatcher = new RunDispatcher(
                    store,
                    store,
                    runEngine,
                    executionAdmission,
                    traceBridge,
                    executor,
                    clock,
                    () -> {
                        RuntimeReconciliationService svc = reconciliationRef.get();
                        if (svc != null) {
                            svc.onRunPermitReleased();
                        }
                    });
            RuntimeReconciliationService reconciliationService = new RuntimeReconciliationService(
                    store,
                    suspensionService,
                    resultResolver,
                    subRunExecutor,
                    runDispatcher,
                    executor,
                    reconcileScheduler,
                    clock,
                    lifecycleManager,
                    sessionCache,
                    deadlineCoordinator,
                    (runKey, event) -> {
                        AssembledRuntime rt = assembledRef.get();
                        if (rt != null) {
                            rt.publishRunEvent(runKey, event);
                        }
                    },
                    pollHookSupplier);
            reconciliationRef.set(reconciliationService);
            deadlineCoordinator.setChildWaitReevaluator(reconciliationService::tryWakeChildWait);

            RunRecoveryScanner recoveryScanner = new RunRecoveryScanner(
                    store,
                    store,
                    store,
                    suspensionService,
                    recoveryValidator,
                    resolvedInstanceId,
                    executingClaimLease,
                    recoveryInterval,
                    shutdownTimeout,
                    128,
                    clock,
                    executionAdmission,
                    reconciliationService::dispatchAdvance,
                    reconciliationService::logRecoveryRejection,
                    operationalMetrics,
                    lifecycleManager::beginAdmission,
                    lifecycleManager::endAdmission,
                    reconciliationService::reconcileOpenChildWaits);
            createdRecoveryScanner = recoveryScanner;
            RuntimeDiagnostics diagnostics = new RuntimeDiagnostics(
                    resolvedInstanceId,
                    model,
                    profiles,
                    defaultProfileId,
                    pureDynamicProfiles,
                    profileCeiling,
                    extensionRegistry,
                    baseTools,
                    basePromptSections,
                    compactionStrategy,
                    providerRegistry,
                    credentialResolver,
                    outputContracts,
                    executionAdmission,
                    shutdownTimeout,
                    lifecycleManager::state,
                    sessionCache::activeSessionCount,
                    (sessionKey, profileId) -> {
                        Objects.requireNonNull(sessionKey, "sessionKey");
                        String effectiveId = profileId == null || profileId.isBlank()
                                ? defaultProfileId
                                : profileId;
                        return profileResolver.resolve(sessionKey, effectiveId);
                    });

            AssembledRuntime assembled = new AssembledRuntime(
                    settings, model, transportOptions, providerRegistry, ownsProviderRegistry,
                    credentialResolver, systemPrompt, basePromptSections, profiles,
                    defaultProfileId, profileResolver, profileCeiling, extensionRegistry,
                    baseTools, middlewares, guardrails, inputGuardrails,
                    outputGuardrails, maxOutputGuardRetries, contextContributors,
                    contributorTimeout, turnPlanner,
                    modelRouter, costEstimator, costPolicy, traceBridge, operationalMetrics,
                    ttftTimeout, store, liveEventChannel, streamEpoch, journalPollInterval,
                    maxSubscriptionLifetime, wireCodec, eventDelivery, ownsEventDelivery,
                    contextBudget, contextPolicy, tokenEstimator, maxTokens, temperature,
                    compactionStrategy, defaultBudget, toolExecutionPolicy, loopGuardPolicy,
                    promptCachePolicy, admissionPolicy, executionAdmission, pendingQueuePolicy,
                    steeringMode, followUpMode, maxTurns, toolSearchOptions,
                    toolOutputProjector, toolOutputStore,
                    thinkingLevel,
                    schemaValidator, approvalPolicy, clock, attachmentLimits, attachmentPolicy,
                    outputContracts, subRunPolicy, builder.enableAskUserTool,
                    builder.enableSubtaskTool, autoRecovery, recoveryInterval, maxCachedSessions,
                    shutdownTimeout, resolvedInstanceId, executingClaimLease, executor,
                    toolExecutor, deadlineScheduler, reconcileScheduler,
                    compactionDeadlineScheduler, leaseScheduler, subRunExecutor, toolBatchPreflight,
                    toolBatchExecutor, suspensionService, recoveryValidator, resultResolver,
                    runReconciler, runDispatcher, recoveryScanner, runEngine, lifecycleManager,
                    sessionCache, deadlineCoordinator, reconciliationService, diagnostics);
            assembledRef.set(assembled);
            operationalMetrics.bindActiveSseSubscriptions(eventDelivery::activeSubscriptionCount);
            operationalMetrics.bindRecoveryBacklog(recoveryScanner::lastBacklogCount);
            return assembled;
        } catch (Throwable error) {
            if (createdRecoveryScanner != null) {
                RunRecoveryScanner scannerToClose = createdRecoveryScanner;
                RuntimeLifecycleManager.closeQuietly(
                        "recoveryScanner", () -> scannerToClose.close(Duration.ZERO));
            }
            if (createdCompactionDeadlineScheduler != null) {
                createdCompactionDeadlineScheduler.shutdownNow();
            }
            if (createdLeaseScheduler != null) {
                createdLeaseScheduler.shutdownNow();
            }
            if (createdReconcileScheduler != null) {
                createdReconcileScheduler.shutdownNow();
            }
            if (createdDeadlineScheduler != null) {
                createdDeadlineScheduler.shutdownNow();
            }
            if (createdToolExecutor != null) {
                createdToolExecutor.shutdownNow();
            }
            if (createdExecutor != null) {
                createdExecutor.shutdownNow();
            }
            if (createdExtensionRegistry != null) {
                RuntimeLifecycleManager.closeQuietly(
                        "extensionRegistry", createdExtensionRegistry::closeOwned);
            }
            if (createdEventDelivery != null) {
                RuntimeLifecycleManager.closeQuietly("eventDelivery", createdEventDelivery::close);
            }
            if (createdProviderRegistry != null) {
                RuntimeLifecycleManager.closeQuietly(
                        "providerRegistry", createdProviderRegistry::close);
            }
            throw error;
        }
    }

    private static Optional<OutputContract<?>> findPinnedOutputContract(
            RuntimeSessionCache sessionCache, RunKey runKey, String contractId) {
        AgentSession localSession = sessionCache.getCached(runKey.sessionKey());
        return localSession == null
                ? Optional.empty()
                : localSession.findPinnedOutputContract(runKey, contractId);
    }

    private static boolean isModelRegistered(ProviderRegistry registry, ModelRef modelRef) {
        try {
            registry.resolve(modelRef);
            return true;
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    private static boolean isToolRegistered(
            ExtensionRegistry extensionRegistry, ToolCatalog baseTools, String toolName) {
        try {
            return extensionRegistry.currentToolCatalog(baseTools).find(toolName).isPresent();
        } catch (RuntimeException error) {
            return false;
        }
    }

    private static RunProfileResolver staticProfileResolver(Map<String, RunProfile> profiles) {
        Map<String, RunProfile> snapshot = Map.copyOf(profiles);
        return (sessionKey, profileId) -> {
            Objects.requireNonNull(sessionKey, "sessionKey");
            if (profileId == null || profileId.isBlank()) {
                return Optional.empty();
            }
            return Optional.ofNullable(snapshot.get(profileId));
        };
    }

    private static ToolCatalog buildFrozenBaseTools(
            AgentRuntimeBuilder<?> builder,
            AgentStore store,
            DefaultSubRunExecutor subRunExecutor,
            RuntimeSubRunBridge subRunBridge,
            ToolOutputStore toolOutputStore,
            ToolSearchOptions toolSearchOptions,
            ConcurrentMap<RunKey, List<ToolSearchCandidate>> activeDeferredCandidates) {
        ToolCatalog catalog = builder.tools.copy();
        if (builder.enableAskUserTool && catalog.find(AskUserTool.TOOL_NAME).isEmpty()) {
            catalog.register(AskUserTool.instance());
        }
        if (toolOutputStore != null && catalog.find(ReadToolOutputTool.TOOL_NAME).isEmpty()) {
            catalog.register(new ReadToolOutputTool(toolOutputStore));
        }
        if (toolSearchOptions.enabled()) {
            if (catalog.find(ToolSearchTool.TOOL_NAME).isPresent()) {
                throw JaException.invalidArgument(
                        "Tool name '" + ToolSearchTool.TOOL_NAME
                                + "' is reserved when deferred tool search is enabled");
            }
            catalog.register(new ToolSearchTool(
                    toolSearchOptions,
                    key -> activeDeferredCandidates.getOrDefault(key, List.of())));
        }
        if (builder.enableSubtaskTool) {
            catalog.register(new DelegateSubtaskTool(
                    subRunExecutor, subRunBridge::resolveParentScope));
            catalog.register(new GetSubtaskResultTool(subRunExecutor, store));
            catalog.register(new WaitSubtasksTool(subRunExecutor, store));
            catalog.register(new CancelSubtaskTool(subRunExecutor, store));
        }
        return catalog.freeze();
    }

    /** Extracts all registered tool names from a frozen base catalog for collision checks. */
    private static Set<String> extractToolNames(ToolCatalog catalog) {
        List<AgentTool> registered = catalog.tools();
        if (registered.isEmpty()) {
            return Set.of();
        }
        Set<String> names = new HashSet<>(registered.size());
        for (AgentTool tool : registered) {
            names.add(tool.definition().name());
        }
        return Set.copyOf(names);
    }

    /** Extracts all base prompt section names for extension collision validation. */
    private static Set<String> extractPromptSectionNames(List<PromptSection> sections) {
        if (sections.isEmpty()) {
            return Set.of();
        }
        Set<String> names = new HashSet<>(sections.size());
        for (PromptSection section : sections) {
            names.add(section.name());
        }
        return Set.copyOf(names);
    }

    private static List<PromptSection> sortedPromptSections(List<PromptSection> sections) {
        List<PromptSection> sorted = new ArrayList<>(sections);
        sorted.sort(Comparator.comparingInt(PromptSection::order).thenComparing(PromptSection::name));
        Set<String> names = new HashSet<>();
        for (PromptSection section : sorted) {
            if (!names.add(section.name())) {
                throw JaException.invalidArgument("Duplicate prompt section: " + section.name());
            }
        }
        return List.copyOf(sorted);
    }

    private static List<AgentMiddleware> sortedMiddlewares(List<AgentMiddleware> middlewares) {
        List<AgentMiddleware> sorted = new ArrayList<>(middlewares);
        sorted.sort(Comparator.comparingInt(AgentMiddleware::order));
        return List.copyOf(sorted);
    }
}
