/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextManager;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.governance.CostEstimator;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.internal.PendingMessageQueue;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.ContextContributor;
import io.github.kongweiguang.ja.agent.middleware.OutputGuardrail;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.output.StructuredOutputCoordinator;
import io.github.kongweiguang.ja.agent.output.StructuredOutputValidator;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RequestPlanner;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileResolver;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionStorageException;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.store.SuspensionStore;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.tool.DefaultToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.agent.trace.TraceContext;
import io.github.kongweiguang.ja.agent.trace.TraceScope;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.FallbackModelRouter;
import io.github.kongweiguang.ja.ai.spi.ModelRouter;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single authoritative six-phase execution and recovery state machine for Ja 1.0 runs.
 *
 * <p>Fresh runs, approval/input/child-wait resumptions, crash recoveries, and idempotent retries
 * all advance through {@link #advance(ExecutionSegment)}. Every durable transition passes
 * through {@link RunExecutionStore#commit} guarded by optimistic revision, expected tip, and
 * {@link SegmentLease} fencing so losing ownership immediately stops writes instead of overwriting
 * a newer owner.
 *
 * <p>Phase execution is delegated to six cohesive collaborators ({@link PrepareTurnPhase},
 * {@link CallModelPhase}, {@link PrepareToolsPhase}, {@link ExecuteToolsPhase},
 * {@link FinalizeTurnPhase}, {@link FinalizeRunPhase}) operating on a single per-segment
 * {@link RunSegmentContext}. No {@code ThreadLocal} state or framework-specific dependencies enter
 * this class.
 *
 * @author kongweiguang
 */
public final class RunEngine {
    private static final Logger LOGGER = LoggerFactory.getLogger(RunEngine.class);

    private final Dependencies deps;
    private final OperationalMetrics operationalMetrics;
    private final PrepareTurnPhase prepareTurnPhase;
    private final CallModelPhase callModelPhase;
    private final PrepareToolsPhase prepareToolsPhase;
    private final ExecuteToolsPhase executeToolsPhase;
    private final FinalizeTurnPhase finalizeTurnPhase;
    private final FinalizeRunPhase finalizeRunPhase;

    /**
     * Explicit reason explaining why an execution segment was requested to stop.
     *
     * <p>Distinguishes rolling {@link #RUNTIME_SHUTDOWN} from durable {@link #USER_CANCEL} so
     * graceful drain leaves safely recoverable checkpoints intact instead of finalizing runs as
     * business {@code CANCELLED}.
     *
     * @author kongweiguang
     */
    public enum StopCause {
        /** No stop has been requested. */
        NONE,
        /** Durable or cooperative cancellation initiated by a user or caller. */
        USER_CANCEL,
        /** Graceful runtime drain/shutdown that must preserve recoverable checkpoints. */
        RUNTIME_SHUTDOWN,
        /** Execution fence ownership was lost to expiry or another instance. */
        LEASE_LOST,
        /** Run wall-clock or active-duration budget deadline expired. */
        DEADLINE,
        /** Model call exceeded its configured time-to-first-token timeout. */
        TTFT_TIMEOUT
    }

    /**
     * Immutable runtime collaborator bundle wired into a {@link RunEngine}.
     *
     * @author kongweiguang
     */
    public record Dependencies(
            SessionStore sessionStore,
            RunExecutionStore runExecutionStore,
            SuspensionStore suspensionStore,
            ProviderRegistry providerRegistry,
            ModelRouter modelRouter,
            RequestPlanner requestPlanner,
            ContextManager contextManager,
            CompactionStrategy compactionStrategy,
            ContextPolicy contextPolicy,
            ToolBatchPreflight toolBatchPreflight,
            ToolBatchExecutor toolBatchExecutor,
            StructuredOutputCoordinator structuredOutputCoordinator,
            List<AgentMiddleware> middlewares,
            ApprovalPolicy approvalPolicy,
            CostEstimator costEstimator,
            ExecutionAdmissionController admissionController,
            ExecutionTraceBridge traceBridge,
            Clock clock,
            Duration leaseDuration,
            int maxTurns,
            QueueDrainMode steeringMode,
            QueueDrainMode followUpMode,
            PendingQueuePolicy pendingQueuePolicy,
            RunProfileResolver profileResolver,
            ProfileCeiling profileCeiling,
            Supplier<ToolCatalog> toolCatalogSupplier,
            ToolOutputProjector outputProjector,
            List<OutputGuardrail> outputGuardrails,
            int maxOutputGuardRetries) {
        /** Backward-compatible constructor defaulting queue bounds to {@link PendingQueuePolicy#defaults()}. */
        public Dependencies(
                SessionStore sessionStore, RunExecutionStore runExecutionStore, SuspensionStore suspensionStore,
                ProviderRegistry providerRegistry, ModelRouter modelRouter, RequestPlanner requestPlanner,
                ContextManager contextManager, CompactionStrategy compactionStrategy, ContextPolicy contextPolicy,
                ToolBatchPreflight toolBatchPreflight, ToolBatchExecutor toolBatchExecutor,
                StructuredOutputCoordinator structuredOutputCoordinator, List<AgentMiddleware> middlewares,
                ApprovalPolicy approvalPolicy, CostEstimator costEstimator,
                ExecutionAdmissionController admissionController, ExecutionTraceBridge traceBridge,
                Clock clock, Duration leaseDuration, int maxTurns,
                QueueDrainMode steeringMode, QueueDrainMode followUpMode) {
            this(sessionStore, runExecutionStore, suspensionStore, providerRegistry, modelRouter,
                    requestPlanner, contextManager, compactionStrategy, contextPolicy, toolBatchPreflight,
                    toolBatchExecutor, structuredOutputCoordinator, middlewares, approvalPolicy,
                    costEstimator, admissionController, traceBridge, clock, leaseDuration, maxTurns,
                    steeringMode, followUpMode, PendingQueuePolicy.defaults());
        }

        /** Retains the original dependency signature with no live profile resolver. */
        public Dependencies(
                SessionStore sessionStore, RunExecutionStore runExecutionStore, SuspensionStore suspensionStore,
                ProviderRegistry providerRegistry, ModelRouter modelRouter, RequestPlanner requestPlanner,
                ContextManager contextManager, CompactionStrategy compactionStrategy, ContextPolicy contextPolicy,
                ToolBatchPreflight toolBatchPreflight, ToolBatchExecutor toolBatchExecutor,
                StructuredOutputCoordinator structuredOutputCoordinator, List<AgentMiddleware> middlewares,
                ApprovalPolicy approvalPolicy, CostEstimator costEstimator,
                ExecutionAdmissionController admissionController, ExecutionTraceBridge traceBridge,
                Clock clock, Duration leaseDuration, int maxTurns,
                QueueDrainMode steeringMode, QueueDrainMode followUpMode,
                PendingQueuePolicy pendingQueuePolicy) {
            this(sessionStore, runExecutionStore, suspensionStore, providerRegistry, modelRouter,
                    requestPlanner, contextManager, compactionStrategy, contextPolicy, toolBatchPreflight,
                    toolBatchExecutor, structuredOutputCoordinator, middlewares, approvalPolicy,
                    costEstimator, admissionController, traceBridge, clock, leaseDuration, maxTurns,
                    steeringMode, followUpMode, pendingQueuePolicy,
                    null, ProfileCeiling.unrestricted(), null, new DefaultToolOutputProjector(),
                    List.of(), 2);
        }

        /** Backward-compatible constructor defaulting {@code outputProjector} to {@link DefaultToolOutputProjector}. */
        public Dependencies(
                SessionStore sessionStore, RunExecutionStore runExecutionStore, SuspensionStore suspensionStore,
                ProviderRegistry providerRegistry, ModelRouter modelRouter, RequestPlanner requestPlanner,
                ContextManager contextManager, CompactionStrategy compactionStrategy, ContextPolicy contextPolicy,
                ToolBatchPreflight toolBatchPreflight, ToolBatchExecutor toolBatchExecutor,
                StructuredOutputCoordinator structuredOutputCoordinator, List<AgentMiddleware> middlewares,
                ApprovalPolicy approvalPolicy, CostEstimator costEstimator,
                ExecutionAdmissionController admissionController, ExecutionTraceBridge traceBridge,
                Clock clock, Duration leaseDuration, int maxTurns,
                QueueDrainMode steeringMode, QueueDrainMode followUpMode,
                PendingQueuePolicy pendingQueuePolicy,
                RunProfileResolver profileResolver,
                ProfileCeiling profileCeiling,
                Supplier<ToolCatalog> toolCatalogSupplier) {
            this(sessionStore, runExecutionStore, suspensionStore, providerRegistry, modelRouter,
                    requestPlanner, contextManager, compactionStrategy, contextPolicy, toolBatchPreflight,
                    toolBatchExecutor, structuredOutputCoordinator, middlewares, approvalPolicy,
                    costEstimator, admissionController, traceBridge, clock, leaseDuration, maxTurns,
                    steeringMode, followUpMode, pendingQueuePolicy,
                    profileResolver, profileCeiling, toolCatalogSupplier, new DefaultToolOutputProjector(),
                    List.of(), 2);
        }

        /** Backward-compatible constructor defaulting output guardrails to empty and retries to 2. */
        public Dependencies(
                SessionStore sessionStore, RunExecutionStore runExecutionStore, SuspensionStore suspensionStore,
                ProviderRegistry providerRegistry, ModelRouter modelRouter, RequestPlanner requestPlanner,
                ContextManager contextManager, CompactionStrategy compactionStrategy, ContextPolicy contextPolicy,
                ToolBatchPreflight toolBatchPreflight, ToolBatchExecutor toolBatchExecutor,
                StructuredOutputCoordinator structuredOutputCoordinator, List<AgentMiddleware> middlewares,
                ApprovalPolicy approvalPolicy, CostEstimator costEstimator,
                ExecutionAdmissionController admissionController, ExecutionTraceBridge traceBridge,
                Clock clock, Duration leaseDuration, int maxTurns,
                QueueDrainMode steeringMode, QueueDrainMode followUpMode,
                PendingQueuePolicy pendingQueuePolicy,
                RunProfileResolver profileResolver,
                ProfileCeiling profileCeiling,
                Supplier<ToolCatalog> toolCatalogSupplier,
                ToolOutputProjector outputProjector) {
            this(sessionStore, runExecutionStore, suspensionStore, providerRegistry, modelRouter,
                    requestPlanner, contextManager, compactionStrategy, contextPolicy, toolBatchPreflight,
                    toolBatchExecutor, structuredOutputCoordinator, middlewares, approvalPolicy,
                    costEstimator, admissionController, traceBridge, clock, leaseDuration, maxTurns,
                    steeringMode, followUpMode, pendingQueuePolicy,
                    profileResolver, profileCeiling, toolCatalogSupplier, outputProjector,
                    List.of(), 2);
        }

        /** Validates required collaborators, fills safe defaults, and freezes middleware order. */
        public Dependencies {
            Objects.requireNonNull(sessionStore, "sessionStore");
            Objects.requireNonNull(runExecutionStore, "runExecutionStore");
            Objects.requireNonNull(suspensionStore, "suspensionStore");
            Objects.requireNonNull(providerRegistry, "providerRegistry");
            modelRouter = modelRouter == null ? FallbackModelRouter.defaults() : modelRouter;
            Objects.requireNonNull(requestPlanner, "requestPlanner");
            Objects.requireNonNull(contextManager, "contextManager");
            Objects.requireNonNull(compactionStrategy, "compactionStrategy");
            Objects.requireNonNull(contextPolicy, "contextPolicy");
            Objects.requireNonNull(toolBatchPreflight, "toolBatchPreflight");
            Objects.requireNonNull(toolBatchExecutor, "toolBatchExecutor");
            Objects.requireNonNull(structuredOutputCoordinator, "structuredOutputCoordinator");
            middlewares = middlewares == null ? List.of() : List.copyOf(middlewares);
            Objects.requireNonNull(approvalPolicy, "approvalPolicy");
            costEstimator = costEstimator == null ? CostEstimator.none() : costEstimator;
            Objects.requireNonNull(admissionController, "admissionController");
            traceBridge = traceBridge == null ? ExecutionTraceBridge.noop() : traceBridge;
            clock = clock == null ? Clock.systemUTC() : clock;
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            if (leaseDuration.isZero() || leaseDuration.isNegative()) {
                throw JaException.invalidArgument("leaseDuration must be positive");
            }
            if (maxTurns <= 0) {
                throw JaException.invalidArgument("maxTurns must be positive");
            }
            Objects.requireNonNull(steeringMode, "steeringMode");
            Objects.requireNonNull(followUpMode, "followUpMode");
            pendingQueuePolicy = pendingQueuePolicy == null
                    ? PendingQueuePolicy.defaults()
                    : pendingQueuePolicy;
            profileCeiling = profileCeiling == null
                    ? ProfileCeiling.unrestricted()
                    : profileCeiling;
            outputProjector = outputProjector == null
                    ? new DefaultToolOutputProjector()
                    : outputProjector;
            outputGuardrails = outputGuardrails == null ? List.of() : List.copyOf(outputGuardrails);
            if (maxOutputGuardRetries < 0 || maxOutputGuardRetries > 5) {
                throw JaException.invalidArgument("maxOutputGuardRetries must be between 0 and 5");
            }
        }
    }

    /**
     * Atomic per-turn extension view so tools, prompt sections, and context contributors all
     * observe the exact same snapshot even if an extension refreshes mid-turn.
     *
     * @author kongweiguang
     * @param toolCatalog merged tool catalog snapshot for this turn
     * @param promptSections merged prompt sections derived from the same extension view
     * @param contextContributors optional merged context contributors; null uses planner default
     */
    public record TurnCatalogSnapshot(
            ToolCatalog toolCatalog,
            List<PromptSection> promptSections,
            List<ContextContributor> contextContributors) {
        /** Validates required catalog and freezes section and contributor collections. */
        public TurnCatalogSnapshot {
            Objects.requireNonNull(toolCatalog, "toolCatalog");
            promptSections = promptSections == null ? List.of() : List.copyOf(promptSections);
            contextContributors = contextContributors == null ? null : List.copyOf(contextContributors);
        }
    }

    /**
     * Minimal handle contract bridging {@link RunEngine} to a live run facade without exposing
     * {@code AgentSession} or {@code DefaultAgentRun} internals.
     *
     * @author kongweiguang
     */
    public interface RunHandle {
        /** Returns the tenant-scoped identity of the active run. */
        RunKey runKey();

        /** Returns the cooperative cancellation token bound to this run. */
        CancellationToken cancellation();

        /** Updates the handle's observed lifecycle state after a durable transition. */
        void transitionState(RunState target);

        /** Publishes one milestone or transient live event to attached observers. */
        void emit(AgentEvent event);

        /**
         * Publishes one milestone or transient live event together with its exact committed journal
         * cursor when persisted atomically ahead of live delivery.
         */
        default void emit(AgentEvent event, Long journalCursor) {
            emit(event);
        }

        /** Delivers the finalized terminal result once the run finishes. */
        void complete(AgentResult<?> result);

        /** Marks a deferred segment-owned terminal publication for reconciliation guards. */
        default void markTerminalPublicationPending() {
            // Direct test handles have no session reconciliation race.
        }

        /** Clears the deferred terminal publication marker after owner completion. */
        default void clearTerminalPublicationPending() {
            // Direct test handles have no session reconciliation race.
        }

        /** Returns whether deferred owner completion still has terminal publication ownership. */
        default boolean isTerminalPublicationPending() {
            return false;
        }

        /** Drains inner-loop steering messages according to {@code mode}. */
        List<UserMessage> drainSteering(QueueDrainMode mode);

        /** Drains outer-loop follow-up messages according to {@code mode}. */
        List<UserMessage> drainFollowUp(QueueDrainMode mode);

        /** Selects the next pending command set and may close its run-scoped acceptance boundary. */
        default PendingQueues drainPendingCommands(
                QueueDrainMode steeringMode,
                QueueDrainMode followUpMode,
                boolean allowFollowUp,
                boolean closeBoundaryIfEmpty) {
            List<UserMessage> steering = drainSteering(steeringMode);
            if (!steering.isEmpty() || !allowFollowUp) {
                return new PendingQueues(steering, List.of());
            }
            return new PendingQueues(List.of(), drainFollowUp(followUpMode));
        }

        /** Peeks pending live commands without removing them from bounded session queues. */
        default PendingQueues peekPendingCommands(
                QueueDrainMode steeringMode,
                QueueDrainMode followUpMode,
                boolean allowFollowUp,
                boolean closeBoundaryIfEmpty) {
            return drainPendingCommands(steeringMode, followUpMode, allowFollowUp, closeBoundaryIfEmpty);
        }

        /** Consumes previously peeked head messages after durable turn persistence succeeds. */
        default void confirmPendingCommandsConsumed(int steeringCount, int followUpCount) {}

        /** Reopens a closed acceptance boundary when finalization fails without committing. */
        default void reopenPendingCommandBoundary() {}

        /** Records an unresolved ambiguous turn commit for revision-based reconciliation on next load. */
        default void deferPendingCommandAck(
                long preCommitRevision,
                int steeringCount,
                int followUpCount,
                boolean closedBoundary) {}

        /** Reconciles any deferred ambiguous command acknowledgement against durable run revision. */
        default void reconcilePendingCommandAck(long durableRevision, boolean terminal) {}

        /** Returns the active structured-output contract, or {@code null} when unconstrained. */
        OutputContract<?> outputContract();

        /** Returns the pinned definition and effective per-run policies when supplied by a session. */
        default ResolvedRunProfile resolvedProfile() {
            return null;
        }

        /** Returns the current immutable tool catalog snapshot visible to this run. */
        ToolCatalog currentToolCatalog();

        /** Returns the stable leading system prompt text; defaults to empty string. */
        default String systemPrompt() {
            return "";
        }

        /** Returns ordered stable prompt sections placed in the cached system prefix. */
        default List<PromptSection> promptSections() {
            return List.of();
        }

        /** Returns an optional explicit output token cap for model requests. */
        default Integer maxTokens() {
            return null;
        }

        /** Returns an optional sampling temperature for model requests. */
        default Double temperature() {
            return null;
        }

        /** Captures one atomic extension view for the current turn. */
        default TurnCatalogSnapshot captureTurnCatalog() {
            return new TurnCatalogSnapshot(currentToolCatalog(), promptSections(), null);
        }

        /** Returns the per-session context manager isolating anchor and calibration state. */
        default ContextManager contextManager() {
            return null;
        }

        /** Returns the active stop cause for this run handle. */
        default StopCause stopCause() {
            return StopCause.NONE;
        }

        /** Hook invoked after a durable store commit appends new journal events. */
        default void onCommittedEvents(List<JournalEvent> appendedEvents) {
            // Live delivery hooks may override when attached to a journal-backed channel.
        }
    }

    /** Creates a run engine without a separate time-to-first-token timeout. */
    public RunEngine(Dependencies dependencies) {
        this(dependencies, null);
    }

    /** Creates a run engine with an optional positive time-to-first-token (TTFT) ceiling. */
    public RunEngine(Dependencies dependencies, Duration ttftTimeout) {
        this(dependencies, ttftTimeout, OperationalMetrics.noop());
    }

    /** Creates a run engine with optional TTFT timeout and operational metrics instrumentation. */
    public RunEngine(
            Dependencies dependencies, Duration ttftTimeout, OperationalMetrics operationalMetrics) {
        this.deps = Objects.requireNonNull(dependencies, "dependencies");
        if (ttftTimeout != null && (ttftTimeout.isZero() || ttftTimeout.isNegative())) {
            throw JaException.invalidArgument("ttftTimeout must be positive");
        }
        this.operationalMetrics = operationalMetrics == null
                ? OperationalMetrics.noop()
                : operationalMetrics;
        List<AgentMiddleware> ordered = new ArrayList<>(deps.middlewares());
        ordered.sort(Comparator.comparingInt(AgentMiddleware::order));
        List<AgentMiddleware> sortedMiddlewares = List.copyOf(ordered);
        StructuredOutputValidator outputValidator = new StructuredOutputValidator();

        this.finalizeRunPhase = new FinalizeRunPhase(deps);
        this.prepareTurnPhase = new PrepareTurnPhase(deps, ttftTimeout, finalizeRunPhase);
        this.callModelPhase = new CallModelPhase(deps, ttftTimeout, prepareTurnPhase, finalizeRunPhase);
        this.prepareToolsPhase = new PrepareToolsPhase(deps, finalizeRunPhase);
        this.executeToolsPhase = new ExecuteToolsPhase(deps, prepareToolsPhase, finalizeRunPhase);
        this.finalizeTurnPhase = new FinalizeTurnPhase(
                deps, sortedMiddlewares, outputValidator, finalizeRunPhase);
    }

    /**
     * Advances a dispatched {@link ExecutionSegment} across the six orthogonal
     * {@link ExecutionPhase}s until it reaches a terminal or durable blocked state.
     */
    public void advance(ExecutionSegment executionSegment) {
        Objects.requireNonNull(executionSegment, "executionSegment");
        RunHandle handle = Objects.requireNonNull(executionSegment.handle(), "executionSegment.handle()");
        ExecutionFence initialFence =
                Objects.requireNonNull(executionSegment.fence(), "executionSegment.fence()");
        TraceContext callerTrace = executionSegment.traceContext() != null
                ? executionSegment.traceContext()
                : deps.traceBridge().capture();
        try {
            advanceSegment(handle, initialFence, callerTrace, executionSegment);
        } finally {
            if (!executionSegment.isDispatcherManaged()) {
                executionSegment.completeAfterExit();
            }
        }
    }

    /**
     * Legacy entry point retained for direct unit-test callers that have not migrated to
     * {@link #advance(ExecutionSegment)}. Acquires run admission permits locally.
     *
     * @deprecated Prefer {@link #advance(ExecutionSegment)}.
     */
    @Deprecated(forRemoval = false)
    public void advance(RunHandle handle, ExecutionFence initialFence) {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(initialFence, "initialFence");
        RunKey runKey = Objects.requireNonNull(handle.runKey(), "handle.runKey()");
        TraceContext callerTrace = deps.traceBridge().capture();
        try (CancellationTokenSource admitCancel = new CancellationTokenSource();
                AutoCloseable parentReg = RunSupport.linkCancellation(handle.cancellation(), admitCancel);
                ExecutionAdmissionController.AdmissionPermit runPermit =
                        deps.admissionController().acquireRun(runKey.sessionKey().tenantId(), admitCancel)) {
            advanceSegment(handle, initialFence, callerTrace, runPermit);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.CANCELLED) {
                LOGGER.debug("Run segment {} interrupted before start: {}", runKey.runId(), error.getMessage());
                return;
            }
            throw error;
        } catch (Exception error) {
            if (error instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw JaException.internalError(
                    "Failed while managing run segment lifecycle for " + runKey.runId(), error);
        }
    }

    /** Executes one fenced segment while guaranteeing trace activation and resource release. */
    private void advanceSegment(
            RunHandle handle,
            ExecutionFence initialFence,
            TraceContext callerTrace,
            AutoCloseable ownedResource) {
        RunKey runKey = Objects.requireNonNull(handle.runKey(), "handle.runKey()");
        long segmentStartNanos = System.nanoTime();
        AutoCloseable ownedToClose =
                (ownedResource instanceof ExecutionSegment execSegment && execSegment.isDispatcherManaged())
                        ? null
                        : ownedResource;
        try (AutoCloseable owned = ownedToClose;
                TraceScope ignored = deps.traceBridge().activate(callerTrace);
                CancellationTokenSource segmentCancel = new CancellationTokenSource();
                AutoCloseable parentReg = RunSupport.linkCancellation(handle.cancellation(), segmentCancel);
                SegmentLease lease = SegmentLease.create(
                        deps.runExecutionStore(),
                        runKey,
                        initialFence,
                        deps.leaseDuration(),
                        deps.clock(),
                        () -> segmentCancel.cancel("Execution fence lost"),
                        intent -> segmentCancel.cancel(RunSupport.defaultReason(
                                intent == null ? null : intent.reason(), "Cancellation requested")),
                        operationalMetrics)) {
            if (!lease.startEnsuringFreshLease()) {
                if (RunSupport.isRecoverableAfterLeaseActivationFailure(deps, runKey, initialFence)) {
                    throw new SessionStorageException(
                            "Recoverable lease activation failure before execution start for run "
                                    + runKey.runId(),
                            null);
                }
                LOGGER.warn(
                        "Stopping run segment {} because execution fence {} is no longer eligible before start",
                        runKey.runId(),
                        initialFence);
                return;
            }
            RunSegmentContext segment = RunSegmentContext.load(
                    deps,
                    handle,
                    runKey,
                    lease,
                    segmentCancel,
                    segmentStartNanos,
                    ownedResource instanceof ExecutionSegment execSegment ? execSegment : null);
            if (segment == null) {
                return;
            }
            try {
                driveLoop(segment);
            } finally {
                RunSegmentContext.captureUnpersistedAccounting(segment);
            }
            if (ownedResource instanceof ExecutionSegment execSegment) {
                if (segment.run.state() == RunState.SUSPENDED
                        || segment.run.state() == RunState.PAUSED
                        || segment.run.state() == RunState.OUTCOME_UNKNOWN) {
                    execSegment.releaseSessionPermit();
                } else if (!segment.run.state().isTerminal()
                        && (lease.isFenceLost()
                                || lease.currentFence().isExpiredAt(deps.clock().instant()))) {
                    execSegment.requestLeaseReacquireAfterExit();
                }
            }
        } catch (RunSegmentContext.TransientProfileResolutionException transientFailure) {
            if (ownedResource instanceof ExecutionSegment execSegment) {
                execSegment.requestLeaseReacquireAfterExit();
            }
            LOGGER.info(
                    "Pausing run {} after transient profile resolver failure: {}",
                    runKey.runId(),
                    RunSupport.safeError(transientFailure.error().getMessage()));
        } catch (SessionConflictException conflict) {
            if (ownedResource instanceof ExecutionSegment execSegment) {
                execSegment.requestLeaseReacquireAfterExit();
            }
            LOGGER.warn(
                    "Stopping run segment {} due to store conflict/fence loss: {}",
                    runKey.runId(),
                    RunSupport.safeError(conflict.getMessage()));
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.CANCELLED) {
                LOGGER.debug("Run segment {} interrupted before start: {}", runKey.runId(), error.getMessage());
                return;
            }
            throw error;
        } catch (Exception error) {
            if (error instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw JaException.internalError(
                    "Failed while managing run segment lifecycle for " + runKey.runId(), error);
        }
    }

    /** Loops across orthogonal execution phases until terminal completion, block, or fence loss. */
    private void driveLoop(RunSegmentContext segment) {
        try {
            PendingQueues restoredQueues = segment.checkpoint.queues();
            PendingMessageQueue.validate(
                    deps.pendingQueuePolicy(), restoredQueues.steering(), "Restored steering queue");
            PendingMessageQueue.validate(
                    deps.pendingQueuePolicy(), restoredQueues.followUp(), "Restored follow-up queue");
            while (!segment.finished && !segment.lease.isFenceLost()) {
                ExecutionPhase phase = segment.checkpoint.phase();
                switch (phase) {
                    case PREPARE_TURN -> prepareTurnPhase.handle(segment);
                    case CALL_MODEL -> callModelPhase.handle(segment);
                    case PREPARE_TOOLS -> prepareToolsPhase.handle(segment);
                    case EXECUTE_TOOLS -> executeToolsPhase.handle(segment);
                    case FINALIZE_TURN -> finalizeTurnPhase.handle(segment);
                    case FINALIZE_RUN -> {
                        finalizeRunPhase.handle(segment);
                        return;
                    }
                    default -> throw JaException.internalError(
                            "Unsupported ExecutionPhase: " + phase, null);
                }
            }
        } catch (RunSegmentContext.TransientProfileResolutionException transientFailure) {
            segment.finished = true;
            if (segment.executionSegment != null) {
                segment.executionSegment.requestLeaseReacquireAfterExit();
            }
            LOGGER.info(
                    "Pausing run {} after transient profile resolver failure: {}",
                    segment.runKey.runId(),
                    RunSupport.safeError(transientFailure.error().getMessage()));
        } catch (SessionConflictException conflict) {
            if (segment.executionSegment != null) {
                segment.executionSegment.requestLeaseReacquireAfterExit();
            }
            LOGGER.warn(
                    "Halting run {} after fence/revision conflict: {}",
                    segment.runKey.runId(),
                    RunSupport.safeError(conflict.getMessage()));
        } catch (ToolBatchExecutor.IntentPersistenceException persistenceFailure) {
            if (segment.lease.isFenceLost()) {
                LOGGER.warn("Halting run {} after losing execution fence", segment.runKey.runId());
                return;
            }
            LOGGER.warn(
                    "Parking run {} after tool intent persistence failure: {}",
                    segment.runKey.runId(),
                    RunSupport.safeError(persistenceFailure.getMessage()));
            finalizeRunPhase.tryParkOutcomeUnknownAndExit(segment, persistenceFailure);
        } catch (Throwable error) {
            if (segment.lease.isFenceLost()) {
                LOGGER.warn("Halting run {} after losing execution fence", segment.runKey.runId());
                return;
            }
            if (RunSupport.hasUnresolvedNonSafeRunningOrUnknownIntent(deps, segment)) {
                LOGGER.warn(
                        "Parking run {} instead of finalizing due to unresolved in-flight intent: {}",
                        segment.runKey.runId(),
                        RunSupport.safeError(error.getMessage()));
                finalizeRunPhase.tryParkOutcomeUnknownAndExit(segment, error);
                return;
            }
            JaException failure = RunSupport.toJaException(error, segment.isCancelled());
            if (segment.isRuntimeShutdown() && failure.errorCode() == JaErrorCode.CANCELLED) {
                finalizeRunPhase.exitForRuntimeShutdown(segment);
                return;
            }
            if (failure.errorCode() == JaErrorCode.CANCELLED || segment.isCancelled()) {
                if (segment.isRuntimeShutdown()) {
                    finalizeRunPhase.exitForRuntimeShutdown(segment);
                    return;
                }
                segment.markCancelled(failure.getMessage());
            } else {
                segment.markFailed(failure);
            }
            finalizeRunPhase.safeFinalizeAfterError(segment);
        }
    }
}
