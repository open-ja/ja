/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.context.CompactionOutcome;
import io.github.kongweiguang.ja.agent.context.CompactionPayload;
import io.github.kongweiguang.ja.agent.context.CompactionRequest;
import io.github.kongweiguang.ja.agent.context.ContextManager;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;
import io.github.kongweiguang.ja.agent.context.CompactionStrategy;
import io.github.kongweiguang.ja.agent.context.ContextUsage;
import io.github.kongweiguang.ja.agent.context.PromptSection;
import io.github.kongweiguang.ja.agent.context.TokenEstimator;
import io.github.kongweiguang.ja.agent.delivery.LiveEventChannel;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RecoveryValidationResult;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.internal.RecoveryValidator;
import io.github.kongweiguang.ja.agent.execution.internal.RunDispatcher;
import io.github.kongweiguang.ja.agent.execution.internal.RunEngine;
import io.github.kongweiguang.ja.agent.execution.internal.RunReconciler;
import io.github.kongweiguang.ja.agent.execution.internal.StoredRunResultResolver;
import io.github.kongweiguang.ja.agent.governance.CostEstimator;
import io.github.kongweiguang.ja.agent.governance.ExecutionAdmissionController;
import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;
import io.github.kongweiguang.ja.agent.internal.FollowUpQueue;
import io.github.kongweiguang.ja.agent.internal.SessionLifecycle;
import io.github.kongweiguang.ja.agent.internal.SteeringQueue;
import io.github.kongweiguang.ja.agent.middleware.AgentMiddleware;
import io.github.kongweiguang.ja.agent.middleware.InputGuardrail;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.profile.ProfileCeiling;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.profile.RunProfileResolver;
import io.github.kongweiguang.ja.agent.profile.RunProfileSnapshot;
import io.github.kongweiguang.ja.agent.run.AgentRun;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.ProfileRunRequest;
import io.github.kongweiguang.ja.agent.run.QueueDrainMode;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.SessionTree;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.store.CancelRequest;
import io.github.kongweiguang.ja.agent.store.CancelResult;
import io.github.kongweiguang.ja.agent.store.RunCommandAck;
import io.github.kongweiguang.ja.agent.store.RunEventJournal;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.SessionStore;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.SuspensionStore;
import io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.SuspensionSubmitResult;
import io.github.kongweiguang.ja.agent.subrun.ChildRunHandle;
import io.github.kongweiguang.ja.agent.subrun.ChildRunRequest;
import io.github.kongweiguang.ja.agent.subrun.ChildRunResult;
import io.github.kongweiguang.ja.agent.subrun.SubRunExecutor;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionService;
import io.github.kongweiguang.ja.agent.suspension.SuspensionSubmission;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolOutputProjector;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.media.AttachmentPolicy;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.ProviderRegistry;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * Focused Ja 1.0 session facade backed by {@link SessionLifecycle} permits, unified generic
 * {@link AgentRun} handles, durable store ports, and the single {@link RunEngine}.
 *
 * <p>Run admission, command routing, manual compaction, suspension/child orchestration,
 * operator outcome reconciliation, abort compensation, profile/recovery validation, segment
 * lifecycle, observer convergence, and shutdown coordination live in dedicated package-private
 * collaborators sharing a single {@link SessionObserverRegistry#stateLock} monitor.
 *
 * @author kongweiguang
 */
public final class AgentSession implements AutoCloseable {
    static final int MAX_CACHED_TERMINAL_RUNS = 64;
    static final int MAX_DIAGNOSTIC_CHARS = 256;
    static final int MAX_ABORT_CAS_ATTEMPTS = 3;
    static final String COMPACT_OPERATION_PREFIX = "ja-compact:";
    static final String MANUAL_COMPACTION_KIND = "manual_compaction";
    static final Duration COMPACTION_REPLAY_WAIT_CAP = Duration.ofSeconds(30L);
    static final long COMPACTION_REPLAY_POLL_MILLIS = 25L;
    static final int MAX_INIT_FAILURE_RETRIES = 6;
    static final long INIT_FAILURE_RETRY_BASE_MILLIS = 150L;
    static final long INIT_FAILURE_RETRY_MAX_MILLIS = 3_000L;

    final SessionKey key;
    final SessionDependencies deps;
    final SessionLifecycle lifecycle;
    final ContextManager contextManager;
    final SteeringQueue steeringQueue;
    final FollowUpQueue followUpQueue;
    final SteeringQueue deferredSteeringQueue;
    final FollowUpQueue deferredFollowUpQueue;
    final DefaultAgentRun.CommandPort runCommandPort = new SessionRunCommandPort();

    final SessionObserverRegistry state;
    final SessionRunStarter runStarter;
    final SessionCommandCoordinator commandCoordinator;
    final SessionCompactionSupport compactionSupport;
    final SessionCompactionCoordinator compactionCoordinator;
    final SessionSuspensionCoordinator suspensionCoordinator;
    final SessionOutcomeReconciler outcomeReconciler;
    final SessionAbortCoordinator abortCoordinator;
    final SessionLifecycleCoordinator lifecycleCoordinator;
    final SessionProfileSupport profileSupport;
    final SessionResumeCoordinator resumeCoordinator;
    final SessionSegmentCoordinator segmentCoordinator;

    /** Callback accepting a durably admitted child run when no run permit is immediately available. */
    @FunctionalInterface
    interface PendingChildScheduler {
        /** Schedules {@code admission} to be dispatched once a run permit is released. */
        <T> CompletionStage<io.github.kongweiguang.ja.agent.subrun.ChildRunResult<T>> enqueue(
                io.github.kongweiguang.ja.agent.store.command.ChildRunAdmission admission,
                RunProfileSnapshot effectiveProfile,
                OutputContract<T> output,
                CancellationTokenSource childCancellation);
    }


    @FunctionalInterface
    interface PendingResumeScheduler {
        /** Enqueues {@code runKey} into the runtime's deduplicated pending-resume queue. */
        void enqueue(RunKey runKey);

        /** Schedules a delayed retry for {@code runKey} after a transient failure. */
        default void scheduleRetry(RunKey runKey, long delayMillis) {
            enqueue(runKey);
        }
    }


    /**
     * Explicit package-private collaborator bundle decoupling {@link AgentSession} from
     * {@code AgentRuntime} internals.
     *
     * @author kongweiguang
     */
    record SessionDependencies(
            SessionStore sessionStore,
            RunExecutionStore runStore,
            SuspensionStore suspensionStore,
            RunEventJournal eventJournal,
            LiveEventChannel liveEventChannel,
            long streamEpoch,
            SuspensionService suspensionService,
            RecoveryValidator recoveryValidator,
            SubRunExecutor subRunExecutor,
            RunEngine runEngine,
            RunDispatcher runDispatcher,
            RunReconciler runReconciler,
            StoredRunResultResolver resultResolver,
            CompactionStrategy compactionStrategy,
            ContextPolicy contextPolicy,
            TokenEstimator tokenEstimator,
            ProviderRegistry providerRegistry,
            AttachmentPolicy attachmentPolicy,
            RunProfileResolver profileResolver,
            RunProfile defaultProfile,
            String defaultProfileId,
            ProfileCeiling profileCeiling,
            int maxTurns,
            Function<String, Optional<OutputContract<?>>> contractResolver,
            Supplier<ToolCatalog> toolCatalogSupplier,
            ApprovalPolicy approvalPolicy,
            String systemPrompt,
            List<PromptSection> basePromptSections,
            Function<List<PromptSection>, List<PromptSection>> promptSectionsResolver,
            Function<RunProfile, RunEngine.TurnCatalogSnapshot> turnCatalogSnapshotSupplier,
            Integer maxTokens,
            Double temperature,
            PendingQueuePolicy pendingQueuePolicy,
            List<AgentMiddleware> middlewares,
            ExecutorService executor,
            Clock clock,
            String instanceId,
            Duration leaseDuration,
            Duration shutdownTimeout,
            Consumer<AgentSession> closeListener,
            Consumer<RunKey> onRunParkedCallback,
            ExecutionAdmissionController admissionController,
            BooleanSupplier acceptsNewWork,
            PendingChildScheduler pendingChildScheduler,
            PendingResumeScheduler pendingResumeScheduler,
            Runnable beginAdmission,
            Runnable endAdmission,
            CostEstimator costEstimator,
            Duration ttftTimeout,
            ToolOutputProjector toolOutputProjector,
            ScheduledExecutorService compactionDeadlineScheduler,
            OperationalMetrics operationalMetrics,
            ToLongFunction<RunKey> liveSequenceAllocator,
            Consumer<RunKey> liveSequenceReleaser,
            DefaultAgentRun.LiveEventPublisher liveEnvelopePublisher,
            Consumer<RunKey> cancelScheduledDeadlines,
            List<InputGuardrail> inputGuardrails) {
        /** Validates required collaborators and snapshots the middleware list defensively. */
        SessionDependencies {
            Objects.requireNonNull(sessionStore, "sessionStore");
            Objects.requireNonNull(runStore, "runStore");
            Objects.requireNonNull(suspensionStore, "suspensionStore");
            Objects.requireNonNull(eventJournal, "eventJournal");
            Objects.requireNonNull(suspensionService, "suspensionService");
            Objects.requireNonNull(recoveryValidator, "recoveryValidator");
            Objects.requireNonNull(subRunExecutor, "subRunExecutor");
            Objects.requireNonNull(runEngine, "runEngine");
            Objects.requireNonNull(runDispatcher, "runDispatcher");
            Objects.requireNonNull(runReconciler, "runReconciler");
            Objects.requireNonNull(resultResolver, "resultResolver");
            Objects.requireNonNull(compactionStrategy, "compactionStrategy");
            Objects.requireNonNull(contextPolicy, "contextPolicy");
            Objects.requireNonNull(tokenEstimator, "tokenEstimator");
            Objects.requireNonNull(providerRegistry, "providerRegistry");
            Objects.requireNonNull(attachmentPolicy, "attachmentPolicy");
            Objects.requireNonNull(profileResolver, "profileResolver");
            defaultProfileId = defaultProfileId == null || defaultProfileId.isBlank()
                    ? "default"
                    : defaultProfileId;
            profileCeiling = profileCeiling == null
                    ? ProfileCeiling.unrestricted()
                    : profileCeiling;
            if (maxTurns <= 0) {
                throw JaException.invalidArgument("maxTurns must be positive");
            }
            Objects.requireNonNull(contractResolver, "contractResolver");
            Objects.requireNonNull(toolCatalogSupplier, "toolCatalogSupplier");
            Objects.requireNonNull(approvalPolicy, "approvalPolicy");
            systemPrompt = systemPrompt == null ? "" : systemPrompt;
            basePromptSections = basePromptSections == null ? List.of() : List.copyOf(basePromptSections);
            Objects.requireNonNull(promptSectionsResolver, "promptSectionsResolver");
            Objects.requireNonNull(turnCatalogSnapshotSupplier, "turnCatalogSnapshotSupplier");
            pendingQueuePolicy = pendingQueuePolicy == null
                    ? PendingQueuePolicy.defaults()
                    : pendingQueuePolicy;
            middlewares = middlewares == null ? List.of() : List.copyOf(middlewares);
            Objects.requireNonNull(executor, "executor");
            Objects.requireNonNull(clock, "clock");
            if (instanceId == null || instanceId.isBlank()) {
                throw JaException.invalidArgument("instanceId cannot be blank");
            }
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            Objects.requireNonNull(shutdownTimeout, "shutdownTimeout");
            Objects.requireNonNull(closeListener, "closeListener");
            onRunParkedCallback = onRunParkedCallback == null ? runKey -> {
                // No-op when caller does not attach a post-park hook.
            } : onRunParkedCallback;
            Objects.requireNonNull(admissionController, "admissionController");
            acceptsNewWork = acceptsNewWork == null ? () -> true : acceptsNewWork;
            pendingResumeScheduler = pendingResumeScheduler == null ? runKey -> {
                // Optional hook omitted.
            } : pendingResumeScheduler;
            beginAdmission = beginAdmission == null ? () -> {
                // Optional barrier omitted.
            } : beginAdmission;
            endAdmission = endAdmission == null ? () -> {
                // Optional barrier omitted.
            } : endAdmission;
            costEstimator = costEstimator == null ? CostEstimator.none() : costEstimator;
            operationalMetrics = operationalMetrics == null
                    ? OperationalMetrics.noop()
                    : operationalMetrics;
            AtomicLong fallbackCounter = new AtomicLong();
            liveSequenceAllocator = liveSequenceAllocator == null
                    ? ignored -> fallbackCounter.incrementAndGet()
                    : liveSequenceAllocator;
            liveSequenceReleaser = liveSequenceReleaser == null
                    ? ignored -> {
                        // Optional live-sequence cleanup omitted.
                    }
                    : liveSequenceReleaser;
            cancelScheduledDeadlines = cancelScheduledDeadlines == null
                    ? ignored -> {
                        // Optional HITL deadline cancellation omitted.
                    }
                    : cancelScheduledDeadlines;
            inputGuardrails = inputGuardrails == null ? List.of() : List.copyOf(inputGuardrails);
        }
    }


    /** Creates a session facade whose durable history remains owned by the configured store ports. */
    AgentSession(SessionKey key, SessionDependencies deps) {
        this.key = Objects.requireNonNull(key, "key");
        this.deps = Objects.requireNonNull(deps, "deps");
        this.lifecycle = new SessionLifecycle(key.sessionId(), deps.clock());
        this.contextManager = new ContextManager(deps.tokenEstimator());
        this.steeringQueue = new SteeringQueue(deps.pendingQueuePolicy());
        this.followUpQueue = new FollowUpQueue(deps.pendingQueuePolicy());
        this.deferredSteeringQueue = new SteeringQueue(deps.pendingQueuePolicy());
        this.deferredFollowUpQueue = new FollowUpQueue(deps.pendingQueuePolicy());
        this.state = new SessionObserverRegistry(this);
        this.runStarter = new SessionRunStarter(this, this.state);
        this.commandCoordinator = new SessionCommandCoordinator(this, this.state);
        this.compactionSupport = new SessionCompactionSupport(this, this.state);
        this.compactionCoordinator = new SessionCompactionCoordinator(this, this.state);
        this.suspensionCoordinator = new SessionSuspensionCoordinator(this, this.state);
        this.outcomeReconciler = new SessionOutcomeReconciler(this, this.state);
        this.abortCoordinator = new SessionAbortCoordinator(this, this.state);
        this.lifecycleCoordinator = new SessionLifecycleCoordinator(this, this.state);
        this.profileSupport = new SessionProfileSupport(this, this.state);
        this.resumeCoordinator = new SessionResumeCoordinator(this, this.state);
        this.segmentCoordinator = new SessionSegmentCoordinator(this, this.state);
    }

    /** Returns the full tenant-, user-, and session-scoped identity key. */
    public SessionKey key() {
        return key;
    }

    /** Returns the session identifier string. */
    public String sessionId() {
        return key.sessionId();
    }

    public <T> AgentRun<T> start(RunRequest<T> request) {
        return runStarter.start(request);
    }

    public AgentRun<?> startWithProfileDefaults(ProfileRunRequest request) {
        return runStarter.startWithProfileDefaults(request);
    }

    public AgentRun<String> prompt(String text) {
        return start(RunRequest.of(text));
    }

    public AgentRun<String> prompt(UserMessage message) {
        return start(RunRequest.of(message));
    }

    public <T> AgentRun<T> promptStructured(UserMessage message, OutputContract<T> contract) {
        return start(RunRequest.of(message, contract));
    }

    public Optional<AgentRun<?>> findRun(String runId) {
        return state.findRun(runId);
    }

    public List<StoredRun> listRuns() {
        return state.listRuns();
    }

    public Optional<SuspensionBatch> openSuspension(String runId) {
        return suspensionCoordinator.openSuspension(runId);
    }

    public SuspensionSubmitResult submitSuspension(
            String runId, String batchId, SuspensionSubmission submission) {
        return suspensionCoordinator.submitSuspension(runId, batchId, submission);
    }

    public CancelResult cancel(String runId, CancelRequest request) {
        return commandCoordinator.cancel(runId, request);
    }

    public CancelResult cancelChild(String parentRunId, String childRunId, CancelRequest request) {
        return commandCoordinator.cancelChild(parentRunId, childRunId, request);
    }

    /** Requests an active safe-boundary pause for {@code runId} using the default actor. */
    public RunCommandAck pause(String runId) {
        return commandCoordinator.pause(runId, "session", null);
    }

    /** Requests an active safe-boundary pause for {@code runId} persisted in the durable command log. */
    public RunCommandAck pause(String runId, String actor, String reason) {
        return commandCoordinator.pause(runId, actor, reason);
    }

    /** Resumes a paused run (or records a pending resume intent) using the default actor. */
    public RunCommandAck resume(String runId) {
        return commandCoordinator.resume(runId, "session", null);
    }

    /** Resumes a paused run (or records a pending resume intent) persisted in the durable command log. */
    public RunCommandAck resume(String runId, String actor, String reason) {
        return commandCoordinator.resume(runId, actor, reason);
    }

    public CommitResult resolveUnknownOutcome(OutcomeResolutionRequest request) {
        return outcomeReconciler.resolveUnknownOutcome(request);
    }

    public Optional<CompactionPayload> compact() {
        return compactionCoordinator.compact();
    }

    public CompactionOutcome compact(CompactionRequest request) {
        return compactionCoordinator.compact(request);
    }

    public SessionSnapshot branch(String targetEntryId) {
        return lifecycleCoordinator.branch(targetEntryId);
    }

    public SessionReadView readActive() {
        return lifecycleCoordinator.readActive();
    }

    public SessionTree readTree() {
        return lifecycleCoordinator.readTree();
    }

    public ContextUsage contextUsage() {
        return lifecycleCoordinator.contextUsage();
    }

    public void steer(UserMessage message) {
        commandCoordinator.steer(message);
    }

    public void followUp(UserMessage message) {
        commandCoordinator.followUp(message);
    }

    public void steer(String runId, UserMessage message) {
        commandCoordinator.steer(runId, message);
    }

    public void followUp(String runId, UserMessage message) {
        commandCoordinator.followUp(runId, message);
    }

    public <T> ChildRunHandle<T> spawnChild(String parentRunId, ChildRunRequest<T> request) {
        return suspensionCoordinator.spawnChild(parentRunId, request);
    }

    public ChildWaitResult waitForChildren(
            String parentRunId, List<RunKey> children, boolean requireAll, Duration timeout) {
        return suspensionCoordinator.waitForChildren(parentRunId, children, requireAll, timeout);
    }

    public boolean isIdle() {
        return lifecycleCoordinator.isIdle();
    }

    boolean tryPinForAdmission() {
        return lifecycleCoordinator.tryPinForAdmission();
    }

    void unpinForAdmission() {
        lifecycleCoordinator.unpinForAdmission();
    }

    boolean tryClaimIdleForEviction() {
        return lifecycleCoordinator.tryClaimIdleForEviction();
    }

    public Instant lastActivityAt() {
        return lifecycleCoordinator.lastActivityAt();
    }

    @Override
    public void close() {
        lifecycleCoordinator.close();
    }

    public void close(Duration timeout) {
        lifecycleCoordinator.close(timeout);
    }

    void closeForShutdown(Duration timeout, String abortReason) {
        lifecycleCoordinator.closeForShutdown(timeout, abortReason);
    }

    void finishEvictedClose() {
        lifecycleCoordinator.finishEvictedClose();
    }

    Optional<OutputContract<?>> findPinnedOutputContract(RunKey runKey, String contractId) {
        return profileSupport.findPinnedOutputContract(runKey, contractId);
    }

    void failLiveObserversForRecoveryRejection(
            RunKey runKey, RecoveryValidationResult.Rejected rejected) {
        profileSupport.failLiveObserversForRecoveryRejection(runKey, rejected);
    }

    void resumeRun(RunKey runKey) {
        resumeCoordinator.resumeRun(runKey);
    }

    void resumeReadyRun(RunKey runKey) {
        resumeCoordinator.resumeReadyRun(runKey);
    }

    void resumeWithPreAcquiredPermit(
            RunKey runKey, ExecutionAdmissionController.AdmissionPermit runPermit) {
        resumeCoordinator.resumeWithPreAcquiredPermit(runKey, runPermit);
    }

    boolean deferChildWaitIfBusy(RunKey runKey) {
        return suspensionCoordinator.deferChildWaitIfBusy(runKey);
    }

    void advanceClaimedRun(RunKey runKey, ExecutionFence fence) {
        resumeCoordinator.advanceClaimedRun(runKey, fence);
    }

    void advanceClaimedRun(
            RunKey runKey,
            ExecutionFence fence,
            ExecutionAdmissionController.AdmissionPermit runPermit) {
        resumeCoordinator.advanceClaimedRun(runKey, fence, runPermit);
    }

    <T> CompletionStage<ChildRunResult<T>> startChildRun(
            ChildRunAdmission admission,
            UserMessage taskMessage,
            RunProfileSnapshot effectiveProfile,
            OutputContract<T> output,
            CancellationTokenSource childCancellation) {
        return suspensionCoordinator.startChildRun(
                admission, taskMessage, effectiveProfile, output, childCancellation);
    }

    <T> CompletionStage<ChildRunResult<T>> startChildRunWithPermit(
            ChildRunAdmission admission,
            RunProfileSnapshot effectiveProfile,
            OutputContract<T> output,
            CancellationTokenSource childCancellation,
            ExecutionAdmissionController.AdmissionPermit runPermit) {
        return suspensionCoordinator.startChildRunWithPermit(
                admission, effectiveProfile, output, childCancellation, runPermit);
    }

    <T> CompletionStage<ChildRunResult<T>> resumeChildRun(
            RunKey childRun,
            OutputContract<T> output,
            CancellationTokenSource childCancellation) {
        return suspensionCoordinator.resumeChildRun(childRun, output, childCancellation);
    }

    void cancelLocalHandle(String runId, String reason) {
        suspensionCoordinator.cancelLocalHandle(runId, reason);
    }

    boolean isShutdownRequested(String runId) {
        return state.isShutdownRequested(runId);
    }

    void interruptLocalForShutdown(String runId, String reason) {
        state.interruptLocalForShutdown(runId, reason);
    }

    int reconcileLocalHandles() {
        return profileSupport.reconcileLocalHandles();
    }

    void abortRun(String runId, String reason) {
        abortCoordinator.abortRun(runId, reason);
    }

    ContextManager contextManager() {
        return contextManager;
    }

    SessionLifecycle lifecycle() {
        return lifecycle;
    }

    SessionSnapshot snapshot() {
        return profileSupport.snapshot();
    }

    AttachmentResolver attachmentResolver() {
        return profileSupport.attachmentResolver();
    }

    void publishRunEvent(RunKey runKey, AgentEvent event) {
        state.publishRunEvent(runKey, event);
    }

    void publishRunEvent(RunKey runKey, AgentEvent event, Long journalCursor) {
        state.publishRunEvent(runKey, event, journalCursor);
    }

    CancellationToken liveCancellation(String runId) {
        return state.liveCancellation(runId);
    }

    /** Bridges run-scoped command operations to this session's state-locked queues. */
    private final class SessionRunCommandPort implements DefaultAgentRun.CommandPort {
        /** Routes steering through run identity and final-boundary validation. */
        @Override
        public void steer(String runId, UserMessage message) {
            commandCoordinator.steer(runId, message);
        }

        /** Routes follow-up through run identity and final-boundary validation. */
        @Override
        public void followUp(String runId, UserMessage message) {
            commandCoordinator.followUp(runId, message);
        }

        /** Selects exactly one permitted queue category and seals an empty final boundary. */
        @Override
        public PendingQueues drain(
                String runId,
                QueueDrainMode steeringMode,
                QueueDrainMode followUpMode,
                boolean allowFollowUp,
                boolean closeBoundaryIfEmpty) {
            return commandCoordinator.drainPendingCommandsForRun(
                    runId, steeringMode, followUpMode, allowFollowUp, closeBoundaryIfEmpty);
        }

        /** Peeks leading live commands without releasing capacity until durable commit succeeds. */
        @Override
        public PendingQueues peek(
                String runId,
                QueueDrainMode steeringMode,
                QueueDrainMode followUpMode,
                boolean allowFollowUp,
                boolean closeBoundaryIfEmpty) {
            return commandCoordinator.peekPendingCommandsForRun(
                    runId, steeringMode, followUpMode, allowFollowUp, closeBoundaryIfEmpty);
        }

        /** Consumes previously peeked head messages after durable turn persistence succeeds. */
        @Override
        public void confirmConsumed(String runId, int steeringCount, int followUpCount) {
            commandCoordinator.confirmPendingCommandsConsumedForRun(runId, steeringCount, followUpCount);
        }

        /** Reopens a closed command boundary when turn finalization fails without committing. */
        @Override
        public void reopenBoundary(String runId) {
            commandCoordinator.reopenPendingCommandBoundaryForRun(runId);
        }

        /** Records an unresolved ambiguous turn commit for reconciliation on next durable load. */
        @Override
        public void deferAck(
                String runId,
                long preCommitRevision,
                int steeringCount,
                int followUpCount,
                boolean closedBoundary) {
            commandCoordinator.deferPendingCommandAckForRun(
                    runId, preCommitRevision, steeringCount, followUpCount, closedBoundary);
        }

        /** Reconciles any deferred ambiguous command acknowledgement against durable revision. */
        @Override
        public void reconcileAck(String runId, long durableRevision, boolean terminal) {
            commandCoordinator.reconcilePendingCommandAckForRun(runId, durableRevision, terminal);
        }
    }
}
