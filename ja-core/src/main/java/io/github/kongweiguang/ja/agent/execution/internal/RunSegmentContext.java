/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.context.ContextManager;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.governance.BudgetTracker;
import io.github.kongweiguang.ja.agent.governance.LoopGuardEngine;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.middleware.ContextContribution;
import io.github.kongweiguang.ja.agent.output.OutputStrategyMode;
import io.github.kongweiguang.ja.agent.output.OutputViolation;
import io.github.kongweiguang.ja.agent.profile.PlannedRequest;
import io.github.kongweiguang.ja.agent.profile.ResolvedRunProfile;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryType;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionReadView;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.RunCommandKind;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.stream.CancellationTokenSource;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Mutable execution state strictly confined to one {@link RunEngine#advance(ExecutionSegment)}
 * segment.
 *
 * <p>Extracted from {@code RunEngine.SegmentState} so all six execution phases operate on a single
 * explicit state carrier. Commit cursor updates serialize on {@link #commitLock} (a
 * {@link ReentrantLock} to avoid pinning Java 21 virtual threads during store I/O) so concurrent
 * tool-intent lifecycle callbacks never race on {@code expectedRevision}.
 *
 * @author kongweiguang
 */
final class RunSegmentContext {
    private static final Logger LOGGER = LoggerFactory.getLogger(RunSegmentContext.class);

    /** Marks a retryable registry outage without confusing it with permanent revocation. */
    static final class TransientProfileResolutionException extends RuntimeException {
        private final JaException error;

        TransientProfileResolutionException(JaException error) {
            super(error.getMessage(), error);
            this.error = error;
        }

        JaException error() {
            return error;
        }
    }

    private final RunEngine.Dependencies deps;
    final ReentrantLock commitLock = new ReentrantLock();
    final RunEngine.RunHandle handle;
    final RunKey runKey;
    final SegmentLease lease;
    final ExecutionSegment executionSegment;
    final CancellationTokenSource cancelToken;
    final BudgetTracker budgetTracker;
    final LoopGuardEngine loopGuard;
    final long segmentStartNanos;
    final Duration priorActiveDuration;
    volatile ResolvedRunProfile resolvedProfile;

    volatile SessionSnapshot session;
    volatile StoredRun run;
    volatile RunCheckpoint checkpoint;
    volatile boolean finished;

    List<ContextContribution> cachedContributions;
    PlannedRequest currentPlannedRequest;
    RunEngine.TurnCatalogSnapshot turnCatalogSnapshot;
    List<UserMessage> pendingTurnMessages = List.of();
    boolean consumingFollowUp;
    boolean thresholdCompactionAttempted;
    boolean turnStartedEmitted;
    AssistantMessage lastAssistantMessage;
    List<ToolResultMessage> lastToolResults = List.of();
    Usage lastTurnUsage = Usage.ZERO;
    boolean returnDirectRequested;
    boolean nativeFallbackUsed;
    OutputStrategyMode plannedOutputStrategy;
    OutputStrategyMode selectedOutputStrategy;
    List<OutputViolation> pendingOutputViolations = List.of();
    Object validatedStructuredValue;
    Map<String, Object> validatedStructuredJson;
    RunState terminalState;
    JaException terminalFailure;
    String terminationReason;

    RunSegmentContext(
            RunEngine.Dependencies deps,
            RunEngine.RunHandle handle,
            RunKey runKey,
            SessionSnapshot session,
            StoredRun run,
            RunCheckpoint checkpoint,
            SegmentLease lease,
            CancellationTokenSource cancelToken,
            BudgetTracker budgetTracker,
            LoopGuardEngine loopGuard,
            long segmentStartNanos,
            Duration priorActiveDuration,
            ResolvedRunProfile resolvedProfile,
            ExecutionSegment executionSegment) {
        this.deps = Objects.requireNonNull(deps, "deps");
        this.handle = handle;
        this.runKey = runKey;
        this.session = session;
        this.run = run;
        this.checkpoint = checkpoint;
        this.lease = lease;
        this.executionSegment = executionSegment;
        this.cancelToken = cancelToken;
        this.budgetTracker = budgetTracker;
        this.loopGuard = loopGuard;
        this.segmentStartNanos = segmentStartNanos;
        this.priorActiveDuration = priorActiveDuration;
        this.resolvedProfile = Objects.requireNonNull(resolvedProfile, "resolvedProfile");
    }

    /** Loads authoritative run, checkpoint, and session state and announces segment start or resume. */
    static RunSegmentContext load(
            RunEngine.Dependencies deps,
            RunEngine.RunHandle handle,
            RunKey runKey,
            SegmentLease lease,
            CancellationTokenSource segmentCancel,
            long segmentStartNanos,
            ExecutionSegment executionSegment) {
        StoredRun storedRun = deps.runExecutionStore().findRun(runKey)
                .orElseThrow(() -> JaException.internalError(
                        "Stored run not found for key: " + runKey.runId(), null));
        if (storedRun.state().isTerminal()) {
            return null;
        }
        ExecutionFence activeFence = lease.currentFence();
        if (storedRun.fence() == null
                || !Objects.equals(storedRun.fence().ownerId(), activeFence.ownerId())
                || storedRun.fence().generation() != activeFence.generation()
                || storedRun.fence().isExpiredAt(deps.clock().instant())) {
            if (executionSegment != null
                    && RunSupport.isRecoverableAfterLeaseActivationFailure(deps, runKey, activeFence)) {
                executionSegment.requestLeaseReacquireAfterExit();
            }
            LOGGER.warn(
                    "Stopping run segment {} because durable fence {} does not match active fence {}",
                    runKey.runId(),
                    storedRun.fence(),
                    activeFence);
            return null;
        }
        if (storedRun.state() == RunState.OUTCOME_UNKNOWN) {
            handle.transitionState(RunState.OUTCOME_UNKNOWN);
            return null;
        }
        if (storedRun.state() == RunState.PAUSED) {
            handle.transitionState(RunState.PAUSED);
            return null;
        }
        if (storedRun.state() == RunState.SUSPENDED) {
            RunCheckpoint suspendedCheckpoint =
                    deps.runExecutionStore().findCheckpoint(runKey).orElse(null);
            boolean cancelledBatch = suspendedCheckpoint != null
                    && suspendedCheckpoint.batchId() != null
                    && deps.suspensionStore().findBatch(runKey, suspendedCheckpoint.batchId())
                            .map(batch -> batch.state() == SuspensionState.CANCELLED)
                            .orElse(false);
            if (!cancelledBatch) {
                handle.transitionState(RunState.SUSPENDED);
                return null;
            }
        }
        RunCheckpoint checkpoint = deps.runExecutionStore().findCheckpoint(runKey)
                .orElseThrow(() -> JaException.internalError(
                        "Missing RunCheckpoint for active run: " + runKey.runId(), null));
        SessionReadView readView = deps.sessionStore().readActive(runKey.sessionKey());
        RunAccounting initialAccounting = ExecutionSegment.mergeCarriedAccounting(
                checkpoint.accounting(),
                executionSegment == null ? null : executionSegment.seededInitialAccounting());
        ResolvedRunProfile resolvedProfile =
                RunSupport.resolveInitialProfile(deps, handle, checkpoint.profile());
        RunSegmentContext segment = new RunSegmentContext(
                deps,
                handle,
                runKey,
                readView.session(),
                storedRun,
                checkpoint,
                lease,
                segmentCancel,
                new BudgetTracker(
                        checkpoint.profile().budget(),
                        initialAccounting,
                        deps.costEstimator(),
                        deps.clock(),
                        storedRun.createdAt()),
                new LoopGuardEngine(checkpoint.profile().loopGuardPolicy()),
                segmentStartNanos,
                initialAccounting.activeDuration(),
                resolvedProfile,
                executionSegment);

        boolean resuming = lease.currentFence().generation() > 1L
                || checkpoint.phase() != ExecutionPhase.PREPARE_TURN
                || checkpoint.turnIndex() > 0;
        List<RunCommand> pendingResumes = deps.runExecutionStore()
                .pollPendingCommands(runKey, RunCommandKind.RESUME, 16);
        if (!pendingResumes.isEmpty()) {
            List<String> resumeIds = pendingResumes.stream().map(RunCommand::commandId).toList();
            deps.runExecutionStore().markCommandsConsumed(
                    runKey, activeFence, resumeIds, deps.clock().instant());
            resuming = true;
        }
        if (!storedRun.isCancelRequested() && handle.stopCause() == RunEngine.StopCause.RUNTIME_SHUTDOWN) {
            LOGGER.info(
                    "Skipping run segment {} start during runtime shutdown; checkpoint preserved",
                    runKey.runId());
            return null;
        }
        if (storedRun.state() == RunState.ACCEPTED) {
            RunCheckpoint updated = RunCommitSupport.withAccounting(
                    checkpoint, segment.currentAccounting(), segment.run.revision() + 1L);
            // Admission already records the canonical "run.started" milestone; only append
            // "run.resumed" here so ordinary startup never duplicates start events.
            List<JournalEventDraft> transitionEvents = resuming
                    ? List.of(RunCommitSupport.milestoneDraft(
                            "run.resumed",
                            null,
                            JsonMaps.builder()
                                    .put("profileId", checkpoint.profile().profileId())
                                    .put("turnIndex", checkpoint.turnIndex())
                                    .build()))
                    : List.of();
            segment.commit(new RunCommit.AdvancePhase(
                    runKey,
                    segment.run.revision(),
                    segment.session.tipEntryId(),
                    segment.lease.currentFence(),
                    checkpoint.phase(),
                    RunState.RUNNING,
                    updated,
                    transitionEvents, List.of()));
        }
        if (executionSegment != null) {
            executionSegment.markInitializationCompleted();
        }
        handle.transitionState(segment.run.state());
        if (resuming) {
            handle.emit(new AgentEvent.RunResumed(
                    runKey,
                    "Resumed at phase " + checkpoint.phase().name(),
                    checkpoint.turnIndex()));
        } else {
            handle.emit(new AgentEvent.RunStarted(runKey, checkpoint.profile().profileId()));
        }
        return segment;
    }

    /** Computes active duration accumulated through the current instant of this segment. */
    Duration currentActiveDuration() {
        return priorActiveDuration.plus(RunSupport.elapsedSince(segmentStartNanos));
    }

    /** Captures a budget accounting snapshot reflecting elapsed active time. */
    RunAccounting currentAccounting() {
        return budgetTracker.snapshot(currentActiveDuration());
    }

    /** Computes the stricter effective deadline instant from wall-clock and active-duration budgets. */
    Instant effectiveDeadlineInstant() {
        return budgetTracker.remainingBudgetDuration(currentActiveDuration())
                .map(remaining -> deps.clock().instant().plus(remaining))
                .orElse(null);
    }

    /** Returns whether durable or user-initiated cancellation was requested. */
    boolean isDurableUserCancelled() {
        return run.isCancelRequested()
                || lease.isCancelRequested()
                || handle.stopCause() == RunEngine.StopCause.USER_CANCEL;
    }

    /** Returns whether graceful runtime shutdown triggered the current stop signal. */
    boolean isRuntimeShutdown() {
        return !isDurableUserCancelled() && handle.stopCause() == RunEngine.StopCause.RUNTIME_SHUTDOWN;
    }

    /** Returns whether any cancellation source is active for this segment. */
    boolean isCancelled() {
        return cancelToken.isCancelled()
                || handle.cancellation().isCancelled()
                || run.isCancelRequested()
                || lease.isCancelRequested();
    }

    /** Records terminal cancellation metadata for Phase 6 finalization. */
    void markCancelled(String reason) {
        terminalState = RunState.CANCELLED;
        terminationReason = RunSupport.defaultReason(reason, "Operation aborted");
        terminalFailure = JaException.cancelled(terminationReason);
    }

    /** Records terminal failure metadata for Phase 6 finalization. */
    void markFailed(JaException failure) {
        terminalState = RunState.FAILED;
        terminalFailure = failure;
        terminationReason = RunSupport.safeError(failure.getMessage());
    }

    /** Marks the segment for post-exit lease reconciliation/reacquisition and stops loop execution. */
    void markLeaseExpiredAndAbort(String reason) {
        finished = true;
        if (executionSegment != null) {
            executionSegment.requestLeaseReacquireAfterExit();
        }
        cancelToken.cancel(reason);
    }

    /** Synchronously verifies segment execution ownership before entering a billable provider call. */
    void verifySegmentOwnershipOrConflict(String stage) {
        if (lease.isFenceLost() || lease.currentFence().isExpiredAt(deps.clock().instant())) {
            markLeaseExpiredAndAbort("Execution fence lost or expired during " + stage);
            throw new SessionConflictException(
                    runKey.sessionId(),
                    "Execution fence lost or expired during " + stage + " for run "
                            + runKey.runId());
        }
    }

    /** Captures one atomic extension view per turn so tools, sections, and contributors stay aligned. */
    RunEngine.TurnCatalogSnapshot ensureTurnCatalog() {
        if (turnCatalogSnapshot == null) {
            turnCatalogSnapshot = handle.captureTurnCatalog();
        }
        return turnCatalogSnapshot;
    }

    /** Returns the per-session {@link ContextManager} when provided, falling back to engine default. */
    ContextManager contextManager() {
        ContextManager sessionManager = handle.contextManager();
        return sessionManager != null ? sessionManager : deps.contextManager();
    }

    /** Selects persisted checkpoint messages without consuming any live session queue a second time. */
    void preparePendingTurnMessages() {
        if (!pendingTurnMessages.isEmpty()) {
            return;
        }
        PendingQueues queues = checkpoint.queues();
        if (!queues.steering().isEmpty()) {
            pendingTurnMessages = queues.steering();
            consumingFollowUp = false;
            return;
        }
        if (!queues.followUp().isEmpty()) {
            pendingTurnMessages = queues.followUp();
            consumingFollowUp = true;
        }
    }

    /** Resolves the current turn's assistant message from memory or durable active path. */
    AssistantMessage resolveCurrentAssistantMessage() {
        if (lastAssistantMessage != null) {
            return lastAssistantMessage;
        }
        String assistantEntryId = checkpoint.assistantEntryId();
        if (assistantEntryId == null) {
            return null;
        }
        SessionReadView view = deps.sessionStore().readActive(runKey.sessionKey());
        for (SessionEntry entry : view.activeEntries()) {
            if (entry.id().equals(assistantEntryId) && entry.type() == EntryType.MESSAGE) {
                Message decoded = MessageCodec.fromJson(entry.payload());
                if (decoded instanceof AssistantMessage assistant) {
                    lastAssistantMessage = assistant;
                    return assistant;
                }
            }
        }
        return null;
    }

    /** Rebuilds last assistant message, tool results, and {@code returnDirect} flag on recovery. */
    void rehydrateTurnArtifactsIfMissing() {
        if (!returnDirectRequested && checkpoint.turn().returnDirectRequested()) {
            returnDirectRequested = true;
        }
        if (lastAssistantMessage != null) {
            return;
        }
        String assistantEntryId = checkpoint.assistantEntryId();
        if (assistantEntryId == null) {
            return;
        }
        SessionReadView view = deps.sessionStore().readActive(runKey.sessionKey());
        List<SessionEntry> entries = view.activeEntries();
        boolean afterAssistant = false;
        List<ToolResultMessage> recoveredResults = new ArrayList<>();
        for (SessionEntry entry : entries) {
            if (entry.type() != EntryType.MESSAGE) {
                continue;
            }
            if (entry.id().equals(assistantEntryId)) {
                Message decoded = MessageCodec.fromJson(entry.payload());
                if (decoded instanceof AssistantMessage assistant) {
                    lastAssistantMessage = assistant;
                    afterAssistant = true;
                }
                continue;
            }
            if (afterAssistant) {
                Message decoded = MessageCodec.fromJson(entry.payload());
                if (decoded instanceof ToolResultMessage toolResult) {
                    recoveredResults.add(toolResult);
                } else {
                    break;
                }
            }
        }
        if (lastToolResults == null || lastToolResults.isEmpty()) {
            lastToolResults = List.copyOf(recoveredResults);
        }
    }

    /** Commits a fenced mutation while updating cached segment pointers under {@link #commitLock}. */
    CommitResult commit(RunCommit commit) {
        CommitResult result;
        commitLock.lock();
        try {
            result = deps.runExecutionStore().commit(commit);
            session = result.session();
            run = result.run();
            if (result.checkpoint() != null) {
                checkpoint = result.checkpoint();
            }
            if (executionSegment != null) {
                executionSegment.markDurableProgressCommitted();
            }
        } finally {
            commitLock.unlock();
        }
        if (!result.appendedEvents().isEmpty()) {
            handle.onCommittedEvents(result.appendedEvents());
        }
        return result;
    }

    /** Captures any settled usage ahead of the latest durable checkpoint before a segment exits. */
    static void captureUnpersistedAccounting(RunSegmentContext segment) {
        if (segment == null || segment.executionSegment == null || segment.run.state().isTerminal()) {
            return;
        }
        RunAccounting current = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        RunAccounting persisted = segment.checkpoint.accounting();
        if (isAccountingAhead(current, persisted)) {
            segment.executionSegment.recordSettledAccounting(current);
        } else {
            segment.executionSegment.markCarriedAccountingPersisted();
        }
    }

    /** Returns whether {@code current} contains settled charges not yet present in {@code persisted}. */
    private static boolean isAccountingAhead(RunAccounting current, RunAccounting persisted) {
        if (current.modelCalls() > persisted.modelCalls()
                || current.toolCalls() > persisted.toolCalls()
                || (current.unknownUsagePresent() && !persisted.unknownUsagePresent())
                || current.activeDuration().compareTo(persisted.activeDuration()) > 0) {
            return true;
        }
        Usage cu = current.consumedUsage();
        Usage pu = persisted.consumedUsage();
        if (cu.totalTokens() > pu.totalTokens()
                || cu.inputTokens() > pu.inputTokens()
                || cu.outputTokens() > pu.outputTokens()
                || cu.cacheReadTokens() > pu.cacheReadTokens()
                || cu.cacheWriteTokens() > pu.cacheWriteTokens()
                || cu.reasoningTokens() > pu.reasoningTokens()) {
            return true;
        }
        MoneyAmount currentCost = current.estimatedCost();
        MoneyAmount persistedCost = persisted.estimatedCost();
        return currentCost != null
                && (persistedCost == null
                        || (currentCost.currency().equals(persistedCost.currency())
                                && currentCost.isGreaterThan(persistedCost)));
    }
}
