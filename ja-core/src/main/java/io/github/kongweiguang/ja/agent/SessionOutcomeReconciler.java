/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RecoveryValidationResult;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeDisposition;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionNotFoundException;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RunExecutionStore;
import io.github.kongweiguang.ja.agent.store.StoredOperation;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolResultProjections;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles operator {@code resolveUnknownOutcome} replay checks, intent resolution, result projection, and post-resolution state convergence.
 *
 * @author kongweiguang
 */
final class SessionOutcomeReconciler {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionOutcomeReconciler.class);
    private final AgentSession session;
    private final SessionObserverRegistry state;

    /** Creates this coordinator bound to {@code session} and shared registry {@code state}. */
    SessionOutcomeReconciler(AgentSession session, SessionObserverRegistry state) {
        this.session = session;
        this.state = state;
    }

    /**
     * Applies an audited operator disposition to an {@code OUTCOME_UNKNOWN} tool intent and
     * commits the transition atomically through {@link RunExecutionStore#commit(RunCommit)}.
     */
    public CommitResult resolveUnknownOutcome(OutcomeResolutionRequest request) {
        Objects.requireNonNull(request, "request");
        if (!session.key.equals(request.run().sessionKey())) {
            throw JaException.invalidArgument(
                    "OutcomeResolutionRequest run does not belong to session " + session.sessionId());
        }
        RunKey runKey = request.run();
        StoredRun stored = session.deps.runStore().findRun(runKey)
                .orElseThrow(() -> JaException.invalidArgument("Unknown run: " + runKey.runId()));
        Optional<RunCheckpoint> checkpointOpt = session.deps.runStore().findCheckpoint(runKey);
        List<ToolIntent> intents = session.deps.runStore().findIntents(runKey, request.batchId());
        Optional<ToolIntent> targetOpt = findIntentOptional(intents, request.callIndex());
        Instant now = session.deps.clock().instant();
        if (stored.state() != RunState.OUTCOME_UNKNOWN
                || checkpointOpt.isEmpty()
                || targetOpt.isEmpty()
                || targetOpt.get().state() != ToolIntentState.OUTCOME_UNKNOWN) {
            // Strictly read-only replay lookup so invalid probes never mutate durable state.
            Optional<CommitResult> replay = tryReplayResolution(
                    stored, checkpointOpt.orElse(null), request);
            if (replay.isPresent()) {
                reconcileReplayedResolutionDispatch(replay.get().run(), request.reason());
                return replay.get();
            }
            if (stored.state() != RunState.OUTCOME_UNKNOWN) {
                throw JaException.runOutcomeUnknown(
                        "Run '" + runKey.runId() + "' is in state " + stored.state()
                                + ", expected OUTCOME_UNKNOWN");
            }
            if (checkpointOpt.isEmpty()) {
                throw JaException.runOutcomeUnknown(
                        "Missing checkpoint for OUTCOME_UNKNOWN run: " + runKey.runId());
            }
            ToolIntent target = targetOpt.orElseThrow(() -> JaException.invalidArgument(
                    "Tool intent not found for batch '" + request.batchId()
                            + "' at callIndex " + request.callIndex()));
            throw JaException.runOutcomeUnknown(
                    "Tool intent '" + target.intentId() + "' is in state " + target.state()
                            + ", expected OUTCOME_UNKNOWN");
        }
        RunCheckpoint checkpoint = checkpointOpt.get();
        ToolIntent target = targetOpt.get();

        ExecutionFence effectiveFence = resolveFenceForResolution(stored, target, now);
        ToolIntent updatedIntent = buildResolvedIntent(target, request, effectiveFence, now);
        List<ToolIntent> updatedBatchIntents = new ArrayList<>(intents.size());
        for (ToolIntent existing : intents) {
            updatedBatchIntents.add(
                    existing.callIndex() == target.callIndex() ? updatedIntent : existing);
        }
        RunTransitionRules.OutcomeResolutionPlan plan = RunTransitionRules.planOutcomeResolution(
                stored, updatedBatchIntents, request.disposition());
        boolean remainingUnknown = plan.targetState() == RunState.OUTCOME_UNKNOWN;
        if (!remainingUnknown
                && stored.isCancelRequested()
                && request.disposition() == OutcomeDisposition.AUTHORIZE_RETRY) {
            throw JaException.cancelled(
                    "Cannot AUTHORIZE_RETRY for tool intent '" + target.intentId()
                            + "' because cancellation has been requested for run '"
                            + runKey.runId() + "'");
        }
        RunState targetState = plan.targetState();
        if (!remainingUnknown && !targetState.isTerminal()) {
            // Operator resolution is a new authorization boundary, not a way to bypass a
            // profile/model/tool/MCP revocation while the run was parked.
            RecoveryValidationResult authorization = session.deps.recoveryValidator()
                    .validateActiveAuthorization(stored, checkpoint.profile(), checkpoint);
            if (authorization instanceof RecoveryValidationResult.Rejected rejected) {
                throw SessionProfileSupport.recoveryRejectionException(runKey, rejected);
            }
        }
        ExecutionPhase nextPhase = remainingUnknown ? checkpoint.phase() : plan.nextPhase();
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                checkpoint.key(),
                Math.addExact(stored.revision(), 1L),
                nextPhase,
                checkpoint.turnIndex(),
                checkpoint.expectedTipEntryId(),
                checkpoint.assistantEntryId(),
                checkpoint.batchId(),
                checkpoint.profile(),
                checkpoint.turn(),
                checkpoint.accounting(),
                checkpoint.output(),
                checkpoint.queues(),
                checkpoint.discoveredTools());
        String sanitizedReason = SensitiveDataSanitizer.sanitizeDiagnostic(
                request.reason(), AgentSession.MAX_DIAGNOSTIC_CHARS);
        JournalEventDraft resolutionDraft = new JournalEventDraft(
                "tool.outcome_resolved",
                checkpoint.expectedTipEntryId(),
                JsonObject.builder()
                        .put("batchId", request.batchId())
                        .put("callIndex", request.callIndex())
                        .put("toolCallId", target.toolCallId())
                        .put("disposition", request.disposition().name())
                        .put("actor", request.actor())
                        .put("reason", sanitizedReason)
                        .build());
        List<JournalEventDraft> drafts;
        if (targetState.isTerminal()) {
            String errorCode = targetState == RunState.CANCELLED
                    ? JaErrorCode.CANCELLED.code()
                    : JaErrorCode.RUN_OUTCOME_UNKNOWN.code();
            drafts = List.of(
                    resolutionDraft,
                    RunTransitionRules.terminalMilestoneDraft(
                            targetState,
                            errorCode,
                            sanitizedReason,
                            sanitizedReason,
                            request.actor(),
                            request.operationKey()));
        } else {
            drafts = List.of(resolutionDraft);
        }
        RunCommit.ResolveUnknownOutcome commit = new RunCommit.ResolveUnknownOutcome(
                runKey,
                request.expectedRevision(),
                checkpoint.expectedTipEntryId(),
                effectiveFence,
                request,
                updatedIntent,
                targetState,
                nextPhase,
                nextCheckpoint,
                drafts);
        CommitResult result;
        try {
            result = session.deps.runStore().commit(commit);
        } catch (RuntimeException commitError) {
            if (commitError instanceof SessionConflictException
                    || commitError instanceof SessionNotFoundException) {
                throw commitError;
            }
            Optional<CommitResult> reconciled =
                    tryReconcileAmbiguousResolutionCommit(runKey, request);
            if (reconciled.isPresent()) {
                reconcileReplayedResolutionDispatch(reconciled.get().run(), request.reason());
                return reconciled.get();
            }
            throw commitError;
        }
        if (!result.idempotentReplay()) {
            // Emit before resuming or completing the parked handle so observers receive the
            // resolution strictly before RunResumed or terminal RunFailed.
            String safeReason = SensitiveDataSanitizer.sanitizeDiagnostic(
                    request.reason(), AgentSession.MAX_DIAGNOSTIC_CHARS);
            String eventReason = safeReason == null || safeReason.isBlank()
                    ? request.disposition().name()
                    : safeReason;
            Long resolvedCursor = null;
            for (JournalEvent appended : result.appendedEvents()) {
                if ("tool.outcome_resolved".equals(appended.eventType())) {
                    resolvedCursor = appended.cursor();
                }
            }
            state.publishRunEvent(
                    runKey,
                    new AgentEvent.ToolOutcomeResolved(
                            runKey,
                            request.batchId(),
                            request.callIndex(),
                            target.toolCallId(),
                            request.disposition(),
                            request.actor(),
                            eventReason),
                    resolvedCursor);
            if (result.run().state() == RunState.RUNNING
                    || result.run().state() == RunState.CANCEL_REQUESTED) {
                session.resumeCoordinator.dispatchResolvedRun(result.run());
            } else if (result.run().state().isTerminal()) {
                completeAndEvictParkedRun(result.run(), request.reason(), result.appendedEvents());
            }
        } else {
            reconcileReplayedResolutionDispatch(result.run(), request.reason());
        }
        return result;
    }

    /** Obtains the fence required for an audited {@code OUTCOME_UNKNOWN} commit. */
    ExecutionFence resolveFenceForResolution(
            StoredRun stored, ToolIntent target, Instant now) {
        if (stored.fence() != null && !stored.fence().isExpiredAt(now)) {
            return stored.fence();
        }
        long priorGeneration = stored.fence() == null
                ? target.generation()
                : Math.max(stored.fence().generation(), target.generation());
        long nextGeneration = Math.max(1L, Math.addExact(priorGeneration, 1L));
        return new ExecutionFence(session.deps.instanceId(), nextGeneration, now.plus(session.deps.leaseDuration()));
    }

    /**
     * Completes and evicts all observer handles for a parked {@code OUTCOME_UNKNOWN} run once an
     * operator resolves it to a terminal state, freeing the session slot immediately.
     */
    void completeAndEvictParkedRun(
            StoredRun terminalRun, String reason, List<JournalEvent> appendedEvents) {
        String safeReason = SensitiveDataSanitizer.sanitizeDiagnostic(reason, AgentSession.MAX_DIAGNOSTIC_CHARS);
        JaException failure = terminalRun.state() == RunState.CANCELLED
                ? JaException.cancelled(safeReason)
                : JaException.runOutcomeUnknown(safeReason);
        AgentResult<Object> terminalResult = new AgentResult<>(
                terminalRun.key(),
                terminalRun.state(),
                null,
                null,
                terminalRun.accounting().consumedUsage(),
                terminalRun.accounting(),
                terminalRun.accounting().turnCount(),
                terminalRun.accounting().activeDuration(),
                failure,
                safeReason);
        state.completeAllObservers(terminalRun.key(), terminalResult, null, appendedEvents);
    }

    /**
     * Performs a strictly read-only lookup for an already-committed resolution operationKey when
     * the run or intent has already moved past {@code OUTCOME_UNKNOWN}. Propagates key-reuse conflicts.
     */
    Optional<CommitResult> tryReplayResolution(
            StoredRun stored,
            RunCheckpoint existingCheckpoint,
            OutcomeResolutionRequest request) {
        String lookupKey = RunTransitionRules.RESOLUTION_OPERATION_PREFIX + request.operationKey();
        Optional<StoredOperation> existingOp = session.deps.runStore().findOperation(session.key, lookupKey);
        if (existingOp.isEmpty()) {
            return Optional.empty();
        }
        StoredOperation bound = existingOp.get();
        String fingerprint = RunTransitionRules.resolutionFingerprint(request);
        if (!bound.requestFingerprint().equals(fingerprint)) {
            throw new SessionConflictException(
                    session.key.sessionId(),
                    "Resolution operationKey '" + request.operationKey()
                            + "' was already used with a different disposition");
        }
        if (!stored.runId().equals(bound.runId())) {
            throw new SessionConflictException(
                    session.key.sessionId(),
                    "Resolution operationKey '" + request.operationKey()
                            + "' is bound to a different run");
        }
        StoredRun freshRun = stored;
        RunCheckpoint freshCheckpoint = null;
        SessionSnapshot sessionSnapshot = null;
        long watermark = 0L;
        boolean coherent = false;
        for (int attempt = 0; attempt < 3; attempt++) {
            freshRun = session.deps.runStore().findRun(stored.key()).orElse(stored);
            if (freshRun.state().isTerminal()) {
                freshCheckpoint = null;
                sessionSnapshot = session.profileSupport.snapshot();
                watermark = session.deps.eventJournal().highWatermark(freshRun.key());
                coherent = true;
                break;
            }
            freshCheckpoint = session.deps.runStore().findCheckpoint(stored.key()).orElse(null);
            sessionSnapshot = session.profileSupport.snapshot();
            watermark = session.deps.eventJournal().highWatermark(freshRun.key());
            StoredRun rechecked = session.deps.runStore().findRun(stored.key()).orElse(freshRun);
            if (rechecked.state().isTerminal()) {
                freshRun = rechecked;
                freshCheckpoint = null;
                sessionSnapshot = session.profileSupport.snapshot();
                watermark = session.deps.eventJournal().highWatermark(freshRun.key());
                coherent = true;
                break;
            }
            if (rechecked.revision() == freshRun.revision()
                    && freshCheckpoint != null
                    && freshCheckpoint.revision() == freshRun.revision()) {
                coherent = true;
                break;
            }
            freshRun = rechecked;
        }
        if (!coherent) {
            throw new SessionConflictException(
                    session.key.sessionId(),
                    "Unable to read a consistent resolution replay snapshot for run '"
                            + stored.runId()
                            + "' while run is actively advancing; retry");
        }
        if (freshRun.state().isTerminal()) {
            freshCheckpoint = null;
        } else if (freshCheckpoint != null && freshCheckpoint.revision() != freshRun.revision()) {
            freshCheckpoint = null;
        }
        if (sessionSnapshot == null) {
            sessionSnapshot = session.profileSupport.snapshot();
            watermark = session.deps.eventJournal().highWatermark(freshRun.key());
        }
        return Optional.of(new CommitResult(
                sessionSnapshot, freshRun, freshCheckpoint, watermark, true));
    }

    /** Reconciles a post-commit acknowledgement error against durable operation bindings read-only. */
    Optional<CommitResult> tryReconcileAmbiguousResolutionCommit(
            RunKey runKey, OutcomeResolutionRequest request) {
        try {
            Optional<StoredRun> freshRun = session.deps.runStore().findRun(runKey);
            if (freshRun.isEmpty()) {
                return Optional.empty();
            }
            RunCheckpoint freshCheckpoint = session.deps.runStore().findCheckpoint(runKey).orElse(null);
            return tryReplayResolution(freshRun.get(), freshCheckpoint, request);
        } catch (SessionConflictException conflict) {
            throw conflict;
        } catch (RuntimeException ignored) {
            return Optional.empty();
        }
    }

    /**
     * Ensures an already-committed resolution replay still dispatches a runnable run (or settles a
     * locally parked terminal observer) without re-emitting resolution events.
     */
    void reconcileReplayedResolutionDispatch(StoredRun replayedRun, String reason) {
        if (replayedRun == null) {
            return;
        }
        if (replayedRun.state() == RunState.RUNNING
                || replayedRun.state() == RunState.CANCEL_REQUESTED) {
            session.resumeCoordinator.dispatchResolvedRun(replayedRun);
        } else if (replayedRun.state().isTerminal()
                && hasLocalNonTerminalObserver(replayedRun.runId())) {
            session.abortCoordinator.completeFromStoredTerminal(null, replayedRun, reason);
        }
    }

    /** Returns whether this session currently retains any local non-terminal observer for {@code runId}. */
    boolean hasLocalNonTerminalObserver(String runId) {
        synchronized (state.stateLock) {
            if (state.activeRun != null
                    && state.activeRun.runId().equals(runId)
                    && !state.activeRun.state().isTerminal()) {
                return true;
            }
            if (state.suspendedRunsById.containsKey(runId) || state.reconcilableRunsById.containsKey(runId)) {
                return true;
            }
            List<DefaultAgentRun<?>> observers = state.observersByRunId.get(runId);
            return observers != null && !observers.isEmpty();
        }
    }

    /**
     * Builds the updated {@link ToolIntent} reflecting an operator disposition, projecting any
     * confirmed {@link ToolResult} safely through {@link ToolResultProjections} while retaining
     * the raw business receipt in {@link ToolIntent#result()}.
     */
    ToolIntent buildResolvedIntent(
            ToolIntent current,
            OutcomeResolutionRequest request,
            ExecutionFence fence,
            Instant now) {
        ToolIntentState nextState;
        ToolResult rawResult;
        ToolResult projectedResult = null;
        switch (request.disposition()) {
            case CONFIRM_SUCCEEDED -> {
                nextState = ToolIntentState.SUCCEEDED;
                ToolResult confirmed = request.confirmedResult();
                if (confirmed != null) {
                    ToolResultProjections.ProjectedOutcome projected =
                            projectConfirmedResult(current, confirmed);
                    rawResult = projected.rawResult();
                    projectedResult = projected.projectedResult();
                } else {
                    rawResult = null;
                }
            }
            case CONFIRM_FAILED -> {
                nextState = ToolIntentState.FAILED;
                ToolResult confirmed = request.confirmedResult();
                if (confirmed != null) {
                    ToolResultProjections.ProjectedOutcome projected =
                            projectConfirmedResult(current, confirmed);
                    rawResult = projected.rawResult();
                    projectedResult = projected.projectedResult();
                } else {
                    rawResult = null;
                }
            }
            case AUTHORIZE_RETRY -> {
                nextState = ToolIntentState.PREPARED;
                rawResult = null;
            }
            case TERMINATE_RUN -> {
                nextState = ToolIntentState.FAILED;
                rawResult = new ToolResult(
                        List.of(TextContent.of(
                                SensitiveDataSanitizer.sanitizeDiagnostic(
                                        request.reason(), AgentSession.MAX_DIAGNOSTIC_CHARS))),
                        null,
                        true,
                        true,
                        Duration.ZERO);
            }
            default -> throw JaException.invalidArgument(
                    "Unsupported outcome disposition: " + request.disposition());
        }
        current.state().transitionTo(nextState);
        return new ToolIntent(
                current.run(),
                current.batchId(),
                current.callIndex(),
                current.toolCallId(),
                current.toolName(),
                current.arguments(),
                current.toolFingerprint(),
                current.replayPolicy(),
                current.executionKey(),
                nextState,
                current.attempt(),
                fence.generation(),
                rawResult,
                request.actor(),
                request.reason(),
                now,
                current.origin(),
                projectedResult);
    }

    /** Routes an operator-confirmed tool receipt through {@link ToolResultProjections#projectSafely}. */
    ToolResultProjections.ProjectedOutcome projectConfirmedResult(
            ToolIntent current, ToolResult confirmedResult) {
        AgentTool tool = null;
        try {
            ToolCatalog catalog = session.deps.toolCatalogSupplier().get();
            if (catalog != null) {
                tool = catalog.find(current.toolName()).orElse(null);
            }
        } catch (RuntimeException error) {
            LOGGER.debug(
                    "Unable to resolve tool '{}' while projecting operator confirmation: {}",
                    current.toolName(),
                    SensitiveDataSanitizer.sanitizeDiagnostic(
                            SessionLifecycleCoordinator.extractMessage(error), AgentSession.MAX_DIAGNOSTIC_CHARS));
        }
        ToolCallContext callContext = new ToolCallContext(
                session.key,
                current.run(),
                current.toolCallId(),
                current.executionKey(),
                current.attempt(),
                CancellationToken.none(),
                ToolUpdateSink.noop());
        return ToolResultProjections.projectSafely(
                session.deps.toolOutputProjector(),
                callContext,
                tool,
                current.toolName(),
                current.executionKey(),
                confirmedResult);
    }

    /** Locates the exact {@link ToolIntent} matching {@code callIndex} when present. */
    static Optional<ToolIntent> findIntentOptional(List<ToolIntent> intents, int callIndex) {
        for (ToolIntent intent : intents) {
            if (intent.callIndex() == callIndex) {
                return Optional.of(intent);
            }
        }
        return Optional.empty();
    }
}
