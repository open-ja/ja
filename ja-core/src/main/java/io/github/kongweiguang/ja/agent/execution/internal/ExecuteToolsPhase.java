/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.BudgetReservation;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.profile.RequestPlanner;
import io.github.kongweiguang.ja.agent.profile.RunProfile;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchCandidate;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchTool;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase 4 executor: loads authoritative tool intents, enforces approval defense-in-depth and run
 * deadlines around each dispatch, manages cancellation and budget-exceeded closure protocols, and
 * commits batch results atomically while blocking advancement on {@code OUTCOME_UNKNOWN}.
 *
 * @author kongweiguang
 */
final class ExecuteToolsPhase {
    private static final Logger LOGGER = LoggerFactory.getLogger(ExecuteToolsPhase.class);

    private final RunEngine.Dependencies deps;
    private final PrepareToolsPhase prepareToolsPhase;
    private final FinalizeRunPhase finalizeRunPhase;

    ExecuteToolsPhase(
            RunEngine.Dependencies deps,
            PrepareToolsPhase prepareToolsPhase,
            FinalizeRunPhase finalizeRunPhase) {
        this.deps = deps;
        this.prepareToolsPhase = prepareToolsPhase;
        this.finalizeRunPhase = finalizeRunPhase;
    }

    /**
     * Phase 4: loads authoritative intents and enforces run deadlines around each tool dispatch,
     * while preserving original order and blocking automatic advancement on {@code OUTCOME_UNKNOWN}.
     */
    void handle(RunSegmentContext segment) {
        String batchId = segment.checkpoint.batchId();
        if (batchId == null) {
            if (segment.isCancelled()) {
                if (segment.isRuntimeShutdown()) {
                    finalizeRunPhase.exitForRuntimeShutdown(segment);
                    return;
                }
                finalizeRunPhase.transitionToFinalizeCancelled(segment);
                return;
            }
            throw JaException.internalError(
                    "EXECUTE_TOOLS checkpoint is missing batchId for run " + segment.runKey.runId(),
                    null);
        }
        List<ToolIntent> batchIntents = deps.runExecutionStore().findIntents(segment.runKey, batchId);
        if (batchIntents.isEmpty()) {
            if (segment.isCancelled()) {
                if (segment.isRuntimeShutdown()) {
                    finalizeRunPhase.exitForRuntimeShutdown(segment);
                    return;
                }
                finalizeRunPhase.transitionToFinalizeCancelled(segment);
                return;
            }
            throw JaException.internalError(
                    "EXECUTE_TOOLS batch '" + batchId + "' has no persisted intents for run "
                            + segment.runKey.runId(),
                    null);
        }

        String consumedSuspensionBatchId = null;
        Optional<SuspensionBatch> suspensionOpt =
                deps.suspensionStore().findBatch(segment.runKey, batchId);
        Optional<SuspensionBatch> approvalBatchForDefense = suspensionOpt;
        if (suspensionOpt.isPresent() && suspensionOpt.get().state() == SuspensionState.CONSUMED) {
            Optional<SuspensionBatch> followUp = deps.suspensionStore()
                    .findBatch(segment.runKey, RunSupport.externalBatchId(batchId));
            if (followUp.isPresent()) {
                suspensionOpt = followUp;
            }
        }
        if (suspensionOpt.isPresent()) {
            SuspensionBatch suspension = suspensionOpt.get();
            if (suspension.state() == SuspensionState.OPEN) {
                RunCheckpoint parkCheckpoint = RunCommitSupport.withAccounting(
                        segment.checkpoint,
                        segment.budgetTracker.snapshot(segment.currentActiveDuration()),
                        segment.run.revision() + 1L);
                segment.commit(new RunCommit.AdvancePhase(
                        segment.runKey,
                        segment.run.revision(),
                        segment.session.tipEntryId(),
                        segment.lease.currentFence(),
                        ExecutionPhase.EXECUTE_TOOLS,
                        RunState.SUSPENDED,
                        parkCheckpoint,
                        List.of(), List.of()));
                segment.handle.transitionState(RunState.SUSPENDED);
                segment.finished = true;
                return;
            }
            if (suspension.state() == SuspensionState.CANCELLED) {
                cancelUnresolvedBatchAndFinalize(segment, batchIntents);
                return;
            }
            if (suspension.state() == SuspensionState.READY) {
                // Direct input/child-wait answers also persist outcomes. Authorize before applying
                // them so a revocation cannot be bypassed through a non-dispatch resolution path.
                if (deps.profileResolver() != null) {
                    RunSupport.refreshActiveAuthorization(deps, segment);
                }
                ToolCatalog turnCatalog = segment.ensureTurnCatalog().toolCatalog();
                verifyIntentAuthorizations(segment, batchIntents, turnCatalog);
                PrepareToolsPhase.SuspensionResolutionOutcome resolved =
                        prepareToolsPhase.resolveSuspensionAnswers(
                                segment, batchIntents, suspension, turnCatalog);
                batchIntents = resolved.intents();
                if (!resolved.pendingExternalItems().isEmpty()) {
                    if (segment.isCancelled()) {
                        if (segment.isRuntimeShutdown()) {
                            finalizeRunPhase.exitForRuntimeShutdown(segment);
                            return;
                        }
                        cancelUnresolvedBatchAndFinalize(segment, batchIntents);
                        return;
                    }
                    Instant now = deps.clock().instant();
                    SuspensionBatch nextBatch = new SuspensionBatch(
                            RunSupport.externalBatchId(batchId),
                            segment.runKey,
                            0L,
                            SuspensionState.OPEN,
                            resolved.pendingExternalItems(),
                            now,
                            null);
                    RunCheckpoint parkCheckpoint = RunCommitSupport.withAccounting(
                            segment.checkpoint,
                            segment.budgetTracker.snapshot(segment.currentActiveDuration()),
                            segment.run.revision() + 1L);
                    List<JournalEventDraft> drafts = List.of(
                            RunCommitSupport.milestoneDraft(
                                    "suspension.opened",
                                    segment.checkpoint.assistantEntryId(),
                                    JsonObject.builder()
                                            .put("batchId", nextBatch.batchId())
                                            .put("itemCount", nextBatch.items().size())
                                            .build()),
                            RunCommitSupport.milestoneDraft(
                                    "run.suspended",
                                    segment.checkpoint.assistantEntryId(),
                                    JsonObject.builder()
                                            .put("batchId", nextBatch.batchId())
                                            .put("turnIndex", segment.checkpoint.turnIndex())
                                            .build()));
                    segment.commit(new RunCommit.ReplaceSuspension(
                            segment.runKey,
                            segment.run.revision(),
                            segment.session.tipEntryId(),
                            segment.lease.currentFence(),
                            suspension.batchId(),
                            nextBatch,
                            parkCheckpoint,
                            drafts));
                    segment.handle.emit(new AgentEvent.SuspensionOpened(segment.runKey, nextBatch));
                    segment.handle.emit(new AgentEvent.RunSuspended(
                            segment.runKey, nextBatch.batchId(), segment.checkpoint.turnIndex()));
                    segment.handle.transitionState(RunState.SUSPENDED);
                    segment.finished = true;
                    return;
                }
                consumedSuspensionBatchId = suspension.batchId();
            }
        }

        if (segment.isCancelled()) {
            if (segment.isRuntimeShutdown()) {
                finalizeRunPhase.exitForRuntimeShutdown(segment);
                return;
            }
            cancelUnresolvedBatchAndFinalize(segment, batchIntents);
            return;
        }

        RunProfile activeProfile = null;
        if (deps.profileResolver() != null) {
            activeProfile = RunSupport.refreshActiveAuthorization(deps, segment);
        }
        ToolCatalog toolCatalog = segment.ensureTurnCatalog().toolCatalog();
        // Authorize every still-executable intent again after resume and before any dispatch.
        verifyIntentAuthorizations(segment, batchIntents, toolCatalog);
        ensureDeferredCandidatesForToolSearch(segment, batchIntents, toolCatalog, activeProfile);
        ApprovalPolicy effectiveApprovalPolicy = segment.resolvedProfile.effectiveApprovalPolicy();
        batchIntents = prepareToolsPhase.enforceApprovalDefenseInDepth(
                segment,
                batchIntents,
                toolCatalog,
                approvalBatchForDefense.orElse(suspensionOpt.orElse(null)),
                effectiveApprovalPolicy);

        Set<Integer> confirmedDispatchedCalls = ConcurrentHashMap.newKeySet();
        Map<Integer, ToolIntent> intentByCallIndex = new LinkedHashMap<>();
        for (ToolIntent intent : batchIntents) {
            intentByCallIndex.put(intent.callIndex(), intent);
        }
        ToolBatchExecutor.IntentLifecycleListener lifecycle =
                durableIntentListener(segment, intentByCallIndex, confirmedDispatchedCalls);
        boolean authorized = !segment.isCancelled() && !segment.lease.isFenceLost();
        ToolExecutionPolicy execPolicy = segment.checkpoint.profile().toolExecutionPolicy();
        Map<Integer, Integer> executableAttempts = collectExecutableAttempts(
                batchIntents,
                toolCatalog,
                execPolicy,
                authorized,
                effectiveApprovalPolicy);
        BudgetReservation toolReservation = null;
        if (!executableAttempts.isEmpty()) {
            try {
                toolReservation = segment.budgetTracker.reserveTools(executableAttempts.size());
            } catch (JaException budgetError) {
                if (budgetError.errorCode() == JaErrorCode.BUDGET_EXCEEDED) {
                    boolean parkedUnknown = closeIntentsOnBudgetExceeded(
                            segment, batchIntents, budgetError.getMessage());
                    if (parkedUnknown) {
                        return;
                    }
                }
                throw budgetError;
            }
        }
        ToolBatchExecutor.BatchOutcome outcome;
        try {
            outcome = deps.toolBatchExecutor().execute(
                    segment.runKey,
                    batchIntents,
                    toolCatalog,
                    execPolicy,
                    segment.cancelToken,
                    authorized,
                    (event, journalCursor) -> segment.handle.emit(event, journalCursor),
                    lifecycle,
                    () -> {
                        if (segment.lease.isFenceLost()
                                || segment.lease.currentFence().isExpiredAt(deps.clock().instant())) {
                            throw new ToolBatchExecutor.IntentFenceLostException(
                                    "Execution fence lost or expired during tool batch for run "
                                            + segment.runKey.runId(),
                                    null);
                        }
                        return segment.budgetTracker.remainingBudgetDuration(segment.currentActiveDuration());
                    },
                    effectiveApprovalPolicy);
        } catch (ToolBatchExecutor.IntentFenceLostException fenceLost) {
            segment.budgetTracker.release(toolReservation);
            LOGGER.info("Aborting tool batch execution after losing fence for run {}", segment.runKey);
            segment.markLeaseExpiredAndAbort("Execution fence lost during tool batch");
            return;
        } catch (ToolBatchExecutor.IntentPersistenceException persistenceFailure) {
            // Union store-observed attempt increments with call indices confirmed committed inside
            // onRunning so a transient findIntents failure never zeroes out consumed budget.
            Set<Integer> dispatchedIndices = new HashSet<>(confirmedDispatchedCalls);
            try {
                for (ToolIntent intent : deps.runExecutionStore().findIntents(segment.runKey, batchId)) {
                    Integer priorAttempt = executableAttempts.get(intent.callIndex());
                    if (priorAttempt != null && intent.attempt() > priorAttempt) {
                        dispatchedIndices.add(intent.callIndex());
                    }
                }
            } catch (RuntimeException lookupError) {
                LOGGER.warn(
                        "Failed to reload batch '{}' intents for budget settlement on run {}; "
                                + "using confirmed dispatch tracking: {}",
                        batchId,
                        segment.runKey.runId(),
                        RunSupport.safeError(lookupError.getMessage()));
            }
            int executedCount = dispatchedIndices.size();
            if (toolReservation != null) {
                segment.budgetTracker.settle(toolReservation, null, Usage.ZERO, 0, executedCount);
            } else if (executedCount > 0) {
                segment.budgetTracker.settle(null, null, Usage.ZERO, 0, executedCount);
            }
            throw persistenceFailure;
        } catch (JaException budgetError) {
            if (budgetError.errorCode() != JaErrorCode.BUDGET_EXCEEDED) {
                segment.budgetTracker.release(toolReservation);
                throw budgetError;
            }
            int executedCount = confirmedDispatchedCalls.size();
            if (toolReservation != null) {
                segment.budgetTracker.settle(toolReservation, null, Usage.ZERO, 0, executedCount);
            } else if (executedCount > 0) {
                segment.budgetTracker.settle(null, null, Usage.ZERO, 0, executedCount);
            }
            List<ToolIntent> currentBatchIntents;
            try {
                currentBatchIntents = deps.runExecutionStore().findIntents(segment.runKey, batchId);
            } catch (RuntimeException lookupError) {
                LOGGER.warn(
                        "Failed to reload batch '{}' intents while closing run-budget rejection for run {}: {}",
                        batchId,
                        segment.runKey.runId(),
                        RunSupport.safeError(lookupError.getMessage()));
                throw budgetError;
            }
            boolean parkedUnknown = closeIntentsOnBudgetExceeded(
                    segment, currentBatchIntents, budgetError.getMessage());
            if (parkedUnknown) {
                return;
            }
            throw budgetError;
        } catch (Throwable error) {
            segment.budgetTracker.release(toolReservation);
            throw error;
        }
        if (segment.lease.isFenceLost()) {
            segment.budgetTracker.release(toolReservation);
            return;
        }

        if (outcome.hasOutcomeUnknown()) {
            // Settle dispatched calls before parking so manual reconciliation neither drops
            // consumed toolCalls budget nor double-counts the resolved intent on resume.
            RunAccounting accounting =
                    settleToolCalls(segment, toolReservation, outcome.intents(), executableAttempts);
            RunCommitSupport.commitAndEmitRunOutcomeUnknown(
                    segment, ExecutionPhase.EXECUTE_TOOLS, batchId, outcome.intents(), accounting);
            return;
        }

        RunAccounting accounting =
                settleToolCalls(segment, toolReservation, outcome.intents(), executableAttempts);
        segment.budgetTracker.checkDeadline(segment.currentActiveDuration());
        accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        List<SessionEntry> resultEntries = RunCommitSupport.buildMessageEntries(deps, segment, outcome.messages());
        TurnSnapshot currentTurn = segment.checkpoint.turn();
        TurnSnapshot committedTurn = new TurnSnapshot(
                currentTurn.turnIndex(),
                currentTurn.attemptId(),
                currentTurn.model(),
                currentTurn.requestFingerprint(),
                currentTurn.visibleOutputEmitted(),
                currentTurn.overflowRecoveryAttempts(),
                currentTurn.executableTools(),
                outcome.terminate(),
                currentTurn.deferredCandidateTools());
        List<String> discoveredTools = mergeDiscoveredTools(
                deps.toolSearchOptions().enabled(),
                segment.checkpoint.discoveredTools(),
                outcome.intents());
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.FINALIZE_TURN,
                segment.checkpoint.turnIndex(),
                RunCommitSupport.lastTip(resultEntries, segment.session.tipEntryId()),
                segment.checkpoint.assistantEntryId(),
                null,
                segment.checkpoint.profile(),
                committedTurn,
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                discoveredTools);
        List<JournalEventDraft> commitEvents =
                RunCommitSupport.buildToolBatchMilestones(segment, batchId, resultEntries);
        segment.commit(new RunCommit.CommitToolBatch(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(resultEntries),
                outcome.intents(),
                consumedSuspensionBatchId,
                ExecutionPhase.FINALIZE_TURN,
                nextCheckpoint,
                accounting,
                commitEvents, null, null, null));
        segment.lastToolResults = outcome.messages();
        segment.returnDirectRequested = outcome.terminate();
    }

    /**
     * Builds a synchronized lifecycle listener that checks the budget immediately before
     * {@code RUNNING} persistence.
     */
    private ToolBatchExecutor.IntentLifecycleListener durableIntentListener(
            RunSegmentContext segment,
            Map<Integer, ToolIntent> originalIntents,
            Set<Integer> confirmedDispatchedCalls) {
        return new ToolBatchExecutor.IntentLifecycleListener() {
            @Override
            public void onRunning(ToolIntent runningIntent, int attempt) {
                if (segment.lease.isFenceLost()) {
                    throw new ToolBatchExecutor.IntentFenceLostException(
                            "Execution fence lost before starting tool '" + runningIntent.toolName() + "'");
                }
                ToolIntent original = originalIntents.get(runningIntent.callIndex());
                if (original != null) {
                    RunTransitionRules.verifyToolStartAllowed(segment.run, original);
                }
                try {
                    synchronized (segment.commitLock) {
                        if (original != null) {
                            RunTransitionRules.verifyToolStartAllowed(segment.run, original);
                        }
                        Optional<Duration> remainingDeadline = segment.budgetTracker
                                .remainingBudgetDuration(segment.currentActiveDuration());
                        if (remainingDeadline.isPresent()
                                && (remainingDeadline.get().isZero()
                                        || remainingDeadline.get().isNegative())) {
                            throw JaException.budgetExceeded("Run deadline exceeded before tool dispatch");
                        }
                        segment.commit(new RunCommit.RecordToolIntentRunning(
                                segment.runKey,
                                segment.run.revision(),
                                segment.session.tipEntryId(),
                                segment.lease.currentFence(),
                                runningIntent.batchId(),
                                runningIntent.callIndex(),
                                attempt,
                                List.of(), true));
                        confirmedDispatchedCalls.add(runningIntent.callIndex());
                    }
                } catch (SessionConflictException error) {
                    throw new ToolBatchExecutor.IntentFenceLostException(
                            "Failed to persist RUNNING intent due to fence/revision conflict for '"
                                    + runningIntent.toolName() + "'",
                            error);
                } catch (JaException error) {
                    if (error.errorCode() == JaErrorCode.CANCELLED
                            || error.errorCode() == JaErrorCode.BUDGET_EXCEEDED) {
                        throw error;
                    }
                    throw new ToolBatchExecutor.IntentPersistenceException(
                            "Failed to persist RUNNING intent for '" + runningIntent.toolName() + "'",
                            error);
                } catch (RuntimeException error) {
                    throw new ToolBatchExecutor.IntentPersistenceException(
                            "Failed to persist RUNNING intent for '" + runningIntent.toolName() + "'",
                            error);
                }
            }

            @Override
            public void onOutcome(ToolIntent updatedIntent) {
                onOutcome(updatedIntent, List.of());
            }

            @Override
            public CommitResult onOutcome(ToolIntent updatedIntent, List<JournalEventDraft> events) {
                if (segment.lease.isFenceLost()) {
                    throw new SessionConflictException(
                            segment.runKey.sessionKey().sessionId(),
                            "Execution fence lost before persisting outcome for tool '"
                                    + updatedIntent.toolName() + "'");
                }
                List<JournalEventDraft> drafts = events == null ? List.of() : events;
                try {
                    synchronized (segment.commitLock) {
                        return segment.commit(new RunCommit.CommitToolIntentResult(
                                segment.runKey,
                                segment.run.revision(),
                                segment.session.tipEntryId(),
                                segment.lease.currentFence(),
                                updatedIntent.batchId(),
                                updatedIntent.callIndex(),
                                updatedIntent.state(),
                                updatedIntent.result(),
                                drafts,
                                updatedIntent.projectedResult()));
                    }
                } catch (SessionConflictException error) {
                    throw new ToolBatchExecutor.IntentFenceLostException(
                            "Failed to persist outcome intent due to fence/revision conflict for '"
                                    + updatedIntent.toolName() + "'",
                            error);
                } catch (RuntimeException error) {
                    throw new ToolBatchExecutor.IntentPersistenceException(
                            "Failed to persist outcome intent for '" + updatedIntent.toolName() + "'",
                            error);
                }
            }
        };
    }

    /**
     * Closes non-terminal intents during cancellation; in-flight {@code RUNNING} intents whose tool
     * is missing or not read-only/{@code SAFE} transition to {@code OUTCOME_UNKNOWN} and park the
     * run instead of falsely reporting a clean cancellation or failure.
     */
    private void cancelUnresolvedBatchAndFinalize(RunSegmentContext segment, List<ToolIntent> intents) {
        Instant now = deps.clock().instant();
        ToolCatalog toolCatalog = segment.ensureTurnCatalog().toolCatalog();
        String batchId = segment.checkpoint.batchId() != null && !segment.checkpoint.batchId().isBlank()
                ? segment.checkpoint.batchId()
                : (intents.isEmpty() ? "unknown" : intents.getFirst().batchId());
        List<ToolIntent> closedIntents = new ArrayList<>(intents.size());
        List<RunCommitSupport.PendingToolClose> newlyClosed = new ArrayList<>();
        List<Message> closedMessages = new ArrayList<>(intents.size());
        boolean hasOutcomeUnknown = false;
        for (ToolIntent intent : intents) {
            if (intent.state().isTerminal()) {
                ToolResult existing = intent.effectiveProjectedResult() != null
                        ? intent.effectiveProjectedResult()
                        : ToolResult.error("Tool closed before cancellation");
                closedIntents.add(intent);
                closedMessages.add(new ToolResultMessage(
                        intent.toolCallId(),
                        intent.toolName(),
                        existing.content(),
                        existing.isError(),
                        now,
                        existing.duration()));
                continue;
            }
            if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                hasOutcomeUnknown = true;
                closedIntents.add(intent);
                continue;
            }
            if (intent.state() == ToolIntentState.RUNNING) {
                if (!RunSupport.isSafeToCloseInFlightIntent(
                        deps,
                        segment,
                        intent,
                        toolCatalog,
                        segment.resolvedProfile.effectiveApprovalPolicy())) {
                    hasOutcomeUnknown = true;
                    String reason = "Operation aborted while unsafe in-flight tool '"
                            + intent.toolName() + "' was running; outcome may be unknown";
                    ToolIntent unknown = RunCommitSupport.persistAndEmitOutcomeUnknown(
                            segment, intent, RunSupport.safeError(reason), now);
                    closedIntents.add(unknown);
                    continue;
                }
            }
            ToolResult error = ToolResult.error("Operation aborted");
            ToolIntentState targetState = intent.state() == ToolIntentState.RUNNING
                    ? ToolIntentState.FAILED
                    : ToolIntentState.CANCELLED;
            ToolIntent updated =
                    RunCommitSupport.copyIntent(intent, targetState, intent.attempt(), error, now);
            closedIntents.add(updated);
            newlyClosed.add(new RunCommitSupport.PendingToolClose(intent, updated, error));
            closedMessages.add(new ToolResultMessage(
                    updated.toolCallId(),
                    updated.toolName(),
                    error.content(),
                    true,
                    now,
                    Duration.ZERO));
        }
        if (hasOutcomeUnknown) {
            for (RunCommitSupport.PendingToolClose pending : newlyClosed) {
                RunCommitSupport.persistAndEmitToolClosed(
                        segment, pending.original(), pending.updated().state(), pending.result(), now);
            }
            RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
            RunCommitSupport.commitAndEmitRunOutcomeUnknown(
                    segment, ExecutionPhase.EXECUTE_TOOLS, batchId, closedIntents, accounting);
            return;
        }
        List<SessionEntry> entries = RunCommitSupport.buildMessageEntries(deps, segment, closedMessages);
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.FINALIZE_RUN,
                segment.checkpoint.turnIndex(),
                RunCommitSupport.lastTip(entries, segment.session.tipEntryId()),
                segment.checkpoint.assistantEntryId(),
                null,
                segment.checkpoint.profile(),
                segment.checkpoint.turn(),
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                segment.checkpoint.discoveredTools());
        RunState cancelState = segment.run.state().canTransitionTo(RunState.CANCELLED)
                ? segment.run.state()
                : RunState.CANCEL_REQUESTED;
        List<JournalEventDraft> endDrafts = RunCommitSupport.buildToolCloseDrafts(newlyClosed);
        CommitResult committed = segment.commit(new RunCommit.CommitToolBatch(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(entries),
                closedIntents,
                null,
                ExecutionPhase.FINALIZE_RUN,
                nextCheckpoint,
                accounting,
                endDrafts,
                cancelState,
                JaErrorCode.CANCELLED.code(),
                "Operation aborted"));
        RunCommitSupport.emitToolClosesAfterCommit(segment, committed, newlyClosed);
        segment.markCancelled("Operation aborted");
    }

    /**
     * Closes non-terminal intents cleanly when pre-execution tool budget reservation fails so no
     * dangling {@code PREPARED} intents or unbalanced tool calls remain in history. Returns
     * {@code true} if an unsafe in-flight {@code RUNNING} intent forced parking in
     * {@code OUTCOME_UNKNOWN}.
     */
    private boolean closeIntentsOnBudgetExceeded(
            RunSegmentContext segment, List<ToolIntent> intents, String reason) {
        Instant now = deps.clock().instant();
        ToolCatalog toolCatalog = segment.ensureTurnCatalog().toolCatalog();
        String batchId = segment.checkpoint.batchId() != null && !segment.checkpoint.batchId().isBlank()
                ? segment.checkpoint.batchId()
                : (intents.isEmpty() ? "unknown" : intents.getFirst().batchId());
        String safeMessage = RunSupport.safeError(
                RunSupport.defaultReason(reason, "Tool call budget exceeded"));
        List<ToolIntent> closedIntents = new ArrayList<>(intents.size());
        List<RunCommitSupport.PendingToolClose> newlyClosed = new ArrayList<>();
        List<Message> closedMessages = new ArrayList<>(intents.size());
        boolean hasOutcomeUnknown = false;
        for (ToolIntent intent : intents) {
            if (intent.state().isTerminal()) {
                ToolResult existing = intent.effectiveProjectedResult() != null
                        ? intent.effectiveProjectedResult()
                        : ToolResult.error("Tool closed before budget check");
                closedIntents.add(intent);
                closedMessages.add(new ToolResultMessage(
                        intent.toolCallId(),
                        intent.toolName(),
                        existing.content(),
                        existing.isError(),
                        now,
                        existing.duration()));
                continue;
            }
            if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                hasOutcomeUnknown = true;
                closedIntents.add(intent);
                continue;
            }
            if (intent.state() == ToolIntentState.RUNNING) {
                if (!RunSupport.isSafeToCloseInFlightIntent(
                        deps,
                        segment,
                        intent,
                        toolCatalog,
                        segment.resolvedProfile.effectiveApprovalPolicy())) {
                    hasOutcomeUnknown = true;
                    String unknownReason = "Tool budget exceeded while unsafe in-flight tool '"
                            + intent.toolName() + "' was running; outcome may be unknown";
                    ToolIntent unknown = RunCommitSupport.persistAndEmitOutcomeUnknown(
                            segment, intent, RunSupport.safeError(unknownReason), now);
                    closedIntents.add(unknown);
                    continue;
                }
            }
            ToolResult rejectedResult = ToolResult.error(safeMessage);
            ToolIntentState targetState = intent.state() == ToolIntentState.RUNNING
                    ? ToolIntentState.FAILED
                    : ToolIntentState.REJECTED;
            ToolIntent updated = RunCommitSupport.copyIntent(
                    intent, targetState, intent.attempt(), rejectedResult, now);
            closedIntents.add(updated);
            newlyClosed.add(new RunCommitSupport.PendingToolClose(intent, updated, rejectedResult));
            closedMessages.add(new ToolResultMessage(
                    updated.toolCallId(),
                    updated.toolName(),
                    rejectedResult.content(),
                    true,
                    now,
                    Duration.ZERO));
        }
        if (hasOutcomeUnknown) {
            for (RunCommitSupport.PendingToolClose pending : newlyClosed) {
                RunCommitSupport.persistAndEmitToolClosed(
                        segment, pending.original(), pending.updated().state(), pending.result(), now);
            }
            RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
            RunCommitSupport.commitAndEmitRunOutcomeUnknown(
                    segment, ExecutionPhase.EXECUTE_TOOLS, batchId, closedIntents, accounting);
            return true;
        }
        List<SessionEntry> entries = RunCommitSupport.buildMessageEntries(deps, segment, closedMessages);
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.FINALIZE_RUN,
                segment.checkpoint.turnIndex(),
                RunCommitSupport.lastTip(entries, segment.session.tipEntryId()),
                segment.checkpoint.assistantEntryId(),
                null,
                segment.checkpoint.profile(),
                segment.checkpoint.turn(),
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                segment.checkpoint.discoveredTools());
        List<JournalEventDraft> endDrafts = RunCommitSupport.buildToolCloseDrafts(newlyClosed);
        CommitResult committed = segment.commit(new RunCommit.CommitToolBatch(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(entries),
                closedIntents,
                null,
                ExecutionPhase.FINALIZE_RUN,
                nextCheckpoint,
                accounting,
                endDrafts,
                segment.run.state(),
                JaErrorCode.BUDGET_EXCEEDED.code(),
                safeMessage));
        RunCommitSupport.emitToolClosesAfterCommit(segment, committed, newlyClosed);
        return false;
    }

    /** Authorizes non-built-in intents while exempting local {@code tool_search}. */
    private void verifyIntentAuthorizations(
            RunSegmentContext segment, List<ToolIntent> intents, ToolCatalog toolCatalog) {
        if (!deps.toolSearchOptions().enabled()) {
            RunSupport.verifyIntentAuthorizations(deps, segment, intents, toolCatalog);
            return;
        }
        List<ToolIntent> toVerify = intents.stream()
                .filter(intent -> !RunSupport.isBuiltInToolSearch(deps, intent))
                .toList();
        if (!toVerify.isEmpty()) {
            RunSupport.verifyIntentAuthorizations(deps, segment, toVerify, toolCatalog);
        }
    }

    /**
     * Recomputes and publishes authorized deferred candidates before executing {@code tool_search},
     * intersecting freshly refreshed profile/ceiling authorization with the turn's frozen
     * {@code deferredCandidateTools} scope and failing closed when that scope is empty.
     */
    private void ensureDeferredCandidatesForToolSearch(
            RunSegmentContext segment,
            List<ToolIntent> intents,
            ToolCatalog toolCatalog,
            RunProfile activeProfile) {
        if (!deps.toolSearchOptions().enabled()
                || intents.stream().noneMatch(intent -> !intent.state().isTerminal()
                        && intent.state() != ToolIntentState.OUTCOME_UNKNOWN
                        && RunSupport.isBuiltInToolSearch(deps, intent))) {
            return;
        }
        Set<String> turnDeferredScope = segment.checkpoint.turn().deferredCandidateTools();
        if (turnDeferredScope.isEmpty()) {
            deps.deferredCandidateUpdater().accept(segment.runKey, List.of());
            return;
        }
        List<ToolSearchCandidate> candidates = RequestPlanner.resolveDeferredCandidates(
                        toolCatalog, segment.checkpoint.profile(), deps.profileCeiling(), activeProfile)
                .stream()
                .filter(candidate -> turnDeferredScope.contains(candidate.name()))
                .toList();
        deps.deferredCandidateUpdater().accept(segment.runKey, candidates);
    }

    /** Merges newly discovered tool names after existing checkpoint discoveries in insertion order. */
    private static List<String> mergeDiscoveredTools(
            boolean toolSearchEnabled, List<String> existing, List<ToolIntent> settledIntents) {
        if (!toolSearchEnabled) {
            return List.copyOf(existing);
        }
        LinkedHashSet<String> merged = new LinkedHashSet<>(existing);
        for (ToolIntent intent : settledIntents) {
            if (RunSupport.isBuiltInToolSearch(toolSearchEnabled, intent.toolName(), intent.origin())
                    && intent.state() == ToolIntentState.SUCCEEDED
                    && intent.result() != null
                    && !intent.result().isError()) {
                for (String name : ToolSearchTool.extractDiscoveredTools(intent.result())) {
                    if (name != null && !name.isBlank()) {
                        merged.add(name.strip());
                    }
                }
            }
        }
        return List.copyOf(merged);
    }

    /**
     * Captures the exact set of intents eligible to invoke tool code in {@link ToolBatchExecutor},
     * paired with their pre-execution attempt counts, so budget reservation and settlement always
     * account for the exact same calls and never charge already-resolved suspension intents.
     */
    private static Map<Integer, Integer> collectExecutableAttempts(
            List<ToolIntent> intents,
            ToolCatalog toolCatalog,
            ToolExecutionPolicy policy,
            boolean authorized,
            ApprovalPolicy effectiveApprovalPolicy) {
        Map<Integer, Integer> executable = new LinkedHashMap<>();
        for (ToolIntent intent : intents) {
            ToolIntentState state = intent.state();
            if (state.isTerminal() || state == ToolIntentState.OUTCOME_UNKNOWN) {
                continue;
            }
            AgentTool tool = toolCatalog.find(intent.toolName()).orElse(null);
            if (tool == null) {
                continue;
            }
            String currentFingerprint =
                    ToolBatchPreflight.computeToolFingerprint(tool, effectiveApprovalPolicy);
            if (!Objects.equals(intent.origin(), tool.origin())) {
                continue;
            }
            if (state == ToolIntentState.RUNNING) {
                if (intent.attempt() <= policy.maxReplayAttempts()
                        && intent.canSafeReplay(tool.flags().replayPolicy(), currentFingerprint, authorized)) {
                    executable.put(intent.callIndex(), intent.attempt());
                }
            } else if (Objects.equals(intent.toolFingerprint(), currentFingerprint)) {
                executable.put(intent.callIndex(), intent.attempt());
            }
        }
        return executable;
    }

    /**
     * Settles dispatched tool calls against the run budget and releases any unused reservation so
     * both normal completion and {@code OUTCOME_UNKNOWN} parking share one accounting path.
     */
    private static RunAccounting settleToolCalls(
            RunSegmentContext segment,
            BudgetReservation toolReservation,
            List<ToolIntent> intents,
            Map<Integer, Integer> executableAttempts) {
        int executedCount = countExecutedCalls(intents, executableAttempts);
        if (toolReservation != null) {
            return segment.budgetTracker.settle(toolReservation, null, Usage.ZERO, 0, executedCount);
        }
        if (executedCount > 0) {
            return segment.budgetTracker.settle(null, null, Usage.ZERO, 0, executedCount);
        }
        return segment.budgetTracker.snapshot(segment.currentActiveDuration());
    }

    /** Counts reserved intents that actually incremented their attempt count during execution. */
    private static int countExecutedCalls(
            List<ToolIntent> intents, Map<Integer, Integer> reservedAttempts) {
        int count = 0;
        for (ToolIntent intent : intents) {
            Integer priorAttempt = reservedAttempts.get(intent.callIndex());
            if (priorAttempt != null && intent.attempt() > priorAttempt) {
                count++;
            }
        }
        return count;
    }
}
