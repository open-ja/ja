/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.output.OutputContract;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase 6 executor: settles final accounting, enforces structured-output completion invariants,
 * commits {@link RunCommit.FinishRun} releasing the session write slot, and manages graceful
 * shutdown exits and {@link RunState#OUTCOME_UNKNOWN} parking.
 *
 * @author kongweiguang
 */
final class FinalizeRunPhase {
    private static final Logger LOGGER = LoggerFactory.getLogger(FinalizeRunPhase.class);
    private final RunEngine.Dependencies deps;

    FinalizeRunPhase(RunEngine.Dependencies deps) {
        this.deps = deps;
    }

    /**
     * Phase 6: settles final accounting, commits {@link RunCommit.FinishRun} releasing the session
     * write slot, and defers cursor-bearing completion until reconciliation can no longer steal it.
     */
    void handle(RunSegmentContext segment) {
        RunState targetState = resolveTerminalState(segment);
        // RunState forbids direct RUNNING -> CANCELLED; only hop through CANCEL_REQUESTED when required.
        if (targetState == RunState.CANCELLED && !segment.run.state().canTransitionTo(RunState.CANCELLED)) {
            RunCommitSupport.advancePhaseOnly(
                    deps, segment, ExecutionPhase.FINALIZE_RUN, RunState.CANCEL_REQUESTED, null);
        }
        if (!segment.run.state().canTransitionTo(targetState)) {
            LOGGER.warn(
                    "Cannot transition run {} from {} to {}; falling back to FAILED",
                    segment.runKey.runId(),
                    segment.run.state(),
                    targetState);
            targetState = RunState.FAILED;
        }
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        JaException failure;
        String errorCode;
        String errorMessage;
        if (targetState == RunState.COMPLETED) {
            failure = null;
            errorCode = null;
            errorMessage = null;
        } else if (segment.terminalFailure != null) {
            failure = segment.terminalFailure;
            errorCode = failure.code();
            errorMessage = RunSupport.safeError(failure.getMessage());
        } else if (targetState == RunState.CANCELLED) {
            String reason = RunSupport.defaultReason(
                    segment.terminationReason != null ? segment.terminationReason : segment.run.errorMessage(),
                    "Run cancelled");
            failure = JaException.cancelled(reason);
            errorCode = segment.run.errorCode() != null ? segment.run.errorCode() : failure.code();
            errorMessage = segment.run.errorMessage() != null
                    ? RunSupport.safeError(segment.run.errorMessage())
                    : RunSupport.safeError(failure.getMessage());
        } else {
            String reason = RunSupport.defaultReason(
                    segment.terminationReason != null ? segment.terminationReason : segment.run.errorMessage(),
                    "Run failed");
            failure = JaException.internalError(reason, null);
            errorCode = segment.run.errorCode() != null ? segment.run.errorCode() : failure.code();
            errorMessage = segment.run.errorMessage() != null
                    ? RunSupport.safeError(segment.run.errorMessage())
                    : RunSupport.safeError(failure.getMessage());
        }
        Map<String, Object> terminalJson = targetState == RunState.COMPLETED
                ? (segment.validatedStructuredJson != null
                        ? segment.validatedStructuredJson
                        : (segment.validatedStructuredValue instanceof Map<?, ?> map
                                ? JsonMaps.copyObject(map)
                                : segment.run.terminalResultJson()))
                : null;
        ensureStructuredOutputSatisfiedForCompletion(segment, targetState, terminalJson);
        if (terminalJson == null) {
            terminalJson = RunTransitionRules.terminalizeManualCompactionMetadata(
                    segment.run.terminalResultJson(), targetState, errorMessage, false);
        }
        Instant completedAt = deps.clock().instant();
        StoredRun terminalRun = new StoredRun(
                segment.runKey,
                targetState,
                ExecutionPhase.FINALIZE_RUN,
                segment.run.revision(),
                null,
                segment.run.firstEntryId(),
                segment.checkpoint.assistantEntryId() != null
                        ? segment.checkpoint.assistantEntryId()
                        : segment.run.finalEntryId(),
                segment.checkpoint.profile(),
                accounting,
                segment.run.outputContractId(),
                segment.run.outputContractFingerprint(),
                segment.run.parentSessionId(),
                segment.run.parentRunId(),
                segment.run.subrunDepth(),
                errorCode,
                errorMessage,
                terminalJson,
                segment.run.createdAt(),
                completedAt,
                completedAt,
                RunTransitionRules.preserveCancellation(
                        segment.run.cancellation(), segment.lease.cancellationIntent()));

        AgentResult<Object> result = new AgentResult<>(
                segment.runKey,
                targetState,
                segment.lastAssistantMessage,
                targetState == RunState.COMPLETED ? segment.validatedStructuredValue : null,
                accounting.consumedUsage(),
                accounting,
                accounting.turnCount(),
                accounting.activeDuration(),
                failure,
                segment.terminationReason);

        JournalEventDraft terminalDraft = RunTransitionRules.terminalMilestoneDraft(
                targetState,
                errorCode,
                errorMessage,
                targetState == RunState.COMPLETED ? null : segment.terminationReason,
                null,
                null,
                segment.selectedOutputStrategy != null
                        ? segment.selectedOutputStrategy.name()
                        : null);
        segment.commit(new RunCommit.FinishRun(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(List.of()),
                terminalRun,
                errorCode,
                errorMessage,
                terminalJson,
                List.of(terminalDraft)));

        segment.handle.transitionState(targetState);
        Runnable completion = () -> {
            try {
                deps.executionAdmission().releaseRun(segment.runKey);
                segment.handle.complete(result);
            } finally {
                segment.handle.clearTerminalPublicationPending();
            }
        };
        if (segment.executionSegment == null) {
            completion.run();
        } else {
            segment.handle.markTerminalPublicationPending();
            segment.executionSegment.afterExit(completion);
        }
        segment.finished = true;
    }

    /**
     * Exits an active segment during graceful runtime shutdown without committing a business
     * {@code CANCELLED} terminal state. Non-safe in-flight tool intents are still parked in
     * {@link RunState#OUTCOME_UNKNOWN}; all other states remain recoverable for another instance.
     */
    void exitForRuntimeShutdown(RunSegmentContext segment) {
        if (segment.finished || segment.lease.isFenceLost()) {
            return;
        }
        if (RunSupport.hasUnresolvedNonSafeRunningOrUnknownIntent(deps, segment)) {
            LOGGER.info(
                    "Parking run {} as OUTCOME_UNKNOWN during runtime shutdown due to unresolved in-flight intent",
                    segment.runKey.runId());
            tryParkOutcomeUnknownAndExit(
                    segment,
                    JaException.cancelled(RunSupport.defaultReason(
                            segment.handle.cancellation().reason(), "Runtime shutting down")));
            return;
        }
        LOGGER.info(
                "Exiting run segment {} cleanly for runtime shutdown at state={} phase={}; "
                        + "checkpoint preserved for recovery",
                segment.runKey.runId(),
                segment.run.state(),
                segment.checkpoint.phase());
        segment.finished = true;
    }

    /** Exits cleanly for runtime shutdown or finalizes cancellation when the segment is cancelled. */
    boolean exitIfCancelled(RunSegmentContext segment) {
        if (!segment.isCancelled()) {
            return false;
        }
        if (segment.isRuntimeShutdown()) {
            exitForRuntimeShutdown(segment);
        } else {
            transitionToFinalizeCancelled(segment);
        }
        return true;
    }

    /** Marks cancellation and commits terminal state directly when permitted by {@link RunState}. */
    void transitionToFinalizeCancelled(RunSegmentContext segment) {
        String reason = RunSupport.defaultReason(
                segment.handle.cancellation().reason(), "Operation aborted");
        segment.markCancelled(reason);
        handle(segment);
    }

    /** Finalizes a run atomically after an unexpected phase error if the fence is still owned. */
    void safeFinalizeAfterError(RunSegmentContext segment) {
        if (segment.finished || segment.lease.isFenceLost()) {
            return;
        }
        try {
            handle(segment);
        } catch (SessionConflictException conflict) {
            if (segment.executionSegment != null) {
                segment.executionSegment.requestLeaseReacquireAfterExit();
            }
            LOGGER.warn(
                    "Unable to finalize run {} due to conflict: {}",
                    segment.runKey.runId(),
                    RunSupport.safeError(conflict.getMessage()));
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.RUN_OUTCOME_UNKNOWN) {
                LOGGER.warn(
                        "Cannot finish run {} while an in-flight intent is unresolved; parking as OUTCOME_UNKNOWN",
                        segment.runKey.runId());
                tryParkOutcomeUnknownAndExit(segment, error);
                return;
            }
            throw error;
        }
    }

    /**
     * Parks every non-safe {@code RUNNING} intent in {@link ToolIntentState#OUTCOME_UNKNOWN} before
     * advancing the run to {@link RunState#OUTCOME_UNKNOWN}, so manual reconciliation can always
     * act on a consistent {@code (run=OUTCOME_UNKNOWN, intent=OUTCOME_UNKNOWN)} pair.
     *
     * <p>If no intent is in {@link ToolIntentState#OUTCOME_UNKNOWN} (e.g. a pre-dispatch
     * {@code RecordToolIntentRunning} failure leaving intents {@code PREPARED}), or if transitioning
     * an intent fails (e.g. persistent storage outage), exits without advancing the run so the
     * checkpoint and intents remain recoverable once storage returns.
     */
    void tryParkOutcomeUnknownAndExit(RunSegmentContext segment, Throwable cause) {
        if (segment.finished || segment.lease.isFenceLost()) {
            return;
        }
        try {
            if (segment.run.state() == RunState.OUTCOME_UNKNOWN) {
                segment.handle.transitionState(RunState.OUTCOME_UNKNOWN);
                segment.finished = true;
                return;
            }
            boolean hasUnknownIntent = false;
            List<ToolIntent> unknownIntents = new ArrayList<>();
            String batchId = segment.checkpoint.batchId();
            if (batchId != null && !batchId.isBlank()) {
                List<ToolIntent> intents = deps.runExecutionStore().findIntents(segment.runKey, batchId);
                ToolCatalog toolCatalog = segment.ensureTurnCatalog().toolCatalog();
                Instant now = deps.clock().instant();
                for (ToolIntent intent : intents) {
                    if (intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                        hasUnknownIntent = true;
                        unknownIntents.add(intent);
                    } else if (intent.state() == ToolIntentState.RUNNING
                            && !RunSupport.isSafeToCloseInFlightIntent(
                                    deps,
                                    segment,
                                    intent,
                                    toolCatalog,
                                    segment.resolvedProfile.effectiveApprovalPolicy())) {
                        ToolIntent unknown = RunCommitSupport.persistAndEmitOutcomeUnknown(
                                segment, intent, RunSupport.safeError(cause.getMessage()), now);
                        hasUnknownIntent = true;
                        unknownIntents.add(unknown);
                    }
                }
            }
            if (!hasUnknownIntent) {
                // Persist consumed toolCalls accounting (e.g., replay-safe tool executed before
                // outcome write failed) so recovery does not reconstruct a stale zero-call budget.
                RunAccounting currentAccounting =
                        segment.budgetTracker.snapshot(segment.currentActiveDuration());
                if (currentAccounting.toolCalls() > segment.checkpoint.accounting().toolCalls()) {
                    try {
                        RunCheckpoint accountingCheckpoint = RunCommitSupport.withAccounting(
                                segment.checkpoint, currentAccounting, segment.run.revision() + 1L);
                        segment.commit(new RunCommit.AdvancePhase(
                                segment.runKey,
                                segment.run.revision(),
                                segment.session.tipEntryId(),
                                segment.lease.currentFence(),
                                segment.checkpoint.phase(),
                                segment.run.state(),
                                accountingCheckpoint,
                                List.of(), List.of()));
                    } catch (RuntimeException accountingError) {
                        LOGGER.warn(
                                "Failed to persist consumed toolCalls accounting for run {} before "
                                        + "recovery-only exit: {}",
                                segment.runKey.runId(),
                                RunSupport.safeError(accountingError.getMessage()));
                    }
                }
                LOGGER.warn(
                        "Skipping OUTCOME_UNKNOWN park for run {} because batch '{}' has no OUTCOME_UNKNOWN intent; "
                                + "leaving checkpoint intact for recovery: {}",
                        segment.runKey.runId(),
                        batchId,
                        RunSupport.safeError(cause.getMessage()));
                segment.finished = true;
                return;
            }
            RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
            RunCommitSupport.commitAndEmitRunOutcomeUnknown(
                    segment, segment.checkpoint.phase(), batchId, unknownIntents, accounting);
        } catch (RuntimeException parkError) {
            LOGGER.warn(
                    "Failed to park run {} as OUTCOME_UNKNOWN; leaving checkpoint intact for recovery: {}",
                    segment.runKey.runId(),
                    RunSupport.safeError(parkError.getMessage()));
            segment.finished = true;
        }
    }

    /**
     * Enforces the typed terminalization invariant at the single {@code COMPLETED} boundary so
     * ordinary execution, direct-return tool termination ({@code returnDirect} /
     * {@code ToolResult.terminate()}), and recovery can never persist a completed contract-bound
     * run without its required durable JSON payload.
     */
    private static void ensureStructuredOutputSatisfiedForCompletion(
            RunSegmentContext segment, RunState targetState, Map<String, Object> terminalJson) {
        if (targetState != RunState.COMPLETED) {
            return;
        }
        OutputContract<?> contract = segment.handle.outputContract();
        String requiredContractId = contract != null ? contract.id() : segment.run.outputContractId();
        if (requiredContractId == null) {
            return;
        }
        if (terminalJson == null || (contract != null && segment.validatedStructuredValue == null)) {
            throw JaException.outputValidationFailed(
                    "Structured output contract '"
                            + requiredContractId
                            + "' was not satisfied before run completion");
        }
    }

    /**
     * Resolves the terminal {@link RunState} from segment failure/cancellation flags, falling back
     * to persisted run state and {@code errorCode} on recovery so crashed failures or cancellations
     * are never misreported as {@code COMPLETED}.
     */
    private static RunState resolveTerminalState(RunSegmentContext segment) {
        if (segment.terminalState != null) {
            return segment.terminalState;
        }
        if (segment.run.isCancelRequested()
                || segment.lease.isCancelRequested()
                || (segment.isCancelled() && !segment.isRuntimeShutdown())) {
            return RunState.CANCELLED;
        }
        if (segment.terminalFailure != null || segment.run.errorCode() != null) {
            return RunState.FAILED;
        }
        return RunState.COMPLETED;
    }
}
