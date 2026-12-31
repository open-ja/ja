/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.memory;

import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.OutcomeResolutionRequest;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.ExecutionFence;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.BatchClosureValidator;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Executes the eleven atomic {@link RunCommit} transitions across {@link SessionTreeState},
 * {@link SessionRunState}, and {@link SessionSuspensionState}.
 *
 * <p>Preserves identical pre-mutation validation order under the owning {@link SessionState}
 * monitor lock so any validation failure rolls back cleanly without side effects.
 *
 * @author kongweiguang
 */
final class SessionCommitTransitions {
    private final SessionTreeState tree;
    private final SessionRunState runs;
    private final SessionSuspensionState suspensions;

    SessionCommitTransitions(
            SessionTreeState tree, SessionRunState runs, SessionSuspensionState suspensions) {
        this.tree = tree;
        this.runs = runs;
        this.suspensions = suspensions;
    }

    /** Advances the phase without allowing durable tool-call charges to decrease, atomically consuming commands. */
    SessionState.CommitDelta applyAdvancePhase(
            StoredRun run, RunCommit.AdvancePhase c, long nextRevision, Instant now) {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.targetPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        // Mark consumed only after transition and checkpoint checks succeed so failed commits roll back cleanly.
        List<String> consumedCommandIds = consumeCommands(run.runId(), c.consumedCommandIds(), now);
        RunAccounting accounting = accountingAtLeast(c.checkpoint().accounting(), run);
        RunCheckpoint checkpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), c.checkpoint().revision(), accounting);
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run, c.targetState(), c.targetPhase(), nextRevision, nextFence, accounting, now);
        return finishCommit(
                tree.snapshot(), run, updatedRun, checkpoint, c.events(), consumedCommandIds, now);
    }

    SessionState.CommitDelta applyCommitModelResponse(
            StoredRun run, RunCommit.CommitModelResponse c, long nextRevision, Instant now) {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        SessionSnapshot current = tree.snapshot();
        List<SessionEntry> validatedEntries = validateBatch(current, c.entries());
        SessionSnapshot updatedSnapshot = applyBatch(c.entries(), validatedEntries, current.activeRunId(), now);
        String firstEntryId = SessionRunState.resolveFirstEntryId(run.firstEntryId(), validatedEntries);
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run, c.targetState(), c.nextPhase(), nextRevision, nextFence,
                firstEntryId, run.finalEntryId(), c.accounting(),
                run.errorCode(), run.errorMessage(), run.terminalResultJson(), now, run.completedAt());
        return finishCommit(
                updatedSnapshot, run, updatedRun, c.checkpoint(), false,
                c.events(), validatedEntries, SessionTreeState.refsOf(c.entries().attachments()),
                List.of(), List.of(), null, null, List.of(), now);
    }

    SessionState.CommitDelta applyPrepareToolBatch(
            StoredRun run, RunCommit.PrepareToolBatch c, long nextRevision, Instant now) {
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        boolean openingSuspension = c.suspension() != null;
        if (openingSuspension) {
            run.state().transitionTo(RunState.SUSPENDED);
            if (!c.suspension().run().equals(run.key())) {
                throw JaException.invalidArgument("Suspension batch runKey must match commit runKey");
            }
            if (suspensions.findOpenSuspension(run.runId()).isPresent()) {
                throw JaException.suspensionConflict(
                        "Run '" + run.runId() + "' already has an open suspension batch");
            }
        } else if (c.targetState() != run.state()) {
            run.state().transitionTo(c.targetState());
        }
        SessionSnapshot current = tree.snapshot();
        List<SessionEntry> validatedEntries = validateBatch(current, c.entries());
        List<ToolIntent> sortedIntents = RunTransitionRules.validateIntentsForRun(run.key(), c.intents());
        RunTransitionRules.verifyPrepareToolBatch(run, c, sortedIntents);
        for (ToolIntent intent : sortedIntents) {
            if (runs.containsIntentBatch(run.runId(), intent.batchId())) {
                throw JaException.invalidArgument(
                        "ToolIntent batch '" + intent.batchId() + "' is already prepared for run '"
                                + run.runId() + "'");
            }
            runs.validateExecutionKeyAvailable(intent);
        }

        SessionSnapshot updatedSnapshot = applyBatch(c.entries(), validatedEntries, current.activeRunId(), now);
        Map<SessionState.RunBatchKey, List<ToolIntent>> grouped =
                SessionRunState.groupIntentsByBatch(sortedIntents);
        for (Map.Entry<SessionState.RunBatchKey, List<ToolIntent>> group : grouped.entrySet()) {
            runs.replaceBatchIntents(group.getKey(), group.getValue());
        }
        List<SuspensionBatch> updatedSuspensions = List.of();
        if (openingSuspension) {
            suspensions.putBatch(c.suspension());
            updatedSuspensions = List.of(c.suspension());
        }
        String firstEntryId = SessionRunState.resolveFirstEntryId(run.firstEntryId(), validatedEntries);
        ExecutionFence retainedFence = openingSuspension ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run, c.targetState(), c.nextPhase(), nextRevision, retainedFence,
                firstEntryId, run.finalEntryId(), c.checkpoint().accounting(),
                run.errorCode(), run.errorMessage(), run.terminalResultJson(), now, run.completedAt());
        return finishCommit(
                updatedSnapshot, run, updatedRun, c.checkpoint(), false,
                c.events(), validatedEntries, SessionTreeState.refsOf(c.entries().attachments()),
                sortedIntents, updatedSuspensions, null, null, List.of(), now);
    }

    /**
     * Records each newly started execution attempt in durable accounting before its side effect.
     *
     * <p>The monotonic intent attempt number acts as the idempotency marker so retrying the same
     * transition never charges the tool twice.
     */
    SessionState.CommitDelta applyRecordToolIntentRunning(
            StoredRun run, RunCommit.RecordToolIntentRunning c, long nextRevision, Instant now) {
        BatchIntentRef ref = requireBatchIntent(run.runId(), c.batchId(), c.callIndex());
        ToolIntent current = ref.current();
        RunTransitionRules.verifyToolStartAllowed(run, current);
        if (c.attempt() < current.attempt()) {
            throw JaException.invalidArgument(
                    "Tool intent attempt cannot move backward: " + current.attempt() + " -> " + c.attempt());
        }
        current.state().transitionTo(ToolIntentState.RUNNING);
        boolean newlyChargedAttempt = c.chargeToolBudget() && c.attempt() > current.attempt();
        RunAccounting accounting = newlyChargedAttempt
                ? run.accounting().withToolCallsAtLeast(Math.addExact(run.accounting().toolCalls(), 1))
                : run.accounting();
        ToolIntent updatedIntent = copyIntent(
                current, ToolIntentState.RUNNING, c.attempt(), c.fence().generation(),
                current.result(), now, current.projectedResult());
        replaceSingleIntent(ref, updatedIntent);
        StoredRun updatedRun = SessionRunState.copyRun(
                run, run.state(), run.phase(), nextRevision, run.fence(), accounting, now);
        RunCheckpoint updatedCheckpoint = SessionRunState.advanceCheckpointRevision(
                runs.getCheckpoint(run.runId()), nextRevision, accounting);
        return finishCommit(
                tree.snapshot(), run, updatedRun, updatedCheckpoint, false,
                c.events(), List.of(), List.of(), List.of(updatedIntent), List.of(),
                null, null, List.of(), now);
    }

    SessionState.CommitDelta applyCommitToolIntentResult(
            StoredRun run, RunCommit.CommitToolIntentResult c, long nextRevision, Instant now) {
        BatchIntentRef ref = requireBatchIntent(run.runId(), c.batchId(), c.callIndex());
        ToolIntent current = ref.current();
        RunTransitionRules.verifyToolResultCommitAllowed(run, current, c.state());
        ToolIntent updatedIntent = copyIntent(
                current, c.state(), current.attempt(), c.fence().generation(),
                c.result(), now, c.projectedResult());
        replaceSingleIntent(ref, updatedIntent);
        StoredRun updatedRun = SessionRunState.copyRun(
                run, run.state(), run.phase(), nextRevision, run.fence(), run.accounting(), now);
        RunCheckpoint updatedCheckpoint = SessionRunState.advanceCheckpointRevision(
                runs.getCheckpoint(run.runId()), nextRevision);
        return finishCommit(
                tree.snapshot(), run, updatedRun, updatedCheckpoint, false,
                c.events(), List.of(), List.of(), List.of(updatedIntent), List.of(),
                null, null, List.of(), now);
    }

    /** Commits ordered tool results without allowing durable tool-call charges to decrease. */
    SessionState.CommitDelta applyCommitToolBatch(
            StoredRun run, RunCommit.CommitToolBatch c, long nextRevision, Instant now) {
        run.phase().transitionTo(c.nextPhase());
        RunState nextState = c.targetState() != null ? c.targetState() : run.state();
        if (nextState != run.state()) {
            run.state().transitionTo(nextState);
        }
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        List<ToolIntent> sortedIntents = RunTransitionRules.validateIntentsForRun(run.key(), c.intents());
        for (ToolIntent intent : sortedIntents) {
            runs.validateExecutionKeyAvailable(intent);
        }
        String batchId = sortedIntents.isEmpty()
                ? (c.consumedSuspensionBatchId() != null
                        ? c.consumedSuspensionBatchId()
                        : (c.checkpoint().batchId() != null ? c.checkpoint().batchId() : "empty"))
                : sortedIntents.getFirst().batchId();
        for (ToolIntent intent : sortedIntents) {
            if (!batchId.equals(intent.batchId())) {
                throw JaException.invalidArgument(
                        "CommitToolBatch intents must share a single batchId: " + batchId);
            }
        }
        BatchClosureValidator.validateCompletion(batchId, sortedIntents, c.toolResultsBatch().entries());
        SessionSnapshot current = tree.snapshot();
        List<SessionEntry> validatedEntries = validateBatch(current, c.toolResultsBatch());

        List<SuspensionBatch> updatedSuspensions = List.of();
        if (c.consumedSuspensionBatchId() != null) {
            SuspensionBatch previous = requireReadySuspension(
                    run.runId(), c.consumedSuspensionBatchId(), "before consumption");
            updatedSuspensions = List.of(consumeSuspension(previous));
        }

        List<ToolIntent> mergedIntents = sortedIntents;
        if (!sortedIntents.isEmpty()) {
            List<ToolIntent> existingBatch = runs.getBatchIntentsOrEmpty(run.runId(), batchId);
            Map<Integer, ToolIntent> existingByIndex = new HashMap<>(existingBatch.size());
            for (ToolIntent existing : existingBatch) {
                existingByIndex.put(existing.callIndex(), existing);
            }
            List<ToolIntent> preserved = new ArrayList<>(sortedIntents.size());
            for (ToolIntent incoming : sortedIntents) {
                preserved.add(RunTransitionRules.preserveAuthoritativeAudit(
                        existingByIndex.get(incoming.callIndex()), incoming));
            }
            mergedIntents = List.copyOf(preserved);
        }

        SessionSnapshot updatedSnapshot = applyBatch(
                c.toolResultsBatch(), validatedEntries, current.activeRunId(), now);
        if (!mergedIntents.isEmpty()) {
            runs.replaceBatchIntents(new SessionState.RunBatchKey(run.runId(), batchId), mergedIntents);
        }
        for (SuspensionBatch consumed : updatedSuspensions) {
            suspensions.putBatch(consumed);
        }
        RunAccounting accounting = accountingAtLeast(c.accounting(), run);
        RunCheckpoint nextCheckpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), c.checkpoint().revision(), accounting);
        ExecutionFence nextFence = nextState.isBlocked() ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run, nextState, c.nextPhase(), nextRevision, nextFence,
                run.firstEntryId(), run.finalEntryId(), accounting,
                c.errorCode() != null ? c.errorCode() : run.errorCode(),
                c.errorMessage() != null ? c.errorMessage() : run.errorMessage(),
                run.terminalResultJson(), now, run.completedAt());
        return finishCommit(
                updatedSnapshot, run, updatedRun, nextCheckpoint, false,
                c.events(), validatedEntries, SessionTreeState.refsOf(c.toolResultsBatch().attachments()),
                mergedIntents, updatedSuspensions, null, null, List.of(), now);
    }

    /** Preserves existing durable tool-call charges while applying an operator resolution. */
    SessionState.CommitDelta applyResolveUnknownOutcome(
            StoredRun run, RunCommit.ResolveUnknownOutcome c, long nextRevision, Instant now) {
        OutcomeResolutionRequest resolution = c.resolution();
        if (!resolution.run().equals(run.key())) {
            throw JaException.invalidArgument("OutcomeResolutionRequest runKey must match commit runKey");
        }
        if (!c.updatedIntent().run().equals(run.key())) {
            throw JaException.invalidArgument("updatedIntent runKey must match commit runKey");
        }
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());

        String resolutionFingerprint = RunTransitionRules.resolutionFingerprint(resolution);
        BatchIntentRef ref = requireBatchIntent(run.runId(), resolution.batchId(), resolution.callIndex());
        RunTransitionRules.verifyResolveUnknownOutcome(run, ref.current(), c);
        ref.current().state().transitionTo(c.updatedIntent().state());
        runs.validateExecutionKeyAvailable(c.updatedIntent());

        List<ToolIntent> updatedList = new ArrayList<>(ref.intents());
        updatedList.set(ref.index(), c.updatedIntent());
        RunTransitionRules.verifyNoRemainingOutcomeUnknownForResume(run, updatedList, c.targetState());
        runs.replaceBatchIntents(ref.key(), updatedList);
        runs.putResolutionOperation(resolution.operationKey(), resolutionFingerprint, run.runId());

        boolean terminal = c.targetState().isTerminal();
        List<SuspensionBatch> cancelledSuspensions = terminal
                ? suspensions.cancelOpenSuspensions(run.key(), resolution.actor(), now)
                : List.of();
        // Always release the fence on manual resolution so the next worker claims a fresh fenced lease.
        RunAccounting accounting = accountingAtLeast(c.checkpoint().accounting(), run);
        RunCheckpoint resolvedCheckpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), c.checkpoint().revision(), accounting);
        StoredRun updatedRun = SessionRunState.copyRun(
                run, c.targetState(), c.nextPhase(), nextRevision, null,
                run.firstEntryId(), run.finalEntryId(), accounting,
                terminal ? JaErrorCode.RUN_OUTCOME_UNKNOWN.code() : run.errorCode(),
                terminal ? resolution.reason() : run.errorMessage(),
                run.terminalResultJson(), now, terminal ? now : run.completedAt());
        SessionSnapshot updatedSnapshot = terminal
                ? tree.releaseActiveRunIfMatches(run.runId(), now)
                : tree.snapshot();
        return finishCommit(
                updatedSnapshot, run, updatedRun, terminal ? null : resolvedCheckpoint, terminal,
                c.events(), List.of(), List.of(), List.of(c.updatedIntent()), cancelledSuspensions,
                resolution.operationKey(), resolutionFingerprint, List.of(), now);
    }

    SessionState.CommitDelta applyCommitCompaction(
            StoredRun run, RunCommit.CommitCompaction c, long nextRevision, Instant now) {
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        SessionSnapshot current = tree.snapshot();
        List<SessionEntry> validatedEntries = validateBatch(current, c.compactionEntry());
        SessionSnapshot updatedSnapshot = applyBatch(
                c.compactionEntry(), validatedEntries, current.activeRunId(), now);
        StoredRun updatedRun = SessionRunState.copyRun(
                run, run.state(), run.phase(), nextRevision, run.fence(), c.accounting(), now);
        return finishCommit(
                updatedSnapshot, run, updatedRun, c.checkpoint(), false,
                c.events(), validatedEntries, SessionTreeState.refsOf(c.compactionEntry().attachments()),
                List.of(), List.of(), null, null, List.of(), now);
    }

    /** Atomically pauses a run at a safe boundary, releasing its lease fence and consuming {@code PAUSE} IDs. */
    SessionState.CommitDelta applyPauseRun(
            StoredRun run, RunCommit.PauseRun c, long nextRevision, Instant now) {
        run.state().transitionTo(RunState.PAUSED);
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        RunAccounting accounting = accountingAtLeast(c.checkpoint().accounting(), run);
        RunCheckpoint checkpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), nextRevision, accounting);
        List<String> consumedCommandIds = consumeCommands(run.runId(), c.commandIds(), now);
        StoredRun updatedRun = SessionRunState.copyRun(
                run, RunState.PAUSED, checkpoint.phase(), nextRevision, null, accounting, now);
        return finishCommit(
                tree.snapshot(), run, updatedRun, checkpoint, c.events(), consumedCommandIds, now);
    }

    /** Atomically consumes a {@code READY} suspension batch and opens a follow-up {@code OPEN} batch. */
    SessionState.CommitDelta applyReplaceSuspension(
            StoredRun run, RunCommit.ReplaceSuspension c, long nextRevision, Instant now) {
        run.state().transitionTo(RunState.SUSPENDED);
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        if (!c.nextSuspension().run().equals(run.key())) {
            throw JaException.invalidArgument("nextSuspension runKey must match commit runKey");
        }
        if (c.nextSuspension().state() != SuspensionState.OPEN) {
            throw JaException.invalidArgument("nextSuspension must be OPEN");
        }
        SuspensionBatch previous = requireReadySuspension(
                run.runId(), c.consumedSuspensionBatchId(), "before replacement");
        for (SuspensionItem item : c.nextSuspension().items()) {
            if (item.intentId() != null && !runs.hasIntent(run.runId(), item.intentId())) {
                throw JaException.invalidArgument(
                        "Suspension item '" + item.itemId() + "' references missing intentId '"
                                + item.intentId() + "'");
            }
        }
        SuspensionBatch consumed = consumeSuspension(previous);
        suspensions.putBatch(consumed);
        suspensions.putBatch(c.nextSuspension());
        RunAccounting accounting = accountingAtLeast(c.checkpoint().accounting(), run);
        RunCheckpoint checkpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), nextRevision, accounting);
        StoredRun updatedRun = SessionRunState.copyRun(
                run, RunState.SUSPENDED, checkpoint.phase(), nextRevision, null, accounting, now);
        return finishCommit(
                tree.snapshot(), run, updatedRun, checkpoint, false,
                c.events(), List.of(), List.of(), List.of(), List.of(consumed, c.nextSuspension()),
                null, null, List.of(), now);
    }

    /** Finishes a run while preserving tool calls charged by prior durable intent transitions. */
    SessionState.CommitDelta applyFinishRun(
            StoredRun run, RunCommit.FinishRun c, long nextRevision, Instant now) {
        StoredRun requested = c.terminalRun();
        if (!requested.state().isTerminal()) {
            throw JaException.invalidArgument("FinishRun requires a terminal target run state");
        }
        // Match JDBC guard ordering so invalid terminal transitions fail before pending-command conflicts.
        run.state().transitionTo(requested.state());
        if (requested.state() == RunState.COMPLETED && runs.hasPendingSteerOrFollowUp(run.runId())) {
            throw new SessionConflictException(
                    tree.snapshot().sessionId(),
                    RunTransitionRules.PENDING_COMMANDS_CONFLICT_PREFIX + run.runId());
        }
        RunCheckpoint activeCheckpoint = runs.getCheckpoint(run.runId());
        if (activeCheckpoint != null && activeCheckpoint.batchId() != null) {
            RunTransitionRules.verifyNoUnresolvedInFlightIntents(
                    run,
                    activeCheckpoint,
                    runs.getBatchIntents(new SessionState.RunBatchKey(run.runId(), activeCheckpoint.batchId())));
        }
        SessionSnapshot current = tree.snapshot();
        List<SessionEntry> validatedEntries = validateBatch(current, c.finalBatch());
        String nextActiveRunId = run.runId().equals(current.activeRunId()) ? null : current.activeRunId();
        SessionSnapshot updatedSnapshot = applyBatch(c.finalBatch(), validatedEntries, nextActiveRunId, now);
        List<SuspensionBatch> cancelledSuspensions = suspensions.cancelOpenSuspensions(run.key(), null, now);
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : SessionRunState.resolveFirstEntryId(requested.firstEntryId(), validatedEntries);
        String finalEntryId = requested.finalEntryId() != null
                ? requested.finalEntryId()
                : (validatedEntries.isEmpty() ? run.finalEntryId() : validatedEntries.getLast().id());
        StoredRun terminalRun = new StoredRun(
                run.key(), requested.state(), ExecutionPhase.FINALIZE_RUN, nextRevision, null,
                firstEntryId, finalEntryId, run.profile(),
                accountingAtLeast(requested.accounting(), run),
                run.outputContractId() != null ? run.outputContractId() : requested.outputContractId(),
                run.outputContractFingerprint() != null
                        ? run.outputContractFingerprint() : requested.outputContractFingerprint(),
                run.parentSessionId(), run.parentRunId(), run.subrunDepth(),
                c.errorCode() != null ? c.errorCode() : requested.errorCode(),
                c.errorMessage() != null ? c.errorMessage() : requested.errorMessage(),
                c.terminalResultJson() != null ? c.terminalResultJson() : requested.terminalResultJson(),
                run.createdAt(), now,
                requested.completedAt() != null ? requested.completedAt() : now,
                RunTransitionRules.preserveCancellation(run.cancellation(), requested.cancellation()));
        return finishCommit(
                updatedSnapshot, run, terminalRun, null, true,
                c.events(), validatedEntries, SessionTreeState.refsOf(c.finalBatch().attachments()),
                List.of(), cancelledSuspensions, null, null, List.of(), now);
    }

    /** Replays one atomic {@code run-start} record from JSONL. */
    void replayRunStart(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments,
            String operationKey,
            String requestFingerprint,
            StoredRun loggedRun,
            RunCheckpoint loggedCheckpoint,
            List<JournalEvent> loggedEvents) {
        tree.registerReplayAttachments(loggedAttachments);
        tree.appendValidatedEntries(loggedEntries);
        tree.setSnapshot(loggedSnapshot);
        runs.putOperation(operationKey, requestFingerprint, loggedRun.runId());
        recordReplayRun(loggedRun, loggedEvents);
        runs.putCheckpoint(loggedRun.runId(), loggedCheckpoint);
    }

    /** Replays a {@code run-claim} or {@code run-renew} record from JSONL. */
    void replayRunLease(StoredRun loggedRun) {
        Objects.requireNonNull(loggedRun, "loggedRun");
        if (!tree.snapshot().key().equals(loggedRun.sessionKey())) {
            throw JaException.protocolError("Run lease belongs to a different session during replay");
        }
        recordReplayRun(loggedRun, List.of());
    }

    /** Replays one atomic {@code run-commit} record from JSONL. */
    void replayRunCommit(
            SessionSnapshot loggedSnapshot,
            List<SessionEntry> loggedEntries,
            List<AttachmentRef> loggedAttachments,
            StoredRun loggedRun,
            RunCheckpoint loggedCheckpoint,
            boolean clearCheckpoint,
            List<ToolIntent> loggedIntents,
            List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents,
            String resolutionOperationKey,
            String resolutionFingerprint) {
        tree.registerReplayAttachments(loggedAttachments);
        if (!loggedEntries.isEmpty()) {
            tree.appendValidatedEntries(loggedEntries);
        }
        tree.setSnapshot(loggedSnapshot);
        recordReplayRun(loggedRun, loggedEvents);
        if (clearCheckpoint) {
            runs.removeCheckpoint(loggedRun.runId());
        } else if (loggedCheckpoint != null) {
            runs.putCheckpoint(loggedRun.runId(), loggedCheckpoint);
        }
        if (!loggedIntents.isEmpty()) {
            Map<SessionState.RunBatchKey, List<ToolIntent>> grouped =
                    SessionRunState.groupIntentsByBatch(loggedIntents);
            for (Map.Entry<SessionState.RunBatchKey, List<ToolIntent>> group : grouped.entrySet()) {
                runs.mergeBatchIntents(group.getKey(), group.getValue());
            }
        }
        for (SuspensionBatch batch : loggedSuspensions) {
            suspensions.putBatch(batch);
        }
        if (resolutionOperationKey != null && resolutionFingerprint != null) {
            runs.putResolutionOperation(resolutionOperationKey, resolutionFingerprint, loggedRun.runId());
        }
    }

    /** Replays one atomic {@code run-cancel} record from JSONL. */
    void replayRunCancel(
            SessionSnapshot loggedSnapshot,
            StoredRun loggedRun,
            boolean clearCheckpoint,
            List<SuspensionBatch> loggedSuspensions,
            List<JournalEvent> loggedEvents) {
        Objects.requireNonNull(loggedSnapshot, "loggedSnapshot");
        Objects.requireNonNull(loggedRun, "loggedRun");
        SessionSnapshot snapshot = tree.snapshot();
        if (!snapshot.key().equals(loggedSnapshot.key())
                || loggedSnapshot.version() < snapshot.version()
                || !snapshot.createdAt().equals(loggedSnapshot.createdAt())) {
            throw JaException.protocolError("Invalid session snapshot transition during run-cancel replay");
        }
        if (!snapshot.key().equals(loggedRun.sessionKey())) {
            throw JaException.protocolError("Run cancel belongs to a different session during replay");
        }
        tree.setSnapshot(loggedSnapshot);
        recordReplayRun(loggedRun, loggedEvents);
        if (clearCheckpoint) {
            runs.removeCheckpoint(loggedRun.runId());
        }
        for (SuspensionBatch batch : loggedSuspensions) {
            suspensions.putBatch(batch);
        }
    }

    private void recordReplayRun(StoredRun loggedRun, List<JournalEvent> loggedEvents) {
        runs.putRun(loggedRun);
        runs.recordFenceGeneration(loggedRun);
        if (!loggedEvents.isEmpty()) {
            runs.replayJournalEvents(loggedRun.runId(), loggedEvents);
        }
    }

    private List<SessionEntry> validateBatch(SessionSnapshot current, EntryBatch batch) {
        List<SessionEntry> validated = tree.validateEntries(
                current.version(), current.tipEntryId(), batch.entries());
        tree.validateAttachments(batch.attachments(), validated);
        return validated;
    }

    private SessionSnapshot applyBatch(
            EntryBatch batch, List<SessionEntry> validatedEntries, String nextActiveRunId, Instant now) {
        tree.applyAttachments(batch.attachments());
        return tree.applyEntriesAndSlot(validatedEntries, nextActiveRunId, now);
    }

    private BatchIntentRef requireBatchIntent(String runId, String batchId, int callIndex) {
        SessionState.RunBatchKey key = new SessionState.RunBatchKey(runId, batchId);
        List<ToolIntent> intents = runs.getBatchIntents(key);
        if (intents == null) {
            throw JaException.invalidArgument("Unknown tool intent batch: " + batchId);
        }
        int index = SessionRunState.findIntentIndex(intents, callIndex);
        if (index < 0) {
            throw JaException.invalidArgument(
                    "Unknown tool intent callIndex " + callIndex + " in batch " + batchId);
        }
        return new BatchIntentRef(key, intents, index, intents.get(index));
    }

    private void replaceSingleIntent(BatchIntentRef ref, ToolIntent updated) {
        List<ToolIntent> copy = new ArrayList<>(ref.intents());
        copy.set(ref.index(), updated);
        runs.replaceBatchIntents(ref.key(), copy);
    }

    private SuspensionBatch requireReadySuspension(String runId, String batchId, String suffix) {
        SuspensionBatch batch = suspensions.findBatch(runId, batchId).orElse(null);
        if (batch == null || batch.state() != SuspensionState.READY) {
            throw JaException.suspensionConflict("Suspension batch '" + batchId + "' must be READY " + suffix);
        }
        return batch;
    }

    private List<String> consumeCommands(String runId, List<String> commandIds, Instant now) {
        return commandIds.isEmpty()
                ? List.of()
                : runs.markCommandsConsumedInternal(runId, commandIds, now).stream()
                        .map(RunCommand::commandId)
                        .toList();
    }

    private SessionState.CommitDelta finishCommit(
            SessionSnapshot updatedSnapshot, StoredRun originalRun, StoredRun updatedRun,
            RunCheckpoint checkpoint, List<JournalEventDraft> drafts,
            List<String> consumedCommandIds, Instant now) {
        return finishCommit(
                updatedSnapshot, originalRun, updatedRun, checkpoint, false, drafts,
                List.of(), List.of(), List.of(), List.of(), null, null, consumedCommandIds, now);
    }

    private SessionState.CommitDelta finishCommit(
            SessionSnapshot updatedSnapshot, StoredRun originalRun, StoredRun updatedRun,
            RunCheckpoint checkpoint, boolean clearCheckpoint, List<JournalEventDraft> drafts,
            List<SessionEntry> entries, List<AttachmentRef> attachments, List<ToolIntent> intents,
            List<SuspensionBatch> updatedSuspensions, String resolutionOperationKey,
            String resolutionFingerprint, List<String> consumedCommandIds, Instant now) {
        runs.putRun(updatedRun);
        if (clearCheckpoint) {
            runs.removeCheckpoint(originalRun.runId());
        } else if (checkpoint != null) {
            runs.putCheckpoint(updatedRun.runId(), checkpoint);
        }
        List<JournalEvent> events = runs.appendJournalDrafts(originalRun.key(), drafts, now);
        CommitResult result = new CommitResult(
                updatedSnapshot, updatedRun, checkpoint, runs.highWatermark(originalRun.runId()), events, false);
        return new SessionState.CommitDelta(
                result, entries, attachments, clearCheckpoint, intents, updatedSuspensions,
                events, resolutionOperationKey, resolutionFingerprint, consumedCommandIds);
    }

    private static SuspensionBatch consumeSuspension(SuspensionBatch previous) {
        previous.state().transitionTo(SuspensionState.CONSUMED);
        return new SuspensionBatch(
                previous.batchId(), previous.run(), Math.addExact(previous.revision(), 1L),
                SuspensionState.CONSUMED, previous.items(), previous.createdAt(), previous.readyAt());
    }

    private static RunAccounting accountingAtLeast(RunAccounting candidate, StoredRun run) {
        return candidate.withToolCallsAtLeast(run.accounting().toolCalls());
    }

    private static ToolIntent copyIntent(
            ToolIntent base, ToolIntentState state, int attempt, long generation,
            ToolResult result, Instant updatedAt, ToolResult projectedResult) {
        return new ToolIntent(
                base.run(), base.batchId(), base.callIndex(), base.toolCallId(), base.toolName(),
                base.arguments(), base.toolFingerprint(), base.replayPolicy(), base.executionKey(),
                state, attempt, generation, result, base.resolutionActor(), base.resolutionReason(),
                updatedAt, base.origin(), projectedResult);
    }

    private record BatchIntentRef(
            SessionState.RunBatchKey key, List<ToolIntent> intents, int index, ToolIntent current) {
    }
}
