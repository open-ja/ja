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
import io.github.kongweiguang.ja.agent.session.SessionConflictException;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.session.SessionSnapshot;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.RunCommand;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.BatchClosureValidator;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Executes the nine atomic {@link RunCommit} transitions across {@link SessionTreeState},
 * {@link SessionRunState}, and {@link SessionSuspensionState}.
 *
 * <p>Extracted from {@link SessionState} to keep each class concise while preserving identical
 * pre-mutation validation order under the owning {@link SessionState} monitor lock.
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
        List<String> consumedCommandIds = c.consumedCommandIds().isEmpty()
                ? List.of()
                : runs.markCommandsConsumedInternal(run.runId(), c.consumedCommandIds(), now).stream()
                        .map(RunCommand::commandId)
                        .toList();
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint checkpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), c.checkpoint().revision(), accounting);
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                c.targetState(),
                c.targetPhase(),
                nextRevision,
                nextFence,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), checkpoint);
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                tree.snapshot(), updatedRun, checkpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                List.of(),
                List.of(),
                false,
                List.of(),
                List.of(),
                events,
                null,
                null,
                consumedCommandIds);
    }

    SessionState.CommitDelta applyCommitModelResponse(
            StoredRun run, RunCommit.CommitModelResponse c, long nextRevision, Instant now) {
        run.state().transitionTo(c.targetState());
        run.phase().transitionTo(c.nextPhase());
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        SessionSnapshot currentSnapshot = tree.snapshot();
        List<SessionEntry> validatedEntries = tree.validateEntries(
                currentSnapshot.version(), currentSnapshot.tipEntryId(), c.entries().entries());
        tree.validateAttachments(c.entries().attachments(), validatedEntries);
        tree.applyAttachments(c.entries().attachments());
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(
                validatedEntries, currentSnapshot.activeRunId(), now);
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (validatedEntries.isEmpty() ? null : validatedEntries.getFirst().id());
        ExecutionFence nextFence = c.targetState().isBlocked() ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                c.targetState(),
                c.nextPhase(),
                nextRevision,
                nextFence,
                firstEntryId,
                run.finalEntryId(),
                c.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), c.checkpoint());
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, updatedRun, c.checkpoint(), runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                validatedEntries,
                SessionTreeState.refsOf(c.entries().attachments()),
                false,
                List.of(),
                List.of(),
                events,
                null,
                null,
                List.of());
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
        SessionSnapshot currentSnapshot = tree.snapshot();
        List<SessionEntry> validatedEntries = tree.validateEntries(
                currentSnapshot.version(), currentSnapshot.tipEntryId(), c.entries().entries());
        tree.validateAttachments(c.entries().attachments(), validatedEntries);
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

        tree.applyAttachments(c.entries().attachments());
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(
                validatedEntries, currentSnapshot.activeRunId(), now);
        Map<SessionState.RunBatchKey, List<ToolIntent>> grouped = SessionRunState.groupIntentsByBatch(sortedIntents);
        for (Map.Entry<SessionState.RunBatchKey, List<ToolIntent>> group : grouped.entrySet()) {
            runs.replaceBatchIntents(group.getKey(), group.getValue());
        }
        List<SuspensionBatch> updatedSuspensions = List.of();
        if (openingSuspension) {
            suspensions.putBatch(c.suspension());
            updatedSuspensions = List.of(c.suspension());
        }
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (validatedEntries.isEmpty() ? null : validatedEntries.getFirst().id());
        ExecutionFence retainedFence = openingSuspension ? null : run.fence();
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                c.targetState(),
                c.nextPhase(),
                nextRevision,
                retainedFence,
                firstEntryId,
                run.finalEntryId(),
                c.checkpoint().accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), c.checkpoint());
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, updatedRun, c.checkpoint(), runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                validatedEntries,
                SessionTreeState.refsOf(c.entries().attachments()),
                false,
                sortedIntents,
                updatedSuspensions,
                events,
                null,
                null,
                List.of());
    }

    /**
     * Records each newly started execution attempt in durable accounting before its side effect.
     *
     * <p>The existing monotonic intent attempt number is the idempotency marker, so retrying the
     * same transition does not charge the tool twice.
     */
    SessionState.CommitDelta applyRecordToolIntentRunning(
            StoredRun run, RunCommit.RecordToolIntentRunning c, long nextRevision, Instant now) {
        SessionState.RunBatchKey batchKey = new SessionState.RunBatchKey(run.runId(), c.batchId());
        List<ToolIntent> batchIntents = runs.getBatchIntents(batchKey);
        if (batchIntents == null) {
            throw JaException.invalidArgument("Unknown tool intent batch: " + c.batchId());
        }
        int index = SessionRunState.findIntentIndex(batchIntents, c.callIndex());
        if (index < 0) {
            throw JaException.invalidArgument(
                    "Unknown tool intent callIndex " + c.callIndex() + " in batch " + c.batchId());
        }
        ToolIntent current = batchIntents.get(index);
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
        ToolIntent updatedIntent = new ToolIntent(
                current.run(),
                current.batchId(),
                current.callIndex(),
                current.toolCallId(),
                current.toolName(),
                current.arguments(),
                current.toolFingerprint(),
                current.replayPolicy(),
                current.executionKey(),
                ToolIntentState.RUNNING,
                c.attempt(),
                c.fence().generation(),
                current.result(),
                current.resolutionActor(),
                current.resolutionReason(),
                now,
                current.origin(),
                current.projectedResult());
        List<ToolIntent> updatedList = new ArrayList<>(batchIntents);
        updatedList.set(index, updatedIntent);
        runs.replaceBatchIntents(batchKey, updatedList);
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                run.state(),
                run.phase(),
                nextRevision,
                run.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        RunCheckpoint updatedCheckpoint = SessionRunState.advanceCheckpointRevision(
                runs.getCheckpoint(run.runId()), nextRevision, accounting);
        if (updatedCheckpoint != null) {
            runs.putCheckpoint(updatedRun.runId(), updatedCheckpoint);
        }
        CommitResult result = new CommitResult(
                tree.snapshot(), updatedRun, updatedCheckpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                List.of(),
                List.of(),
                false,
                List.of(updatedIntent),
                List.of(),
                events,
                null,
                null,
                List.of());
    }

    SessionState.CommitDelta applyCommitToolIntentResult(
            StoredRun run, RunCommit.CommitToolIntentResult c, long nextRevision, Instant now) {
        SessionState.RunBatchKey batchKey = new SessionState.RunBatchKey(run.runId(), c.batchId());
        List<ToolIntent> batchIntents = runs.getBatchIntents(batchKey);
        if (batchIntents == null) {
            throw JaException.invalidArgument("Unknown tool intent batch: " + c.batchId());
        }
        int index = SessionRunState.findIntentIndex(batchIntents, c.callIndex());
        if (index < 0) {
            throw JaException.invalidArgument(
                    "Unknown tool intent callIndex " + c.callIndex() + " in batch " + c.batchId());
        }
        ToolIntent current = batchIntents.get(index);
        RunTransitionRules.verifyToolResultCommitAllowed(run, current, c.state());
        ToolIntent updatedIntent = new ToolIntent(
                current.run(),
                current.batchId(),
                current.callIndex(),
                current.toolCallId(),
                current.toolName(),
                current.arguments(),
                current.toolFingerprint(),
                current.replayPolicy(),
                current.executionKey(),
                c.state(),
                current.attempt(),
                c.fence().generation(),
                c.result(),
                current.resolutionActor(),
                current.resolutionReason(),
                now,
                current.origin(),
                c.projectedResult());
        List<ToolIntent> updatedList = new ArrayList<>(batchIntents);
        updatedList.set(index, updatedIntent);
        runs.replaceBatchIntents(batchKey, updatedList);
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                run.state(),
                run.phase(),
                nextRevision,
                run.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                run.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        RunCheckpoint updatedCheckpoint = SessionRunState.advanceCheckpointRevision(
                runs.getCheckpoint(run.runId()), nextRevision);
        if (updatedCheckpoint != null) {
            runs.putCheckpoint(updatedRun.runId(), updatedCheckpoint);
        }
        CommitResult result = new CommitResult(
                tree.snapshot(), updatedRun, updatedCheckpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                List.of(),
                List.of(),
                false,
                List.of(updatedIntent),
                List.of(),
                events,
                null,
                null,
                List.of());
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
        BatchClosureValidator.validateCompletion(
                batchId, sortedIntents, c.toolResultsBatch().entries());
        SessionSnapshot currentSnapshot = tree.snapshot();
        List<SessionEntry> validatedEntries = tree.validateEntries(
                currentSnapshot.version(), currentSnapshot.tipEntryId(), c.toolResultsBatch().entries());
        tree.validateAttachments(c.toolResultsBatch().attachments(), validatedEntries);

        List<SuspensionBatch> updatedSuspensions = new ArrayList<>();
        if (c.consumedSuspensionBatchId() != null) {
            SuspensionBatch suspension = suspensions.findBatch(run.runId(), c.consumedSuspensionBatchId())
                    .orElse(null);
            if (suspension == null || suspension.state() != SuspensionState.READY) {
                throw JaException.suspensionConflict(
                        "Suspension batch '" + c.consumedSuspensionBatchId()
                                + "' must be READY before consumption");
            }
            suspension.state().transitionTo(SuspensionState.CONSUMED);
            SuspensionBatch consumed = new SuspensionBatch(
                    suspension.batchId(),
                    suspension.run(),
                    Math.addExact(suspension.revision(), 1L),
                    SuspensionState.CONSUMED,
                    suspension.items(),
                    suspension.createdAt(),
                    suspension.readyAt());
            updatedSuspensions.add(consumed);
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

        tree.applyAttachments(c.toolResultsBatch().attachments());
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(
                validatedEntries, currentSnapshot.activeRunId(), now);
        if (!mergedIntents.isEmpty()) {
            runs.replaceBatchIntents(new SessionState.RunBatchKey(run.runId(), batchId), mergedIntents);
        }
        for (SuspensionBatch consumed : updatedSuspensions) {
            suspensions.putBatch(consumed);
        }
        RunAccounting accounting = c.accounting().withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint nextCheckpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), c.checkpoint().revision(), accounting);
        ExecutionFence nextFence = nextState.isBlocked() ? null : run.fence();
        String nextErrorCode = c.errorCode() != null ? c.errorCode() : run.errorCode();
        String nextErrorMessage = c.errorMessage() != null ? c.errorMessage() : run.errorMessage();
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                nextState,
                c.nextPhase(),
                nextRevision,
                nextFence,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                nextErrorCode,
                nextErrorMessage,
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), nextCheckpoint);
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, updatedRun, nextCheckpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                validatedEntries,
                SessionTreeState.refsOf(c.toolResultsBatch().attachments()),
                false,
                mergedIntents,
                updatedSuspensions,
                events,
                null,
                null,
                List.of());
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
        SessionState.RunBatchKey batchKey = new SessionState.RunBatchKey(run.runId(), resolution.batchId());
        List<ToolIntent> batchIntents = runs.getBatchIntents(batchKey);
        if (batchIntents == null) {
            throw JaException.invalidArgument("Unknown tool intent batch: " + resolution.batchId());
        }
        int index = SessionRunState.findIntentIndex(batchIntents, resolution.callIndex());
        if (index < 0) {
            throw JaException.invalidArgument(
                    "Unknown tool intent callIndex " + resolution.callIndex()
                            + " in batch " + resolution.batchId());
        }
        ToolIntent current = batchIntents.get(index);
        RunTransitionRules.verifyResolveUnknownOutcome(run, current, c);
        current.state().transitionTo(c.updatedIntent().state());
        runs.validateExecutionKeyAvailable(c.updatedIntent());

        List<ToolIntent> updatedList = new ArrayList<>(batchIntents);
        updatedList.set(index, c.updatedIntent());
        RunTransitionRules.verifyNoRemainingOutcomeUnknownForResume(run, updatedList, c.targetState());
        runs.replaceBatchIntents(batchKey, updatedList);
        runs.putResolutionOperation(resolution.operationKey(), resolutionFingerprint, run.runId());

        boolean terminal = c.targetState().isTerminal();
        List<SuspensionBatch> cancelledSuspensions = List.of();
        if (terminal) {
            cancelledSuspensions = suspensions.cancelOpenSuspensions(run.key(), resolution.actor(), now);
        }
        // Always release the fence on manual resolution so the next worker must claim a fresh
        // monotonically fenced lease instead of inheriting an operator placeholder or stale lease.
        ExecutionFence nextFence = null;
        String errorCode = terminal ? JaErrorCode.RUN_OUTCOME_UNKNOWN.code() : run.errorCode();
        String errorMessage = terminal ? resolution.reason() : run.errorMessage();
        Instant completedAt = terminal ? now : run.completedAt();
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint resolvedCheckpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), c.checkpoint().revision(), accounting);
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                c.targetState(),
                c.nextPhase(),
                nextRevision,
                nextFence,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                errorCode,
                errorMessage,
                run.terminalResultJson(),
                now,
                completedAt);
        runs.putRun(updatedRun);

        SessionSnapshot updatedSnapshot = tree.snapshot();
        RunCheckpoint nextCheckpoint = resolvedCheckpoint;
        boolean clearCheckpoint = false;
        if (terminal) {
            runs.removeCheckpoint(run.runId());
            nextCheckpoint = null;
            clearCheckpoint = true;
            updatedSnapshot = tree.releaseActiveRunIfMatches(run.runId(), now);
        } else {
            runs.putCheckpoint(updatedRun.runId(), resolvedCheckpoint);
        }
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, updatedRun, nextCheckpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                List.of(),
                List.of(),
                clearCheckpoint,
                List.of(c.updatedIntent()),
                cancelledSuspensions,
                events,
                resolution.operationKey(),
                resolutionFingerprint,
                List.of());
    }

    SessionState.CommitDelta applyCommitCompaction(
            StoredRun run, RunCommit.CommitCompaction c, long nextRevision, Instant now) {
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        SessionSnapshot currentSnapshot = tree.snapshot();
        List<SessionEntry> validatedEntries = tree.validateEntries(
                currentSnapshot.version(), currentSnapshot.tipEntryId(), c.compactionEntry().entries());
        tree.validateAttachments(c.compactionEntry().attachments(), validatedEntries);
        tree.applyAttachments(c.compactionEntry().attachments());
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(
                validatedEntries, currentSnapshot.activeRunId(), now);
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                run.state(),
                run.phase(),
                nextRevision,
                run.fence(),
                run.firstEntryId(),
                run.finalEntryId(),
                c.accounting(),
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), c.checkpoint());
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, updatedRun, c.checkpoint(), runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                validatedEntries,
                SessionTreeState.refsOf(c.compactionEntry().attachments()),
                false,
                List.of(),
                List.of(),
                events,
                null,
                null,
                List.of());
    }

    /**
     * Atomically pauses a run at a safe boundary, releasing its lease fence and consuming the
     * triggering {@code PAUSE} command identifiers.
     */
    SessionState.CommitDelta applyPauseRun(
            StoredRun run, RunCommit.PauseRun c, long nextRevision, Instant now) {
        run.state().transitionTo(RunState.PAUSED);
        RunTransitionRules.verifyCheckpointRun(c.checkpoint(), run.key());
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint checkpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), nextRevision, accounting);
        List<String> consumedCommandIds = c.commandIds().isEmpty()
                ? List.of()
                : runs.markCommandsConsumedInternal(run.runId(), c.commandIds(), now).stream()
                        .map(RunCommand::commandId)
                        .toList();
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                RunState.PAUSED,
                checkpoint.phase(),
                nextRevision,
                null,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), checkpoint);
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                tree.snapshot(), updatedRun, checkpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                List.of(),
                List.of(),
                false,
                List.of(),
                List.of(),
                events,
                null,
                null,
                consumedCommandIds);
    }

    /**
     * Atomically consumes a {@code READY} suspension batch and opens a follow-up {@code OPEN}
     * suspension batch (for example after approval of an {@code EXTERNAL} tool call).
     */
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
        SuspensionBatch previous = suspensions.findBatch(run.runId(), c.consumedSuspensionBatchId())
                .orElse(null);
        if (previous == null || previous.state() != SuspensionState.READY) {
            throw JaException.suspensionConflict(
                    "Suspension batch '" + c.consumedSuspensionBatchId()
                            + "' must be READY before replacement");
        }
        for (SuspensionItem item : c.nextSuspension().items()) {
            if (item.intentId() != null && !runs.hasIntent(run.runId(), item.intentId())) {
                throw JaException.invalidArgument(
                        "Suspension item '" + item.itemId() + "' references missing intentId '"
                                + item.intentId() + "'");
            }
        }
        previous.state().transitionTo(SuspensionState.CONSUMED);
        SuspensionBatch consumed = new SuspensionBatch(
                previous.batchId(),
                previous.run(),
                Math.addExact(previous.revision(), 1L),
                SuspensionState.CONSUMED,
                previous.items(),
                previous.createdAt(),
                previous.readyAt());
        suspensions.putBatch(consumed);
        suspensions.putBatch(c.nextSuspension());
        RunAccounting accounting = c.checkpoint().accounting()
                .withToolCallsAtLeast(run.accounting().toolCalls());
        RunCheckpoint checkpoint = SessionRunState.advanceCheckpointRevision(
                c.checkpoint(), nextRevision, accounting);
        StoredRun updatedRun = SessionRunState.copyRun(
                run,
                RunState.SUSPENDED,
                checkpoint.phase(),
                nextRevision,
                null,
                run.firstEntryId(),
                run.finalEntryId(),
                accounting,
                run.errorCode(),
                run.errorMessage(),
                run.terminalResultJson(),
                now,
                run.completedAt());
        runs.putRun(updatedRun);
        runs.putCheckpoint(updatedRun.runId(), checkpoint);
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                tree.snapshot(), updatedRun, checkpoint, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                List.of(),
                List.of(),
                false,
                List.of(),
                List.of(consumed, c.nextSuspension()),
                events,
                null,
                null,
                List.of());
    }

    /** Finishes a run while preserving tool calls charged by prior durable intent transitions. */
    SessionState.CommitDelta applyFinishRun(
            StoredRun run, RunCommit.FinishRun c, long nextRevision, Instant now) {
        StoredRun requested = c.terminalRun();
        if (!requested.state().isTerminal()) {
            throw JaException.invalidArgument("FinishRun requires a terminal target run state");
        }
        if (requested.state() == RunState.COMPLETED && runs.hasPendingSteerOrFollowUp(run.runId())) {
            throw new SessionConflictException(
                    tree.snapshot().sessionId(),
                    RunTransitionRules.PENDING_COMMANDS_CONFLICT_PREFIX + run.runId());
        }
        run.state().transitionTo(requested.state());
        RunCheckpoint activeCheckpoint = runs.getCheckpoint(run.runId());
        if (activeCheckpoint != null && activeCheckpoint.batchId() != null) {
            RunTransitionRules.verifyNoUnresolvedInFlightIntents(
                    run,
                    activeCheckpoint,
                    runs.getBatchIntents(new SessionState.RunBatchKey(run.runId(), activeCheckpoint.batchId())));
        }
        SessionSnapshot currentSnapshot = tree.snapshot();
        List<SessionEntry> validatedEntries = tree.validateEntries(
                currentSnapshot.version(), currentSnapshot.tipEntryId(), c.finalBatch().entries());
        tree.validateAttachments(c.finalBatch().attachments(), validatedEntries);
        tree.applyAttachments(c.finalBatch().attachments());

        List<SuspensionBatch> cancelledSuspensions = suspensions.cancelOpenSuspensions(run.key(), null, now);

        String nextActiveRunId = run.runId().equals(currentSnapshot.activeRunId())
                ? null
                : currentSnapshot.activeRunId();
        SessionSnapshot updatedSnapshot = tree.applyEntriesAndSlot(validatedEntries, nextActiveRunId, now);
        String firstEntryId = run.firstEntryId() != null
                ? run.firstEntryId()
                : (requested.firstEntryId() != null
                        ? requested.firstEntryId()
                        : (validatedEntries.isEmpty() ? null : validatedEntries.getFirst().id()));
        String finalEntryId = requested.finalEntryId() != null
                ? requested.finalEntryId()
                : (validatedEntries.isEmpty() ? run.finalEntryId() : validatedEntries.getLast().id());
        String errorCode = c.errorCode() != null ? c.errorCode() : requested.errorCode();
        String errorMessage = c.errorMessage() != null ? c.errorMessage() : requested.errorMessage();
        JsonObject terminalResultJson = c.terminalResultJson() != null
                ? c.terminalResultJson()
                : requested.terminalResultJson();
        Instant completedAt = requested.completedAt() != null ? requested.completedAt() : now;
        RunAccounting accounting = requested.accounting().withToolCallsAtLeast(run.accounting().toolCalls());

        StoredRun terminalRun = new StoredRun(
                run.key(),
                requested.state(),
                ExecutionPhase.FINALIZE_RUN,
                nextRevision,
                null,
                firstEntryId,
                finalEntryId,
                requested.profile(),
                accounting,
                requested.outputContractId(),
                requested.outputContractFingerprint(),
                requested.parentSessionId(),
                requested.parentRunId(),
                requested.subrunDepth(),
                errorCode,
                errorMessage,
                terminalResultJson,
                run.createdAt(),
                now,
                completedAt,
                RunTransitionRules.preserveCancellation(run.cancellation(), requested.cancellation()));
        runs.putRun(terminalRun);
        runs.removeCheckpoint(run.runId());
        List<JournalEvent> events = runs.appendJournalDrafts(run.key(), c.events(), now);
        CommitResult result = new CommitResult(
                updatedSnapshot, terminalRun, null, runs.highWatermark(run.runId()), events, false);
        return new SessionState.CommitDelta(
                result,
                validatedEntries,
                SessionTreeState.refsOf(c.finalBatch().attachments()),
                true,
                List.of(),
                cancelledSuspensions,
                events,
                null,
                null,
                List.of());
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
        runs.putRun(loggedRun);
        runs.recordFenceGeneration(loggedRun);
        runs.putCheckpoint(loggedRun.runId(), loggedCheckpoint);
        runs.replayJournalEvents(loggedRun.runId(), loggedEvents);
    }

    /** Replays a {@code run-claim} or {@code run-renew} record from JSONL. */
    void replayRunLease(StoredRun loggedRun) {
        Objects.requireNonNull(loggedRun, "loggedRun");
        if (!tree.snapshot().key().equals(loggedRun.sessionKey())) {
            throw JaException.protocolError("Run lease belongs to a different session during replay");
        }
        runs.putRun(loggedRun);
        runs.recordFenceGeneration(loggedRun);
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
        runs.putRun(loggedRun);
        runs.recordFenceGeneration(loggedRun);
        if (clearCheckpoint) {
            runs.removeCheckpoint(loggedRun.runId());
        } else if (loggedCheckpoint != null) {
            runs.putCheckpoint(loggedRun.runId(), loggedCheckpoint);
        }
        if (!loggedIntents.isEmpty()) {
            Map<SessionState.RunBatchKey, List<ToolIntent>> grouped = new LinkedHashMap<>();
            for (ToolIntent intent : loggedIntents) {
                SessionState.RunBatchKey key = new SessionState.RunBatchKey(intent.run().runId(), intent.batchId());
                grouped.computeIfAbsent(key, ignored -> new ArrayList<>()).add(intent);
            }
            for (Map.Entry<SessionState.RunBatchKey, List<ToolIntent>> group : grouped.entrySet()) {
                runs.mergeBatchIntents(group.getKey(), group.getValue());
            }
        }
        for (SuspensionBatch batch : loggedSuspensions) {
            suspensions.putBatch(batch);
        }
        runs.replayJournalEvents(loggedRun.runId(), loggedEvents);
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
        runs.putRun(loggedRun);
        runs.recordFenceGeneration(loggedRun);
        if (clearCheckpoint) {
            runs.removeCheckpoint(loggedRun.runId());
        }
        for (SuspensionBatch batch : loggedSuspensions) {
            suspensions.putBatch(batch);
        }
        runs.replayJournalEvents(loggedRun.runId(), loggedEvents);
    }
}
