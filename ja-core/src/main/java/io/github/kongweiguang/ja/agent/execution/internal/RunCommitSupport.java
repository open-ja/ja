/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.OutputProgress;
import io.github.kongweiguang.ja.agent.execution.PendingQueues;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.TurnSnapshot;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.store.transition.RunTransitionRules;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.tool.ReplayPolicy;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Shared durable-commit, journal-cursor, and post-commit milestone emission helpers used across
 * {@link RunEngine} phases so live observers always see committed events in exact cursor order.
 *
 * @author kongweiguang
 */
final class RunCommitSupport {
    private RunCommitSupport() {
    }

    /** Pairs pre-transition and closed intent snapshots for post-commit milestone emission. */
    record PendingToolClose(ToolIntent original, ToolIntent updated, ToolResult result) {
    }

    /** Advances checkpoint phase without modifying conversation entries. */
    static void advancePhaseOnly(
            RunEngine.Dependencies deps,
            RunSegmentContext segment,
            ExecutionPhase targetPhase,
            RunState targetState,
            String batchId) {
        RunCheckpoint nextCheckpoint =
                RunSupport.advanceCheckpoint(segment, targetPhase, batchId);
        segment.commit(new RunCommit.AdvancePhase(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                targetPhase,
                targetState,
                nextCheckpoint,
                List.of(), List.of()));
    }

    /** Persists a terminal intent outcome and its {@code tool.execution_end} draft before live emit. */
    static ToolIntent persistAndEmitToolClosed(
            RunSegmentContext segment,
            ToolIntent intent,
            ToolIntentState targetState,
            ToolResult result,
            Instant now) {
        JournalEventDraft endDraft = toolExecutionEndDraft(intent, result);
        CommitResult committed = commitIntentResult(
                segment, intent, targetState, result, result, List.of(endDraft));
        ToolIntent updated = copyIntent(intent, targetState, intent.attempt(), result, result, now);
        segment.handle.emit(
                new AgentEvent.ToolExecutionEnd(
                        segment.runKey,
                        updated.toolCallId(),
                        updated.toolName(),
                        updated.executionKey(),
                        result),
                cursorForEvent(committed, "tool.execution_end"));
        return updated;
    }

    /** Encodes a canonical {@code tool.execution_end} milestone draft for the projected result. */
    static JournalEventDraft toolExecutionEndDraft(ToolIntent intent, ToolResult projectedResult) {
        return milestoneDraft(
                "tool.execution_end",
                null,
                AgentEventWireCodec.encodeToolExecutionEndPayload(
                        intent.toolCallId(),
                        intent.toolName(),
                        intent.executionKey(),
                        projectedResult));
    }

    /** Builds the canonical {@code suspension.opened} and {@code run.suspended} draft pair. */
    static List<JournalEventDraft> suspensionDrafts(
            String assistantEntryId, SuspensionBatch batch, int turnIndex) {
        return List.of(
                milestoneDraft(
                        "suspension.opened",
                        assistantEntryId,
                        JsonMaps.builder()
                                .put("batchId", batch.batchId())
                                .put("itemCount", batch.items().size())
                                .build()),
                milestoneDraft(
                        "run.suspended",
                        assistantEntryId,
                        JsonMaps.builder()
                                .put("batchId", batch.batchId())
                                .put("turnIndex", turnIndex)
                                .build()));
    }

    /** Emits suspension milestones, transitions run state to {@code SUSPENDED}, and ends the segment. */
    static void emitAndParkSuspended(RunSegmentContext segment, SuspensionBatch batch) {
        segment.handle.emit(new AgentEvent.SuspensionOpened(segment.runKey, batch));
        segment.handle.emit(new AgentEvent.RunSuspended(
                segment.runKey, batch.batchId(), segment.checkpoint.turnIndex()));
        segment.handle.transitionState(RunState.SUSPENDED);
        segment.finished = true;
    }

    /** Creates a pending suspension item correlated to its owning frozen tool intent. */
    static SuspensionItem pendingSuspensionItem(
            String batchId,
            int ordinal,
            String intentId,
            SuspensionRequest request,
            Instant expiresAt) {
        return new SuspensionItem(
                batchId + ":s" + ordinal,
                ordinal,
                intentId,
                request,
                expiresAt,
                ItemState.PENDING,
                null,
                null,
                null,
                null);
    }

    /** Creates a {@link ToolResultMessage} matching the supplied result flags and duration. */
    static ToolResultMessage toolResultMessage(ToolIntent intent, ToolResult result, Instant now) {
        return toolResultMessage(intent, result, result.isError(), now, result.duration());
    }

    /** Creates a {@link ToolResultMessage} with explicit error flag and elapsed duration. */
    static ToolResultMessage toolResultMessage(
            ToolIntent intent, ToolResult result, boolean isError, Instant now, Duration duration) {
        return new ToolResultMessage(
                intent.toolCallId(), intent.toolName(), result.content(), isError, now, duration);
    }

    /** Persists an {@code OUTCOME_UNKNOWN} transition and canonical milestone before live emit. */
    static ToolIntent persistAndEmitOutcomeUnknown(
            RunSegmentContext segment,
            ToolIntent intent,
            String reason,
            Instant now) {
        JournalEventDraft unknownDraft = RunTransitionRules.toolOutcomeUnknownDraft(
                intent.batchId(),
                intent.callIndex(),
                intent.toolCallId(),
                intent.toolName(),
                intent.executionKey(),
                reason);
        CommitResult committed = commitIntentResult(
                segment, intent, ToolIntentState.OUTCOME_UNKNOWN, null, null, List.of(unknownDraft));
        ToolIntent unknown = copyIntent(
                intent, ToolIntentState.OUTCOME_UNKNOWN, intent.attempt(), null, null, now);
        segment.handle.emit(
                new AgentEvent.ToolOutcomeUnknown(
                        segment.runKey,
                        unknown.batchId(),
                        unknown.callIndex(),
                        unknown.toolCallId(),
                        unknown.toolName(),
                        unknown.executionKey(),
                        reason),
                cursorForEvent(committed, "tool.outcome_unknown"));
        return unknown;
    }

    /** Commits one fenced {@link RunCommit.CommitToolIntentResult} carrying optional milestone drafts. */
    static CommitResult commitIntentResult(
            RunSegmentContext segment,
            ToolIntent intent,
            ToolIntentState targetState,
            ToolResult result,
            ToolResult projectedResult,
            List<JournalEventDraft> events) {
        intent.state().transitionTo(targetState);
        segment.commitLock.lock();
        try {
            return segment.commit(new RunCommit.CommitToolIntentResult(
                    segment.runKey,
                    segment.run.revision(),
                    segment.session.tipEntryId(),
                    segment.lease.currentFence(),
                    intent.batchId(),
                    intent.callIndex(),
                    targetState,
                    result,
                    events,
                    projectedResult));
        } finally {
            segment.commitLock.unlock();
        }
    }

    /** Builds linearly chained append-only message entries starting at the committed session tip. */
    static List<SessionEntry> buildMessageEntries(
            RunEngine.Dependencies deps, RunSegmentContext segment, List<? extends Message> messages) {
        if (messages.isEmpty()) {
            return List.of();
        }
        List<SessionEntry> entries = new ArrayList<>(messages.size());
        String parentId = segment.session.tipEntryId();
        long revision = segment.session.version();
        Instant now = deps.clock().instant();
        for (Message message : messages) {
            revision++;
            String entryId = "ent-" + UUID.randomUUID();
            entries.add(SessionEntry.message(
                    entryId, segment.session.sessionId(), parentId, revision, message, now));
            parentId = entryId;
        }
        return entries;
    }

    /**
     * Builds the durable batch-level milestone draft once all tool outcomes have settled.
     *
     * <p>Individual {@code tool.execution_end} and {@code tool.outcome_unknown} events are
     * appended atomically inside each intent's {@link RunCommit.CommitToolIntentResult} so late
     * replay consumers never see duplicates or unprojected receipts.
     */
    static List<JournalEventDraft> buildToolBatchMilestones(
            RunSegmentContext segment,
            String batchId,
            List<SessionEntry> resultEntries) {
        return List.of(milestoneDraft(
                "tool.batch_committed",
                segment.checkpoint.assistantEntryId(),
                JsonMaps.builder()
                        .put("batchId", batchId)
                        .put("count", resultEntries.size())
                        .build()));
    }

    /** Extracts the committed journal cursor matching {@code eventType}, or {@code null} if absent. */
    static Long cursorForEvent(CommitResult committed, String eventType) {
        if (committed == null || committed.appendedEvents().isEmpty()) {
            return null;
        }
        for (JournalEvent event : committed.appendedEvents()) {
            if (eventType.equals(event.eventType())) {
                return event.cursor();
            }
        }
        return null;
    }

    /** Extracts the committed journal cursor for {@code tool.execution_end} matching {@code toolCallId}. */
    static Long cursorForToolExecutionEnd(CommitResult committed, String toolCallId) {
        if (committed == null || committed.appendedEvents().isEmpty()) {
            return null;
        }
        for (JournalEvent event : committed.appendedEvents()) {
            if ("tool.execution_end".equals(event.eventType())
                    && Objects.equals(toolCallId, JsonMaps.getString(event.payload(), "toolCallId"))) {
                return event.cursor();
            }
        }
        return null;
    }

    /**
     * Atomically advances the run to {@link RunState#OUTCOME_UNKNOWN} together with the canonical
     * {@code run.outcome_unknown} milestone draft, then emits {@link AgentEvent.RunOutcomeUnknown}
     * strictly after commit confirmation with the exact committed journal cursor.
     */
    static void commitAndEmitRunOutcomeUnknown(
            RunSegmentContext segment,
            ExecutionPhase phase,
            String batchId,
            List<ToolIntent> batchIntents,
            RunAccounting accounting) {
        List<ToolIntent> unknownIntents = batchIntents.stream()
                .filter(intent -> intent.state() == ToolIntentState.OUTCOME_UNKNOWN)
                .toList();
        List<String> unknownToolCallIds = unknownIntents.stream()
                .map(ToolIntent::toolCallId)
                .toList();
        String safeBatchId = (batchId == null || batchId.isBlank()) ? "unknown" : batchId;
        RunCheckpoint blockedCheckpoint =
                withAccounting(segment.checkpoint, accounting, segment.run.revision() + 1L);
        JournalEventDraft runUnknownDraft =
                RunTransitionRules.runOutcomeUnknownDraft(safeBatchId, unknownIntents);
        CommitResult committed = segment.commit(new RunCommit.AdvancePhase(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                phase,
                RunState.OUTCOME_UNKNOWN,
                blockedCheckpoint,
                List.of(runUnknownDraft), List.of()));
        segment.handle.transitionState(RunState.OUTCOME_UNKNOWN);
        segment.handle.emit(
                new AgentEvent.RunOutcomeUnknown(segment.runKey, safeBatchId, unknownToolCallIds),
                cursorForEvent(committed, RunTransitionRules.EVENT_RUN_OUTCOME_UNKNOWN));
        segment.finished = true;
    }

    /** Builds canonical {@code tool.execution_end} drafts for batch-committed intent closures. */
    static List<JournalEventDraft> buildToolCloseDrafts(List<PendingToolClose> newlyClosed) {
        if (newlyClosed.isEmpty()) {
            return List.of();
        }
        List<JournalEventDraft> drafts = new ArrayList<>(newlyClosed.size());
        for (PendingToolClose pending : newlyClosed) {
            drafts.add(toolExecutionEndDraft(pending.updated(), pending.result()));
        }
        return drafts;
    }

    /** Emits live {@code tool.execution_end} events strictly after their batch commit succeeds. */
    static void emitToolClosesAfterCommit(
            RunSegmentContext segment,
            CommitResult committed,
            List<PendingToolClose> newlyClosed) {
        for (PendingToolClose pending : newlyClosed) {
            ToolIntent updated = pending.updated();
            segment.handle.emit(
                    new AgentEvent.ToolExecutionEnd(
                            segment.runKey,
                            updated.toolCallId(),
                            updated.toolName(),
                            updated.executionKey(),
                            pending.result()),
                    cursorForToolExecutionEnd(committed, updated.toolCallId()));
        }
    }

    /** Builds canonical {@code tool.execution_end} drafts for unexecuted tool-call closures. */
    static List<JournalEventDraft> buildUnexecutedToolCloseDrafts(List<ToolIntent> intents) {
        if (intents.isEmpty()) {
            return List.of();
        }
        List<JournalEventDraft> drafts = new ArrayList<>(intents.size());
        for (ToolIntent intent : intents) {
            ToolResult result = intent.effectiveProjectedResult();
            if (result == null) {
                continue;
            }
            drafts.add(toolExecutionEndDraft(intent, result));
        }
        return drafts;
    }

    /**
     * Emits live {@code tool.execution_end} events for unexecuted tool calls strictly after their
     * enclosing commit succeeds, paired with each event's committed journal cursor.
     */
    static void emitUnexecutedToolClosesAfterCommit(
            RunSegmentContext segment, CommitResult committed, List<ToolIntent> intents) {
        for (ToolIntent intent : intents) {
            ToolResult result = intent.effectiveProjectedResult();
            if (result == null) {
                continue;
            }
            segment.handle.emit(
                    new AgentEvent.ToolExecutionEnd(
                            segment.runKey,
                            intent.toolCallId(),
                            intent.toolName(),
                            intent.executionKey(),
                            result),
                    cursorForToolExecutionEnd(committed, intent.toolCallId()));
        }
    }

    /** Creates a new {@link ToolIntent} ledger row with attempt {@code 0} and generation {@code 0L}. */
    static ToolIntent newIntent(
            RunKey runKey,
            String batchId,
            int callIndex,
            String toolCallId,
            String toolName,
            Map<String, Object> arguments,
            String fingerprint,
            ReplayPolicy replayPolicy,
            String executionKey,
            ToolIntentState state,
            ToolResult result,
            String resolutionActor,
            String resolutionReason,
            Instant updatedAt,
            ToolOrigin origin) {
        return new ToolIntent(
                runKey, batchId, callIndex, toolCallId, toolName, arguments, fingerprint,
                replayPolicy, executionKey, state, 0, 0L, result,
                resolutionActor, resolutionReason, updatedAt, origin, null);
    }

    /** Copies a {@link ToolIntent} into an updated state while preserving its execution key. */
    static ToolIntent copyIntent(
            ToolIntent source,
            ToolIntentState state,
            int attempt,
            ToolResult result,
            Instant updatedAt) {
        return copyIntent(source, state, attempt, result, source.projectedResult(), updatedAt);
    }

    /** Validates the state transition and copies {@code source} with explicit receipt and projection. */
    static ToolIntent withValidatedState(
            ToolIntent source,
            ToolIntentState targetState,
            int attempt,
            ToolResult result,
            ToolResult projectedResult,
            Instant updatedAt) {
        ToolIntentState validated = source.state().transitionTo(targetState);
        return copyIntent(source, validated, attempt, result, projectedResult, updatedAt);
    }

    /** Copies a {@link ToolIntent} updating both durable receipt and bounded projected result. */
    static ToolIntent copyIntent(
            ToolIntent source,
            ToolIntentState state,
            int attempt,
            ToolResult result,
            ToolResult projectedResult,
            Instant updatedAt) {
        return new ToolIntent(
                source.run(), source.batchId(), source.callIndex(), source.toolCallId(),
                source.toolName(), source.arguments(), source.toolFingerprint(), source.replayPolicy(),
                source.executionKey(), state, attempt, source.generation(), result,
                source.resolutionActor(), source.resolutionReason(), updatedAt,
                source.origin(), projectedResult);
    }

    /** Builds the next checkpoint advancing phase/tip/batch while preserving turn, output, and queues. */
    static RunCheckpoint nextCheckpoint(
            RunSegmentContext segment,
            ExecutionPhase phase,
            String tipEntryId,
            String batchId,
            RunAccounting accounting) {
        return nextCheckpoint(
                segment,
                phase,
                segment.checkpoint.turnIndex(),
                tipEntryId,
                segment.checkpoint.assistantEntryId(),
                batchId,
                segment.checkpoint.turn(),
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues(),
                segment.checkpoint.discoveredTools());
    }

    /** Builds the next checkpoint with explicit phase fields and {@code revision + 1}. */
    static RunCheckpoint nextCheckpoint(
            RunSegmentContext segment,
            ExecutionPhase phase,
            int turnIndex,
            String tipEntryId,
            String assistantEntryId,
            String batchId,
            TurnSnapshot turn,
            RunAccounting accounting,
            OutputProgress output,
            PendingQueues queues,
            List<String> discoveredTools) {
        return new RunCheckpoint(
                segment.runKey, segment.run.revision() + 1L, phase, turnIndex, tipEntryId,
                assistantEntryId, batchId, segment.checkpoint.profile(), turn,
                accounting, output, queues, discoveredTools);
    }

    /** Returns a copy of {@code checkpoint} reflecting the supplied accounting snapshot and revision. */
    static RunCheckpoint withAccounting(
            RunCheckpoint checkpoint, RunAccounting accounting, long nextRevision) {
        return new RunCheckpoint(
                checkpoint.key(),
                nextRevision,
                checkpoint.phase(),
                checkpoint.turnIndex(),
                checkpoint.expectedTipEntryId(),
                checkpoint.assistantEntryId(),
                checkpoint.batchId(),
                checkpoint.profile(),
                checkpoint.turn(),
                accounting,
                checkpoint.output(),
                checkpoint.queues(),
                checkpoint.discoveredTools());
    }

    /** Builds a {@link JournalEventDraft} carrying redacted milestone metadata. */
    static JournalEventDraft milestoneDraft(String eventType, String entryId, Map<String, Object> payload) {
        return new JournalEventDraft(eventType, entryId, payload);
    }

    /** Returns the final entry id of a non-empty batch or the prior tip otherwise. */
    static String lastTip(List<SessionEntry> entries, String fallbackTip) {
        return entries.isEmpty() ? fallbackTip : entries.getLast().id();
    }
}
