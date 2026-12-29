/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.execution.internal;

import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.execution.ExecutionPhase;
import io.github.kongweiguang.ja.agent.execution.RunCheckpoint;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntent;
import io.github.kongweiguang.ja.agent.execution.intent.ToolIntentState;
import io.github.kongweiguang.ja.agent.governance.RunAccounting;
import io.github.kongweiguang.ja.agent.output.StructuredOutputJson;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.session.EntryBatch;
import io.github.kongweiguang.ja.agent.session.SessionEntry;
import io.github.kongweiguang.ja.agent.store.JournalEventDraft;
import io.github.kongweiguang.ja.agent.store.command.CommitResult;
import io.github.kongweiguang.ja.agent.store.command.RunCommit;
import io.github.kongweiguang.ja.agent.subrun.SubRunToolSupport;
import io.github.kongweiguang.ja.agent.suspension.ApprovalAnswer;
import io.github.kongweiguang.ja.agent.suspension.ApprovalPolicy;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.AskUserTool;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitResult;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallAnswer;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.InputSubmission;
import io.github.kongweiguang.ja.agent.suspension.ItemState;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionState;
import io.github.kongweiguang.ja.agent.tool.AgentTool;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.agent.tool.ToolCatalog;
import io.github.kongweiguang.ja.agent.tool.ToolExecutionTarget;
import io.github.kongweiguang.ja.agent.tool.ToolOrigin;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.agent.tool.ToolUpdateSink;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Phase 3 executor: runs full-batch side-effect-free preflight, commits atomic
 * {@link RunCommit.PrepareToolBatch} records, enforces mandatory approval defense-in-depth, and
 * translates resolved suspension answers onto their linked {@link ToolIntent}s.
 *
 * @author kongweiguang
 */
final class PrepareToolsPhase {
    private final RunEngine.Dependencies deps;
    private final FinalizeRunPhase finalizeRunPhase;

    PrepareToolsPhase(RunEngine.Dependencies deps, FinalizeRunPhase finalizeRunPhase) {
        this.deps = deps;
        this.finalizeRunPhase = finalizeRunPhase;
    }

    /**
     * Phase 3: runs full-batch side-effect-free preflight. If any call requires suspension, commits
     * {@link RunCommit.PrepareToolBatch} before any side effect can run. Suspended batches clear
     * the lease and return cleanly; ordinary batches persist all intents and advance straight to
     * {@link ExecutionPhase#EXECUTE_TOOLS}.
     */
    void handle(RunSegmentContext segment) {
        AssistantMessage assistant = segment.resolveCurrentAssistantMessage();
        if (assistant == null || !assistant.hasToolCalls()) {
            RunCommitSupport.advancePhaseOnly(
                    deps, segment, ExecutionPhase.FINALIZE_TURN, segment.run.state(), null);
            return;
        }
        if (segment.isCancelled()) {
            if (segment.isRuntimeShutdown()) {
                finalizeRunPhase.exitForRuntimeShutdown(segment);
                return;
            }
            closeUnexecutedBatchAndFinalize(segment, assistant, "Operation aborted", true);
            return;
        }
        if (RunSupport.pauseIfRequested(deps, segment)) {
            return;
        }
        RunEngine.TurnCatalogSnapshot turnCatalog = segment.ensureTurnCatalog();
        if (deps.profileResolver() != null) {
            RunSupport.refreshActiveAuthorization(deps, segment);
        }
        // Preflight is side-effect free, but revoked tools must never reach approval creation.
        for (ToolCall call : assistant.toolCalls()) {
            AgentTool tool = turnCatalog.toolCatalog().find(call.name()).orElse(null);
            if (tool == null && AskUserTool.TOOL_NAME.equals(call.name())) {
                tool = AskUserTool.instance();
            }
            if (tool != null) {
                RunSupport.verifyToolAuthorization(deps, segment, tool);
            }
        }
        String batchId = "batch-" + UUID.randomUUID();
        PreparedToolBatch prepared = deps.toolBatchPreflight().prepare(
                segment.runKey,
                segment.checkpoint.profile(),
                turnCatalog.toolCatalog(),
                assistant,
                batchId,
                segment.checkpoint.turn().executableTools(),
                segment.cancelToken,
                segment.resolvedProfile.effectiveApprovalPolicy());
        if (segment.lease.isFenceLost()) {
            return;
        }
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        Instant now = deps.clock().instant();
        SuspensionBatch batch = attachExternalCallItems(
                segment,
                prepared,
                turnCatalog.toolCatalog(),
                segment.resolvedProfile.effectiveApprovalPolicy(),
                now);
        boolean suspending = batch != null;
        RunState targetState = suspending ? RunState.SUSPENDED : segment.run.state();
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                ExecutionPhase.EXECUTE_TOOLS,
                segment.checkpoint.turnIndex(),
                segment.session.tipEntryId(),
                segment.checkpoint.assistantEntryId(),
                prepared.batchId(),
                segment.checkpoint.profile(),
                segment.checkpoint.turn(),
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues());
        List<JournalEventDraft> drafts = suspending
                ? List.of(
                        RunCommitSupport.milestoneDraft(
                                "suspension.opened",
                                segment.checkpoint.assistantEntryId(),
                                JsonObject.builder()
                                        .put("batchId", batch.batchId())
                                        .put("itemCount", batch.items().size())
                                        .build()),
                        RunCommitSupport.milestoneDraft(
                                "run.suspended",
                                segment.checkpoint.assistantEntryId(),
                                JsonObject.builder()
                                        .put("batchId", batch.batchId())
                                        .put("turnIndex", segment.checkpoint.turnIndex())
                                        .build()))
                : List.of(RunCommitSupport.milestoneDraft(
                        "tool.batch_prepared",
                        segment.checkpoint.assistantEntryId(),
                        JsonObject.builder()
                                .put("batchId", prepared.batchId())
                                .put("intentCount", prepared.intents().size())
                                .build()));
        segment.commit(new RunCommit.PrepareToolBatch(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(List.of()),
                prepared.intents(),
                batch,
                targetState,
                ExecutionPhase.EXECUTE_TOOLS,
                nextCheckpoint,
                drafts));
        if (suspending) {
            segment.handle.emit(new AgentEvent.SuspensionOpened(segment.runKey, batch));
            segment.handle.emit(new AgentEvent.RunSuspended(
                    segment.runKey, batch.batchId(), segment.checkpoint.turnIndex()));
            segment.handle.transitionState(RunState.SUSPENDED);
            segment.finished = true;
        }
    }

    /**
     * Defense-in-depth gate ensuring no non-terminal intent for an approval-required tool can
     * enter {@link ToolBatchExecutor} without an explicitly approved {@link ApprovalAnswer}.
     */
    List<ToolIntent> enforceApprovalDefenseInDepth(
            RunSegmentContext segment,
            List<ToolIntent> intents,
            ToolCatalog toolCatalog,
            SuspensionBatch suspension,
            ApprovalPolicy effectiveApprovalPolicy) {
        Map<String, SuspensionItem> itemsByIntentId = new LinkedHashMap<>();
        if (suspension != null) {
            for (SuspensionItem item : suspension.items()) {
                if (item.intentId() != null) {
                    itemsByIntentId.put(item.intentId(), item);
                }
            }
        }
        Instant now = deps.clock().instant();
        List<ToolIntent> checked = new ArrayList<>(intents.size());
        for (ToolIntent intent : intents) {
            if (intent.state().isTerminal() || intent.state() == ToolIntentState.OUTCOME_UNKNOWN) {
                checked.add(intent);
                continue;
            }
            AgentTool tool = toolCatalog.find(intent.toolName()).orElse(null);
            if (tool == null) {
                // The executor applies the established missing-tool/unknown-outcome rules.
                checked.add(intent);
                continue;
            }
            if (tool.flags().executionTarget() == ToolExecutionTarget.EXTERNAL) {
                // External tools must settle via EXTERNAL_CALL suspension and never dispatch on host.
                ToolResult guardError = ToolResult.error(RunSupport.safeError(
                        "External tool '" + intent.toolName()
                                + "' cannot be executed on the host runtime"));
                ToolIntent rejected = RunCommitSupport.persistAndEmitToolClosed(
                        segment, intent, ToolIntentState.REJECTED, guardError, now);
                checked.add(rejected);
                continue;
            }
            String currentFingerprint = ToolBatchPreflight.computeToolFingerprint(
                    tool, effectiveApprovalPolicy);
            if (!effectiveApprovalPolicy.requiresApproval(tool)) {
                checked.add(intent);
                continue;
            }
            SuspensionItem item = itemsByIntentId.get(intent.intentId());
            Instant tightenedDeadline = tightenedApprovalDeadline(
                    suspension, item, intent.toolName(), effectiveApprovalPolicy);
            boolean expired = tightenedDeadline != null && !now.isBefore(tightenedDeadline);
            boolean fingerprintMatches = Objects.equals(intent.toolFingerprint(), currentFingerprint);
            boolean explicitlyApproved = item != null
                    && item.state() == ItemState.ANSWERED
                    && item.answer() instanceof ApprovalAnswer approval
                    && approval.approved()
                    && fingerprintMatches
                    && !expired;
            if (explicitlyApproved) {
                checked.add(intent);
                continue;
            }
            String reason;
            if (expired) {
                reason = "Approval for tool '" + intent.toolName()
                        + "' expired under the effective policy deadline";
            } else if (!fingerprintMatches) {
                reason = "Approval for tool '" + intent.toolName()
                        + "' is stale after the effective approval policy changed";
            } else {
                reason = "Tool '" + intent.toolName()
                        + "' requires explicit approval before execution";
            }
            if (intent.state() == ToolIntentState.RUNNING) {
                ToolIntent unknown = RunCommitSupport.persistAndEmitOutcomeUnknown(
                        segment, intent, RunSupport.safeError(reason), now);
                checked.add(unknown);
            } else {
                ToolResult rejectedResult = ToolResult.error(RunSupport.safeError(reason));
                ToolIntent rejected = RunCommitSupport.persistAndEmitToolClosed(
                        segment, intent, ToolIntentState.REJECTED, rejectedResult, now);
                checked.add(rejected);
            }
        }
        return checked;
    }

    /** Result of applying a {@code READY} suspension batch onto its linked tool intents. */
    record SuspensionResolutionOutcome(
            List<ToolIntent> intents, List<SuspensionItem> pendingExternalItems) {
    }

    /** Translates resolved {@link SuspensionItem} payloads onto their linked {@link ToolIntent}s. */
    List<ToolIntent> applySuspensionAnswers(
            RunSegmentContext segment, List<ToolIntent> intents, SuspensionBatch batch) {
        return resolveSuspensionAnswers(
                segment, intents, batch, segment.ensureTurnCatalog().toolCatalog()).intents();
    }

    /**
     * Translates resolved suspension answers onto their linked tool intents while deferring
     * approved {@link ToolExecutionTarget#EXTERNAL} calls into follow-up {@code EXTERNAL_CALL}
     * suspension items so approval always completes before external execution begins.
     */
    SuspensionResolutionOutcome resolveSuspensionAnswers(
            RunSegmentContext segment,
            List<ToolIntent> intents,
            SuspensionBatch batch,
            ToolCatalog toolCatalog) {
        Map<String, SuspensionItem> itemsByIntentId = new LinkedHashMap<>();
        for (SuspensionItem item : batch.items()) {
            if (item.intentId() != null) {
                itemsByIntentId.put(item.intentId(), item);
            }
        }
        List<ToolIntent> updated = new ArrayList<>(intents.size());
        List<SuspensionItem> pendingExternalItems = new ArrayList<>();
        ApprovalPolicy effectiveApprovalPolicy = segment.resolvedProfile.effectiveApprovalPolicy();
        String followUpBatchId = RunSupport.externalBatchId(segment.checkpoint.batchId());
        Instant now = deps.clock().instant();
        for (ToolIntent intent : intents) {
            SuspensionItem item = itemsByIntentId.get(intent.intentId());
            if (item == null || intent.state().isTerminal()) {
                updated.add(intent);
                continue;
            }
            if (item.answer() instanceof ChildWaitResult childWait) {
                JsonObject summary = SubRunToolSupport.encodeChildWaitResult(childWait);
                ToolResult waitResult = ToolResult.of(
                        List.of(TextContent.of(StructuredOutputJson.canonical(summary))),
                        summary,
                        false);
                ToolIntent succeeded = persistDirectResolution(segment, intent, waitResult, now);
                updated.add(succeeded);
                continue;
            }
            if (item.state() == ItemState.EXPIRED) {
                String expiredMessage = item.request() instanceof ExternalCallRequest
                        ? "External tool call expired before resolution"
                        : "Suspension expired before resolution";
                ToolResult expiredResult = ToolResult.error(expiredMessage);
                ToolIntent rejected = RunCommitSupport.persistAndEmitToolClosed(
                        segment, intent, ToolIntentState.REJECTED, expiredResult, now);
                updated.add(rejected);
                continue;
            }
            if (item.state() == ItemState.CANCELLED) {
                ToolResult cancelledResult = ToolResult.error("Operation aborted");
                ToolIntent cancelled = RunCommitSupport.persistAndEmitToolClosed(
                        segment, intent, ToolIntentState.CANCELLED, cancelledResult, now);
                updated.add(cancelled);
                continue;
            }
            if (item.answer() instanceof ExternalCallAnswer externalAnswer) {
                AgentTool tool = toolCatalog == null ? null : toolCatalog.find(intent.toolName()).orElse(null);
                ToolIntent settled = persistExternalCallResolution(
                        segment, intent, tool, externalAnswer.result(), now);
                updated.add(settled);
                continue;
            }
            if (item.answer() instanceof ApprovalAnswer approval) {
                if (!approval.approved() || item.state() == ItemState.DENIED) {
                    String reason = approval.reason().isBlank()
                            ? "Tool call denied by operator"
                            : "Tool call denied: " + approval.reason();
                    ToolResult denied = ToolResult.error(RunSupport.safeError(reason));
                    ToolIntent rejected = RunCommitSupport.persistAndEmitToolClosed(
                            segment, intent, ToolIntentState.REJECTED, denied, now);
                    updated.add(rejected);
                } else {
                    AgentTool tool = toolCatalog == null
                            ? null
                            : toolCatalog.find(intent.toolName()).orElse(null);
                    if (tool != null && tool.flags().executionTarget() == ToolExecutionTarget.EXTERNAL) {
                        Instant expiresAt = now.plus(
                                effectiveApprovalPolicy.timeoutFor(tool.definition().name()));
                        ExternalCallRequest extRequest = new ExternalCallRequest(
                                intent.toolCallId(),
                                intent.toolName(),
                                intent.arguments(),
                                targetHintFor(tool),
                                intent.executionKey(),
                                expiresAt);
                        int ordinal = pendingExternalItems.size();
                        pendingExternalItems.add(new SuspensionItem(
                                followUpBatchId + ":s" + ordinal,
                                ordinal,
                                intent.intentId(),
                                extRequest,
                                expiresAt,
                                ItemState.PENDING,
                                null,
                                null,
                                null,
                                null));
                    }
                    updated.add(intent);
                }
                continue;
            }
            if (item.answer() instanceof InputSubmission input
                    && AskUserTool.TOOL_NAME.equals(intent.toolName())) {
                ToolResult userResult = ToolResult.of(
                        List.of(TextContent.of(StructuredOutputJson.canonical(input.values()))),
                        input.values(),
                        false);
                ToolIntent succeeded = persistDirectResolution(segment, intent, userResult, now);
                updated.add(succeeded);
                continue;
            }
            updated.add(intent);
        }
        return new SuspensionResolutionOutcome(updated, pendingExternalItems);
    }

    /**
     * Appends {@link ExternalCallRequest} items for {@link ToolExecutionTarget#EXTERNAL} tools
     * that are not already gated by an earlier {@code APPROVAL} or {@code USER_INPUT} item.
     *
     * <p>Enforces the approval-first invariant: external tools requiring approval never open an
     * {@code EXTERNAL_CALL} suspension until their {@code APPROVAL} item settles as approved.
     */
    private static SuspensionBatch attachExternalCallItems(
            RunSegmentContext segment,
            PreparedToolBatch prepared,
            ToolCatalog toolCatalog,
            ApprovalPolicy approvalPolicy,
            Instant now) {
        List<SuspensionItem> items = new ArrayList<>();
        Set<String> coveredIntentIds = new HashSet<>();
        if (prepared.suspensionBatch().isPresent()) {
            for (SuspensionItem existing : prepared.suspensionBatch().get().items()) {
                items.add(existing);
                if (existing.intentId() != null) {
                    coveredIntentIds.add(existing.intentId());
                }
            }
        }
        for (ToolIntent intent : prepared.intents()) {
            if (intent.state() != ToolIntentState.PREPARED
                    || coveredIntentIds.contains(intent.intentId())) {
                continue;
            }
            AgentTool tool = toolCatalog.find(intent.toolName()).orElse(null);
            if (tool == null || tool.flags().executionTarget() != ToolExecutionTarget.EXTERNAL) {
                continue;
            }
            Instant expiresAt = now.plus(approvalPolicy.timeoutFor(tool.definition().name()));
            ExternalCallRequest request = new ExternalCallRequest(
                    intent.toolCallId(),
                    intent.toolName(),
                    intent.arguments(),
                    targetHintFor(tool),
                    intent.executionKey(),
                    expiresAt);
            int ordinal = items.size();
            items.add(new SuspensionItem(
                    prepared.batchId() + ":s" + ordinal,
                    ordinal,
                    intent.intentId(),
                    request,
                    expiresAt,
                    ItemState.PENDING,
                    null,
                    null,
                    null,
                    null));
        }
        if (items.isEmpty()) {
            return null;
        }
        return new SuspensionBatch(
                prepared.batchId(),
                segment.runKey,
                0L,
                SuspensionState.OPEN,
                items,
                now,
                null);
    }

    /** Computes a bounded routing hint for an external tool declaration. */
    private static String targetHintFor(AgentTool tool) {
        ToolOrigin origin = tool.origin();
        if (origin instanceof ToolOrigin.Local) {
            return "external";
        }
        return origin.canonicalKey();
    }

    /**
     * Projects an externally executed tool result through {@link RunEngine.Dependencies#outputProjector()},
     * persists {@code PREPARED -> RUNNING} charging {@code maxToolCalls}, and commits the terminal
     * intent state while preserving the raw receipt separately from the projected view.
     */
    private ToolIntent persistExternalCallResolution(
            RunSegmentContext segment,
            ToolIntent intent,
            AgentTool tool,
            ToolResult rawResult,
            Instant now) {
        ToolResult projected = rawResult;
        if (tool != null) {
            ToolCallContext callContext = new ToolCallContext(
                    segment.runKey.sessionKey(),
                    segment.runKey,
                    intent.toolCallId(),
                    intent.executionKey(),
                    intent.attempt() + 1,
                    segment.cancelToken,
                    ToolUpdateSink.noop());
            ToolResult candidate = deps.outputProjector().project(callContext, tool, rawResult);
            if (candidate != null) {
                projected = candidate;
            }
        }
        if (intent.state() == ToolIntentState.PREPARED) {
            synchronized (segment.commitLock) {
                segment.commit(new RunCommit.RecordToolIntentRunning(
                        segment.runKey,
                        segment.run.revision(),
                        segment.session.tipEntryId(),
                        segment.lease.currentFence(),
                        intent.batchId(),
                        intent.callIndex(),
                        intent.attempt() + 1,
                        List.of(),
                        true));
            }
            segment.budgetTracker.settle(null, null, Usage.ZERO, 0, 1);
            intent = RunCommitSupport.copyIntent(
                    intent, ToolIntentState.RUNNING, intent.attempt() + 1, null, now);
        }
        ToolIntentState targetState = projected.isError()
                ? ToolIntentState.FAILED
                : ToolIntentState.SUCCEEDED;
        JournalEventDraft endDraft = RunCommitSupport.milestoneDraft(
                "tool.execution_end",
                null,
                io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec
                        .encodeToolExecutionEndPayload(
                                intent.toolCallId(),
                                intent.toolName(),
                                intent.executionKey(),
                                projected));
        CommitResult committed = RunCommitSupport.commitIntentResult(
                segment, intent, targetState, rawResult, projected, List.of(endDraft));
        ToolIntent updated = RunCommitSupport.copyIntent(
                intent, targetState, intent.attempt(), rawResult, projected, now);
        segment.handle.emit(
                new AgentEvent.ToolExecutionEnd(
                        segment.runKey,
                        updated.toolCallId(),
                        updated.toolName(),
                        updated.executionKey(),
                        projected),
                RunCommitSupport.cursorForEvent(committed, "tool.execution_end"));
        return updated;
    }

    /** Closes unexecuted tool calls from an assistant message before moving to finalize. */
    private void closeUnexecutedBatchAndFinalize(
            RunSegmentContext segment, AssistantMessage assistant, String reason, boolean cancelled) {
        ToolBatchExecutor.BatchOutcome closed = deps.toolBatchExecutor().failNotExecuted(
                segment.runKey, assistant, reason);
        List<SessionEntry> entries = RunCommitSupport.buildMessageEntries(deps, segment, closed.messages());
        RunAccounting accounting = segment.budgetTracker.snapshot(segment.currentActiveDuration());
        ExecutionPhase nextPhase = cancelled ? ExecutionPhase.FINALIZE_RUN : ExecutionPhase.FINALIZE_TURN;
        RunCheckpoint nextCheckpoint = new RunCheckpoint(
                segment.runKey,
                segment.run.revision() + 1L,
                nextPhase,
                segment.checkpoint.turnIndex(),
                RunCommitSupport.lastTip(entries, segment.session.tipEntryId()),
                segment.checkpoint.assistantEntryId(),
                null,
                segment.checkpoint.profile(),
                segment.checkpoint.turn(),
                accounting,
                segment.checkpoint.output(),
                segment.checkpoint.queues());
        RunState targetState = cancelled
                ? (segment.run.state().canTransitionTo(RunState.CANCELLED)
                        ? segment.run.state()
                        : RunState.CANCEL_REQUESTED)
                : null;
        String errorCode = cancelled ? JaErrorCode.CANCELLED.code() : null;
        String errorMessage = cancelled
                ? RunSupport.safeError(RunSupport.defaultReason(reason, "Operation aborted"))
                : null;
        List<JournalEventDraft> closeDrafts =
                RunCommitSupport.buildUnexecutedToolCloseDrafts(closed.intents());
        CommitResult committed = segment.commit(new RunCommit.CommitToolBatch(
                segment.runKey,
                segment.run.revision(),
                segment.session.tipEntryId(),
                segment.lease.currentFence(),
                EntryBatch.of(entries),
                closed.intents(),
                null,
                nextPhase,
                nextCheckpoint,
                accounting,
                closeDrafts,
                targetState,
                errorCode,
                errorMessage));
        RunCommitSupport.emitUnexecutedToolClosesAfterCommit(segment, committed, closed.intents());
        if (cancelled) {
            segment.markCancelled(reason);
        }
        segment.lastToolResults = closed.messages();
    }

    /**
     * Transitions direct suspension resolutions through {@code PREPARED -> RUNNING} with
     * {@code chargeToolBudget = false}.
     *
     * <p>{@code ask_user} and {@code wait_subtasks} do not dispatch external tools, so their
     * durable transition preserves the strict {@link ToolIntentState} fence without charging the
     * run's {@code maxToolCalls} budget.
     */
    private static ToolIntent persistDirectResolution(
            RunSegmentContext segment, ToolIntent intent, ToolResult result, Instant now) {
        if (intent.state() == ToolIntentState.PREPARED) {
            synchronized (segment.commitLock) {
                segment.commit(new RunCommit.RecordToolIntentRunning(
                        segment.runKey,
                        segment.run.revision(),
                        segment.session.tipEntryId(),
                        segment.lease.currentFence(),
                        intent.batchId(),
                        intent.callIndex(),
                        intent.attempt() + 1,
                        List.of(),
                        false));
            }
            intent = RunCommitSupport.copyIntent(
                    intent, ToolIntentState.RUNNING, intent.attempt() + 1, null, now);
        }
        return RunCommitSupport.persistAndEmitToolClosed(
                segment, intent, ToolIntentState.SUCCEEDED, result, now);
    }

    /**
     * Caps an existing approval by both its original expiry and the currently effective timeout.
     * The batch creation timestamp is intentional: resuming must never restart or extend a wait.
     */
    private static Instant tightenedApprovalDeadline(
            SuspensionBatch batch,
            SuspensionItem item,
            String toolName,
            ApprovalPolicy effectiveApprovalPolicy) {
        if (batch == null || item == null || !(item.request() instanceof ApprovalRequest)) {
            return null;
        }
        Instant policyDeadline = batch.createdAt().plus(
                effectiveApprovalPolicy.timeoutFor(toolName));
        Instant originalDeadline = item.expiresAt();
        return originalDeadline == null || policyDeadline.isBefore(originalDeadline)
                ? policyDeadline
                : originalDeadline;
    }
}
