/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.aisdk;

import io.github.kongweiguang.ja.agent.delivery.LiveRunEvent;
import io.github.kongweiguang.ja.agent.delivery.WireCompletionContext;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireHistoryLookup;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.delivery.WireTranslationSession;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.store.JournalEvent;
import io.github.kongweiguang.ja.agent.store.StoredRun;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Stateful single-connection Vercel AI SDK UI Message Stream v1 {@link WireTranslationSession}.
 *
 * <p>Guarantees strict AI SDK v5+/v6 {@code useChat} wire compatibility and fast-model replay
 * fidelity:
 * <ul>
 *   <li>Uses unnamed SSE JSON frames ({@link WireFrame#data(String)}) terminated once by
 *       {@code WireFrame.rawData("[DONE]")}.</li>
 *   <li>Uses per-turn monotonically scoped IDs ({@code rsn_<turn>_<seq>}, {@code txt_<turn>_<seq>})
 *       and closes unfinished {@code tool-input-start} blocks with {@code tool-input-error} on
 *       {@link AgentEvent.DraftReset}.</li>
 *   <li>Handles {@link AgentEvent.RunPaused} ({@code data-ja-paused} + {@code finish("other")} +
 *       {@code [DONE]}) and {@link AgentEvent.RunOutcomeUnknown} ({@code error} +
 *       {@code finish("error")} + {@code [DONE]}).</li>
 *   <li>Hydrates persisted assistant messages, runs, and open suspensions via
 *       {@link WireHistoryLookup} during durable journal catch-up.</li>
 * </ul>
 *
 * @author kongweiguang
 */
final class AiSdkStreamSession implements WireTranslationSession {
    private static final String DONE_SENTINEL = "[DONE]";

    private final WireSessionContext context;
    private final WireHistoryLookup historyLookup;
    private final ProtocolStreamOptions options;
    private final JsonCodec codec;

    private boolean startEmitted;
    private boolean stepOpen;
    private boolean finishEmitted;
    private boolean doneEmitted;
    private int currentTurnIndex;
    private int reasoningSeq;
    private int textSeq;
    private String activeReasoningId;
    private String activeTextId;
    private boolean contentEmittedInTurn;
    private boolean anyContentEmitted;
    private Usage accumulatedUsage = Usage.ZERO;
    private Usage accumulatedMessageUsage = Usage.ZERO;
    private boolean turnUsageAccumulated;
    private Usage authoritativeUsage;
    private StopReason lastStopReason;

    private final Map<Integer, ToolInputState> activeToolInputsByIndex = new LinkedHashMap<>();
    private final Map<Integer, StringBuilder> deferredToolArgsByIndex = new LinkedHashMap<>();
    private final Set<String> toolInputStarted = new LinkedHashSet<>();
    private final Set<String> toolInputAvailableEmitted = new LinkedHashSet<>();
    private final Set<String> emittedSuspensionBatches = new LinkedHashSet<>();
    private final Map<String, SuspensionBatch> pendingSuspensions = new LinkedHashMap<>();

    /**
     * Creates a stateful AI SDK UI Message Stream v1 session.
     *
     * @param context delivery session handshake coordinates
     * @param options protocol streaming toggles
     * @param codec JSON serializer for stream parts
     */
    AiSdkStreamSession(
            WireSessionContext context, ProtocolStreamOptions options, JsonCodec codec) {
        this.context = Objects.requireNonNull(context, "context");
        this.historyLookup = context.historyLookup();
        this.options = Objects.requireNonNull(options, "options");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /** Emits {@code {"type":"start","messageId":"msg_<runId>"}} once on stream open. */
    @Override
    public List<WireFrame> onOpen() {
        if (doneEmitted || startEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(1);
        ensureStarted(frames);
        return frames;
    }

    /** Translates one live {@link AgentEvent} into AI SDK v1 UI stream parts. */
    @Override
    public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
        Objects.requireNonNull(liveEvent, "liveEvent");
        if (doneEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        AgentEvent event = liveEvent.event();
        switch (event) {
            case AgentEvent.RunStarted ignored -> ensureStarted(frames);
            case AgentEvent.TurnStarted e -> handleTurnStarted(e, frames);
            case AgentEvent.ModelCallStarted ignored -> {
                contentEmittedInTurn = false;
                lastStopReason = null;
                turnUsageAccumulated = false;
            }
            case AgentEvent.MessageStart e -> {
                if (e.message() instanceof AssistantMessage) {
                    contentEmittedInTurn = false;
                }
            }
            case AgentEvent.MessageDelta e -> handleMessageDelta(e, frames);
            case AgentEvent.MessageEnd e -> handleLiveMessageEnd(e, frames);
            case AgentEvent.DraftReset ignored -> handleDraftReset(frames);
            case AgentEvent.ToolExecutionEnd e -> handleToolExecutionEnd(e, frames);
            case AgentEvent.SuspensionOpened e -> {
                pendingSuspensions.put(e.batch().batchId(), e.batch());
                emitSuspensionBatch(e.batch(), frames);
            }
            case AgentEvent.RunResumed ignored -> pendingSuspensions.clear();
            case AgentEvent.RunSuspended e -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.SUSPENDED, e.batchId(), effectiveJournalCursor, historyLookup)) {
                    handleRunSuspended(e, frames);
                } else {
                    pendingSuspensions.remove(e.batchId());
                }
            }
            case AgentEvent.RunPaused e -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, effectiveJournalCursor, historyLookup)) {
                    handleRunPaused(e.actor(), e.reason(), frames);
                }
            }
            case AgentEvent.RunOutcomeUnknown e -> handleRunOutcomeUnknown(
                    "Run outcome unknown for batch " + e.batchId(), frames);
            case AgentEvent.ModelCallEnded e -> handleModelCallEnded(e);
            case AgentEvent.TurnEnd e -> handleTurnEnd(e, frames);
            case AgentEvent.RunCompleted e -> handleRunCompleted(e, frames);
            case AgentEvent.RunFailed e -> handleRunFailed(e, frames);
            default -> {
                // Other internal lifecycle events have no direct AI SDK v1 UI stream part.
            }
        }
        return frames;
    }

    /** Replays durable journal milestones, hydrating persisted messages, runs, and suspensions. */
    @Override
    public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
        Objects.requireNonNull(journalEvent, "journalEvent");
        if (doneEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        switch (journalEvent.eventType()) {
            case "run.started" -> ensureStarted(frames);
            case "turn.started", "model.call_started" -> {
                contentEmittedInTurn = false;
                lastStopReason = null;
                turnUsageAccumulated = false;
            }
            case "draft.reset" -> handleDraftReset(frames);
            case "model.call_ended" -> {
                Usage usage = ProtocolJournalSupport.parseUsageObject(
                        journalEvent.payload().getObject("usage"));
                if (usage != null) {
                    accumulatedUsage = accumulatedUsage.plus(usage);
                }
            }
            case "message.end" -> replayMessageEnd(journalEvent, frames);
            case "tool.execution_end" -> replayToolExecutionEnd(journalEvent.payload(), frames);
            case "suspension.opened" -> ProtocolJournalSupport
                    .hydrateMatchingOpenSuspension(journalEvent, historyLookup)
                    .ifPresent(batch -> {
                        pendingSuspensions.put(batch.batchId(), batch);
                        emitSuspensionBatch(batch, frames);
                    });
            case "run.resumed" -> pendingSuspensions.clear();
            case "run.suspended" -> replayRunSuspended(journalEvent, frames);
            case "run.paused" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, journalEvent.cursor(), historyLookup)) {
                    handleRunPaused(
                            journalEvent.payload().getString("actor"),
                            journalEvent.payload().getString("reason"),
                            frames);
                }
            }
            case "run.outcome_unknown" -> handleRunOutcomeUnknown(
                    ProtocolJournalSupport.reconstructOutcomeUnknown(journalEvent).getMessage(),
                    frames);
            case "run.completed" -> replayRunCompleted(frames);
            case "run.cancelled" -> {
                ensureStarted(frames);
                closeOpenPartsAndStep(frames);
                JaException failure =
                        ProtocolJournalSupport.reconstructFailure(journalEvent, historyLookup);
                emitAbort(ProtocolJournalSupport.sanitizeDiagnostic(failure.getMessage()), frames);
                emitDone(frames);
            }
            case "run.failed" -> {
                ensureStarted(frames);
                closeOpenPartsAndStep(frames);
                JaException failure =
                        ProtocolJournalSupport.reconstructFailure(journalEvent, historyLookup);
                ProtocolErrorPayload payload = ProtocolErrorPayload.from(failure);
                emitErrorAndFinish(payload.message(), frames);
                emitDone(frames);
            }
            default -> {
                // Other replayed milestones are skipped.
            }
        }
        return frames;
    }

    /** Emits a custom {@code data-ja-gap} stream part signaling cursor discontinuity. */
    @Override
    public List<WireFrame> onGap(
            RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        if (doneEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(2);
        ensureStarted(frames);
        JsonObject data = JsonObject.builder()
                .put("expectedCursor", expectedCursor)
                .put("highWatermark", highWatermark)
                .put("reason", ProtocolJournalSupport.sanitizeDiagnostic(
                        reason == null ? "gap_detected" : reason))
                .build();
        frames.add(partFrame(JsonObject.builder()
                .put("type", "data-ja-gap")
                .put("data", data)
                .build()));
        return frames;
    }

    /** Emits an SSE comment keep-alive frame. */
    @Override
    public List<WireFrame> onHeartbeat() {
        if (doneEmitted) {
            return List.of();
        }
        return List.of(WireFrame.comment("keep-alive"));
    }

    /**
     * Emits any missing closing parts, {@code finish} (or {@code abort}/{@code error}), and the
     * terminal {@code [DONE]} sentinel exactly once.
     */
    @Override
    public List<WireFrame> onComplete(WireCompletionContext completionContext) {
        Objects.requireNonNull(completionContext, "completionContext");
        if (doneEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        ensureStarted(frames);
        RunState state = completionContext.terminalOrWaitState();
        SuspensionBatch openSuspension = null;
        if (!finishEmitted
                && completionContext.completedCleanly()
                && state == RunState.SUSPENDED) {
            openSuspension = historyLookup.findOpenSuspension().orElse(null);
            if (openSuspension != null) {
                emitSuspensionBatch(openSuspension, frames);
            }
        }
        closeOpenPartsAndStep(frames);
        if (!finishEmitted) {
            if (state == RunState.OUTCOME_UNKNOWN) {
                emitErrorAndFinish("Run outcome unknown", frames);
            } else if (state == RunState.PAUSED) {
                emitPausedData(null, null, frames);
                emitFinish("other", resolveFinalUsage(), frames);
            } else if (state == RunState.CANCELLED) {
                JaException failure =
                        ProtocolJournalSupport.reconstructFailureFromRun(state, historyLookup);
                emitAbort(ProtocolJournalSupport.sanitizeDiagnostic(failure.getMessage()), frames);
            } else if (!completionContext.completedCleanly() || state == RunState.FAILED) {
                if (state == RunState.FAILED) {
                    JaException failure =
                            ProtocolJournalSupport.reconstructFailureFromRun(state, historyLookup);
                    emitErrorAndFinish(ProtocolErrorPayload.from(failure).message(), frames);
                } else {
                    emitErrorAndFinish("Stream ended unexpectedly", frames);
                }
            } else if (state == RunState.SUSPENDED) {
                String finishReason = ProtocolJournalSupport.hasToolSuspension(openSuspension)
                        ? "tool-calls"
                        : "other";
                emitFinish(finishReason, resolveFinalUsage(), frames);
            } else {
                emitFinish(
                        AiSdkProtocolAdapter.mapStopReason(lastStopReason),
                        resolveFinalUsage(),
                        frames);
            }
        }
        emitDone(frames);
        return frames;
    }

    /**
     * Closes all open reasoning/text parts first, then emits {@code error(errorText)},
     * {@code finish(error)}, and {@code [DONE]}.
     */
    @Override
    public List<WireFrame> onError(Throwable error) {
        if (doneEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        emitErrorAndFinish(payload.message(), frames);
        emitDone(frames);
        return frames;
    }

    /** Opens a new AI SDK step for the turn after closing any prior open step. */
    private void handleTurnStarted(AgentEvent.TurnStarted event, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        activeToolInputsByIndex.clear();
        deferredToolArgsByIndex.clear();
        contentEmittedInTurn = false;
        lastStopReason = null;
        turnUsageAccumulated = false;
        currentTurnIndex = event.turnIndex();
        stepOpen = true;
        frames.add(partFrame(JsonObject.builder().put("type", "start-step").build()));
    }

    /** Translates model streaming deltas into AI SDK v1 reasoning, text, and tool-input parts. */
    private void handleMessageDelta(AgentEvent.MessageDelta event, List<WireFrame> frames) {
        ensureStarted(frames);
        AssistantMessageEvent delta = event.delta();
        switch (delta) {
            case AssistantMessageEvent.ThinkingDelta td -> handleThinkingDelta(td, frames);
            case AssistantMessageEvent.ThinkingEnd ignored -> closeActiveReasoning(frames);
            case AssistantMessageEvent.TextDelta td -> handleTextDelta(td, frames);
            case AssistantMessageEvent.TextEnd ignored -> closeActiveText(frames);
            case AssistantMessageEvent.ToolCallStart tcs -> handleToolCallStart(tcs, frames);
            case AssistantMessageEvent.ToolCallDelta tcd -> handleToolCallDelta(tcd, frames);
            case AssistantMessageEvent.ToolCallEnd tce -> handleToolCallEnd(tce, frames);
            case AssistantMessageEvent.Done done -> {
                lastStopReason = done.reason();
                accumulateTurnMessageUsage(done.message().usage());
                closeActiveReasoning(frames);
                closeActiveText(frames);
            }
            case AssistantMessageEvent.Error err -> {
                lastStopReason = err.reason();
                closeActiveReasoning(frames);
                closeActiveText(frames);
            }
            default -> {
                // Start/TextStart/ThinkingStart open lazily on non-empty deltas.
            }
        }
    }

    /** Backfills full assistant blocks if live {@code MessageEnd} arrives without prior deltas. */
    private void handleLiveMessageEnd(AgentEvent.MessageEnd event, List<WireFrame> frames) {
        if (!(event.message() instanceof AssistantMessage assistant)) {
            return;
        }
        lastStopReason = assistant.stopReason();
        accumulateTurnMessageUsage(assistant.usage());
        if (contentEmittedInTurn || assistant.content().isEmpty()) {
            return;
        }
        emitAssistantMessageBlocks(assistant, frames);
    }

    /** Lazily opens a turn-scoped reasoning part and appends a {@code reasoning-delta}. */
    private void handleThinkingDelta(
            AssistantMessageEvent.ThinkingDelta delta, List<WireFrame> frames) {
        if (!options.includeReasoning() || delta.delta().isEmpty()) {
            return;
        }
        closeActiveText(frames);
        if (activeReasoningId == null) {
            activeReasoningId = "rsn_" + currentTurnIndex + "_" + (++reasoningSeq);
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "reasoning-start")
                    .put("id", activeReasoningId)
                    .build()));
        }
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "reasoning-delta")
                .put("id", activeReasoningId)
                .put("delta", delta.delta())
                .build()));
    }

    /** Lazily opens a turn-scoped text part and appends a {@code text-delta}. */
    private void handleTextDelta(AssistantMessageEvent.TextDelta delta, List<WireFrame> frames) {
        if (delta.delta().isEmpty()) {
            return;
        }
        closeActiveReasoning(frames);
        if (activeTextId == null) {
            activeTextId = "txt_" + currentTurnIndex + "_" + (++textSeq);
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "text-start")
                    .put("id", activeTextId)
                    .build()));
        }
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "text-delta")
                .put("id", activeTextId)
                .put("delta", delta.delta())
                .build()));
    }

    /** Emits {@code tool-input-start} after closing any active reasoning or text part. */
    private void handleToolCallStart(
            AssistantMessageEvent.ToolCallStart start, List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        if (start.toolCallId() == null || start.toolCallId().isBlank()
                || start.toolName() == null || start.toolName().isBlank()) {
            deferredToolArgsByIndex.computeIfAbsent(
                    start.contentIndex(), ignored -> new StringBuilder());
            return;
        }
        activeToolInputsByIndex.put(
                start.contentIndex(), new ToolInputState(start.toolCallId(), start.toolName()));
        ensureToolInputStarted(start.toolCallId(), start.toolName(), frames);
    }

    /** Emits {@code tool-input-delta} using the exact {@code inputTextDelta} field name. */
    private void handleToolCallDelta(
            AssistantMessageEvent.ToolCallDelta delta, List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        ToolInputState state = activeToolInputsByIndex.get(delta.contentIndex());
        if (state == null) {
            ToolCall resolved = resolveToolCallAt(delta.partial().content(), delta.contentIndex());
            if (resolved != null && resolved.id() != null && !resolved.id().isBlank()
                    && resolved.name() != null && !resolved.name().isBlank()) {
                state = new ToolInputState(resolved.id(), resolved.name());
                activeToolInputsByIndex.put(delta.contentIndex(), state);
                ensureToolInputStarted(state.toolCallId, state.toolName, frames);
            } else if (!delta.delta().isEmpty()) {
                deferredToolArgsByIndex.computeIfAbsent(
                        delta.contentIndex(), ignored -> new StringBuilder()).append(delta.delta());
                return;
            }
        }
        if (state != null) {
            StringBuilder deferred = deferredToolArgsByIndex.remove(delta.contentIndex());
            if (deferred != null && !deferred.isEmpty()) {
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                frames.add(partFrame(JsonObject.builder()
                        .put("type", "tool-input-delta")
                        .put("toolCallId", state.toolCallId)
                        .put("inputTextDelta", deferred.toString())
                        .build()));
            }
            if (!delta.delta().isEmpty()) {
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                frames.add(partFrame(JsonObject.builder()
                        .put("type", "tool-input-delta")
                        .put("toolCallId", state.toolCallId)
                        .put("inputTextDelta", delta.delta())
                        .build()));
            }
        }
    }

    /** Emits {@code tool-input-available} with a parsed JSON object {@code input} field. */
    private void handleToolCallEnd(
            AssistantMessageEvent.ToolCallEnd end, List<WireFrame> frames) {
        ToolCall toolCall = end.toolCall();
        StringBuilder deferred = deferredToolArgsByIndex.remove(end.contentIndex());
        closeActiveReasoning(frames);
        closeActiveText(frames);
        ensureToolInputStarted(toolCall.id(), toolCall.name(), frames);
        if (deferred != null && !deferred.isEmpty()) {
            contentEmittedInTurn = true;
            anyContentEmitted = true;
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "tool-input-delta")
                    .put("toolCallId", toolCall.id())
                    .put("inputTextDelta", deferred.toString())
                    .build()));
        }
        ensureToolInputAvailable(toolCall.id(), toolCall.name(), toolCall.arguments(), frames);
        activeToolInputsByIndex.remove(end.contentIndex());
    }

    /**
     * Closes open reasoning/text parts and terminates any in-flight {@code tool-input-start}
     * with {@code tool-input-error} so a retried draft starts cleanly with fresh sequence IDs.
     */
    private void handleDraftReset(List<WireFrame> frames) {
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        closeUnfinishedToolInputs("Draft reset; retrying model turn", frames);
        contentEmittedInTurn = false;
        lastStopReason = null;
        turnUsageAccumulated = false;
    }

    /**
     * Emits tool execution output, synthesizing {@code tool-input-start} and
     * {@code tool-input-available(input={})} first if the tool call was not streamed on this
     * connection (for example after HITL resume).
     */
    private void handleToolExecutionEnd(
            AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        backfillOrphanToolInput(event.toolCallId(), event.toolName(), frames);
        ToolResult result = event.result();
        if (result.isError()) {
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "tool-output-error")
                    .put("toolCallId", event.toolCallId())
                    .put("errorText", renderToolErrorText(result))
                    .build()));
        } else {
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "tool-output-available")
                    .put("toolCallId", event.toolCallId())
                    .put("output", renderToolOutputValue(result))
                    .build()));
        }
    }

    /**
     * Translates suspension batch items into AI SDK v6 {@code tool-approval-request} parts for
     * approvals and {@code data-ja-suspension} parts for other interactive suspension kinds,
     * deduplicating by {@code batchId} across replay/live boundaries.
     */
    private void emitSuspensionBatch(SuspensionBatch batch, List<WireFrame> frames) {
        if (batch == null || !emittedSuspensionBatches.add(batch.batchId())) {
            return;
        }
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        for (SuspensionItem item : batch.items()) {
            SuspensionRequest request = item.request();
            if (request instanceof ApprovalRequest approval) {
                frames.add(partFrame(JsonObject.builder()
                        .put("type", "tool-approval-request")
                        .put("approvalId", batch.batchId() + ":" + item.itemId())
                        .put("toolCallId", approval.toolCallId())
                        .build()));
            } else {
                frames.add(partFrame(JsonObject.builder()
                        .put("type", "data-ja-suspension")
                        .put("data", buildSuspensionData(batch, item, request))
                        .build()));
            }
        }
    }

    /** Closes open parts/step and emits terminal suspension finish + {@code [DONE]}. */
    private void handleRunSuspended(AgentEvent.RunSuspended event, List<WireFrame> frames) {
        SuspensionBatch batch = pendingSuspensions.remove(event.batchId());
        if (batch == null) {
            batch = historyLookup.findOpenSuspension().orElse(null);
        }
        emitSuspendedAndFinish(batch, frames);
    }

    /** Emits {@code data-ja-paused}, {@code finish("other")}, and {@code [DONE]} on run pause. */
    private void handleRunPaused(String actor, String reason, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        emitPausedData(actor, reason, frames);
        emitFinish("other", resolveFinalUsage(), frames);
        emitDone(frames);
    }

    /** Closes open parts/step and emits {@code error}, {@code finish("error")}, and {@code [DONE]}. */
    private void handleRunOutcomeUnknown(String message, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        String safe = (message == null || message.isBlank())
                ? "Run outcome unknown"
                : ProtocolJournalSupport.sanitizeDiagnostic(message);
        emitErrorAndFinish(safe, frames);
        emitDone(frames);
    }

    /** Accumulates model call token usage for the terminal {@code finish.messageMetadata}. */
    private void handleModelCallEnded(AgentEvent.ModelCallEnded event) {
        if (event.usage() != null) {
            accumulatedUsage = accumulatedUsage.plus(event.usage());
        }
    }

    /** Closes open reasoning/text/tool-input parts and emits {@code finish-step} for the completed turn. */
    private void handleTurnEnd(AgentEvent.TurnEnd event, List<WireFrame> frames) {
        ensureStarted(frames);
        lastStopReason = event.assistantMessage().stopReason();
        closeActiveReasoning(frames);
        closeActiveText(frames);
        closeUnfinishedToolInputs("Tool input did not complete", frames);
        closeStepIfOpen(frames);
    }

    /** Backfills final message if needed, closes open parts/step, and emits {@code finish} + {@code [DONE]}. */
    private void handleRunCompleted(AgentEvent.RunCompleted event, List<WireFrame> frames) {
        ensureStarted(frames);
        AssistantMessage finalMessage = event.result().finalMessage();
        if (!anyContentEmitted) {
            if (finalMessage != null && !finalMessage.content().isEmpty()) {
                emitAssistantMessageBlocks(finalMessage, frames);
            } else if (event.result().value() != null) {
                String fallback = String.valueOf(event.result().value());
                if (!fallback.isEmpty()) {
                    emitCompleteTextPart(fallback, frames);
                }
            }
        }
        closeOpenPartsAndStep(frames);
        StopReason stopReason = finalMessage != null
                ? finalMessage.stopReason()
                : lastStopReason;
        if (ProtocolJournalSupport.isNonZero(event.result().usage())) {
            authoritativeUsage = event.result().usage();
        }
        emitFinish(AiSdkProtocolAdapter.mapStopReason(stopReason), resolveFinalUsage(), frames);
        emitDone(frames);
    }

    /**
     * Closes open parts/step and emits {@code abort} for cancellation or
     * {@code error(errorText)} + {@code finish(error)} for non-cancel failures, followed by
     * {@code [DONE]}.
     */
    private void handleRunFailed(AgentEvent.RunFailed event, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        if (event.terminalState() == RunState.CANCELLED) {
            String rawMessage = event.error().getMessage();
            String reason = rawMessage == null || rawMessage.isBlank()
                    ? "cancelled"
                    : ProtocolJournalSupport.sanitizeDiagnostic(rawMessage);
            emitAbort(reason, frames);
        } else {
            ProtocolErrorPayload payload = ProtocolErrorPayload.from(event.error());
            emitErrorAndFinish(payload.message(), frames);
        }
        emitDone(frames);
    }

    /** Hydrates a replayed {@code message.end} milestone via {@link WireHistoryLookup}. */
    private void replayMessageEnd(JournalEvent journalEvent, List<WireFrame> frames) {
        if (contentEmittedInTurn) {
            return;
        }
        Optional<AssistantMessage> hydrated =
                ProtocolJournalSupport.hydrateAssistantMessage(journalEvent, historyLookup);
        if (hydrated.isPresent()) {
            AssistantMessage assistant = hydrated.get();
            lastStopReason = assistant.stopReason();
            accumulateTurnMessageUsage(assistant.usage());
            emitAssistantMessageBlocks(assistant, frames);
        }
    }

    /** Hydrates open suspension batch and emits terminal suspension finish + {@code [DONE]} unless resumed. */
    private void replayRunSuspended(JournalEvent journalEvent, List<WireFrame> frames) {
        JsonObject payload = journalEvent.payload();
        String batchId = payload.getString("batchId");
        if (!ProtocolJournalSupport.isActiveWaitEvent(
                RunState.SUSPENDED, batchId, journalEvent.cursor(), historyLookup)) {
            pendingSuspensions.clear();
            return;
        }
        SuspensionBatch batch = batchId != null ? pendingSuspensions.remove(batchId) : null;
        if (batch == null) {
            batch = historyLookup.findOpenSuspension().orElse(null);
        }
        emitSuspendedAndFinish(batch, frames);
    }

    /** Shared live/replay suspension finalizer emitting batch parts, closure, finish, and {@code [DONE]}. */
    private void emitSuspendedAndFinish(SuspensionBatch batch, List<WireFrame> frames) {
        ensureStarted(frames);
        if (batch != null) {
            emitSuspensionBatch(batch, frames);
        }
        closeOpenPartsAndStep(frames);
        String finishReason = ProtocolJournalSupport.hasToolSuspension(batch)
                ? "tool-calls"
                : "other";
        emitFinish(finishReason, resolveFinalUsage(), frames);
        emitDone(frames);
    }

    /** Hydrates final message and authoritative usage on replayed {@code run.completed}. */
    private void replayRunCompleted(List<WireFrame> frames) {
        ensureStarted(frames);
        Optional<StoredRun> storedRun = historyLookup.findRun();
        if (storedRun.isPresent()) {
            StoredRun run = storedRun.get();
            if (ProtocolJournalSupport.isNonZero(run.accounting().consumedUsage())) {
                authoritativeUsage = run.accounting().consumedUsage();
            }
            if (!anyContentEmitted) {
                ProtocolJournalSupport.hydrateFinalAssistantMessage(run, historyLookup)
                        .ifPresent(assistant -> {
                            lastStopReason = assistant.stopReason();
                            accumulateTurnMessageUsage(assistant.usage());
                            emitAssistantMessageBlocks(assistant, frames);
                        });
            }
        }
        closeOpenPartsAndStep(frames);
        emitFinish(AiSdkProtocolAdapter.mapStopReason(lastStopReason), resolveFinalUsage(), frames);
        emitDone(frames);
    }

    /** Emits paired AI SDK stream parts for all blocks of an authoritative {@link AssistantMessage}. */
    private void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        ensureStarted(frames);
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (options.includeReasoning()
                        && !thinking.redacted()
                        && !thinking.thinking().isEmpty()) {
                    emitCompleteReasoningPart(thinking.thinking(), frames);
                }
            } else if (block instanceof TextContent text) {
                if (!text.text().isEmpty()) {
                    emitCompleteTextPart(text.text(), frames);
                }
            } else if (block instanceof ToolCall call) {
                closeActiveReasoning(frames);
                closeActiveText(frames);
                ensureToolInputStarted(call.id(), call.name(), frames);
                ensureToolInputAvailable(call.id(), call.name(), call.arguments(), frames);
            }
        }
    }

    /** Emits a complete paired reasoning part for a hydrated thinking snapshot. */
    private void emitCompleteReasoningPart(String thinking, List<WireFrame> frames) {
        closeActiveText(frames);
        closeActiveReasoning(frames);
        activeReasoningId = "rsn_" + currentTurnIndex + "_" + (++reasoningSeq);
        frames.add(partFrame(JsonObject.builder()
                .put("type", "reasoning-start")
                .put("id", activeReasoningId)
                .build()));
        frames.add(partFrame(JsonObject.builder()
                .put("type", "reasoning-delta")
                .put("id", activeReasoningId)
                .put("delta", thinking)
                .build()));
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        closeActiveReasoning(frames);
    }

    /** Emits a complete paired text part for a hydrated text snapshot. */
    private void emitCompleteTextPart(String text, List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        activeTextId = "txt_" + currentTurnIndex + "_" + (++textSeq);
        frames.add(partFrame(JsonObject.builder()
                .put("type", "text-start")
                .put("id", activeTextId)
                .build()));
        frames.add(partFrame(JsonObject.builder()
                .put("type", "text-delta")
                .put("id", activeTextId)
                .put("delta", text)
                .build()));
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        closeActiveText(frames);
    }

    /** Replays a persisted {@code tool.execution_end} journal entry with orphan input backfill. */
    private void replayToolExecutionEnd(JsonObject payload, List<WireFrame> frames) {
        String toolCallId = payload.getString("toolCallId");
        String toolName = payload.getString("toolName");
        if (toolCallId == null || toolCallId.isBlank()) {
            return;
        }
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        backfillOrphanToolInput(
                toolCallId,
                toolName == null || toolName.isBlank() ? "tool" : toolName,
                frames);
        JsonObject resultObj = payload.getObject("result");
        boolean isError = resultObj != null && Boolean.TRUE.equals(resultObj.getBoolean("isError"));
        String text = renderReplayedToolText(resultObj);
        if (isError) {
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "tool-output-error")
                    .put("toolCallId", toolCallId)
                    .put("errorText", text.isEmpty()
                            ? "Tool execution failed"
                            : ProtocolJournalSupport.sanitizeDiagnostic(text))
                    .build()));
        } else {
            JsonValue output;
            if (!text.isEmpty()) {
                output = new JsonString(text);
            } else if (resultObj != null
                    && resultObj.get("details") != null
                    && !(resultObj.get("details") instanceof JsonNull)) {
                output = ProtocolJournalSupport.sanitizeJsonValue(resultObj.get("details"));
            } else {
                output = new JsonString("");
            }
            frames.add(partFrame(JsonObject.builder()
                    .put("type", "tool-output-available")
                    .put("toolCallId", toolCallId)
                    .put("output", output)
                    .build()));
        }
    }

    /** Emits {@code start} lazily if it has not yet been sent. */
    private void ensureStarted(List<WireFrame> frames) {
        if (startEmitted) {
            return;
        }
        startEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "start")
                .put("messageId", "msg_" + context.runKey().runId())
                .build()));
    }

    /** Emits {@code tool-input-start} at most once per {@code toolCallId}. */
    private void ensureToolInputStarted(
            String toolCallId, String toolName, List<WireFrame> frames) {
        if (!toolInputStarted.add(toolCallId)) {
            return;
        }
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "tool-input-start")
                .put("toolCallId", toolCallId)
                .put("toolName", toolName)
                .build()));
    }

    /** Emits {@code tool-input-available} with a JSON object {@code input} at most once per call id. */
    private void ensureToolInputAvailable(
            String toolCallId, String toolName, JsonObject input, List<WireFrame> frames) {
        if (!toolInputAvailableEmitted.add(toolCallId)) {
            return;
        }
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "tool-input-available")
                .put("toolCallId", toolCallId)
                .put("toolName", toolName)
                .put("input", input == null ? JsonObject.empty() : input)
                .build()));
    }

    /** Backfills missing {@code tool-input-start} and {@code tool-input-available} for orphan outputs. */
    private void backfillOrphanToolInput(
            String toolCallId, String toolName, List<WireFrame> frames) {
        if (!toolInputStarted.contains(toolCallId)) {
            ensureToolInputStarted(toolCallId, toolName, frames);
        }
        if (!toolInputAvailableEmitted.contains(toolCallId)) {
            ensureToolInputAvailable(toolCallId, toolName, JsonObject.empty(), frames);
        }
    }

    /** Closes the currently open reasoning part if any. */
    private void closeActiveReasoning(List<WireFrame> frames) {
        if (activeReasoningId == null) {
            return;
        }
        String id = activeReasoningId;
        activeReasoningId = null;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "reasoning-end")
                .put("id", id)
                .build()));
    }

    /** Closes the currently open text part if any. */
    private void closeActiveText(List<WireFrame> frames) {
        if (activeTextId == null) {
            return;
        }
        String id = activeTextId;
        activeTextId = null;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "text-end")
                .put("id", id)
                .build()));
    }

    /** Emits {@code finish-step} if a turn step is currently open. */
    private void closeStepIfOpen(List<WireFrame> frames) {
        if (!stepOpen) {
            return;
        }
        stepOpen = false;
        frames.add(partFrame(JsonObject.builder().put("type", "finish-step").build()));
    }

    /** Terminates any in-flight {@code tool-input-start} blocks with {@code tool-input-error}. */
    private void closeUnfinishedToolInputs(String errorText, List<WireFrame> frames) {
        for (ToolInputState state : activeToolInputsByIndex.values()) {
            if (!toolInputAvailableEmitted.contains(state.toolCallId)) {
                toolInputStarted.remove(state.toolCallId);
                frames.add(partFrame(JsonObject.builder()
                        .put("type", "tool-input-error")
                        .put("toolCallId", state.toolCallId)
                        .put("toolName", state.toolName)
                        .put("input", JsonObject.empty())
                        .put("errorText", errorText)
                        .build()));
            }
        }
        activeToolInputsByIndex.clear();
        deferredToolArgsByIndex.clear();
    }

    /** Closes open reasoning/text/tool-input parts and any open turn step before terminal parts. */
    private void closeOpenPartsAndStep(List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        closeUnfinishedToolInputs("Tool input did not complete", frames);
        closeStepIfOpen(frames);
    }

    /** Emits a {@code data-ja-paused} stream part carrying redacted pause metadata. */
    private void emitPausedData(String actor, String reason, List<WireFrame> frames) {
        JsonObject.Builder data = JsonObject.builder()
                .put("runId", context.runKey().runId())
                .put("reason", (reason == null || reason.isBlank())
                        ? "Run paused"
                        : ProtocolJournalSupport.sanitizeDiagnostic(reason));
        if (actor != null && !actor.isBlank()) {
            data.put("actor", actor);
        }
        frames.add(partFrame(JsonObject.builder()
                .put("type", "data-ja-paused")
                .put("data", data.build())
                .build()));
    }

    /** Emits {@code finish} with kebab-case {@code finishReason} and optional usage metadata. */
    private void emitFinish(String finishReason, Usage usage, List<WireFrame> frames) {
        finishEmitted = true;
        JsonObject.Builder builder = JsonObject.builder()
                .put("type", "finish")
                .put("finishReason", finishReason);
        if (options.includeUsage()) {
            JsonObject metadata = JsonObject.builder()
                    .put("usage", AiSdkProtocolAdapter.usageToJson(usage))
                    .build();
            builder.put("messageMetadata", metadata);
        }
        frames.add(partFrame(builder.build()));
    }

    /** Emits {@code abort} for cancelled runs. */
    private void emitAbort(String reason, List<WireFrame> frames) {
        finishEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "abort")
                .put("reason", reason == null || reason.isBlank() ? "cancelled" : reason)
                .build()));
    }

    /** Emits {@code error(errorText)} followed by {@code finish(error)}. */
    private void emitErrorAndFinish(String errorText, List<WireFrame> frames) {
        finishEmitted = true;
        frames.add(partFrame(JsonObject.builder()
                .put("type", "error")
                .put("errorText", errorText == null || errorText.isBlank() ? "Run failed" : errorText)
                .build()));
        frames.add(partFrame(JsonObject.builder()
                .put("type", "finish")
                .put("finishReason", "error")
                .build()));
    }

    /** Emits the raw {@code [DONE]} sentinel exactly once per stream. */
    private void emitDone(List<WireFrame> frames) {
        if (doneEmitted) {
            return;
        }
        doneEmitted = true;
        frames.add(WireFrame.rawData(DONE_SENTINEL));
    }

    /** Accumulates message-level turn usage once per turn without double-counting Done+MessageEnd. */
    private void accumulateTurnMessageUsage(Usage candidate) {
        if (!turnUsageAccumulated && ProtocolJournalSupport.isNonZero(candidate)) {
            accumulatedMessageUsage = accumulatedMessageUsage.plus(candidate);
            turnUsageAccumulated = true;
        }
    }

    /** Resolves final usage preferring authoritative run totals over per-call/per-turn sums. */
    private Usage resolveFinalUsage() {
        if (ProtocolJournalSupport.isNonZero(authoritativeUsage)) {
            return authoritativeUsage;
        }
        if (ProtocolJournalSupport.isNonZero(accumulatedUsage)) {
            return accumulatedUsage;
        }
        if (ProtocolJournalSupport.isNonZero(accumulatedMessageUsage)) {
            return accumulatedMessageUsage;
        }
        return Usage.ZERO;
    }

    /** Builds the payload for a {@code data-ja-suspension} non-approval suspension part. */
    private static JsonObject buildSuspensionData(
            SuspensionBatch batch, SuspensionItem item, SuspensionRequest request) {
        JsonObject.Builder data = JsonObject.builder()
                .put("id", batch.batchId() + ":" + item.itemId())
                .put("batchId", batch.batchId())
                .put("itemId", item.itemId())
                .put("revision", batch.revision())
                .put("kind", item.kind().name());
        switch (request) {
            case InputRequest input -> data.put("title", input.title())
                    .put("description", ProtocolJournalSupport.sanitizeDiagnostic(input.description()))
                    .put("schema", input.schema());
            case ExternalCallRequest external -> {
                data.put("toolCallId", external.toolCallId())
                        .put("toolName", external.toolName())
                        .put("executionKey", external.executionKey())
                        .put("arguments",
                                ProtocolJournalSupport.sanitizeJsonObject(external.arguments()));
                if (!external.targetHint().isEmpty()) {
                    data.put("targetHint", external.targetHint());
                }
            }
            case ChildWaitRequest childWait -> data.put("childCount", childWait.childRuns().size())
                    .put("requireAll", childWait.requireAll());
            default -> {
                // ApprovalRequest is handled via tool-approval-request above.
            }
        }
        return data.build();
    }

    /** Wraps an AI SDK stream part object in an unnamed SSE {@link WireFrame.Kind#DATA} frame. */
    private WireFrame partFrame(JsonObject part) {
        return WireFrame.data(codec.toJson(part));
    }

    /** Resolves a {@link ToolCall} block from a partial assistant snapshot when present. */
    private static ToolCall resolveToolCallAt(List<ContentBlock> blocks, int contentIndex) {
        if (contentIndex >= 0 && contentIndex < blocks.size()
                && blocks.get(contentIndex) instanceof ToolCall toolCall) {
            return toolCall;
        }
        return null;
    }

    /** Renders a successful {@link ToolResult} as sanitized text or structured JSON details. */
    private static JsonValue renderToolOutputValue(ToolResult result) {
        String text = result.text();
        if (!text.isEmpty()) {
            return new JsonString(SensitiveDataSanitizer.sanitize(text));
        }
        if (result.details() != null && !(result.details() instanceof JsonNull)) {
            return ProtocolJournalSupport.sanitizeJsonValue(result.details());
        }
        return new JsonString("");
    }

    /** Renders a failed {@link ToolResult} as bounded sanitized error text. */
    private static String renderToolErrorText(ToolResult result) {
        String text = result.text();
        if (!text.isEmpty()) {
            return ProtocolJournalSupport.sanitizeDiagnostic(text);
        }
        return "Tool execution failed";
    }

    /** Renders replayed journal tool result text with credential redaction. */
    private static String renderReplayedToolText(JsonObject resultObj) {
        if (resultObj == null) {
            return "";
        }
        JsonArray content = resultObj.getArray("content");
        if (content == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < content.size(); i++) {
            if (content.get(i) instanceof JsonObject block) {
                String text = block.getString("text");
                if (text != null) {
                    sb.append(text);
                }
            }
        }
        return SensitiveDataSanitizer.sanitize(sb.toString());
    }

    /** Per-content-index active tool input state correlating deltas to their toolCallId. */
    private record ToolInputState(String toolCallId, String toolName) {
    }
}
