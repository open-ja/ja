/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.agui;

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
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Stateful single-connection AG-UI 1.0 {@link WireTranslationSession}.
 *
 * <p>Enforces AG-UI 1.0 block-pairing, terminal-exclusivity, and fast-model replay invariants:
 * <ul>
 *   <li>Every reasoning block opens and closes with the 5-event envelope ({@code REASONING_START} ->
 *       {@code REASONING_MESSAGE_START} -> {@code REASONING_MESSAGE_CONTENT}* ->
 *       {@code REASONING_MESSAGE_END} -> {@code REASONING_END}).</li>
 *   <li>Every text message opens with {@code TEXT_MESSAGE_START} and closes with
 *       {@code TEXT_MESSAGE_END} before tool calls, step end, reset, or terminal events.</li>
 *   <li>{@code TOOL_CALL_START} includes {@code parentMessageId} only when an assistant text
 *       message actually preceded it in the current turn; it never fabricates unstarted IDs.</li>
 *   <li>{@link AgentEvent.RunPaused} emits an interrupt {@code RUN_FINISHED}, while
 *       {@link AgentEvent.RunOutcomeUnknown} closes open blocks/steps and emits {@code RUN_ERROR}
 *       with code {@code "OUTCOME_UNKNOWN"}.</li>
 *   <li>Fast-model journal replay hydrates persisted messages, runs, and open suspensions via
 *       {@link WireHistoryLookup}.</li>
 * </ul>
 *
 * @author kongweiguang
 */
final class AgUiStreamSession implements WireTranslationSession {
    private final WireSessionContext context;
    private final WireHistoryLookup historyLookup;
    private final ProtocolStreamOptions options;
    private final JsonCodec codec;
    private final Clock clock;

    private boolean runStartedEmitted;
    private boolean terminalEmitted;
    private int currentTurnIndex;
    private String activeStepName;
    private int draftEpoch;
    private int messageSeq;
    private String activeReasoningMessageId;
    private String activeTextMessageId;
    private String lastParentMessageId;
    private boolean contentEmittedInTurn;
    private boolean anyContentEmitted;

    private final Map<Integer, String> contentIndexToToolCallId = new LinkedHashMap<>();
    private final Map<Integer, StringBuilder> deferredToolArgsByIndex = new LinkedHashMap<>();
    private final Set<String> openToolCallIds = new LinkedHashSet<>();
    private final Set<String> closedToolCallIds = new LinkedHashSet<>();
    private final Set<String> knownToolCallIds = new LinkedHashSet<>();
    private final Set<String> toolCallArgsEmitted = new LinkedHashSet<>();
    private final Map<String, SuspensionBatch> pendingSuspensions = new LinkedHashMap<>();

    /**
     * Creates a stateful AG-UI stream session using the UTC system clock.
     *
     * @param context delivery session handshake coordinates
     * @param options protocol streaming toggles
     * @param codec JSON serializer for AG-UI event frames
     */
    AgUiStreamSession(
            WireSessionContext context, ProtocolStreamOptions options, JsonCodec codec) {
        this(context, options, codec, Clock.systemUTC());
    }

    /** Creates an AG-UI stream session with an explicit clock for deterministic testing. */
    AgUiStreamSession(
            WireSessionContext context,
            ProtocolStreamOptions options,
            JsonCodec codec,
            Clock clock) {
        this.context = Objects.requireNonNull(context, "context");
        this.historyLookup = context.historyLookup();
        this.options = Objects.requireNonNull(options, "options");
        this.codec = Objects.requireNonNull(codec, "codec");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Registers a tool call that was already announced in an earlier connection before suspension
     * so resumed execution emits {@code TOOL_CALL_RESULT} cleanly without duplicating
     * {@code TOOL_CALL_START} or {@code TOOL_CALL_END}.
     *
     * @param toolCallId provider tool-call identifier to adopt
     */
    void adoptToolCall(String toolCallId) {
        if (toolCallId == null || toolCallId.isBlank()) {
            return;
        }
        knownToolCallIds.add(toolCallId);
        closedToolCallIds.add(toolCallId);
        openToolCallIds.remove(toolCallId);
    }

    /** Emits {@code RUN_STARTED} once at stream open. */
    @Override
    public List<WireFrame> onOpen() {
        if (terminalEmitted || runStartedEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(1);
        ensureRunStarted(frames);
        return frames;
    }

    /** Translates one live {@link AgentEvent} into zero, one, or more AG-UI data frames. */
    @Override
    public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
        Objects.requireNonNull(liveEvent, "liveEvent");
        if (terminalEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        AgentEvent event = liveEvent.event();
        switch (event) {
            case AgentEvent.RunStarted ignored -> ensureRunStarted(frames);
            case AgentEvent.TurnStarted e -> handleTurnStarted(e, frames);
            case AgentEvent.ModelCallStarted ignored -> contentEmittedInTurn = false;
            case AgentEvent.MessageStart e -> {
                if (e.message() instanceof AssistantMessage) {
                    contentEmittedInTurn = false;
                }
            }
            case AgentEvent.MessageDelta e -> handleMessageDelta(e, frames);
            case AgentEvent.MessageEnd e -> handleLiveMessageEnd(e, frames);
            case AgentEvent.DraftReset ignored -> handleDraftReset(frames);
            case AgentEvent.ToolExecutionStart e -> handleToolExecutionStart(e);
            case AgentEvent.ToolExecutionEnd e -> handleToolExecutionEnd(e, frames);
            case AgentEvent.TurnEnd ignored -> handleTurnEnd(frames);
            case AgentEvent.SuspensionOpened e -> pendingSuspensions.put(e.batch().batchId(), e.batch());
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
                    handleRunPaused(e.reason(), frames);
                }
            }
            case AgentEvent.RunOutcomeUnknown e -> handleRunOutcomeUnknown(
                    "Run outcome unknown for batch " + e.batchId(), frames);
            case AgentEvent.ModelCallEnded e -> handleModelCallEnded(e, frames);
            case AgentEvent.GuardrailTriggered e -> handleGuardrailTriggered(e, frames);
            case AgentEvent.LoopGuardTriggered e -> handleLoopGuardTriggered(e, frames);
            case AgentEvent.SubRunEventForwarded e -> handleSubRunEventForwarded(e, frames);
            case AgentEvent.SubRunEnded e -> handleSubRunEnded(e, frames);
            case AgentEvent.RunCompleted e -> handleLiveRunCompleted(e, frames);
            case AgentEvent.RunFailed e -> handleRunFailed(e, frames);
            default -> {
                // Other lifecycle milestones have no direct AG-UI wire representation.
            }
        }
        return frames;
    }

    /** Translates durable journal replay milestones, hydrating persisted messages and suspensions. */
    @Override
    public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
        Objects.requireNonNull(journalEvent, "journalEvent");
        if (terminalEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        switch (journalEvent.eventType()) {
            case "run.started" -> ensureRunStarted(frames);
            case "turn.started", "model.call_started" -> {
                contentEmittedInTurn = false;
                lastParentMessageId = null;
            }
            case "draft.reset" -> handleDraftReset(frames);
            case "message.end" -> replayMessageEnd(journalEvent, frames);
            case "tool.execution_end" -> replayToolExecutionEnd(journalEvent.payload(), frames);
            case "suspension.opened" -> ProtocolJournalSupport
                    .hydrateMatchingOpenSuspension(journalEvent, historyLookup)
                    .ifPresent(batch -> pendingSuspensions.put(batch.batchId(), batch));
            case "run.resumed" -> pendingSuspensions.clear();
            case "run.suspended" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.SUSPENDED,
                        journalEvent.payload().getString("batchId"),
                        journalEvent.cursor(),
                        historyLookup)) {
                    replayRunSuspended(journalEvent.payload(), frames);
                } else {
                    pendingSuspensions.clear();
                }
            }
            case "run.paused" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, journalEvent.cursor(), historyLookup)) {
                    handleRunPaused(journalEvent.payload().getString("reason"), frames);
                }
            }
            case "run.outcome_unknown" -> handleRunOutcomeUnknown(
                    ProtocolJournalSupport.reconstructOutcomeUnknown(journalEvent).getMessage(),
                    frames);
            case "run.completed" -> replayRunCompleted(frames);
            case "run.failed", "run.cancelled" -> replayRunFailed(journalEvent, frames);
            default -> {
                // Non-terminal journal entries outside tool results and run terminals are ignored.
            }
        }
        return frames;
    }

    /** Emits an isolated {@code CUSTOM} gap notification without disturbing open message blocks. */
    @Override
    public List<WireFrame> onGap(
            RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        if (terminalEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(2);
        ensureRunStarted(frames);
        JsonObject value = JsonObject.builder()
                .put("expectedCursor", expectedCursor)
                .put("highWatermark", highWatermark)
                .put("reason", ProtocolJournalSupport.sanitizeDiagnostic(
                        reason == null ? "gap_detected" : reason))
                .build();
        frames.add(customFrame("ja.stream_gap", value));
        return frames;
    }

    /** Emits a standard SSE comment keep-alive frame. */
    @Override
    public List<WireFrame> onHeartbeat() {
        if (terminalEmitted) {
            return List.of();
        }
        return List.of(WireFrame.comment("keep-alive"));
    }

    /**
     * Closes any remaining open blocks and emits a single terminal {@code RUN_FINISHED} or
     * {@code RUN_ERROR} if no terminal event has been emitted yet.
     */
    @Override
    public List<WireFrame> onComplete(WireCompletionContext completionContext) {
        Objects.requireNonNull(completionContext, "completionContext");
        if (terminalEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        RunState state = completionContext.terminalOrWaitState();
        if (state == RunState.OUTCOME_UNKNOWN) {
            emitRunError("Run outcome unknown", "OUTCOME_UNKNOWN", frames);
        } else if (state == RunState.PAUSED) {
            emitRunFinished(buildPausedOutcome(null), frames);
        } else if (state == RunState.SUSPENDED) {
            SuspensionBatch batch = historyLookup.findOpenSuspension().orElse(null);
            String batchId = batch != null ? batch.batchId() : "suspended";
            emitRunFinished(buildInterruptOutcome(batchId, batch), frames);
        } else if (!completionContext.completedCleanly()
                || state == RunState.FAILED
                || state == RunState.CANCELLED) {
            if (state == RunState.FAILED || state == RunState.CANCELLED) {
                JaException failure =
                        ProtocolJournalSupport.reconstructFailureFromRun(state, historyLookup);
                ProtocolErrorPayload payload = ProtocolErrorPayload.from(failure);
                emitRunError(payload.message(), payload.errorCode(), frames);
            } else {
                emitRunError("Stream ended unexpectedly", JaErrorCode.INTERNAL_ERROR.code(), frames);
            }
        } else {
            emitRunFinished(JsonObject.builder().put("type", "success").build(), frames);
        }
        return frames;
    }

    /**
     * Closes all open blocks and steps before emitting {@code RUN_ERROR}, ensuring strictly
     * mutually exclusive terminal framing.
     */
    @Override
    public List<WireFrame> onError(Throwable error) {
        if (terminalEmitted) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        emitRunError(payload.message(), payload.errorCode(), frames);
        return frames;
    }

    /** Opens a new AG-UI step for the turn after cleanly closing any prior open blocks or step. */
    private void handleTurnStarted(AgentEvent.TurnStarted event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        contentIndexToToolCallId.clear();
        deferredToolArgsByIndex.clear();
        lastParentMessageId = null;
        contentEmittedInTurn = false;
        currentTurnIndex = event.turnIndex();
        activeStepName = "turn-" + event.turnIndex();
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "STEP_STARTED")
                .put("stepName", activeStepName)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Translates streaming model deltas into paired AG-UI reasoning, text, and tool events. */
    private void handleMessageDelta(AgentEvent.MessageDelta event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        AssistantMessageEvent delta = event.delta();
        switch (delta) {
            case AssistantMessageEvent.ThinkingDelta td -> handleThinkingDelta(td, frames);
            case AssistantMessageEvent.ThinkingEnd ignored -> closeOpenReasoning(frames);
            case AssistantMessageEvent.TextDelta td -> handleTextDelta(td, frames);
            case AssistantMessageEvent.TextEnd ignored -> closeOpenText(frames);
            case AssistantMessageEvent.ToolCallStart tcs -> handleToolCallStart(tcs, frames);
            case AssistantMessageEvent.ToolCallDelta tcd -> handleToolCallDelta(tcd, frames);
            case AssistantMessageEvent.ToolCallEnd tce -> handleToolCallEnd(tce, frames);
            case AssistantMessageEvent.Done ignored -> closeOpenBlocks(frames);
            case AssistantMessageEvent.Error ignored -> closeOpenBlocks(frames);
            default -> {
                // Start/TextStart/ThinkingStart open lazily on non-empty content deltas.
            }
        }
    }

    /** Backfills full assistant blocks if live {@code MessageEnd} arrives without prior deltas. */
    private void handleLiveMessageEnd(AgentEvent.MessageEnd event, List<WireFrame> frames) {
        if (contentEmittedInTurn || !(event.message() instanceof AssistantMessage assistant)) {
            return;
        }
        emitAssistantMessageBlocks(assistant, frames);
    }

    /** Opens the 5-event modern AG-UI reasoning envelope lazily and emits reasoning content. */
    private void handleThinkingDelta(
            AssistantMessageEvent.ThinkingDelta delta, List<WireFrame> frames) {
        if (!options.includeReasoning() || delta.delta().isEmpty()) {
            return;
        }
        closeOpenText(frames);
        if (activeReasoningMessageId == null) {
            activeReasoningMessageId = nextMessageId("rsn");
            frames.add(eventFrame(JsonObject.builder()
                    .put("type", "REASONING_START")
                    .put("messageId", activeReasoningMessageId)
                    .put("timestamp", nowMillis())
                    .build()));
            frames.add(eventFrame(JsonObject.builder()
                    .put("type", "REASONING_MESSAGE_START")
                    .put("messageId", activeReasoningMessageId)
                    .put("role", "reasoning")
                    .put("timestamp", nowMillis())
                    .build()));
        }
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "REASONING_MESSAGE_CONTENT")
                .put("messageId", activeReasoningMessageId)
                .put("delta", delta.delta())
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Opens an assistant text message lazily after closing any open reasoning block. */
    private void handleTextDelta(AssistantMessageEvent.TextDelta delta, List<WireFrame> frames) {
        if (delta.delta().isEmpty()) {
            return;
        }
        closeOpenReasoning(frames);
        if (activeTextMessageId == null) {
            activeTextMessageId = nextMessageId("msg");
            lastParentMessageId = activeTextMessageId;
            frames.add(eventFrame(JsonObject.builder()
                    .put("type", "TEXT_MESSAGE_START")
                    .put("messageId", activeTextMessageId)
                    .put("role", "assistant")
                    .put("timestamp", nowMillis())
                    .build()));
        }
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "TEXT_MESSAGE_CONTENT")
                .put("messageId", activeTextMessageId)
                .put("delta", delta.delta())
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Closes open reasoning/text blocks and emits {@code TOOL_CALL_START} once per call id. */
    private void handleToolCallStart(
            AssistantMessageEvent.ToolCallStart start, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        if (start.toolCallId() == null || start.toolCallId().isBlank()
                || start.toolName() == null || start.toolName().isBlank()) {
            deferredToolArgsByIndex.computeIfAbsent(
                    start.contentIndex(), ignored -> new StringBuilder());
            return;
        }
        contentIndexToToolCallId.put(start.contentIndex(), start.toolCallId());
        ensureToolCallStarted(start.toolCallId(), start.toolName(), frames);
    }

    /** Ensures {@code TOOL_CALL_START} was emitted before emitting {@code TOOL_CALL_ARGS}. */
    private void handleToolCallDelta(
            AssistantMessageEvent.ToolCallDelta delta, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        ToolCall resolved = resolveToolCallAt(delta.partial().content(), delta.contentIndex());
        String toolCallId = contentIndexToToolCallId.get(delta.contentIndex());
        String toolName = resolved == null ? "tool" : resolved.name();
        if (toolCallId == null) {
            if (resolved == null || resolved.id() == null || resolved.id().isBlank()) {
                if (!delta.delta().isEmpty()) {
                    deferredToolArgsByIndex.computeIfAbsent(
                            delta.contentIndex(), ignored -> new StringBuilder()).append(delta.delta());
                }
                return;
            }
            toolCallId = resolved.id();
            contentIndexToToolCallId.put(delta.contentIndex(), toolCallId);
        }
        ensureToolCallStarted(toolCallId, toolName, frames);
        StringBuilder deferred = deferredToolArgsByIndex.remove(delta.contentIndex());
        if (deferred != null && !deferred.isEmpty()) {
            toolCallArgsEmitted.add(toolCallId);
            frames.add(eventFrame(JsonObject.builder()
                    .put("type", "TOOL_CALL_ARGS")
                    .put("toolCallId", toolCallId)
                    .put("delta", deferred.toString())
                    .put("timestamp", nowMillis())
                    .build()));
        }
        if (!delta.delta().isEmpty()) {
            toolCallArgsEmitted.add(toolCallId);
            frames.add(eventFrame(JsonObject.builder()
                    .put("type", "TOOL_CALL_ARGS")
                    .put("toolCallId", toolCallId)
                    .put("delta", delta.delta())
                    .put("timestamp", nowMillis())
                    .build()));
        }
    }

    /** Closes a streamed tool call once, synthesizing start/args if deltas were skipped. */
    private void handleToolCallEnd(
            AssistantMessageEvent.ToolCallEnd end, List<WireFrame> frames) {
        ToolCall toolCall = end.toolCall();
        StringBuilder deferred = deferredToolArgsByIndex.remove(end.contentIndex());
        contentIndexToToolCallId.put(end.contentIndex(), toolCall.id());
        if (!knownToolCallIds.contains(toolCall.id())) {
            closeOpenReasoning(frames);
            closeOpenText(frames);
            ensureToolCallStarted(toolCall.id(), toolCall.name(), frames);
        }
        if (!closedToolCallIds.contains(toolCall.id()) && !toolCallArgsEmitted.contains(toolCall.id())) {
            String args = deferred != null && !deferred.isEmpty()
                    ? deferred.toString()
                    : (!toolCall.arguments().fields().isEmpty() ? codec.toJson(toolCall.arguments()) : null);
            if (args != null) {
                toolCallArgsEmitted.add(toolCall.id());
                frames.add(eventFrame(JsonObject.builder()
                        .put("type", "TOOL_CALL_ARGS")
                        .put("toolCallId", toolCall.id())
                        .put("delta", args)
                        .put("timestamp", nowMillis())
                        .build()));
            }
        }
        closeToolCall(toolCall.id(), frames);
    }

    /**
     * Closes every currently open block and increments {@link #draftEpoch} so retry attempts emit
     * globally distinct message IDs without colliding with discarded drafts.
     */
    private void handleDraftReset(List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeOpenBlocks(frames);
        contentIndexToToolCallId.clear();
        deferredToolArgsByIndex.clear();
        draftEpoch++;
        lastParentMessageId = null;
        contentEmittedInTurn = false;
    }

    /** Adopts resumed tool calls that started executing without streaming deltas on this stream. */
    private void handleToolExecutionStart(AgentEvent.ToolExecutionStart event) {
        if (!knownToolCallIds.contains(event.toolCallId())) {
            adoptToolCall(event.toolCallId());
        }
    }

    /** Ensures {@code TOOL_CALL_END} if still open and emits {@code TOOL_CALL_RESULT}. */
    private void handleToolExecutionEnd(
            AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeOpenReasoning(frames);
        closeOpenText(frames);
        String toolCallId = event.toolCallId();
        if (openToolCallIds.contains(toolCallId)) {
            closeToolCall(toolCallId, frames);
        } else if (!knownToolCallIds.contains(toolCallId)) {
            adoptToolCall(toolCallId);
        }
        emitToolCallResult(toolCallId, renderToolResultText(event.result()), frames);
    }

    /** Closes open blocks and finishes the currently open turn step. */
    private void handleTurnEnd(List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeOpenBlocks(frames);
        closeOpenStep(frames);
    }

    /** Closes open blocks/steps and emits a {@code RUN_FINISHED} interrupt envelope. */
    private void handleRunSuspended(AgentEvent.RunSuspended event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        SuspensionBatch batch = pendingSuspensions.remove(event.batchId());
        if (batch == null) {
            batch = historyLookup.findOpenSuspension().orElse(null);
        }
        JsonObject outcome = buildInterruptOutcome(event.batchId(), batch);
        emitRunFinished(outcome, frames);
    }

    /** Closes open blocks/steps and emits a {@code RUN_FINISHED} paused-interrupt envelope. */
    private void handleRunPaused(String reason, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        emitRunFinished(buildPausedOutcome(reason), frames);
    }

    /** Closes open blocks/steps and emits {@code RUN_ERROR} with {@code code="OUTCOME_UNKNOWN"}. */
    private void handleRunOutcomeUnknown(String message, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        String safe = (message == null || message.isBlank())
                ? "Run outcome unknown"
                : ProtocolJournalSupport.sanitizeDiagnostic(message);
        emitRunError(safe, "OUTCOME_UNKNOWN", frames);
    }

    /** Emits usage telemetry as an isolated {@code CUSTOM} event when enabled. */
    private void handleModelCallEnded(AgentEvent.ModelCallEnded event, List<WireFrame> frames) {
        if (!options.includeUsage() || event.usage() == null) {
            return;
        }
        ensureRunStarted(frames);
        Usage usage = event.usage();
        JsonObject value = JsonObject.builder()
                .put("turnIndex", event.turnIndex())
                .put("model", event.model().model())
                .put("inputTokens", usage.inputTokens())
                .put("outputTokens", usage.outputTokens())
                .put("cacheReadTokens", usage.cacheReadTokens())
                .put("cacheWriteTokens", usage.cacheWriteTokens())
                .put("reasoningTokens", usage.reasoningTokens())
                .put("totalTokens", usage.totalTokens())
                .build();
        frames.add(customFrame("ja.usage", value));
    }

    /** Emits guardrail intervention details as an isolated {@code CUSTOM} event. */
    private void handleGuardrailTriggered(
            AgentEvent.GuardrailTriggered event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        JsonObject value = JsonObject.builder()
                .put("stage", event.stage())
                .put("guardrailName", event.guardrailName())
                .put("action", event.action())
                .put("reason", ProtocolJournalSupport.sanitizeDiagnostic(event.reason()))
                .build();
        frames.add(customFrame("ja.guardrail", value));
    }

    /** Emits loop-guard intervention details as an isolated {@code CUSTOM} event. */
    private void handleLoopGuardTriggered(
            AgentEvent.LoopGuardTriggered event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        JsonObject value = JsonObject.builder()
                .put("turnIndex", event.turnIndex())
                .put("action", event.action())
                .put("reason", ProtocolJournalSupport.sanitizeDiagnostic(event.reason()))
                .build();
        frames.add(customFrame("ja.loop_guard", value));
    }

    /** Forwards child run progress strictly inside {@code CUSTOM} to isolate parent stream state. */
    private void handleSubRunEventForwarded(
            AgentEvent.SubRunEventForwarded event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        JsonObject value = JsonObject.builder()
                .put("childRunId", event.childRunKey().runId())
                .put("childSessionId", event.childRunKey().sessionId())
                .put("childEventType", event.childEventType())
                .put("summaryPayload", ProtocolJournalSupport.sanitizeJsonObject(event.summaryPayload()))
                .build();
        frames.add(customFrame("ja.subrun", value));
    }

    /** Emits child run termination inside {@code CUSTOM} without disturbing parent blocks. */
    private void handleSubRunEnded(AgentEvent.SubRunEnded event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        JsonObject.Builder value = JsonObject.builder()
                .put("childRunId", event.childRunKey().runId())
                .put("childSessionId", event.childRunKey().sessionId())
                .put("terminalState", event.terminalState().name());
        if (event.errorCode() != null) {
            value.put("errorCode", event.errorCode());
        }
        frames.add(customFrame("ja.subrun", value.build()));
    }

    /** Backfills final message if no content was emitted, then emits terminal {@code RUN_FINISHED}. */
    private void handleLiveRunCompleted(AgentEvent.RunCompleted event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        if (!anyContentEmitted) {
            AssistantMessage finalMessage = event.result().finalMessage();
            if (finalMessage != null && !finalMessage.content().isEmpty()) {
                emitAssistantMessageBlocks(finalMessage, frames);
            } else if (event.result().value() != null) {
                String fallback = String.valueOf(event.result().value());
                if (!fallback.isEmpty()) {
                    emitCompleteTextBlock(fallback, frames);
                }
            }
        }
        handleRunCompleted(frames);
    }

    /** Closes open blocks/steps and emits terminal {@code RUN_FINISHED} with success outcome. */
    private void handleRunCompleted(List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        emitRunFinished(JsonObject.builder().put("type", "success").build(), frames);
    }

    /** Closes open blocks/steps and emits terminal {@code RUN_ERROR} using {@code message}/{@code code}. */
    private void handleRunFailed(AgentEvent.RunFailed event, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(event.error());
        emitRunError(payload.message(), payload.errorCode(), frames);
    }

    /** Hydrates a replayed {@code message.end} milestone via {@link WireHistoryLookup}. */
    private void replayMessageEnd(JournalEvent journalEvent, List<WireFrame> frames) {
        if (contentEmittedInTurn) {
            return;
        }
        Optional<AssistantMessage> hydrated =
                ProtocolJournalSupport.hydrateAssistantMessage(journalEvent, historyLookup);
        if (hydrated.isPresent()) {
            emitAssistantMessageBlocks(hydrated.get(), frames);
        }
    }

    /** Hydrates final message when replaying {@code run.completed} if nothing was emitted yet. */
    private void replayRunCompleted(List<WireFrame> frames) {
        ensureRunStarted(frames);
        if (!anyContentEmitted) {
            Optional<StoredRun> storedRun = historyLookup.findRun();
            if (storedRun.isPresent()) {
                ProtocolJournalSupport.hydrateFinalAssistantMessage(storedRun.get(), historyLookup)
                        .ifPresent(assistant -> emitAssistantMessageBlocks(assistant, frames));
            }
        }
        handleRunCompleted(frames);
    }

    /** Emits paired AG-UI events for all content blocks in an authoritative {@link AssistantMessage}. */
    private void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        ensureRunStarted(frames);
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (options.includeReasoning()
                        && !thinking.redacted()
                        && !thinking.thinking().isEmpty()) {
                    emitCompleteReasoningBlock(thinking.thinking(), frames);
                }
            } else if (block instanceof TextContent text) {
                if (!text.text().isEmpty()) {
                    emitCompleteTextBlock(text.text(), frames);
                }
            } else if (block instanceof ToolCall call) {
                emitCompleteToolCallBlock(call.id(), call.name(), call.arguments(), frames);
            }
        }
    }

    /** Emits a complete 5-event reasoning block for a hydrated thinking snapshot. */
    private void emitCompleteReasoningBlock(String thinking, List<WireFrame> frames) {
        closeOpenText(frames);
        closeOpenReasoning(frames);
        activeReasoningMessageId = nextMessageId("rsn");
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "REASONING_START")
                .put("messageId", activeReasoningMessageId)
                .put("timestamp", nowMillis())
                .build()));
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "REASONING_MESSAGE_START")
                .put("messageId", activeReasoningMessageId)
                .put("role", "reasoning")
                .put("timestamp", nowMillis())
                .build()));
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "REASONING_MESSAGE_CONTENT")
                .put("messageId", activeReasoningMessageId)
                .put("delta", thinking)
                .put("timestamp", nowMillis())
                .build()));
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        closeOpenReasoning(frames);
    }

    /** Emits a complete paired text message block for a hydrated text snapshot. */
    private void emitCompleteTextBlock(String text, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        activeTextMessageId = nextMessageId("msg");
        lastParentMessageId = activeTextMessageId;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "TEXT_MESSAGE_START")
                .put("messageId", activeTextMessageId)
                .put("role", "assistant")
                .put("timestamp", nowMillis())
                .build()));
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "TEXT_MESSAGE_CONTENT")
                .put("messageId", activeTextMessageId)
                .put("delta", text)
                .put("timestamp", nowMillis())
                .build()));
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        closeOpenText(frames);
    }

    /** Emits a complete paired tool call block for a hydrated tool call snapshot. */
    private void emitCompleteToolCallBlock(
            String toolCallId, String toolName, JsonObject arguments, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        ensureToolCallStarted(toolCallId, toolName, frames);
        if (arguments != null && !arguments.fields().isEmpty()) {
            toolCallArgsEmitted.add(toolCallId);
            frames.add(eventFrame(JsonObject.builder()
                    .put("type", "TOOL_CALL_ARGS")
                    .put("toolCallId", toolCallId)
                    .put("delta", codec.toJson(arguments))
                    .put("timestamp", nowMillis())
                    .build()));
        }
        closeToolCall(toolCallId, frames);
    }

    /** Replays a persisted {@code tool.execution_end} journal entry into {@code TOOL_CALL_RESULT}. */
    private void replayToolExecutionEnd(JsonObject payload, List<WireFrame> frames) {
        String toolCallId = payload.getString("toolCallId");
        if (toolCallId == null || toolCallId.isBlank()) {
            return;
        }
        ensureRunStarted(frames);
        closeOpenReasoning(frames);
        closeOpenText(frames);
        if (openToolCallIds.contains(toolCallId)) {
            closeToolCall(toolCallId, frames);
        } else if (!knownToolCallIds.contains(toolCallId)) {
            adoptToolCall(toolCallId);
        }
        JsonObject resultObj = payload.getObject("result");
        String rendered = renderReplayedToolResult(resultObj);
        emitToolCallResult(toolCallId, rendered, frames);
    }

    /** Replays a persisted {@code run.suspended} journal entry into a terminal interrupt finish. */
    private void replayRunSuspended(JsonObject payload, List<WireFrame> frames) {
        String batchId = payload.getString("batchId");
        String effectiveBatchId = batchId == null || batchId.isBlank() ? "suspended" : batchId;
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        SuspensionBatch batch = pendingSuspensions.remove(effectiveBatchId);
        if (batch == null) {
            batch = historyLookup.findOpenSuspension().orElse(null);
            if (batch != null && "suspended".equals(effectiveBatchId)) {
                effectiveBatchId = batch.batchId();
            }
        }
        emitRunFinished(buildInterruptOutcome(effectiveBatchId, batch), frames);
    }

    /** Replays a persisted {@code run.failed} or {@code run.cancelled} milestone as {@code RUN_ERROR}. */
    private void replayRunFailed(JournalEvent journalEvent, List<WireFrame> frames) {
        ensureRunStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        JaException failure = ProtocolJournalSupport.reconstructFailure(journalEvent, historyLookup);
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(failure);
        emitRunError(payload.message(), payload.errorCode(), frames);
    }

    /** Emits {@code RUN_STARTED} lazily if it has not yet been sent on this stream. */
    private void ensureRunStarted(List<WireFrame> frames) {
        if (runStartedEmitted) {
            return;
        }
        runStartedEmitted = true;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "RUN_STARTED")
                .put("threadId", context.runKey().sessionId())
                .put("runId", context.runKey().runId())
                .put("timestamp", nowMillis())
                .build()));
    }

    /**
     * Emits {@code TOOL_CALL_START} once for a newly seen tool call, attaching
     * {@code parentMessageId} strictly when a text message actually preceded it in this turn.
     */
    private void ensureToolCallStarted(
            String toolCallId, String toolName, List<WireFrame> frames) {
        if (knownToolCallIds.contains(toolCallId)) {
            return;
        }
        knownToolCallIds.add(toolCallId);
        openToolCallIds.add(toolCallId);
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        JsonObject.Builder event = JsonObject.builder()
                .put("type", "TOOL_CALL_START")
                .put("toolCallId", toolCallId)
                .put("toolCallName", toolName)
                .put("timestamp", nowMillis());
        if (lastParentMessageId != null) {
            event.put("parentMessageId", lastParentMessageId);
        }
        frames.add(eventFrame(event.build()));
    }

    /** Emits {@code TOOL_CALL_END} at most once per {@code toolCallId}. */
    private void closeToolCall(String toolCallId, List<WireFrame> frames) {
        if (!openToolCallIds.remove(toolCallId) || !closedToolCallIds.add(toolCallId)) {
            return;
        }
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "TOOL_CALL_END")
                .put("toolCallId", toolCallId)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Closes any open reasoning block with {@code REASONING_MESSAGE_END} and {@code REASONING_END}. */
    private void closeOpenReasoning(List<WireFrame> frames) {
        if (activeReasoningMessageId == null) {
            return;
        }
        String messageId = activeReasoningMessageId;
        activeReasoningMessageId = null;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "REASONING_MESSAGE_END")
                .put("messageId", messageId)
                .put("timestamp", nowMillis())
                .build()));
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "REASONING_END")
                .put("messageId", messageId)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Closes any open text message with {@code TEXT_MESSAGE_END}. */
    private void closeOpenText(List<WireFrame> frames) {
        if (activeTextMessageId == null) {
            return;
        }
        String messageId = activeTextMessageId;
        activeTextMessageId = null;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "TEXT_MESSAGE_END")
                .put("messageId", messageId)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Closes all open reasoning, text, and tool-call blocks in deterministic order. */
    private void closeOpenBlocks(List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        if (!openToolCallIds.isEmpty()) {
            List<String> toClose = new ArrayList<>(openToolCallIds);
            for (String toolCallId : toClose) {
                closeToolCall(toolCallId, frames);
            }
        }
    }

    /** Closes the currently active step when one is open. */
    private void closeOpenStep(List<WireFrame> frames) {
        if (activeStepName == null) {
            return;
        }
        String stepName = activeStepName;
        activeStepName = null;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "STEP_FINISHED")
                .put("stepName", stepName)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Closes all open reasoning/text/tool blocks and any open step before terminal emission. */
    private void closeAllOpenBlocksAndStep(List<WireFrame> frames) {
        closeOpenBlocks(frames);
        closeOpenStep(frames);
    }

    /** Emits {@code TOOL_CALL_RESULT} carrying the standardized {@code tool-res-} message prefix. */
    private void emitToolCallResult(
            String toolCallId, String renderedContent, List<WireFrame> frames) {
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "TOOL_CALL_RESULT")
                .put("toolCallId", toolCallId)
                .put("content", renderedContent)
                .put("role", "tool")
                .put("messageId", "tool-res-" + toolCallId)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Emits terminal {@code RUN_FINISHED} and latches {@link #terminalEmitted}. */
    private void emitRunFinished(JsonObject outcome, List<WireFrame> frames) {
        terminalEmitted = true;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "RUN_FINISHED")
                .put("threadId", context.runKey().sessionId())
                .put("runId", context.runKey().runId())
                .put("outcome", outcome)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Emits terminal {@code RUN_ERROR} with {@code message} and {@code code} and latches termination. */
    private void emitRunError(String message, String code, List<WireFrame> frames) {
        terminalEmitted = true;
        frames.add(eventFrame(JsonObject.builder()
                .put("type", "RUN_ERROR")
                .put("message", message == null ? "Run failed" : message)
                .put("code", code == null ? JaErrorCode.INTERNAL_ERROR.code() : code)
                .put("timestamp", nowMillis())
                .build()));
    }

    /** Builds the AG-UI {@code interrupt} outcome representing a paused run. */
    private JsonObject buildPausedOutcome(String reason) {
        String message = (reason == null || reason.isBlank())
                ? "Run paused"
                : ProtocolJournalSupport.sanitizeDiagnostic(reason);
        JsonObject interrupt = JsonObject.builder()
                .put("id", "pause:" + context.runKey().runId())
                .put("reason", "paused")
                .put("message", message)
                .build();
        return JsonObject.builder()
                .put("type", "interrupt")
                .put("interrupts", JsonArray.of(interrupt))
                .build();
    }

    /** Builds the AG-UI {@code interrupt} outcome object from a recorded suspension batch. */
    private JsonObject buildInterruptOutcome(String batchId, SuspensionBatch batch) {
        List<JsonValue> interrupts = new ArrayList<>();
        if (batch == null) {
            interrupts.add(JsonObject.builder()
                    .put("id", batchId)
                    .put("reason", "interrupt")
                    .put("message", "Run suspended")
                    .put("metadata", JsonObject.builder().put("batchId", batchId).build())
                    .build());
        } else {
            for (SuspensionItem item : batch.items()) {
                interrupts.add(buildInterruptItem(batch, item));
            }
        }
        return JsonObject.builder()
                .put("type", "interrupt")
                .put("interrupts", JsonArray.of(interrupts))
                .build();
    }

    /** Converts one {@link SuspensionItem} into an AG-UI interrupt descriptor. */
    private JsonObject buildInterruptItem(SuspensionBatch batch, SuspensionItem item) {
        SuspensionRequest request = item.request();
        JsonObject.Builder metadata = JsonObject.builder()
                .put("batchId", batch.batchId())
                .put("itemId", item.itemId())
                .put("revision", batch.revision())
                .put("kind", item.kind().name());
        JsonObject.Builder entry = JsonObject.builder()
                .put("id", batch.batchId() + ":" + item.itemId());
        switch (request) {
            case ApprovalRequest approval -> {
                String message = approval.reason().isEmpty()
                        ? "Approval required for tool " + approval.toolName()
                        : ProtocolJournalSupport.sanitizeDiagnostic(approval.reason());
                entry.put("reason", "approval")
                        .put("message", message)
                        .put("toolCallId", approval.toolCallId());
                metadata.put("toolName", approval.toolName())
                        .put("argumentSummary",
                                ProtocolJournalSupport.sanitizeJsonObject(approval.argumentSummary()));
            }
            case InputRequest input -> {
                String message = input.description().isEmpty()
                        ? input.title()
                        : input.title() + ": " + input.description();
                entry.put("reason", "input")
                        .put("message", ProtocolJournalSupport.sanitizeDiagnostic(message))
                        .put("responseSchema", input.schema());
            }
            case ExternalCallRequest external -> {
                entry.put("reason", "external_call")
                        .put("message", "External execution required for tool " + external.toolName())
                        .put("toolCallId", external.toolCallId());
                metadata.put("toolName", external.toolName())
                        .put("executionKey", external.executionKey())
                        .put("arguments",
                                ProtocolJournalSupport.sanitizeJsonObject(external.arguments()));
                if (!external.targetHint().isEmpty()) {
                    metadata.put("targetHint", external.targetHint());
                }
            }
            case ChildWaitRequest childWait -> {
                entry.put("reason", "child_wait")
                        .put("message", "Waiting for " + childWait.childRuns().size() + " child run(s)");
                metadata.put("requireAll", childWait.requireAll());
            }
            default -> entry.put("reason", "interrupt")
                    .put("message", "Run suspended");
        }
        entry.put("metadata", metadata.build());
        return entry.build();
    }

    /** Builds a {@code CUSTOM} AG-UI event frame. */
    private WireFrame customFrame(String name, JsonObject value) {
        return eventFrame(JsonObject.builder()
                .put("type", "CUSTOM")
                .put("name", name)
                .put("value", value)
                .put("timestamp", nowMillis())
                .build());
    }

    /** Wraps a JSON event object in an unnamed AG-UI SSE {@link WireFrame.Kind#DATA} frame. */
    private WireFrame eventFrame(JsonObject event) {
        return WireFrame.data(codec.toJson(event));
    }

    /** Generates a collision-free message identifier scoped by run, turn, draft epoch, and sequence. */
    private String nextMessageId(String prefix) {
        return prefix
                + "-" + context.runKey().runId()
                + "-t" + currentTurnIndex
                + "-d" + draftEpoch
                + "-" + (++messageSeq);
    }

    /** Resolves a {@link ToolCall} block from a partial assistant snapshot when present. */
    private static ToolCall resolveToolCallAt(List<ContentBlock> blocks, int contentIndex) {
        if (contentIndex >= 0 && contentIndex < blocks.size()
                && blocks.get(contentIndex) instanceof ToolCall toolCall) {
            return toolCall;
        }
        return null;
    }

    /** Renders a {@link ToolResult} into sanitized text suitable for {@code TOOL_CALL_RESULT}. */
    private String renderToolResultText(ToolResult result) {
        String text = result.text();
        if (!text.isEmpty()) {
            return SensitiveDataSanitizer.sanitize(text);
        }
        if (result.details() != null && !(result.details() instanceof JsonNull)) {
            return codec.toJson(ProtocolJournalSupport.sanitizeJsonValue(result.details()));
        }
        return "";
    }

    /** Renders a replayed journal {@code result} object into sanitized text. */
    private String renderReplayedToolResult(JsonObject resultObj) {
        if (resultObj == null) {
            return "";
        }
        JsonArray content = resultObj.getArray("content");
        if (content != null) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < content.size(); i++) {
                if (content.get(i) instanceof JsonObject block) {
                    String text = block.getString("text");
                    if (text != null) {
                        sb.append(text);
                    }
                }
            }
            if (sb.length() > 0) {
                return SensitiveDataSanitizer.sanitize(sb.toString());
            }
        }
        JsonValue details = resultObj.get("details");
        if (details != null && !(details instanceof JsonNull)) {
            return codec.toJson(ProtocolJournalSupport.sanitizeJsonValue(details));
        }
        return "";
    }

    /** Returns the current epoch millisecond timestamp from the session clock. */
    private long nowMillis() {
        return clock.millis();
    }
}
