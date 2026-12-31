/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.anthropic;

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
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Stateful single-connection wire translation session emitting strictly paired Anthropic Messages
 * SSE events ({@code message_start}, {@code content_block_start/delta/stop},
 * {@code message_delta}, {@code message_stop}, {@code ping}, and {@code error}).
 *
 * <p>Every frame uses {@link WireFrame.Kind#NAMED_EVENT} with no {@code [DONE]} sentinel, and
 * {@code message_start} is emitted lazily once model routing metadata is available so clients
 * receive the actual routed model ID. Per-turn tool flags reset across turns, usage accumulates
 * monotonically across turns, and durable journal replay hydrates persisted messages, runs, and
 * open suspensions via {@link WireHistoryLookup}.
 *
 * @author kongweiguang
 */
final class AnthropicMessagesStreamSession implements WireTranslationSession {
    private static final String DEFAULT_MODEL = "ja-agent";

    private final JsonCodec codec;
    private final ProtocolStreamOptions options;
    private final WireSessionContext context;
    private final WireHistoryLookup historyLookup;

    private String modelId;
    private boolean messageStarted;
    private boolean terminated;
    private int nextBlockIndex;
    private OpenBlockKind openBlockKind = OpenBlockKind.NONE;
    private int openBlockIndex = -1;
    private int openToolContentIndex = -1;
    private String openToolCallId;
    private boolean openToolHasDelta;
    private final Map<Integer, PendingToolBlock> pendingToolsByContentIndex = new LinkedHashMap<>();
    private boolean turnHasToolUse;
    private boolean openToolSuspension;
    private boolean contentEmittedInTurn;
    private boolean emittedAnyContent;
    private StopReason latestStopReason;
    private String rawStopReason;
    private Usage accumulatedCallUsage = Usage.ZERO;
    private Usage accumulatedMessageUsage = Usage.ZERO;
    private boolean turnUsageAccumulated;
    private Usage authoritativeUsage;

    /**
     * Creates a stateful Anthropic SSE session bound to a single delivery subscription.
     *
     * @param codec JSON serializer for Anthropic wire payloads
     * @param options streaming protocol options controlling model id, reasoning, and usage output
     * @param context immutable subscription coordinates
     */
    AnthropicMessagesStreamSession(
            JsonCodec codec,
            ProtocolStreamOptions options,
            WireSessionContext context) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.options = Objects.requireNonNull(options, "options");
        this.context = Objects.requireNonNull(context, "context");
        this.historyLookup = context.historyLookup();
        this.modelId = resolveInitialModelId(options);
    }

    /** Translates one live {@link AgentEvent} into zero, one, or more named Anthropic SSE frames. */
    @Override
    public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
        if (terminated || liveEvent == null) {
            return List.of();
        }
        AgentEvent event = liveEvent.event();
        List<WireFrame> frames = new ArrayList<>();
        if (event instanceof AgentEvent.RunStarted) {
            // Defer message_start until TurnStarted/ModelCallStarted/content supplies real model ID.
            return frames;
        } else if (event instanceof AgentEvent.TurnStarted turnStarted) {
            adoptModelIfDefault(turnStarted.model().model());
            resetTurnState();
        } else if (event instanceof AgentEvent.ModelCallStarted modelStarted) {
            adoptModelIfDefault(modelStarted.model().model());
            resetTurnState();
        } else if (event instanceof AgentEvent.ModelCallEnded modelEnded) {
            adoptModelIfDefault(modelEnded.model().model());
            if (modelEnded.usage() != null) {
                accumulatedCallUsage = accumulatedCallUsage.plus(modelEnded.usage());
            }
            if (modelEnded.stopReason() != null && !modelEnded.stopReason().isBlank()) {
                rawStopReason = modelEnded.stopReason();
            }
        } else if (event instanceof AgentEvent.MessageStart messageStart) {
            if (messageStart.message() instanceof AssistantMessage assistant) {
                adoptModelIfDefault(assistant.model());
                resetTurnState();
                ensureMessageStarted(frames);
            }
        } else if (event instanceof AgentEvent.MessageDelta messageDelta) {
            handleAssistantDelta(messageDelta.delta(), frames);
        } else if (event instanceof AgentEvent.MessageEnd messageEnd) {
            if (messageEnd.message() instanceof AssistantMessage assistant) {
                handleAssistantMessageEnd(assistant, frames);
            }
        } else if (event instanceof AgentEvent.DraftReset) {
            closeOpenBlock(frames);
            resetTurnState();
        } else if (event instanceof AgentEvent.ToolExecutionEnd toolEnd) {
            if (options.emitToolResultsAsText()) {
                String text = toolEnd.result().text();
                if (!text.isEmpty()) {
                    ensureMessageStarted(frames);
                    ensureOpenBlock(OpenBlockKind.TEXT, frames);
                    emitTextDelta(text, frames);
                    closeOpenBlock(frames);
                }
            }
        } else if (event instanceof AgentEvent.SuspensionOpened opened) {
            if (ProtocolJournalSupport.hasToolSuspension(opened.batch())) {
                openToolSuspension = true;
            }
        } else if (event instanceof AgentEvent.RunResumed) {
            openToolSuspension = false;
        } else if (event instanceof AgentEvent.RunSuspended suspended) {
            if (ProtocolJournalSupport.isActiveWaitEvent(
                    RunState.SUSPENDED,
                    suspended.batchId(),
                    effectiveJournalCursor,
                    historyLookup)) {
                if (openToolSuspension || hasPersistedToolSuspension()) {
                    turnHasToolUse = true;
                }
                ensureMessageStarted(frames);
                finishStream(frames);
            } else {
                openToolSuspension = false;
            }
        } else if (event instanceof AgentEvent.RunPaused) {
            if (ProtocolJournalSupport.isActiveWaitEvent(
                    RunState.PAUSED, null, effectiveJournalCursor, historyLookup)) {
                ensureMessageStarted(frames);
                finishStream(frames, "end_turn");
            }
        } else if (event instanceof AgentEvent.RunOutcomeUnknown unknown) {
            handleError(
                    JaException.runOutcomeUnknown(
                            "Run outcome unknown for batch " + unknown.batchId()),
                    frames);
        } else if (event instanceof AgentEvent.RunCompleted completed) {
            handleRunCompleted(completed, frames);
        } else if (event instanceof AgentEvent.RunFailed failed) {
            handleError(failed.error(), frames);
        }
        return frames;
    }

    /** Translates durable journal milestones, hydrating persisted messages and run metadata. */
    @Override
    public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
        if (terminated || journalEvent == null) {
            return List.of();
        }
        JsonObject payload = journalEvent.payload();
        List<WireFrame> frames = new ArrayList<>();
        switch (journalEvent.eventType()) {
            case "run.started" -> {
                // Defer message_start until model or content is known.
            }
            case "turn.started", "model.call_started" -> {
                extractModelFromPayload(payload.getObject("model"));
                resetTurnState();
            }
            case "draft.reset" -> {
                closeOpenBlock(frames);
                resetTurnState();
            }
            case "model.call_ended" -> {
                extractModelFromPayload(payload.getObject("model"));
                Usage usage = ProtocolJournalSupport.parseUsageObject(payload.getObject("usage"));
                if (usage != null) {
                    accumulatedCallUsage = accumulatedCallUsage.plus(usage);
                }
            }
            case "message.end" -> replayMessageEnd(journalEvent, frames);
            case "suspension.opened" -> {
                Optional<SuspensionBatch> batch =
                        ProtocolJournalSupport.hydrateMatchingOpenSuspension(
                                journalEvent, historyLookup);
                if (batch.isPresent() && ProtocolJournalSupport.hasToolSuspension(batch.get())) {
                    openToolSuspension = true;
                }
            }
            case "run.resumed" -> openToolSuspension = false;
            case "run.suspended" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.SUSPENDED,
                        payload.getString("batchId"),
                        journalEvent.cursor(),
                        historyLookup)) {
                    if (openToolSuspension || hasPersistedToolSuspension()) {
                        turnHasToolUse = true;
                    }
                    ensureMessageStarted(frames);
                    finishStream(frames);
                } else {
                    openToolSuspension = false;
                }
            }
            case "run.paused" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, journalEvent.cursor(), historyLookup)) {
                    ensureMessageStarted(frames);
                    finishStream(frames, "end_turn");
                }
            }
            case "run.completed" -> replayRunCompleted(frames);
            case "run.failed", "run.cancelled" -> handleError(
                    ProtocolJournalSupport.reconstructFailure(journalEvent, historyLookup),
                    frames);
            case "run.outcome_unknown" -> handleError(
                    ProtocolJournalSupport.reconstructOutcomeUnknown(journalEvent),
                    frames);
            default -> {
                // Other internal journal milestones have no Anthropic wire representation.
            }
        }
        return frames;
    }

    /** Suppresses internal Ja gap frames so strict Anthropic SSE parsers never see unknown payloads. */
    @Override
    public List<WireFrame> onGap(
            RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        return List.of();
    }

    /** Emits Anthropic's native {@code event: ping} keep-alive frame. */
    @Override
    public List<WireFrame> onHeartbeat() {
        if (terminated) {
            return List.of();
        }
        return List.of(WireFrame.of("ping", "{\"type\":\"ping\"}"));
    }

    /** Emits closing block, {@code message_delta}, and {@code message_stop} if not yet terminated. */
    @Override
    public List<WireFrame> onComplete(WireCompletionContext completionContext) {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        RunState state = completionContext == null ? null : completionContext.terminalOrWaitState();
        if (state == RunState.FAILED || state == RunState.CANCELLED) {
            handleError(
                    ProtocolJournalSupport.reconstructFailureFromRun(state, historyLookup),
                    frames);
            return frames;
        }
        if (state == RunState.OUTCOME_UNKNOWN) {
            handleError(JaException.runOutcomeUnknown("Run outcome unknown"), frames);
            return frames;
        }
        if (state == RunState.PAUSED) {
            ensureMessageStarted(frames);
            finishStream(frames, "end_turn");
            return frames;
        }
        if (state == RunState.SUSPENDED && (openToolSuspension || hasPersistedToolSuspension())) {
            turnHasToolUse = true;
        }
        ensureMessageStarted(frames);
        finishStream(frames);
        return frames;
    }

    /** Emits an Anthropic {@code event: error} frame before transport error shutdown. */
    @Override
    public List<WireFrame> onError(Throwable error) {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        handleError(error, frames);
        return frames;
    }

    /** Routes one provider-neutral {@link AssistantMessageEvent} into Anthropic block frames. */
    private void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        if (delta instanceof AssistantMessageEvent.Start start) {
            adoptModelIfDefault(start.partial().model());
            ensureMessageStarted(frames);
            return;
        }
        if (delta instanceof AssistantMessageEvent.ThinkingStart) {
            if (!options.includeReasoning()) {
                return;
            }
            ensureMessageStarted(frames);
            ensureOpenBlock(OpenBlockKind.THINKING, frames);
            return;
        }
        if (delta instanceof AssistantMessageEvent.ThinkingDelta thinkingDelta) {
            if (!options.includeReasoning()) {
                return;
            }
            ensureMessageStarted(frames);
            ensureOpenBlock(OpenBlockKind.THINKING, frames);
            if (!thinkingDelta.delta().isEmpty()) {
                emitThinkingDelta(thinkingDelta.delta(), frames);
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.ThinkingEnd thinkingEnd) {
            if (!options.includeReasoning()) {
                return;
            }
            if (openBlockKind == OpenBlockKind.THINKING) {
                String signature = extractThinkingSignature(
                        thinkingEnd.partial(), thinkingEnd.contentIndex());
                if (signature != null && !signature.isBlank()) {
                    emitSignatureDelta(signature, frames);
                }
                closeOpenBlock(frames);
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.TextStart) {
            ensureMessageStarted(frames);
            ensureOpenBlock(OpenBlockKind.TEXT, frames);
            return;
        }
        if (delta instanceof AssistantMessageEvent.TextDelta textDelta) {
            ensureMessageStarted(frames);
            ensureOpenBlock(OpenBlockKind.TEXT, frames);
            if (!textDelta.delta().isEmpty()) {
                emitTextDelta(textDelta.delta(), frames);
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.TextEnd) {
            if (openBlockKind == OpenBlockKind.TEXT) {
                closeOpenBlock(frames);
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.ToolCallStart toolStart) {
            int contentIndex = toolStart.contentIndex();
            String id = toolStart.toolCallId();
            String name = toolStart.toolName();
            if (isBlank(id) || isBlank(name)) {
                // Defer opening until non-blank identity arrives so blank placeholder chunks
                // never emit duplicate tool_use blocks.
                pendingToolsByContentIndex.put(
                        contentIndex, new PendingToolBlock(id, name, new StringBuilder()));
                return;
            }
            if (openBlockKind == OpenBlockKind.TOOL_USE && openToolContentIndex != contentIndex) {
                // Interleaved parallel tool call: buffer until the currently open block closes.
                pendingToolsByContentIndex.put(
                        contentIndex, new PendingToolBlock(id, name, new StringBuilder()));
                return;
            }
            ensureMessageStarted(frames);
            openToolBlock(id, name, frames);
            openToolContentIndex = contentIndex;
            return;
        }
        if (delta instanceof AssistantMessageEvent.ToolCallDelta toolDelta) {
            if (toolDelta.delta().isEmpty()) {
                return;
            }
            int contentIndex = toolDelta.contentIndex();
            if (openBlockKind == OpenBlockKind.TOOL_USE && openToolContentIndex == contentIndex) {
                openToolHasDelta = true;
                emitInputJsonDelta(toolDelta.delta(), frames);
                return;
            }
            PendingToolBlock pending = pendingToolsByContentIndex.computeIfAbsent(
                    contentIndex, ignored -> new PendingToolBlock(null, null, new StringBuilder()));
            pending.arguments.append(toolDelta.delta());
            return;
        }
        if (delta instanceof AssistantMessageEvent.ToolCallEnd toolEnd) {
            ToolCall call = toolEnd.toolCall();
            int contentIndex = toolEnd.contentIndex();
            PendingToolBlock pending = pendingToolsByContentIndex.remove(contentIndex);
            ensureMessageStarted(frames);
            if (openBlockKind == OpenBlockKind.TOOL_USE
                    && openToolContentIndex == contentIndex
                    && Objects.equals(openToolCallId, call.id())) {
                if (!openToolHasDelta && call.arguments().size() > 0) {
                    emitInputJsonDelta(codec.toJson(call.arguments()), frames);
                }
                closeOpenBlock(frames);
                return;
            }
            if (openBlockKind != OpenBlockKind.TOOL_USE
                    || !Objects.equals(openToolCallId, call.id())) {
                openToolBlock(call.id(), call.name(), frames);
                openToolContentIndex = contentIndex;
            }
            if (pending != null && !pending.arguments.isEmpty()) {
                openToolHasDelta = true;
                emitInputJsonDelta(pending.arguments.toString(), frames);
            } else if (!openToolHasDelta && call.arguments().size() > 0) {
                emitInputJsonDelta(codec.toJson(call.arguments()), frames);
            }
            closeOpenBlock(frames);
            return;
        }
        if (delta instanceof AssistantMessageEvent.Done done) {
            closeOpenBlock(frames);
            latestStopReason = done.reason();
            accumulateTurnMessageUsage(done.message().usage());
            adoptModelIfDefault(done.message().model());
            return;
        }
        if (delta instanceof AssistantMessageEvent.Error) {
            closeOpenBlock(frames);
        }
    }

    /** Captures final message metadata and backfills blocks if no streaming deltas arrived. */
    private void handleAssistantMessageEnd(AssistantMessage assistant, List<WireFrame> frames) {
        adoptModelIfDefault(assistant.model());
        accumulateTurnMessageUsage(assistant.usage());
        latestStopReason = assistant.stopReason();
        if (!contentEmittedInTurn && !assistant.content().isEmpty()) {
            emitCompleteAssistantBlocks(assistant, frames);
        }
        closeOpenBlock(frames);
    }

    /** Finalizes usage, backfills content if needed, and emits {@code message_delta} + {@code message_stop}. */
    private void handleRunCompleted(AgentEvent.RunCompleted completed, List<WireFrame> frames) {
        AssistantMessage finalMessage = completed.result().finalMessage();
        if (finalMessage != null) {
            adoptModelIfDefault(finalMessage.model());
            latestStopReason = finalMessage.stopReason();
        }
        if (ProtocolJournalSupport.isNonZero(completed.result().usage())) {
            authoritativeUsage = completed.result().usage();
        }
        ensureMessageStarted(frames);
        if (!emittedAnyContent && finalMessage != null && !finalMessage.content().isEmpty()) {
            emitCompleteAssistantBlocks(finalMessage, frames);
        } else if (!emittedAnyContent && completed.result().value() != null) {
            String fallback = String.valueOf(completed.result().value());
            if (!fallback.isEmpty()) {
                ensureOpenBlock(OpenBlockKind.TEXT, frames);
                emitTextDelta(fallback, frames);
            }
        }
        finishStream(frames);
    }

    /** Hydrates a replayed {@code message.end} milestone via {@link WireHistoryLookup}. */
    private void replayMessageEnd(JournalEvent journalEvent, List<WireFrame> frames) {
        if (contentEmittedInTurn) {
            return;
        }
        Optional<AssistantMessage> hydrated =
                ProtocolJournalSupport.hydrateAssistantMessage(journalEvent, historyLookup);
        if (hydrated.isPresent()) {
            handleAssistantMessageEnd(hydrated.get(), frames);
        }
    }

    /** Hydrates final message and authoritative usage on replayed {@code run.completed}. */
    private void replayRunCompleted(List<WireFrame> frames) {
        Optional<StoredRun> storedRun = historyLookup.findRun();
        if (storedRun.isPresent()) {
            StoredRun run = storedRun.get();
            adoptModelIfDefault(run.profile().defaultModel().model());
            if (ProtocolJournalSupport.isNonZero(run.accounting().consumedUsage())) {
                authoritativeUsage = run.accounting().consumedUsage();
            }
            if (!emittedAnyContent) {
                Optional<AssistantMessage> finalAssistant =
                        ProtocolJournalSupport.hydrateFinalAssistantMessage(run, historyLookup);
                if (finalAssistant.isPresent()) {
                    handleAssistantMessageEnd(finalAssistant.get(), frames);
                }
            }
        }
        ensureMessageStarted(frames);
        finishStream(frames);
    }

    /** Emits complete content blocks from an authoritative {@link AssistantMessage} snapshot. */
    private void emitCompleteAssistantBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        ensureMessageStarted(frames);
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (!options.includeReasoning()) {
                    continue;
                }
                if (thinking.redacted()) {
                    String data = thinking.thinkingSignature() != null
                            ? thinking.thinkingSignature()
                            : thinking.thinking();
                    emitRedactedThinkingBlock(data, frames);
                } else {
                    ensureOpenBlock(OpenBlockKind.THINKING, frames);
                    if (!thinking.thinking().isEmpty()) {
                        emitThinkingDelta(thinking.thinking(), frames);
                    }
                    if (thinking.thinkingSignature() != null
                            && !thinking.thinkingSignature().isBlank()) {
                        emitSignatureDelta(thinking.thinkingSignature(), frames);
                    }
                    closeOpenBlock(frames);
                }
            } else if (block instanceof TextContent text) {
                ensureOpenBlock(OpenBlockKind.TEXT, frames);
                if (!text.text().isEmpty()) {
                    emitTextDelta(text.text(), frames);
                }
                closeOpenBlock(frames);
            } else if (block instanceof ToolCall call) {
                openToolBlock(call.id(), call.name(), frames);
                if (call.arguments().size() > 0) {
                    emitInputJsonDelta(codec.toJson(call.arguments()), frames);
                }
                closeOpenBlock(frames);
            }
        }
    }

    /** Emits a paired {@code redacted_thinking} content block start and stop. */
    private void emitRedactedThinkingBlock(String data, List<WireFrame> frames) {
        closeOpenBlock(frames);
        int index = nextBlockIndex++;
        JsonObject contentBlock = JsonObject.builder()
                .put("type", "redacted_thinking")
                .put("data", data == null ? "" : data)
                .build();
        JsonObject startPayload = JsonObject.builder()
                .put("type", "content_block_start")
                .put("index", index)
                .put("content_block", contentBlock)
                .build();
        frames.add(WireFrame.of("content_block_start", codec.toJson(startPayload)));
        JsonObject stopPayload = JsonObject.builder()
                .put("type", "content_block_stop")
                .put("index", index)
                .build();
        frames.add(WireFrame.of("content_block_stop", codec.toJson(stopPayload)));
        contentEmittedInTurn = true;
        emittedAnyContent = true;
    }

    /** Emits {@code message_start} lazily once per stream before any content or terminal frame. */
    private void ensureMessageStarted(List<WireFrame> frames) {
        if (messageStarted) {
            return;
        }
        messageStarted = true;
        JsonObject message = JsonObject.builder()
                .put("id", "msg_" + context.runKey().runId())
                .put("type", "message")
                .put("role", "assistant")
                .put("content", new JsonArray(List.of()))
                .put("model", modelId)
                .putNull("stop_reason")
                .putNull("stop_sequence")
                .put("usage", buildUsageObject(Usage.ZERO))
                .build();
        JsonObject payload = JsonObject.builder()
                .put("type", "message_start")
                .put("message", message)
                .build();
        frames.add(WireFrame.of("message_start", codec.toJson(payload)));
    }

    /** Opens a thinking or text content block, closing any different active block first. */
    private void ensureOpenBlock(OpenBlockKind target, List<WireFrame> frames) {
        if (openBlockKind == target) {
            return;
        }
        closeOpenBlock(frames);
        int index = nextBlockIndex++;
        JsonObject contentBlock = target == OpenBlockKind.THINKING
                ? JsonObject.builder().put("type", "thinking").put("thinking", "").build()
                : JsonObject.builder().put("type", "text").put("text", "").build();
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_start")
                .put("index", index)
                .put("content_block", contentBlock)
                .build();
        frames.add(WireFrame.of("content_block_start", codec.toJson(payload)));
        openBlockKind = target;
        openBlockIndex = index;
        contentEmittedInTurn = true;
        emittedAnyContent = true;
    }

    /** Opens a {@code tool_use} content block with an empty initial input placeholder for streaming deltas. */
    private void openToolBlock(String id, String name, List<WireFrame> frames) {
        closeOpenBlock(frames);
        int index = nextBlockIndex++;
        JsonObject contentBlock = JsonObject.builder()
                .put("type", "tool_use")
                .put("id", id)
                .put("name", name)
                .put("input", JsonObject.empty())
                .build();
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_start")
                .put("index", index)
                .put("content_block", contentBlock)
                .build();
        frames.add(WireFrame.of("content_block_start", codec.toJson(payload)));
        openBlockKind = OpenBlockKind.TOOL_USE;
        openBlockIndex = index;
        openToolCallId = id;
        openToolHasDelta = false;
        turnHasToolUse = true;
        contentEmittedInTurn = true;
        emittedAnyContent = true;
    }

    /** Emits {@code content_block_stop} when a block is currently open and resets active state. */
    private void closeOpenBlock(List<WireFrame> frames) {
        if (openBlockKind == OpenBlockKind.NONE) {
            return;
        }
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_stop")
                .put("index", openBlockIndex)
                .build();
        frames.add(WireFrame.of("content_block_stop", codec.toJson(payload)));
        openBlockKind = OpenBlockKind.NONE;
        openBlockIndex = -1;
        openToolContentIndex = -1;
        openToolCallId = null;
        openToolHasDelta = false;
    }

    /** Emits a {@code thinking_delta} for the active thinking block. */
    private void emitThinkingDelta(String delta, List<WireFrame> frames) {
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_delta")
                .put("index", openBlockIndex)
                .put("delta", JsonObject.builder()
                        .put("type", "thinking_delta")
                        .put("thinking", delta)
                        .build())
                .build();
        frames.add(WireFrame.of("content_block_delta", codec.toJson(payload)));
    }

    /** Emits a {@code signature_delta} for the active thinking block. */
    private void emitSignatureDelta(String signature, List<WireFrame> frames) {
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_delta")
                .put("index", openBlockIndex)
                .put("delta", JsonObject.builder()
                        .put("type", "signature_delta")
                        .put("signature", signature)
                        .build())
                .build();
        frames.add(WireFrame.of("content_block_delta", codec.toJson(payload)));
    }

    /** Emits a {@code text_delta} for the active text block. */
    private void emitTextDelta(String delta, List<WireFrame> frames) {
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_delta")
                .put("index", openBlockIndex)
                .put("delta", JsonObject.builder()
                        .put("type", "text_delta")
                        .put("text", delta)
                        .build())
                .build();
        frames.add(WireFrame.of("content_block_delta", codec.toJson(payload)));
    }

    /** Emits an {@code input_json_delta} fragment for the active {@code tool_use} block. */
    private void emitInputJsonDelta(String partialJson, List<WireFrame> frames) {
        JsonObject payload = JsonObject.builder()
                .put("type", "content_block_delta")
                .put("index", openBlockIndex)
                .put("delta", JsonObject.builder()
                        .put("type", "input_json_delta")
                        .put("partial_json", partialJson)
                        .build())
                .build();
        frames.add(WireFrame.of("content_block_delta", codec.toJson(payload)));
    }

    /** Closes any open block and emits {@code message_delta} followed by {@code message_stop}. */
    private void finishStream(List<WireFrame> frames) {
        finishStream(frames, null);
    }

    /**
     * Closes any open block and emits {@code message_delta} followed by {@code message_stop},
     * using {@code overrideStopReason} when non-null.
     */
    private void finishStream(List<WireFrame> frames, String overrideStopReason) {
        closeOpenBlock(frames);
        String stopReason = overrideStopReason != null
                ? overrideStopReason
                : AnthropicMessagesProtocolAdapter.mapStopReason(
                        latestStopReason, rawStopReason, turnHasToolUse);
        Usage usageToEmit = options.includeUsage() ? resolveFinalUsage() : Usage.ZERO;
        JsonObject messageDelta = JsonObject.builder()
                .put("type", "message_delta")
                .put("delta", JsonObject.builder()
                        .put("stop_reason", stopReason)
                        .putNull("stop_sequence")
                        .build())
                .put("usage", buildUsageObject(usageToEmit))
                .build();
        frames.add(WireFrame.of("message_delta", codec.toJson(messageDelta)));
        frames.add(WireFrame.of("message_stop", "{\"type\":\"message_stop\"}"));
        terminated = true;
    }

    /** Closes any open block and emits an Anthropic {@code error} event, marking the session done. */
    private void handleError(Throwable error, List<WireFrame> frames) {
        closeOpenBlock(frames);
        frames.add(WireFrame.of("error", AnthropicMessagesProtocolAdapter.encodeError(error, codec)));
        terminated = true;
    }

    /** Resets per-turn tool flags, stop reason, and backfill tracking at turn/attempt boundaries. */
    private void resetTurnState() {
        turnHasToolUse = false;
        latestStopReason = null;
        rawStopReason = null;
        contentEmittedInTurn = false;
        turnUsageAccumulated = false;
        pendingToolsByContentIndex.clear();
    }

    /** Checks persisted open suspension batch for pending tool/external-call items. */
    private boolean hasPersistedToolSuspension() {
        Optional<SuspensionBatch> open = historyLookup.findOpenSuspension();
        return open.isPresent() && ProtocolJournalSupport.hasToolSuspension(open.get());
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
        if (ProtocolJournalSupport.isNonZero(accumulatedCallUsage)) {
            return accumulatedCallUsage;
        }
        if (ProtocolJournalSupport.isNonZero(accumulatedMessageUsage)) {
            return accumulatedMessageUsage;
        }
        return Usage.ZERO;
    }

    /** Extracts a thinking signature from the partial assistant snapshot at {@code contentIndex}. */
    private static String extractThinkingSignature(AssistantMessage partial, int contentIndex) {
        if (partial == null || contentIndex < 0 || contentIndex >= partial.content().size()) {
            return null;
        }
        ContentBlock block = partial.content().get(contentIndex);
        if (block instanceof ThinkingContent thinking) {
            return thinking.thinkingSignature();
        }
        return null;
    }

    /** Builds Anthropic's four-field usage object matching both {@code message_start} and {@code message_delta}. */
    static JsonObject buildUsageObject(Usage usage) {
        Usage safe = usage == null ? Usage.ZERO : usage;
        return JsonObject.builder()
                .put("input_tokens", safe.inputTokens())
                .put("cache_creation_input_tokens", safe.cacheWriteTokens())
                .put("cache_read_input_tokens", safe.cacheReadTokens())
                .put("output_tokens", safe.outputTokens())
                .build();
    }

    /** Extracts model name from a serialized {@code ModelRef} payload during journal replay. */
    private void extractModelFromPayload(JsonObject modelObject) {
        if (modelObject != null) {
            adoptModelIfDefault(modelObject.getString("model"));
        }
    }

    /** Adopts a runtime-routed model id only when the caller did not pin an explicit model override. */
    private void adoptModelIfDefault(String candidate) {
        if (options.modelId() != null && !options.modelId().isBlank()) {
            return;
        }
        if (candidate != null && !candidate.isBlank()) {
            modelId = candidate;
        }
    }

    /** Resolves initial model label from stream options or falls back to {@code "ja-agent"}. */
    private static String resolveInitialModelId(ProtocolStreamOptions options) {
        if (options.modelId() != null && !options.modelId().isBlank()) {
            return options.modelId();
        }
        return DEFAULT_MODEL;
    }

    /** Active open content-block state for strict paired start/delta/stop emission. */
    private enum OpenBlockKind {
        NONE,
        THINKING,
        TEXT,
        TOOL_USE
    }

    /** Buffered state for deferred or interleaved parallel tool calls awaiting wire emission. */
    private record PendingToolBlock(String id, String name, StringBuilder arguments) {
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
