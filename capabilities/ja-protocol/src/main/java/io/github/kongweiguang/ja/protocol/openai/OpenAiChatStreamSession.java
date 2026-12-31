/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.openai;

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
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Stateful single-connection {@link WireTranslationSession} encoding OpenAI Chat Completions SSE.
 *
 * <p>Driven serially on {@code EventDelivery}'s dedicated subscription writer thread, so internal
 * per-stream state requires no synchronization. Enforces OpenAI wire invariants:
 * <ul>
 *   <li>All JSON chunks emit as unnamed {@link WireFrame.Kind#DATA} frames without {@code event:}.</li>
 *   <li>{@code delta.role = "assistant"} is emitted strictly on the first delta chunk only.</li>
 *   <li>Tool calls receive monotonic zero-based indices with {@code id}/{@code type}/{@code name}
 *       emitted once at start, argument deltas carrying only {@code index} + {@code arguments},
 *       and zero-arg {@link AssistantMessageEvent.ToolCallEnd} backfilling {@code "{}"}.</li>
 *   <li>Per-turn tool-call flags reset cleanly across turns so multi-turn tool loops ending with
 *       final text emit {@code finish_reason = "stop"}.</li>
 *   <li>Fast-model journal replay hydrates persisted assistant messages, runs, and open
 *       suspensions via {@link WireHistoryLookup} so late subscribers never lose content.</li>
 * </ul>
 *
 * @author kongweiguang
 */
final class OpenAiChatStreamSession implements WireTranslationSession {
    private static final String DONE_SENTINEL = "[DONE]";
    private static final String DEFAULT_MODEL = "ja-agent";

    private final JsonCodec codec;
    private final ProtocolStreamOptions options;
    private final WireHistoryLookup historyLookup;
    private final String completionId;
    private final long createdEpochSec;
    private final Map<Integer, Integer> toolIndexByContentIndex = new LinkedHashMap<>();
    private final Set<Integer> toolArgsEmittedByContentIndex = new LinkedHashSet<>();
    private final Map<Integer, StringBuilder> deferredToolArgsByContentIndex = new LinkedHashMap<>();

    private String modelId;
    private int nextToolIndex;
    private boolean roleEmitted;
    private boolean turnHasToolCalls;
    private boolean contentEmittedInTurn;
    private boolean anyContentEmitted;
    private boolean openToolSuspension;
    private boolean finished;
    private boolean doneSent;
    private StopReason lastStopReason;
    private Usage accumulatedUsage = Usage.ZERO;
    private Usage accumulatedMessageUsage = Usage.ZERO;
    private boolean turnUsageAccumulated;
    private Usage authoritativeUsage;

    OpenAiChatStreamSession(
            JsonCodec codec, WireSessionContext context, ProtocolStreamOptions options) {
        this.codec = Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(context, "context");
        this.options = Objects.requireNonNull(options, "options");
        this.historyLookup = context.historyLookup();
        this.completionId = "chatcmpl-" + context.runKey().runId();
        this.createdEpochSec = Instant.now().getEpochSecond();
        this.modelId = options.modelId();
    }

    @Override
    public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
        if (doneSent || liveEvent == null) {
            return List.of();
        }
        AgentEvent event = liveEvent.event();
        return switch (event) {
            case AgentEvent.TurnStarted e -> {
                updateModel(e.model().model());
                resetTurnState();
                yield List.of();
            }
            case AgentEvent.ModelCallStarted e -> {
                updateModel(e.model().model());
                resetTurnState();
                yield List.of();
            }
            case AgentEvent.DraftReset ignored -> {
                resetTurnState();
                yield List.of();
            }
            case AgentEvent.MessageStart e -> {
                if (e.message() instanceof AssistantMessage assistant) {
                    updateModel(assistant.model());
                    resetTurnState();
                }
                yield List.of();
            }
            case AgentEvent.MessageDelta e -> handleAssistantDelta(e.delta());
            case AgentEvent.MessageEnd e -> handleLiveMessageEnd(e);
            case AgentEvent.ToolExecutionEnd e -> handleToolExecutionEnd(e);
            case AgentEvent.ModelCallEnded e -> {
                updateModel(e.model().model());
                if (e.usage() != null) {
                    accumulatedUsage = accumulatedUsage.plus(e.usage());
                }
                if (e.stopReason() != null) {
                    StopReason parsed = ProtocolJournalSupport.tryParseStopReason(e.stopReason());
                    if (parsed != null) {
                        lastStopReason = parsed;
                    }
                }
                yield List.of();
            }
            case AgentEvent.SuspensionOpened e -> {
                if (ProtocolJournalSupport.hasToolSuspension(e.batch())) {
                    openToolSuspension = true;
                }
                yield List.of();
            }
            case AgentEvent.RunResumed ignored -> {
                openToolSuspension = false;
                yield List.of();
            }
            case AgentEvent.RunCompleted e -> handleLiveRunCompleted(e);
            case AgentEvent.RunSuspended e -> {
                if (!ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.SUSPENDED, e.batchId(), effectiveJournalCursor, historyLookup)) {
                    openToolSuspension = false;
                    yield List.of();
                }
                yield emitFinishAndDone(resolveSuspendedFinishReason());
            }
            case AgentEvent.RunPaused ignored -> {
                if (!ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, effectiveJournalCursor, historyLookup)) {
                    yield List.of();
                }
                yield emitFinishAndDone("stop");
            }
            case AgentEvent.RunOutcomeUnknown e -> emitErrorAndDone(
                    JaException.runOutcomeUnknown("Run outcome unknown for batch " + e.batchId()));
            case AgentEvent.RunFailed e -> handleRunFailed(e.error(), e.terminalState());
            default -> List.of();
        };
    }

    @Override
    public List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
        if (doneSent || journalEvent == null) {
            return List.of();
        }
        JsonObject payload = journalEvent.payload();
        return switch (journalEvent.eventType()) {
            case "turn.started", "model.call_started" -> {
                extractModelFromPayload(payload.getObject("model"));
                resetTurnState();
                yield List.of();
            }
            case "draft.reset" -> {
                resetTurnState();
                yield List.of();
            }
            case "model.call_ended" -> {
                extractModelFromPayload(payload.getObject("model"));
                Usage usage = ProtocolJournalSupport.parseUsageObject(payload.getObject("usage"));
                if (usage != null) {
                    accumulatedUsage = accumulatedUsage.plus(usage);
                }
                yield List.of();
            }
            case "message.end" -> replayMessageEnd(journalEvent);
            case "suspension.opened" -> {
                Optional<SuspensionBatch> batch =
                        ProtocolJournalSupport.hydrateMatchingOpenSuspension(
                                journalEvent, historyLookup);
                if (batch.isPresent() && ProtocolJournalSupport.hasToolSuspension(batch.get())) {
                    openToolSuspension = true;
                }
                yield List.of();
            }
            case "run.resumed" -> {
                openToolSuspension = false;
                yield List.of();
            }
            case "run.completed" -> replayRunCompleted();
            case "run.suspended" -> {
                if (!ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.SUSPENDED,
                        payload.getString("batchId"),
                        journalEvent.cursor(),
                        historyLookup)) {
                    openToolSuspension = false;
                    yield List.of();
                }
                yield emitFinishAndDone(resolveSuspendedFinishReason());
            }
            case "run.paused" -> {
                if (!ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, journalEvent.cursor(), historyLookup)) {
                    yield List.of();
                }
                yield emitFinishAndDone("stop");
            }
            case "run.cancelled" -> emitFinishAndDone("stop");
            case "run.failed" -> handleRunFailed(
                    ProtocolJournalSupport.reconstructFailure(journalEvent, historyLookup),
                    RunState.FAILED);
            case "run.outcome_unknown" -> emitErrorAndDone(
                    ProtocolJournalSupport.reconstructOutcomeUnknown(journalEvent));
            default -> List.of();
        };
    }

    @Override
    public List<WireFrame> onGap(
            RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        if (doneSent) {
            return List.of();
        }
        String safeReason = reason == null || reason.isBlank() ? "gap" : reason;
        return List.of(WireFrame.comment("stream-gap: " + safeReason));
    }

    @Override
    public List<WireFrame> onHeartbeat() {
        if (doneSent) {
            return List.of();
        }
        return List.of(WireFrame.comment("keep-alive"));
    }

    @Override
    public List<WireFrame> onComplete(WireCompletionContext context) {
        if (doneSent) {
            return List.of();
        }
        if (finished) {
            doneSent = true;
            return List.of(WireFrame.rawData(DONE_SENTINEL));
        }
        RunState state = context == null ? null : context.terminalOrWaitState();
        if (state == RunState.FAILED) {
            return handleRunFailed(
                    ProtocolJournalSupport.reconstructFailureFromRun(RunState.FAILED, historyLookup),
                    RunState.FAILED);
        }
        if (state == RunState.OUTCOME_UNKNOWN) {
            return emitErrorAndDone(JaException.runOutcomeUnknown("Run outcome unknown"));
        }
        String finishReason;
        if (state == RunState.SUSPENDED) {
            finishReason = resolveSuspendedFinishReason();
        } else {
            finishReason = OpenAiChatProtocolAdapter.mapStopReason(lastStopReason, turnHasToolCalls);
        }
        return emitFinishAndDone(finishReason);
    }

    @Override
    public List<WireFrame> onError(Throwable error) {
        return emitErrorAndDone(error);
    }

    /** Translates one streaming {@link AssistantMessageEvent} into zero or one OpenAI chunk. */
    private List<WireFrame> handleAssistantDelta(AssistantMessageEvent delta) {
        return switch (delta) {
            case AssistantMessageEvent.TextDelta d -> {
                if (d.delta().isEmpty()) {
                    yield List.of();
                }
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                yield List.of(deltaChunk(newDeltaBuilder().put("content", d.delta()).build()));
            }
            case AssistantMessageEvent.ThinkingDelta d -> {
                if (!options.includeReasoning() || d.delta().isEmpty()) {
                    yield List.of();
                }
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                yield List.of(deltaChunk(
                        newDeltaBuilder().put("reasoning_content", d.delta()).build()));
            }
            case AssistantMessageEvent.ToolCallStart d -> {
                if (d.toolCallId() == null || d.toolCallId().isBlank()
                        || d.toolName() == null || d.toolName().isBlank()) {
                    deferredToolArgsByContentIndex.computeIfAbsent(
                            d.contentIndex(), ignored -> new StringBuilder());
                    yield List.of();
                }
                int openAiIndex = nextToolIndex++;
                toolIndexByContentIndex.put(d.contentIndex(), openAiIndex);
                toolArgsEmittedByContentIndex.remove(d.contentIndex());
                turnHasToolCalls = true;
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                JsonObject toolCallEntry = JsonObject.builder()
                        .put("index", openAiIndex)
                        .put("id", d.toolCallId())
                        .put("type", "function")
                        .put("function", JsonObject.builder()
                                .put("name", d.toolName())
                                .put("arguments", "")
                                .build())
                        .build();
                yield List.of(deltaChunk(
                        newDeltaBuilder().put("tool_calls", JsonArray.of(toolCallEntry)).build()));
            }
            case AssistantMessageEvent.ToolCallDelta d -> {
                if (d.delta().isEmpty()) {
                    yield List.of();
                }
                Integer openAiIndex = toolIndexByContentIndex.get(d.contentIndex());
                if (openAiIndex == null) {
                    deferredToolArgsByContentIndex.computeIfAbsent(
                            d.contentIndex(), ignored -> new StringBuilder()).append(d.delta());
                    yield List.of();
                }
                toolArgsEmittedByContentIndex.add(d.contentIndex());
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                JsonObject toolCallDelta = JsonObject.builder()
                        .put("index", openAiIndex)
                        .put("function", JsonObject.builder()
                                .put("arguments", d.delta())
                                .build())
                        .build();
                yield List.of(deltaChunk(
                        newDeltaBuilder().put("tool_calls", JsonArray.of(toolCallDelta)).build()));
            }
            case AssistantMessageEvent.ToolCallEnd d -> handleToolCallEnd(d);
            case AssistantMessageEvent.Done d -> {
                lastStopReason = d.reason();
                updateModel(d.message().model());
                accumulateTurnMessageUsage(d.message().usage());
                yield List.of();
            }
            case AssistantMessageEvent.Error d -> {
                lastStopReason = d.reason();
                yield List.of();
            }
            default -> List.of();
        };
    }

    /**
     * Backfills serialized JSON arguments (including {@code "{}"} for zero-arg tools) when no
     * {@link AssistantMessageEvent.ToolCallDelta} preceded {@link AssistantMessageEvent.ToolCallEnd}.
     */
    private List<WireFrame> handleToolCallEnd(AssistantMessageEvent.ToolCallEnd end) {
        if (toolArgsEmittedByContentIndex.contains(end.contentIndex())) {
            return List.of();
        }
        ToolCall toolCall = end.toolCall();
        StringBuilder deferred = deferredToolArgsByContentIndex.remove(end.contentIndex());
        String encodedArgs = deferred != null && !deferred.isEmpty()
                ? deferred.toString()
                : encodeToolArguments(toolCall);
        Integer existingIndex = toolIndexByContentIndex.get(end.contentIndex());
        toolArgsEmittedByContentIndex.add(end.contentIndex());
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        if (existingIndex != null) {
            JsonObject toolCallDelta = JsonObject.builder()
                    .put("index", existingIndex)
                    .put("function", JsonObject.builder()
                            .put("arguments", encodedArgs)
                            .build())
                    .build();
            return List.of(deltaChunk(
                    newDeltaBuilder().put("tool_calls", JsonArray.of(toolCallDelta)).build()));
        }
        int openAiIndex = nextToolIndex++;
        toolIndexByContentIndex.put(end.contentIndex(), openAiIndex);
        turnHasToolCalls = true;
        JsonObject fullEntry = JsonObject.builder()
                .put("index", openAiIndex)
                .put("id", toolCall.id())
                .put("type", "function")
                .put("function", JsonObject.builder()
                        .put("name", toolCall.name())
                        .put("arguments", encodedArgs)
                        .build())
                .build();
        return List.of(deltaChunk(
                newDeltaBuilder().put("tool_calls", JsonArray.of(fullEntry)).build()));
    }

    /** Backfills full assistant blocks if live {@code MessageEnd} arrives without prior deltas. */
    private List<WireFrame> handleLiveMessageEnd(AgentEvent.MessageEnd event) {
        if (!(event.message() instanceof AssistantMessage assistant)) {
            return List.of();
        }
        updateModel(assistant.model());
        lastStopReason = assistant.stopReason();
        accumulateTurnMessageUsage(assistant.usage());
        if (contentEmittedInTurn || assistant.content().isEmpty()) {
            return List.of();
        }
        return emitAssistantMessageBlocks(assistant);
    }

    /** Backfills final message if nothing streamed yet, updates authoritative usage, and finishes. */
    private List<WireFrame> handleLiveRunCompleted(AgentEvent.RunCompleted event) {
        List<WireFrame> frames = new ArrayList<>();
        AssistantMessage finalMessage = event.result().finalMessage();
        if (finalMessage != null) {
            updateModel(finalMessage.model());
        }
        authoritativeUsage = event.result().usage();
        if (!anyContentEmitted) {
            if (finalMessage != null && !finalMessage.content().isEmpty()) {
                frames.addAll(emitAssistantMessageBlocks(finalMessage));
            } else if (event.result().value() != null) {
                String fallback = String.valueOf(event.result().value());
                if (!fallback.isEmpty()) {
                    contentEmittedInTurn = true;
                    anyContentEmitted = true;
                    frames.add(deltaChunk(newDeltaBuilder().put("content", fallback).build()));
                }
            }
        }
        StopReason reason = finalMessage != null ? finalMessage.stopReason() : lastStopReason;
        String finishReason = OpenAiChatProtocolAdapter.mapStopReason(reason, turnHasToolCalls);
        frames.addAll(emitFinishAndDone(finishReason));
        return frames;
    }

    /** Hydrates a replayed {@code message.end} milestone via {@link WireHistoryLookup}. */
    private List<WireFrame> replayMessageEnd(JournalEvent journalEvent) {
        if (contentEmittedInTurn) {
            return List.of();
        }
        Optional<AssistantMessage> hydrated =
                ProtocolJournalSupport.hydrateAssistantMessage(journalEvent, historyLookup);
        if (hydrated.isPresent()) {
            AssistantMessage assistant = hydrated.get();
            updateModel(assistant.model());
            lastStopReason = assistant.stopReason();
            accumulateTurnMessageUsage(assistant.usage());
            return emitAssistantMessageBlocks(assistant);
        }
        return List.of();
    }

    /** Hydrates final message and authoritative usage on replayed {@code run.completed}. */
    private List<WireFrame> replayRunCompleted() {
        List<WireFrame> frames = new ArrayList<>();
        Optional<StoredRun> storedRun = historyLookup.findRun();
        if (storedRun.isPresent()) {
            StoredRun run = storedRun.get();
            updateModel(run.profile().defaultModel().model());
            if (ProtocolJournalSupport.isNonZero(run.accounting().consumedUsage())) {
                authoritativeUsage = run.accounting().consumedUsage();
            }
            if (!anyContentEmitted) {
                Optional<AssistantMessage> finalAssistant =
                        ProtocolJournalSupport.hydrateFinalAssistantMessage(run, historyLookup);
                if (finalAssistant.isPresent()) {
                    AssistantMessage assistant = finalAssistant.get();
                    updateModel(assistant.model());
                    lastStopReason = assistant.stopReason();
                    accumulateTurnMessageUsage(assistant.usage());
                    frames.addAll(emitAssistantMessageBlocks(assistant));
                }
            }
        }
        frames.addAll(emitFinishAndDone(
                OpenAiChatProtocolAdapter.mapStopReason(lastStopReason, turnHasToolCalls)));
        return frames;
    }

    /** Emits OpenAI delta chunks for all visible blocks of an authoritative {@link AssistantMessage}. */
    private List<WireFrame> emitAssistantMessageBlocks(AssistantMessage assistant) {
        List<WireFrame> frames = new ArrayList<>();
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (options.includeReasoning()
                        && !thinking.redacted()
                        && !thinking.thinking().isEmpty()) {
                    contentEmittedInTurn = true;
                    anyContentEmitted = true;
                    frames.add(deltaChunk(
                            newDeltaBuilder().put("reasoning_content", thinking.thinking()).build()));
                }
            } else if (block instanceof TextContent text) {
                if (!text.text().isEmpty()) {
                    contentEmittedInTurn = true;
                    anyContentEmitted = true;
                    frames.add(deltaChunk(newDeltaBuilder().put("content", text.text()).build()));
                }
            } else if (block instanceof ToolCall call) {
                int openAiIndex = nextToolIndex++;
                turnHasToolCalls = true;
                contentEmittedInTurn = true;
                anyContentEmitted = true;
                JsonObject entry = JsonObject.builder()
                        .put("index", openAiIndex)
                        .put("id", call.id())
                        .put("type", "function")
                        .put("function", JsonObject.builder()
                                .put("name", call.name())
                                .put("arguments", encodeToolArguments(call))
                                .build())
                        .build();
                frames.add(deltaChunk(
                        newDeltaBuilder().put("tool_calls", JsonArray.of(entry)).build()));
            }
        }
        return frames;
    }

    /** Optionally surfaces tool execution output as assistant text when explicitly configured. */
    private List<WireFrame> handleToolExecutionEnd(AgentEvent.ToolExecutionEnd event) {
        if (!options.emitToolResultsAsText()) {
            return List.of();
        }
        String text = event.result().text();
        if (text.isEmpty()) {
            return List.of();
        }
        String rendered = "\n[" + event.toolName() + "] " + text + "\n";
        contentEmittedInTurn = true;
        anyContentEmitted = true;
        return List.of(deltaChunk(newDeltaBuilder().put("content", rendered).build()));
    }

    /** Maps run failures/cancellations to content_filter finish, stop finish, or OpenAI error. */
    private List<WireFrame> handleRunFailed(JaException error, RunState terminalState) {
        if (terminalState == RunState.CANCELLED) {
            return emitFinishAndDone("stop");
        }
        if (error != null && error.errorCode() == JaErrorCode.EXECUTION_REJECTED) {
            return emitFinishAndDone("content_filter");
        }
        return emitErrorAndDone(error);
    }

    /** Emits a redacted OpenAI error JSON frame followed by {@code [DONE]} exactly once. */
    private List<WireFrame> emitErrorAndDone(Throwable error) {
        if (doneSent) {
            return List.of();
        }
        finished = true;
        doneSent = true;
        return List.of(
                WireFrame.data(OpenAiChatProtocolAdapter.encodeErrorJson(codec, error)),
                WireFrame.rawData(DONE_SENTINEL));
    }

    /** Resolves suspended finish_reason checking both streamed tool calls and persisted suspensions. */
    private String resolveSuspendedFinishReason() {
        if (turnHasToolCalls || openToolSuspension) {
            return "tool_calls";
        }
        Optional<SuspensionBatch> openBatch = historyLookup.findOpenSuspension();
        if (openBatch.isPresent() && ProtocolJournalSupport.hasToolSuspension(openBatch.get())) {
            openToolSuspension = true;
            return "tool_calls";
        }
        return "stop";
    }

    /** Emits finish chunk, optional trailing usage chunk, and {@code [DONE]} exactly once. */
    private List<WireFrame> emitFinishAndDone(String finishReason) {
        if (doneSent) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(3);
        if (!finished) {
            finished = true;
            JsonObject finishChoice = JsonObject.builder()
                    .put("index", 0L)
                    .put("delta", JsonObject.empty())
                    .put("finish_reason", finishReason)
                    .build();
            frames.add(WireFrame.data(codec.toJson(chunkEnvelope(JsonArray.of(finishChoice), null))));
            if (options.includeUsage()) {
                Usage usage = resolveFinalUsage();
                frames.add(WireFrame.data(codec.toJson(
                        chunkEnvelope(JsonArray.of(), OpenAiChatProtocolAdapter.encodeUsage(usage)))));
            }
        }
        doneSent = true;
        frames.add(WireFrame.rawData(DONE_SENTINEL));
        return frames;
    }

    /** Resets per-turn tool tracking, stop reason, and backfill flags at turn or retry boundaries. */
    private void resetTurnState() {
        toolIndexByContentIndex.clear();
        toolArgsEmittedByContentIndex.clear();
        deferredToolArgsByContentIndex.clear();
        turnHasToolCalls = false;
        contentEmittedInTurn = false;
        lastStopReason = null;
        turnUsageAccumulated = false;
    }

    /** Accumulates message-level turn usage once per turn without double-counting Done+MessageEnd. */
    private void accumulateTurnMessageUsage(Usage candidate) {
        if (!turnUsageAccumulated && ProtocolJournalSupport.isNonZero(candidate)) {
            accumulatedMessageUsage = accumulatedMessageUsage.plus(candidate);
            turnUsageAccumulated = true;
        }
    }

    /** Serializes tool call arguments guaranteeing valid non-empty JSON ({@code "{}"} when empty). */
    private String encodeToolArguments(ToolCall toolCall) {
        return toolCall.arguments().size() == 0 ? "{}" : codec.toJson(toolCall.arguments());
    }

    /** Creates a delta builder stamping {@code role = "assistant"} strictly on the first chunk. */
    private JsonObject.Builder newDeltaBuilder() {
        JsonObject.Builder delta = JsonObject.builder();
        if (!roleEmitted) {
            delta.put("role", "assistant");
            roleEmitted = true;
        }
        return delta;
    }

    /** Wraps one non-terminal choice delta in the standard {@code chat.completion.chunk} frame. */
    private WireFrame deltaChunk(JsonObject delta) {
        JsonObject choice = JsonObject.builder()
                .put("index", 0L)
                .put("delta", delta)
                .putNull("finish_reason")
                .build();
        return WireFrame.data(codec.toJson(chunkEnvelope(JsonArray.of(choice), null)));
    }

    /** Builds the outer OpenAI {@code chat.completion.chunk} envelope with optional usage. */
    private JsonObject chunkEnvelope(JsonArray choices, JsonObject usage) {
        JsonObject.Builder root = JsonObject.builder()
                .put("id", completionId)
                .put("object", "chat.completion.chunk")
                .put("created", createdEpochSec)
                .put("model", effectiveModel())
                .put("choices", choices);
        if (usage != null) {
            root.put("usage", usage);
        }
        return root.build();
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

    /** Adopts runtime model metadata only when caller options did not pin an explicit model id. */
    private void updateModel(String candidate) {
        if (options.modelId() == null && candidate != null && !candidate.isBlank()) {
            this.modelId = candidate;
        }
    }

    /** Extracts model name from a serialized {@code ModelRef} payload during journal replay. */
    private void extractModelFromPayload(JsonObject modelObject) {
        if (modelObject != null) {
            updateModel(modelObject.getString("model"));
        }
    }

    /** Returns the resolved model identifier stamped on outbound OpenAI chunks. */
    private String effectiveModel() {
        return modelId != null ? modelId : DEFAULT_MODEL;
    }
}
