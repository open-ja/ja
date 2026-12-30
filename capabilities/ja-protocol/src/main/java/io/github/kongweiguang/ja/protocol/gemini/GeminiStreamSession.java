/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.gemini;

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
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Stateful single-connection wire translation session emitting Google Gemini
 * {@code streamGenerateContent?alt=sse} frames.
 *
 * <p>Uses unnamed {@link WireFrame#data(String)} JSON frames with no {@code event:} header and no
 * {@code [DONE]} sentinel, enforces terminal-only {@code finishReason} alongside accumulated
 * multi-turn {@code usageMetadata}, and hydrates fast-model journal replays via
 * {@link WireHistoryLookup}.
 *
 * @author kongweiguang
 */
final class GeminiStreamSession implements WireTranslationSession {
    private static final String DEFAULT_MODEL = "ja-agent";

    private final JsonCodec codec;
    private final ProtocolStreamOptions options;
    private final WireSessionContext context;
    private final WireHistoryLookup historyLookup;

    private String modelVersion;
    private boolean terminated;
    private boolean contentEmittedInTurn;
    private boolean emittedAnyPart;
    private StopReason latestStopReason;
    private Usage accumulatedCallUsage = Usage.ZERO;
    private Usage accumulatedMessageUsage = Usage.ZERO;
    private boolean turnUsageAccumulated;
    private Usage authoritativeUsage;

    /**
     * Creates a stateful Gemini SSE session bound to a single delivery subscription.
     *
     * @param codec JSON serializer for Gemini wire payloads
     * @param options streaming options controlling model version, reasoning, and usage output
     * @param context immutable subscription coordinates
     */
    GeminiStreamSession(
            JsonCodec codec,
            ProtocolStreamOptions options,
            WireSessionContext context) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.options = Objects.requireNonNull(options, "options");
        this.context = Objects.requireNonNull(context, "context");
        this.historyLookup = context.historyLookup();
        this.modelVersion = resolveInitialModelVersion(options);
    }

    /** Translates one live {@link AgentEvent} into zero, one, or more unnamed Gemini SSE frames. */
    @Override
    public List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
        if (terminated || liveEvent == null) {
            return List.of();
        }
        AgentEvent event = liveEvent.event();
        List<WireFrame> frames = new ArrayList<>();
        if (event instanceof AgentEvent.TurnStarted turnStarted) {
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
        } else if (event instanceof AgentEvent.MessageStart messageStart) {
            if (messageStart.message() instanceof AssistantMessage assistant) {
                adoptModelIfDefault(assistant.model());
                resetTurnState();
            }
        } else if (event instanceof AgentEvent.MessageDelta messageDelta) {
            handleAssistantDelta(messageDelta.delta(), frames);
        } else if (event instanceof AgentEvent.MessageEnd messageEnd) {
            if (messageEnd.message() instanceof AssistantMessage assistant) {
                handleAssistantMessageEnd(assistant, frames);
            }
        } else if (event instanceof AgentEvent.DraftReset) {
            resetTurnState();
        } else if (event instanceof AgentEvent.ToolExecutionEnd toolEnd) {
            if (options.emitToolResultsAsText()) {
                String text = toolEnd.result().text();
                if (!text.isEmpty()) {
                    emitDeltaChunk(List.of(textPart(text)), frames);
                }
            }
        } else if (event instanceof AgentEvent.RunResumed) {
            // Resumed runs continue streaming toward their subsequent turns and final outcome.
            return frames;
        } else if (event instanceof AgentEvent.RunSuspended suspended) {
            if (ProtocolJournalSupport.isActiveWaitEvent(
                    RunState.SUSPENDED,
                    suspended.batchId(),
                    effectiveJournalCursor,
                    historyLookup)) {
                emitFinalChunk(frames);
            }
        } else if (event instanceof AgentEvent.RunPaused) {
            if (ProtocolJournalSupport.isActiveWaitEvent(
                    RunState.PAUSED, null, effectiveJournalCursor, historyLookup)) {
                emitFinalChunk(frames);
            }
        } else if (event instanceof AgentEvent.RunOutcomeUnknown unknown) {
            emitErrorFrame(
                    JaException.runOutcomeUnknown(
                            "Run outcome unknown for batch " + unknown.batchId()),
                    frames);
        } else if (event instanceof AgentEvent.RunCompleted completed) {
            handleRunCompleted(completed, frames);
        } else if (event instanceof AgentEvent.RunFailed failed) {
            emitErrorFrame(failed.error(), frames);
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
            case "turn.started", "model.call_started" -> {
                extractModelFromPayload(payload.getObject("model"));
                resetTurnState();
            }
            case "draft.reset" -> resetTurnState();
            case "model.call_ended" -> {
                extractModelFromPayload(payload.getObject("model"));
                Usage usage = ProtocolJournalSupport.parseUsageObject(payload.getObject("usage"));
                if (usage != null) {
                    accumulatedCallUsage = accumulatedCallUsage.plus(usage);
                }
            }
            case "message.end" -> replayMessageEnd(journalEvent, frames);
            case "run.resumed" -> {
                // Historical resume milestone; continue replaying subsequent turns.
            }
            case "run.completed" -> replayRunCompleted(frames);
            case "run.suspended" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.SUSPENDED,
                        payload.getString("batchId"),
                        journalEvent.cursor(),
                        historyLookup)) {
                    emitFinalChunk(frames);
                }
            }
            case "run.paused" -> {
                if (ProtocolJournalSupport.isActiveWaitEvent(
                        RunState.PAUSED, null, journalEvent.cursor(), historyLookup)) {
                    emitFinalChunk(frames);
                }
            }
            case "run.failed", "run.cancelled" -> emitErrorFrame(
                    ProtocolJournalSupport.reconstructFailure(journalEvent, historyLookup),
                    frames);
            case "run.outcome_unknown" -> emitErrorFrame(
                    ProtocolJournalSupport.reconstructOutcomeUnknown(journalEvent),
                    frames);
            default -> {
                // Other internal journal milestones have no Gemini wire representation.
            }
        }
        return frames;
    }

    /** Suppresses internal Ja gap frames so strict Gemini SSE parsers never see unknown objects. */
    @Override
    public List<WireFrame> onGap(
            RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        return List.of();
    }

    /** Emits an SSE comment keep-alive that Gemini clients ignore cleanly. */
    @Override
    public List<WireFrame> onHeartbeat() {
        if (terminated) {
            return List.of();
        }
        return List.of(WireFrame.comment("keep-alive"));
    }

    /** Emits the single terminal chunk carrying {@code finishReason} and {@code usageMetadata}. */
    @Override
    public List<WireFrame> onComplete(WireCompletionContext completionContext) {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        RunState state = completionContext == null ? null : completionContext.terminalOrWaitState();
        if (state == RunState.FAILED || state == RunState.CANCELLED) {
            emitErrorFrame(
                    ProtocolJournalSupport.reconstructFailureFromRun(state, historyLookup),
                    frames);
            return frames;
        }
        if (state == RunState.OUTCOME_UNKNOWN) {
            emitErrorFrame(JaException.runOutcomeUnknown("Run outcome unknown"), frames);
            return frames;
        }
        emitFinalChunk(frames);
        return frames;
    }

    /** Emits a Gemini JSON error chunk before transport error teardown. */
    @Override
    public List<WireFrame> onError(Throwable error) {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        emitErrorFrame(error, frames);
        return frames;
    }

    /** Routes provider-neutral {@link AssistantMessageEvent} updates into Gemini part chunks. */
    private void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        if (delta instanceof AssistantMessageEvent.Start start) {
            adoptModelIfDefault(start.partial().model());
            return;
        }
        if (delta instanceof AssistantMessageEvent.ThinkingDelta thinkingDelta) {
            if (options.includeReasoning() && !thinkingDelta.delta().isEmpty()) {
                emitDeltaChunk(List.of(thoughtPart(thinkingDelta.delta(), null)), frames);
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.ThinkingEnd thinkingEnd) {
            if (options.includeReasoning()) {
                String signature = extractThinkingSignature(
                        thinkingEnd.partial(), thinkingEnd.contentIndex());
                if (signature != null && !signature.isBlank()) {
                    emitDeltaChunk(List.of(thoughtSignatureOnlyPart(signature)), frames);
                }
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.TextDelta textDelta) {
            if (!textDelta.delta().isEmpty()) {
                emitDeltaChunk(List.of(textPart(textDelta.delta())), frames);
            }
            return;
        }
        if (delta instanceof AssistantMessageEvent.ToolCallEnd toolEnd) {
            emitDeltaChunk(List.of(functionCallPart(toolEnd.toolCall())), frames);
            return;
        }
        if (delta instanceof AssistantMessageEvent.Done done) {
            latestStopReason = done.reason();
            accumulateTurnMessageUsage(done.message().usage());
            adoptModelIfDefault(done.message().model());
        }
    }

    /** Captures authoritative message usage/stop reason and backfills parts if no deltas streamed. */
    private void handleAssistantMessageEnd(AssistantMessage assistant, List<WireFrame> frames) {
        adoptModelIfDefault(assistant.model());
        accumulateTurnMessageUsage(assistant.usage());
        latestStopReason = assistant.stopReason();
        if (!contentEmittedInTurn && !assistant.content().isEmpty()) {
            List<JsonValue> parts = GeminiProtocolAdapter.encodeAssistantParts(
                    assistant, options.includeReasoning());
            if (!parts.isEmpty()) {
                emitDeltaChunk(parts, frames);
            }
        }
    }

    /** Backfills final parts if nothing was streamed yet and emits the single terminal chunk. */
    private void handleRunCompleted(AgentEvent.RunCompleted completed, List<WireFrame> frames) {
        AssistantMessage finalMessage = completed.result().finalMessage();
        if (finalMessage != null) {
            adoptModelIfDefault(finalMessage.model());
            latestStopReason = finalMessage.stopReason();
        }
        if (ProtocolJournalSupport.isNonZero(completed.result().usage())) {
            authoritativeUsage = completed.result().usage();
        }
        if (!emittedAnyPart && finalMessage != null && !finalMessage.content().isEmpty()) {
            List<JsonValue> parts = GeminiProtocolAdapter.encodeAssistantParts(
                    finalMessage, options.includeReasoning());
            if (!parts.isEmpty()) {
                emitDeltaChunk(parts, frames);
            }
        } else if (!emittedAnyPart && completed.result().value() != null) {
            String fallback = String.valueOf(completed.result().value());
            if (!fallback.isEmpty()) {
                emitDeltaChunk(List.of(textPart(fallback)), frames);
            }
        }
        emitFinalChunk(frames);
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
            if (!emittedAnyPart) {
                Optional<AssistantMessage> finalAssistant =
                        ProtocolJournalSupport.hydrateFinalAssistantMessage(run, historyLookup);
                if (finalAssistant.isPresent()) {
                    handleAssistantMessageEnd(finalAssistant.get(), frames);
                }
            }
        }
        emitFinalChunk(frames);
    }

    /** Emits one intermediate candidate chunk strictly without {@code finishReason}. */
    private void emitDeltaChunk(List<JsonValue> parts, List<WireFrame> frames) {
        JsonObject candidate = JsonObject.builder()
                .put("content", JsonObject.builder()
                        .put("role", "model")
                        .put("parts", new JsonArray(parts))
                        .build())
                .put("index", 0)
                .build();
        JsonObject chunk = JsonObject.builder()
                .put("responseId", context.runKey().runId())
                .put("candidates", new JsonArray(List.of(candidate)))
                .put("modelVersion", modelVersion)
                .build();
        frames.add(WireFrame.data(codec.toJson(chunk)));
        contentEmittedInTurn = true;
        emittedAnyPart = true;
    }

    /** Emits the single terminal chunk carrying {@code finishReason} and {@code usageMetadata}. */
    private void emitFinalChunk(List<WireFrame> frames) {
        String finishReason = GeminiProtocolAdapter.mapFinishReason(latestStopReason);
        JsonObject candidate = JsonObject.builder()
                .put("content", JsonObject.builder()
                        .put("role", "model")
                        .put("parts", new JsonArray(List.of()))
                        .build())
                .put("index", 0)
                .put("finishReason", finishReason)
                .build();
        JsonObject.Builder chunk = JsonObject.builder()
                .put("responseId", context.runKey().runId())
                .put("candidates", new JsonArray(List.of(candidate)));
        if (options.includeUsage()) {
            chunk.put("usageMetadata", GeminiProtocolAdapter.buildUsageMetadata(resolveFinalUsage()));
        }
        chunk.put("modelVersion", modelVersion);
        frames.add(WireFrame.data(codec.toJson(chunk.build())));
        terminated = true;
    }

    /** Emits a Gemini error JSON frame and marks the session terminated. */
    private void emitErrorFrame(Throwable error, List<WireFrame> frames) {
        frames.add(WireFrame.data(GeminiProtocolAdapter.encodeError(error, codec)));
        terminated = true;
    }

    /** Resets per-turn stop reason, backfill, and message-usage tracking at turn/attempt boundaries. */
    private void resetTurnState() {
        contentEmittedInTurn = false;
        latestStopReason = null;
        turnUsageAccumulated = false;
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

    /** Builds a plain Gemini text part. */
    static JsonObject textPart(String text) {
        return JsonObject.builder().put("text", text).build();
    }

    /** Builds a Gemini thought part with optional replay signature. */
    static JsonObject thoughtPart(String text, String thoughtSignature) {
        JsonObject.Builder part = JsonObject.builder()
                .put("text", text)
                .put("thought", true);
        if (thoughtSignature != null && !thoughtSignature.isBlank()) {
            part.put("thoughtSignature", thoughtSignature);
        }
        return part.build();
    }

    /**
     * Builds a signature-only thought part carrying {@code "text": ""} so it round-trips cleanly
     * through {@link GeminiGenerateRequest} and {@code GoogleGeminiProvider}.
     */
    private static JsonObject thoughtSignatureOnlyPart(String thoughtSignature) {
        return JsonObject.builder()
                .put("text", "")
                .put("thought", true)
                .put("thoughtSignature", thoughtSignature)
                .build();
    }

    /** Builds a Gemini {@code functionCall} part preserving call id and optional thought signature. */
    static JsonObject functionCallPart(ToolCall call) {
        JsonObject.Builder functionCall = JsonObject.builder()
                .put("name", call.name())
                .put("args", call.arguments());
        if (!call.id().isBlank()) {
            functionCall.put("id", call.id());
        }
        JsonObject.Builder part = JsonObject.builder()
                .put("functionCall", functionCall.build());
        if (call.thoughtSignature() != null && !call.thoughtSignature().isBlank()) {
            part.put("thoughtSignature", call.thoughtSignature());
        }
        return part.build();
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

    /** Extracts model name from a serialized {@code ModelRef} payload during journal replay. */
    private void extractModelFromPayload(JsonObject modelObject) {
        if (modelObject != null) {
            adoptModelIfDefault(modelObject.getString("model"));
        }
    }

    /** Adopts runtime-routed model version only when no explicit model override was pinned. */
    private void adoptModelIfDefault(String candidate) {
        if (options.modelId() != null && !options.modelId().isBlank()) {
            return;
        }
        if (candidate != null && !candidate.isBlank()) {
            modelVersion = candidate;
        }
    }

    /** Resolves initial model version from options or falls back to {@code "ja-agent"}. */
    private static String resolveInitialModelVersion(ProtocolStreamOptions options) {
        if (options.modelId() != null && !options.modelId().isBlank()) {
            return options.modelId();
        }
        return DEFAULT_MODEL;
    }
}
