/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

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
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * Shared stateful base class for {@code ja-protocol} {@link WireTranslationSession} implementations.
 *
 * <p>Consolidates live and replayed event dispatch, terminal latching, turn/draft reset, multi-turn
 * usage accumulation, model-ID tracking, active-wait checks, durable history hydration, and
 * deferred blank-ID/interleaved tool-call buffering so subclasses contain only wire formatting.
 *
 * @author kongweiguang
 */
public abstract class AbstractProtocolStreamSession implements WireTranslationSession {
    /** Default model label used when neither options nor runtime events supply a model ID. */
    protected static final String DEFAULT_MODEL = "ja-agent";
    /** Terminal SSE raw data sentinel used by OpenAI Chat Completions and Vercel AI SDK streams. */
    protected static final String DONE_SENTINEL = "[DONE]";

    private final WireSessionContext context;
    private final WireHistoryLookup historyLookup;
    private final ProtocolStreamOptions options;
    private final JsonCodec codec;

    private String modelId;
    private boolean terminated;
    private boolean contentEmittedInTurn;
    private boolean anyContentEmitted;
    private StopReason latestStopReason;
    private String rawStopReason;
    private Usage accumulatedCallUsage = Usage.ZERO;
    private Usage accumulatedMessageUsage = Usage.ZERO;
    private boolean turnUsageAccumulated;
    private Usage authoritativeUsage;
    private boolean openToolSuspension;
    private final Map<String, SuspensionBatch> pendingSuspensions = new LinkedHashMap<>();
    private final DeferredToolCallTracker deferredToolCalls = new DeferredToolCallTracker();

    /** Initializes a stateful single-connection stream session. */
    protected AbstractProtocolStreamSession(
            WireSessionContext context, ProtocolStreamOptions options, JsonCodec codec) {
        this.context = Objects.requireNonNull(context, "context");
        this.historyLookup = context.historyLookup();
        this.options = Objects.requireNonNull(options, "options");
        this.codec = Objects.requireNonNull(codec, "codec");
        this.modelId = isBlank(options.modelId()) ? DEFAULT_MODEL : options.modelId();
    }

    @Override
    public final List<WireFrame> onOpen() {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(1);
        ensureStarted(frames);
        return frames;
    }

    @Override
    public final List<WireFrame> onLiveEvent(LiveRunEvent liveEvent, long effectiveJournalCursor) {
        if (terminated || liveEvent == null) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        dispatchLiveEvent(liveEvent.event(), effectiveJournalCursor, frames);
        return frames;
    }

    @Override
    public final List<WireFrame> onReplayedJournal(JournalEvent journalEvent, long streamEpoch) {
        if (terminated || journalEvent == null) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        dispatchReplayedEvent(journalEvent, frames);
        return frames;
    }

    @Override
    public List<WireFrame> onGap(
            RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        return List.of();
    }

    @Override
    public List<WireFrame> onHeartbeat() {
        return terminated ? List.of() : List.of(WireFrame.comment("keep-alive"));
    }

    @Override
    public final List<WireFrame> onComplete(WireCompletionContext completionContext) {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        handleComplete(completionContext, frames);
        return frames;
    }

    @Override
    public final List<WireFrame> onError(Throwable error) {
        if (terminated) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>();
        handleTerminalError(error, RunState.FAILED, frames);
        return frames;
    }

    private void dispatchLiveEvent(AgentEvent event, long cursor, List<WireFrame> frames) {
        switch (event) {
            case AgentEvent.RunStarted ignored -> ensureStarted(frames);
            case AgentEvent.TurnStarted e -> {
                adoptModelIfDefault(e.model().model());
                handleTurnStarted(e, frames);
            }
            case AgentEvent.ModelCallStarted e -> {
                adoptModelIfDefault(e.model().model());
                handleModelCallStarted(frames);
            }
            case AgentEvent.ModelCallEnded e -> {
                adoptModelIfDefault(e.model().model());
                accumulateCallUsage(e.usage());
                if (!isBlank(e.stopReason())) {
                    rawStopReason = e.stopReason();
                }
                handleModelCallEnded(e, frames);
            }
            case AgentEvent.MessageStart e -> {
                if (e.message() instanceof AssistantMessage assistant) {
                    adoptModelIfDefault(assistant.model());
                    handleAssistantMessageStart(frames);
                }
            }
            case AgentEvent.MessageDelta e -> handleAssistantDelta(e.delta(), frames);
            case AgentEvent.MessageEnd e -> {
                if (e.message() instanceof AssistantMessage assistant) {
                    handleAssistantMessageEnd(assistant, frames);
                }
            }
            case AgentEvent.DraftReset ignored -> handleDraftReset(frames);
            case AgentEvent.ToolExecutionStart e -> handleToolExecutionStart(e, frames);
            case AgentEvent.ToolExecutionEnd e -> handleToolExecutionEnd(e, frames);
            case AgentEvent.TurnEnd e -> handleTurnEnd(e, frames);
            case AgentEvent.SuspensionOpened e -> recordSuspensionOpened(e.batch(), frames);
            case AgentEvent.RunResumed ignored -> {
                pendingSuspensions.clear();
                openToolSuspension = false;
            }
            case AgentEvent.RunSuspended e -> {
                if (isActiveWaitEvent(RunState.SUSPENDED, e.batchId(), cursor)) {
                    handleRunSuspended(e.batchId(), frames);
                } else {
                    if (e.batchId() != null) {
                        pendingSuspensions.remove(e.batchId());
                    }
                    openToolSuspension = false;
                }
            }
            case AgentEvent.RunPaused e -> {
                if (isActiveWaitEvent(RunState.PAUSED, null, cursor)) {
                    handleRunPaused(e.actor(), e.reason(), frames);
                }
            }
            case AgentEvent.RunOutcomeUnknown e ->
                    handleRunOutcomeUnknown("Run outcome unknown for batch " + e.batchId(), frames);
            case AgentEvent.GuardrailTriggered e -> handleGuardrailTriggered(e, frames);
            case AgentEvent.LoopGuardTriggered e -> handleLoopGuardTriggered(e, frames);
            case AgentEvent.SubRunEventForwarded e -> handleSubRunEventForwarded(e, frames);
            case AgentEvent.SubRunEnded e -> handleSubRunEnded(e, frames);
            case AgentEvent.RunCompleted e -> handleLiveRunCompleted(e, frames);
            case AgentEvent.RunFailed e -> handleTerminalError(e.error(), e.terminalState(), frames);
            default -> {
                // Other lifecycle milestones have no wire representation by default.
            }
        }
    }

    private void dispatchReplayedEvent(JournalEvent event, List<WireFrame> frames) {
        Map<String, Object> payload = event.payload();
        switch (event.eventType()) {
            case "run.started" -> ensureStarted(frames);
            case "turn.started" -> {
                extractModelFromPayload(JsonMaps.getObject(payload, "model"));
                handleReplayedTurnStarted(payload, frames);
            }
            case "model.call_started" -> {
                extractModelFromPayload(JsonMaps.getObject(payload, "model"));
                handleReplayedTurnOrCallStarted(frames);
            }
            case "draft.reset" -> handleDraftReset(frames);
            case "model.call_ended" -> {
                extractModelFromPayload(JsonMaps.getObject(payload, "model"));
                accumulateCallUsage(ProtocolJournalSupport.parseUsageObject(JsonMaps.getObject(payload, "usage")));
                String replayedStopReason = JsonMaps.getString(payload, "stopReason");
                if (!isBlank(replayedStopReason)) {
                    rawStopReason = replayedStopReason;
                }
            }
            case "message.end" -> {
                if (!contentEmittedInTurn) {
                    ProtocolJournalSupport.hydrateAssistantMessage(event, historyLookup)
                            .ifPresent(assistant -> handleAssistantMessageEnd(assistant, frames));
                }
            }
            case "tool.execution_end" -> handleReplayedToolExecutionEnd(payload, frames);
            case "turn.end" -> handleReplayedTurnEnd(payload, frames);
            case "suspension.opened" -> ProtocolJournalSupport
                    .hydrateMatchingOpenSuspension(event, historyLookup)
                    .ifPresent(batch -> recordSuspensionOpened(batch, frames));
            case "run.resumed" -> {
                pendingSuspensions.clear();
                openToolSuspension = false;
            }
            case "run.suspended" -> {
                String batchId = JsonMaps.getString(payload, "batchId");
                if (isActiveWaitEvent(RunState.SUSPENDED, batchId, event.cursor())) {
                    handleRunSuspended(batchId, frames);
                } else {
                    pendingSuspensions.clear();
                    openToolSuspension = false;
                }
            }
            case "run.paused" -> {
                if (isActiveWaitEvent(RunState.PAUSED, null, event.cursor())) {
                    handleRunPaused(JsonMaps.getString(payload, "actor"), JsonMaps.getString(payload, "reason"), frames);
                }
            }
            case "run.outcome_unknown" -> handleRunOutcomeUnknown(
                    ProtocolJournalSupport.reconstructOutcomeUnknown(event).getMessage(), frames);
            case "run.completed" -> replayRunCompleted(frames);
            case "run.cancelled" -> handleTerminalError(
                    ProtocolJournalSupport.reconstructFailure(event, historyLookup),
                    RunState.CANCELLED,
                    frames);
            case "run.failed" -> handleTerminalError(
                    ProtocolJournalSupport.reconstructFailure(event, historyLookup),
                    RunState.FAILED,
                    frames);
            default -> {
                // Other journal milestones have no wire representation by default.
            }
        }
    }

    /** Emits any lazy stream-start frame required on open or before first output. */
    protected void ensureStarted(List<WireFrame> frames) {
        // Default protocols emit no start frame on open.
    }

    /** Optional hook invoked when {@link #resetTurnState(boolean)} runs. */
    protected void onResetTurnState() {
        // Default protocols carry no extra per-turn state.
    }

    /** Whether {@link #handleComplete} should treat an unclean stream ending as an error. */
    protected boolean failOnIncompleteStream() {
        return false;
    }

    protected void handleTurnStarted(AgentEvent.TurnStarted event, List<WireFrame> frames) {
        resetTurnState(true);
    }

    protected void handleModelCallStarted(List<WireFrame> frames) {
        resetTurnState(true);
    }

    protected void handleReplayedTurnOrCallStarted(List<WireFrame> frames) {
        resetTurnState(true);
    }

    protected void handleReplayedTurnStarted(Map<String, Object> payload, List<WireFrame> frames) {
        handleReplayedTurnOrCallStarted(frames);
    }

    protected void handleReplayedTurnEnd(Map<String, Object> payload, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleModelCallEnded(AgentEvent.ModelCallEnded event, List<WireFrame> frames) {
        // Usage and model metadata are already recorded by base dispatch.
    }

    protected void handleAssistantMessageStart(List<WireFrame> frames) {
        resetTurnState(true);
    }

    protected void afterAssistantMessageEnd(List<WireFrame> frames) {
        // No extra close step required by default.
    }

    protected void handleDraftReset(List<WireFrame> frames) {
        resetTurnState(true);
    }

    protected void handleToolExecutionStart(AgentEvent.ToolExecutionStart event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleToolExecutionEnd(AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleReplayedToolExecutionEnd(Map<String, Object> payload, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleTurnEnd(AgentEvent.TurnEnd event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleSuspensionOpened(SuspensionBatch batch, List<WireFrame> frames) {
        // Default protocols emit suspension details only upon RunSuspended.
    }

    protected void handleRunOutcomeUnknown(String message, List<WireFrame> frames) {
        String safe = isBlank(message) ? "Run outcome unknown" : ProtocolJournalSupport.sanitizeDiagnostic(message);
        handleTerminalError(JaException.runOutcomeUnknown(safe), RunState.OUTCOME_UNKNOWN, frames);
    }

    protected void handleGuardrailTriggered(AgentEvent.GuardrailTriggered event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleLoopGuardTriggered(AgentEvent.LoopGuardTriggered event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleSubRunEventForwarded(AgentEvent.SubRunEventForwarded event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void handleSubRunEnded(AgentEvent.SubRunEnded event, List<WireFrame> frames) {
        // Ignored by default.
    }

    protected void prepareCompletedStream(List<WireFrame> frames) {
        // Default protocols need no separate pre-completion frame.
    }

    /** Finalizes an unterminated stream using shared wait/terminal state dispatch. */
    protected void handleComplete(WireCompletionContext completionContext, List<WireFrame> frames) {
        RunState state = completionContext == null ? null : completionContext.terminalOrWaitState();
        if (state == RunState.OUTCOME_UNKNOWN) {
            handleRunOutcomeUnknown("Run outcome unknown", frames);
        } else if (state == RunState.PAUSED) {
            handleRunPaused(null, null, frames);
        } else if (state == RunState.FAILED || state == RunState.CANCELLED) {
            handleTerminalError(reconstructFailureFromRun(state), state, frames);
        } else if (state == RunState.SUSPENDED) {
            handleRunSuspended(null, frames);
        } else if (failOnIncompleteStream() && completionContext != null
                && !completionContext.completedCleanly()) {
            handleTerminalError(
                    JaException.internalError("Stream ended unexpectedly", null),
                    RunState.FAILED,
                    frames);
        } else {
            finishCompletedStream(frames);
        }
    }

    protected abstract void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames);

    protected abstract void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames);

    protected abstract void emitFallbackText(String text, List<WireFrame> frames);

    protected abstract void handleRunSuspended(String batchId, List<WireFrame> frames);

    protected abstract void handleRunPaused(String actor, String reason, List<WireFrame> frames);

    protected abstract void finishCompletedStream(List<WireFrame> frames);

    protected abstract void handleTerminalError(Throwable error, RunState terminalState, List<WireFrame> frames);

    private void handleAssistantMessageEnd(AssistantMessage assistant, List<WireFrame> frames) {
        adoptModelIfDefault(assistant.model());
        accumulateTurnMessageUsage(assistant.usage());
        latestStopReason = assistant.stopReason();
        if (!contentEmittedInTurn && !assistant.content().isEmpty()) {
            emitAssistantMessageBlocks(assistant, frames);
        }
        afterAssistantMessageEnd(frames);
    }

    private void handleLiveRunCompleted(AgentEvent.RunCompleted completed, List<WireFrame> frames) {
        AssistantMessage finalMessage = completed.result().finalMessage();
        if (finalMessage != null) {
            adoptModelIfDefault(finalMessage.model());
            latestStopReason = finalMessage.stopReason();
        }
        recordAuthoritativeUsage(completed.result().usage());
        prepareCompletedStream(frames);
        if (!anyContentEmitted) {
            if (finalMessage != null && !finalMessage.content().isEmpty()) {
                emitAssistantMessageBlocks(finalMessage, frames);
            } else if (completed.result().value() != null) {
                String fallback = String.valueOf(completed.result().value());
                if (!fallback.isEmpty()) {
                    emitFallbackText(fallback, frames);
                }
            }
        }
        finishCompletedStream(frames);
    }

    private void replayRunCompleted(List<WireFrame> frames) {
        Optional<StoredRun> storedRun = historyLookup.findRun();
        if (storedRun.isPresent()) {
            StoredRun run = storedRun.get();
            adoptModelIfDefault(run.profile().defaultModel().model());
            recordAuthoritativeUsage(run.accounting().consumedUsage());
        }
        prepareCompletedStream(frames);
        if (!anyContentEmitted && storedRun.isPresent()) {
            ProtocolJournalSupport.hydrateFinalAssistantMessage(storedRun.get(), historyLookup)
                    .ifPresent(assistant -> handleAssistantMessageEnd(assistant, frames));
        }
        finishCompletedStream(frames);
    }

    private void recordSuspensionOpened(SuspensionBatch batch, List<WireFrame> frames) {
        if (batch == null) {
            return;
        }
        pendingSuspensions.put(batch.batchId(), batch);
        if (ProtocolJournalSupport.hasToolSuspension(batch)) {
            openToolSuspension = true;
        }
        handleSuspensionOpened(batch, frames);
    }

    protected final RunKey runKey() {
        return context.runKey();
    }

    protected final boolean includeReasoning() {
        return options.includeReasoning();
    }

    protected final boolean includeUsage() {
        return options.includeUsage();
    }

    protected final boolean emitToolResultsAsText() {
        return options.emitToolResultsAsText();
    }

    protected final String modelId() {
        return modelId;
    }

    protected final boolean isTerminated() {
        return terminated;
    }

    protected final void markTerminated() {
        terminated = true;
    }

    protected final void markContentEmitted() {
        contentEmittedInTurn = true;
        anyContentEmitted = true;
    }

    protected final void resetContentEmittedInTurn() {
        contentEmittedInTurn = false;
    }

    protected final StopReason latestStopReason() {
        return latestStopReason;
    }

    protected final void setLatestStopReason(StopReason stopReason) {
        latestStopReason = stopReason;
    }

    protected final String rawStopReason() {
        return rawStopReason;
    }

    protected final DeferredToolCallTracker deferredToolCalls() {
        return deferredToolCalls;
    }

    /** Resets per-turn stop reason, backfill, and message-usage tracking. */
    protected final void resetTurnState(boolean clearDeferredTools) {
        contentEmittedInTurn = false;
        latestStopReason = null;
        rawStopReason = null;
        turnUsageAccumulated = false;
        if (clearDeferredTools) {
            deferredToolCalls.clear();
        }
        onResetTurnState();
    }

    protected final void accumulateCallUsage(Usage usage) {
        if (usage != null) {
            accumulatedCallUsage = accumulatedCallUsage.plus(usage);
        }
    }

    /** Accumulates message-level turn usage once per turn without double-counting Done+MessageEnd. */
    protected final void accumulateTurnMessageUsage(Usage candidate) {
        if (!turnUsageAccumulated && ProtocolJournalSupport.isNonZero(candidate)) {
            accumulatedMessageUsage = accumulatedMessageUsage.plus(candidate);
            turnUsageAccumulated = true;
        }
    }

    protected final void recordAuthoritativeUsage(Usage usage) {
        if (ProtocolJournalSupport.isNonZero(usage)) {
            authoritativeUsage = usage;
        }
    }

    /** Resolves final usage preferring authoritative run totals over per-call/per-turn sums. */
    protected final Usage resolveFinalUsage() {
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

    protected final void adoptModelIfDefault(String candidate) {
        if (options.modelId() == null && !isBlank(candidate)) {
            modelId = candidate;
        }
    }

    private void extractModelFromPayload(Map<String, Object> modelObject) {
        if (modelObject != null) {
            adoptModelIfDefault(JsonMaps.getString(modelObject, "model"));
        }
    }

    protected final boolean isActiveWaitEvent(RunState expectedState, String batchId, long cursor) {
        return ProtocolJournalSupport.isActiveWaitEvent(expectedState, batchId, cursor, historyLookup);
    }

    protected final SuspensionBatch takeOpenSuspension(String batchId) {
        SuspensionBatch batch = batchId != null ? pendingSuspensions.remove(batchId) : null;
        return batch != null ? batch : historyLookup.findOpenSuspension().orElse(null);
    }

    protected final boolean hasToolSuspension() {
        if (openToolSuspension) {
            return true;
        }
        Optional<SuspensionBatch> open = historyLookup.findOpenSuspension();
        if (open.isPresent() && ProtocolJournalSupport.hasToolSuspension(open.get())) {
            openToolSuspension = true;
            return true;
        }
        return false;
    }

    protected final JaException reconstructFailureFromRun(RunState state) {
        return ProtocolJournalSupport.reconstructFailureFromRun(state, historyLookup);
    }

    protected final String toJson(Object value) {
        return codec.toJson(value);
    }

    /** Invokes a codec-accepting encoder without exposing the codec reference directly. */
    protected final String encodeWithCodec(Function<JsonCodec, String> encoder) {
        return encoder.apply(codec);
    }

    protected final WireFrame dataFrame(Map<String, Object> payload) {
        return WireFrame.data(codec.toJson(payload));
    }

    protected final WireFrame namedFrame(String eventName, Map<String, Object> payload) {
        return WireFrame.of(eventName, codec.toJson(payload));
    }

    protected final String renderToolResultText(ToolResult result) {
        String text = result.text();
        if (!text.isEmpty()) {
            return SensitiveDataSanitizer.sanitize(text);
        }
        if (result.details() != null) {
            return codec.toJson(ProtocolJournalSupport.sanitizeJsonValue(result.details()));
        }
        return "";
    }

    @SuppressWarnings("unchecked")
    protected final String renderReplayedToolText(Map<String, Object> resultObj, boolean fallbackToDetails) {
        if (resultObj == null) {
            return "";
        }
        List<Object> content = JsonMaps.getList(resultObj, "content");
        if (content != null) {
            StringBuilder sb = new StringBuilder();
            for (Object item : content) {
                if (item instanceof Map<?, ?> block) {
                    String text = JsonMaps.getString((Map<String, Object>) block, "text");
                    if (text != null) {
                        sb.append(text);
                    }
                }
            }
            if (!sb.isEmpty()) {
                return SensitiveDataSanitizer.sanitize(sb.toString());
            }
        }
        Object details = resultObj.get("details");
        if (fallbackToDetails && details != null) {
            return codec.toJson(ProtocolJournalSupport.sanitizeJsonValue(details));
        }
        return "";
    }

    protected static Map<String, Object> buildGapPayload(long expectedCursor, long highWatermark, String reason) {
        return JsonMaps.builder()
                .put("expectedCursor", expectedCursor)
                .put("highWatermark", highWatermark)
                .put("reason", ProtocolJournalSupport.sanitizeDiagnostic(
                        reason == null ? "gap_detected" : reason))
                .build();
    }

    protected static ToolCall resolveToolCallAt(List<ContentBlock> blocks, int contentIndex) {
        return contentIndex >= 0 && contentIndex < blocks.size()
                && blocks.get(contentIndex) instanceof ToolCall toolCall
                ? toolCall
                : null;
    }

    protected static String extractThinkingSignature(AssistantMessage partial, int contentIndex) {
        if (partial == null || contentIndex < 0 || contentIndex >= partial.content().size()) {
            return null;
        }
        return partial.content().get(contentIndex) instanceof ThinkingContent thinking
                ? thinking.thinkingSignature()
                : null;
    }

    protected static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    /**
     * Tracks deferred blank-ID or interleaved parallel tool calls per {@code contentIndex},
     * buffering argument deltas until a concrete tool identity can be emitted on the wire.
     *
     * @author kongweiguang
     */
    protected static final class DeferredToolCallTracker {
        private final Map<Integer, StringBuilder> bufferedArgs = new LinkedHashMap<>();

        public void defer(int contentIndex) {
            bufferedArgs.put(contentIndex, new StringBuilder());
        }

        public void deferIfAbsent(int contentIndex) {
            bufferedArgs.computeIfAbsent(contentIndex, ignored -> new StringBuilder());
        }

        public void appendDelta(int contentIndex, String delta) {
            if (delta != null && !delta.isEmpty()) {
                bufferedArgs.computeIfAbsent(contentIndex, ignored -> new StringBuilder()).append(delta);
            }
        }

        public String consumeArgs(int contentIndex) {
            StringBuilder builder = bufferedArgs.remove(contentIndex);
            return builder == null || builder.isEmpty() ? null : builder.toString();
        }

        public void clear() {
            bufferedArgs.clear();
        }
    }
}
