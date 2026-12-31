/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.agui;

import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.agent.suspension.ApprovalRequest;
import io.github.kongweiguang.ja.agent.suspension.ChildWaitRequest;
import io.github.kongweiguang.ja.agent.suspension.ExternalCallRequest;
import io.github.kongweiguang.ja.agent.suspension.InputRequest;
import io.github.kongweiguang.ja.agent.suspension.SuspensionBatch;
import io.github.kongweiguang.ja.agent.suspension.SuspensionItem;
import io.github.kongweiguang.ja.agent.suspension.SuspensionRequest;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.AbstractProtocolStreamSession;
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
import java.util.Set;
import java.util.function.Consumer;

/**
 * Stateful single-connection AG-UI 1.0 stream session extending
 * {@link AbstractProtocolStreamSession}.
 *
 * <p>Enforces AG-UI 1.0 reasoning/text/tool block pairing, {@code parentMessageId} accuracy,
 * terminal-exclusivity, and isolated {@code CUSTOM} events for telemetry, gaps, and sub-runs.
 *
 * @author kongweiguang
 */
final class AgUiStreamSession extends AbstractProtocolStreamSession {
    private final Clock clock;
    private boolean runStartedEmitted;
    private int currentTurnIndex;
    private String activeStepName;
    private int draftEpoch;
    private int messageSeq;
    private String activeReasoningMessageId;
    private String activeTextMessageId;
    private String lastParentMessageId;

    private final Map<Integer, String> contentIndexToToolCallId = new LinkedHashMap<>();
    private final Set<String> openToolCallIds = new LinkedHashSet<>();
    private final Set<String> closedToolCallIds = new LinkedHashSet<>();
    private final Set<String> knownToolCallIds = new LinkedHashSet<>();
    private final Set<String> toolCallArgsEmitted = new LinkedHashSet<>();

    AgUiStreamSession(WireSessionContext context, ProtocolStreamOptions options, JsonCodec codec) {
        this(context, options, codec, Clock.systemUTC());
    }

    AgUiStreamSession(
            WireSessionContext context,
            ProtocolStreamOptions options,
            JsonCodec codec,
            Clock clock) {
        super(context, options, codec);
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Adopts a tool call announced before suspension so resumed output skips duplicate start/end. */
    void adoptToolCall(String toolCallId) {
        if (isBlank(toolCallId)) {
            return;
        }
        knownToolCallIds.add(toolCallId);
        closedToolCallIds.add(toolCallId);
        openToolCallIds.remove(toolCallId);
    }

    @Override
    protected boolean failOnIncompleteStream() {
        return true;
    }

    @Override
    public List<WireFrame> onGap(RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        if (isTerminated()) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(2);
        ensureStarted(frames);
        frames.add(customFrame("ja.stream_gap", buildGapPayload(expectedCursor, highWatermark, reason)));
        return frames;
    }

    @Override
    protected void handleTurnStarted(AgentEvent.TurnStarted event, List<WireFrame> frames) {
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        contentIndexToToolCallId.clear();
        deferredToolCalls().clear();
        lastParentMessageId = null;
        resetContentEmittedInTurn();
        currentTurnIndex = event.turnIndex();
        activeStepName = "turn-" + event.turnIndex();
        frames.add(eventFrame("STEP_STARTED", b -> b.put("stepName", activeStepName)));
    }

    @Override
    protected void handleModelCallStarted(List<WireFrame> frames) {
        resetContentEmittedInTurn();
    }

    @Override
    protected void handleAssistantMessageStart(List<WireFrame> frames) {
        resetContentEmittedInTurn();
    }

    @Override
    protected void handleReplayedTurnOrCallStarted(List<WireFrame> frames) {
        resetContentEmittedInTurn();
        lastParentMessageId = null;
    }

    @Override
    protected void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        ensureStarted(frames);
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

    @Override
    protected void handleDraftReset(List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenBlocks(frames);
        contentIndexToToolCallId.clear();
        deferredToolCalls().clear();
        draftEpoch++;
        lastParentMessageId = null;
        resetContentEmittedInTurn();
    }

    @Override
    protected void handleToolExecutionStart(AgentEvent.ToolExecutionStart event, List<WireFrame> frames) {
        if (!knownToolCallIds.contains(event.toolCallId())) {
            adoptToolCall(event.toolCallId());
        }
    }

    @Override
    protected void handleToolExecutionEnd(AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        emitToolResultFrame(event.toolCallId(), renderToolResultText(event.result()), frames);
    }

    @Override
    protected void handleReplayedToolExecutionEnd(JsonObject payload, List<WireFrame> frames) {
        String toolCallId = payload.getString("toolCallId");
        if (!isBlank(toolCallId)) {
            emitToolResultFrame(toolCallId, renderReplayedToolText(payload.getObject("result"), true), frames);
        }
    }

    @Override
    protected void handleTurnEnd(AgentEvent.TurnEnd event, List<WireFrame> frames) {
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
    }

    @Override
    protected void handleModelCallEnded(AgentEvent.ModelCallEnded event, List<WireFrame> frames) {
        if (!includeUsage() || event.usage() == null) {
            return;
        }
        ensureStarted(frames);
        Usage usage = event.usage();
        frames.add(customFrame("ja.usage", JsonObject.builder()
                .put("turnIndex", event.turnIndex()).put("model", event.model().model())
                .put("inputTokens", usage.inputTokens()).put("outputTokens", usage.outputTokens())
                .put("cacheReadTokens", usage.cacheReadTokens()).put("cacheWriteTokens", usage.cacheWriteTokens())
                .put("reasoningTokens", usage.reasoningTokens()).put("totalTokens", usage.totalTokens())
                .build()));
    }

    @Override
    protected void handleGuardrailTriggered(AgentEvent.GuardrailTriggered event, List<WireFrame> frames) {
        ensureStarted(frames);
        frames.add(customFrame("ja.guardrail", JsonObject.builder()
                .put("stage", event.stage()).put("guardrailName", event.guardrailName())
                .put("action", event.action()).put("reason", ProtocolJournalSupport.sanitizeDiagnostic(event.reason()))
                .build()));
    }

    @Override
    protected void handleLoopGuardTriggered(AgentEvent.LoopGuardTriggered event, List<WireFrame> frames) {
        ensureStarted(frames);
        frames.add(customFrame("ja.loop_guard", JsonObject.builder()
                .put("turnIndex", event.turnIndex()).put("action", event.action())
                .put("reason", ProtocolJournalSupport.sanitizeDiagnostic(event.reason()))
                .build()));
    }

    @Override
    protected void handleSubRunEventForwarded(AgentEvent.SubRunEventForwarded event, List<WireFrame> frames) {
        ensureStarted(frames);
        frames.add(customFrame("ja.subrun", JsonObject.builder()
                .put("childRunId", event.childRunKey().runId())
                .put("childSessionId", event.childRunKey().sessionId())
                .put("childEventType", event.childEventType())
                .put("summaryPayload", ProtocolJournalSupport.sanitizeJsonObject(event.summaryPayload()))
                .build()));
    }

    @Override
    protected void handleSubRunEnded(AgentEvent.SubRunEnded event, List<WireFrame> frames) {
        ensureStarted(frames);
        JsonObject.Builder value = JsonObject.builder()
                .put("childRunId", event.childRunKey().runId())
                .put("childSessionId", event.childRunKey().sessionId())
                .put("terminalState", event.terminalState().name());
        if (event.errorCode() != null) {
            value.put("errorCode", event.errorCode());
        }
        frames.add(customFrame("ja.subrun", value.build()));
    }

    @Override
    protected void handleRunSuspended(String batchId, List<WireFrame> frames) {
        String effectiveBatchId = isBlank(batchId) ? "suspended" : batchId;
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        SuspensionBatch batch = takeOpenSuspension(effectiveBatchId);
        if (batch != null && "suspended".equals(effectiveBatchId)) {
            effectiveBatchId = batch.batchId();
        }
        emitRunFinished(buildInterruptOutcome(effectiveBatchId, batch), frames);
    }

    @Override
    protected void handleRunPaused(String actor, String reason, List<WireFrame> frames) {
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        emitRunFinished(buildPausedOutcome(reason), frames);
    }

    @Override
    protected void handleRunOutcomeUnknown(String message, List<WireFrame> frames) {
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        String safe = isBlank(message) ? "Run outcome unknown" : ProtocolJournalSupport.sanitizeDiagnostic(message);
        emitRunError(safe, "OUTCOME_UNKNOWN", frames);
    }

    @Override
    protected void prepareCompletedStream(List<WireFrame> frames) {
        ensureStarted(frames);
    }

    @Override
    protected void finishCompletedStream(List<WireFrame> frames) {
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        emitRunFinished(JsonObject.builder().put("type", "success").build(), frames);
    }

    @Override
    protected void handleTerminalError(Throwable error, RunState terminalState, List<WireFrame> frames) {
        ensureStarted(frames);
        closeAllOpenBlocksAndStep(frames);
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        emitRunError(payload.message(), payload.errorCode(), frames);
    }

    @Override
    protected void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        ensureStarted(frames);
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (includeReasoning() && !thinking.redacted() && !thinking.thinking().isEmpty()) {
                    closeOpenText(frames);
                    closeOpenReasoning(frames);
                    openReasoning(frames);
                    emitReasoningContent(thinking.thinking(), frames);
                    closeOpenReasoning(frames);
                }
            } else if (block instanceof TextContent text && !text.text().isEmpty()) {
                emitFallbackText(text.text(), frames);
            } else if (block instanceof ToolCall call) {
                closeOpenReasoning(frames);
                closeOpenText(frames);
                ensureToolCallStarted(call.id(), call.name(), frames);
                if (call.arguments() != null && !call.arguments().fields().isEmpty()) {
                    emitToolArgs(call.id(), toJson(call.arguments()), frames);
                }
                closeToolCall(call.id(), frames);
            }
        }
    }

    @Override
    protected void emitFallbackText(String text, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        openText(frames);
        emitTextContent(text, frames);
        closeOpenText(frames);
    }

    @Override
    protected void ensureStarted(List<WireFrame> frames) {
        if (runStartedEmitted) {
            return;
        }
        runStartedEmitted = true;
        frames.add(eventFrame("RUN_STARTED", b -> b
                .put("threadId", runKey().sessionId()).put("runId", runKey().runId())));
    }

    private void handleThinkingDelta(AssistantMessageEvent.ThinkingDelta delta, List<WireFrame> frames) {
        if (!includeReasoning() || delta.delta().isEmpty()) {
            return;
        }
        closeOpenText(frames);
        if (activeReasoningMessageId == null) {
            openReasoning(frames);
        }
        emitReasoningContent(delta.delta(), frames);
    }

    private void handleTextDelta(AssistantMessageEvent.TextDelta delta, List<WireFrame> frames) {
        if (delta.delta().isEmpty()) {
            return;
        }
        closeOpenReasoning(frames);
        if (activeTextMessageId == null) {
            openText(frames);
        }
        emitTextContent(delta.delta(), frames);
    }

    private void handleToolCallStart(AssistantMessageEvent.ToolCallStart start, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        if (isBlank(start.toolCallId()) || isBlank(start.toolName())) {
            deferredToolCalls().deferIfAbsent(start.contentIndex());
            return;
        }
        contentIndexToToolCallId.put(start.contentIndex(), start.toolCallId());
        ensureToolCallStarted(start.toolCallId(), start.toolName(), frames);
    }

    private void handleToolCallDelta(AssistantMessageEvent.ToolCallDelta delta, List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        ToolCall resolved = resolveToolCallAt(delta.partial().content(), delta.contentIndex());
        String toolCallId = contentIndexToToolCallId.get(delta.contentIndex());
        if (toolCallId == null) {
            if (resolved == null || isBlank(resolved.id())) {
                deferredToolCalls().appendDelta(delta.contentIndex(), delta.delta());
                return;
            }
            toolCallId = resolved.id();
            contentIndexToToolCallId.put(delta.contentIndex(), toolCallId);
        }
        ensureToolCallStarted(toolCallId, resolved == null ? "tool" : resolved.name(), frames);
        String deferred = deferredToolCalls().consumeArgs(delta.contentIndex());
        if (deferred != null) {
            emitToolArgs(toolCallId, deferred, frames);
        }
        if (!delta.delta().isEmpty()) {
            emitToolArgs(toolCallId, delta.delta(), frames);
        }
    }

    private void handleToolCallEnd(AssistantMessageEvent.ToolCallEnd end, List<WireFrame> frames) {
        ToolCall toolCall = end.toolCall();
        String deferred = deferredToolCalls().consumeArgs(end.contentIndex());
        contentIndexToToolCallId.put(end.contentIndex(), toolCall.id());
        if (!knownToolCallIds.contains(toolCall.id())) {
            closeOpenReasoning(frames);
            closeOpenText(frames);
            ensureToolCallStarted(toolCall.id(), toolCall.name(), frames);
        }
        if (!closedToolCallIds.contains(toolCall.id()) && !toolCallArgsEmitted.contains(toolCall.id())) {
            String args = deferred != null
                    ? deferred
                    : (!toolCall.arguments().fields().isEmpty() ? toJson(toolCall.arguments()) : null);
            if (args != null) {
                emitToolArgs(toolCall.id(), args, frames);
            }
        }
        closeToolCall(toolCall.id(), frames);
    }

    private void emitToolResultFrame(String toolCallId, String renderedContent, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenReasoning(frames);
        closeOpenText(frames);
        if (openToolCallIds.contains(toolCallId)) {
            closeToolCall(toolCallId, frames);
        } else if (!knownToolCallIds.contains(toolCallId)) {
            adoptToolCall(toolCallId);
        }
        frames.add(eventFrame("TOOL_CALL_RESULT", b -> b
                .put("toolCallId", toolCallId).put("content", renderedContent)
                .put("role", "tool").put("messageId", "tool-res-" + toolCallId)));
    }

    private void openReasoning(List<WireFrame> frames) {
        activeReasoningMessageId = nextMessageId("rsn");
        frames.add(eventFrame("REASONING_START", b -> b.put("messageId", activeReasoningMessageId)));
        frames.add(eventFrame("REASONING_MESSAGE_START", b -> b
                .put("messageId", activeReasoningMessageId).put("role", "reasoning")));
    }

    private void emitReasoningContent(String delta, List<WireFrame> frames) {
        markContentEmitted();
        frames.add(eventFrame("REASONING_MESSAGE_CONTENT", b -> b
                .put("messageId", activeReasoningMessageId).put("delta", delta)));
    }

    private void openText(List<WireFrame> frames) {
        activeTextMessageId = nextMessageId("msg");
        lastParentMessageId = activeTextMessageId;
        frames.add(eventFrame("TEXT_MESSAGE_START", b -> b
                .put("messageId", activeTextMessageId).put("role", "assistant")));
    }

    private void emitTextContent(String delta, List<WireFrame> frames) {
        markContentEmitted();
        frames.add(eventFrame("TEXT_MESSAGE_CONTENT", b -> b
                .put("messageId", activeTextMessageId).put("delta", delta)));
    }

    private void ensureToolCallStarted(String toolCallId, String toolName, List<WireFrame> frames) {
        if (!knownToolCallIds.add(toolCallId)) {
            return;
        }
        openToolCallIds.add(toolCallId);
        markContentEmitted();
        frames.add(eventFrame("TOOL_CALL_START", b -> {
            b.put("toolCallId", toolCallId).put("toolCallName", toolName);
            if (lastParentMessageId != null) {
                b.put("parentMessageId", lastParentMessageId);
            }
        }));
    }

    private void emitToolArgs(String toolCallId, String delta, List<WireFrame> frames) {
        toolCallArgsEmitted.add(toolCallId);
        frames.add(eventFrame("TOOL_CALL_ARGS", b -> b.put("toolCallId", toolCallId).put("delta", delta)));
    }

    private void closeToolCall(String toolCallId, List<WireFrame> frames) {
        if (openToolCallIds.remove(toolCallId) && closedToolCallIds.add(toolCallId)) {
            frames.add(eventFrame("TOOL_CALL_END", b -> b.put("toolCallId", toolCallId)));
        }
    }

    private void closeOpenReasoning(List<WireFrame> frames) {
        if (activeReasoningMessageId != null) {
            String messageId = activeReasoningMessageId;
            activeReasoningMessageId = null;
            frames.add(eventFrame("REASONING_MESSAGE_END", b -> b.put("messageId", messageId)));
            frames.add(eventFrame("REASONING_END", b -> b.put("messageId", messageId)));
        }
    }

    private void closeOpenText(List<WireFrame> frames) {
        if (activeTextMessageId != null) {
            String messageId = activeTextMessageId;
            activeTextMessageId = null;
            frames.add(eventFrame("TEXT_MESSAGE_END", b -> b.put("messageId", messageId)));
        }
    }

    private void closeOpenBlocks(List<WireFrame> frames) {
        closeOpenReasoning(frames);
        closeOpenText(frames);
        for (String toolCallId : new ArrayList<>(openToolCallIds)) {
            closeToolCall(toolCallId, frames);
        }
    }

    private void closeAllOpenBlocksAndStep(List<WireFrame> frames) {
        closeOpenBlocks(frames);
        if (activeStepName != null) {
            String stepName = activeStepName;
            activeStepName = null;
            frames.add(eventFrame("STEP_FINISHED", b -> b.put("stepName", stepName)));
        }
    }

    private void emitRunFinished(JsonObject outcome, List<WireFrame> frames) {
        markTerminated();
        frames.add(eventFrame("RUN_FINISHED", b -> b
                .put("threadId", runKey().sessionId()).put("runId", runKey().runId()).put("outcome", outcome)));
    }

    private void emitRunError(String message, String code, List<WireFrame> frames) {
        markTerminated();
        frames.add(eventFrame("RUN_ERROR", b -> b
                .put("message", message == null ? "Run failed" : message)
                .put("code", code == null ? JaErrorCode.INTERNAL_ERROR.code() : code)));
    }

    private JsonObject buildPausedOutcome(String reason) {
        String message = isBlank(reason) ? "Run paused" : ProtocolJournalSupport.sanitizeDiagnostic(reason);
        return JsonObject.builder().put("type", "interrupt").put("interrupts", JsonArray.of(
                JsonObject.builder().put("id", "pause:" + runKey().runId())
                        .put("reason", "paused").put("message", message).build())).build();
    }

    private JsonObject buildInterruptOutcome(String batchId, SuspensionBatch batch) {
        List<JsonValue> interrupts = new ArrayList<>();
        if (batch == null) {
            interrupts.add(JsonObject.builder().put("id", batchId).put("reason", "interrupt")
                    .put("message", "Run suspended")
                    .put("metadata", JsonObject.builder().put("batchId", batchId).build()).build());
        } else {
            for (SuspensionItem item : batch.items()) {
                interrupts.add(buildInterruptItem(batch, item));
            }
        }
        return JsonObject.builder().put("type", "interrupt").put("interrupts", JsonArray.of(interrupts)).build();
    }

    private JsonObject buildInterruptItem(SuspensionBatch batch, SuspensionItem item) {
        SuspensionRequest request = item.request();
        JsonObject.Builder metadata = JsonObject.builder()
                .put("batchId", batch.batchId()).put("itemId", item.itemId())
                .put("revision", batch.revision()).put("kind", item.kind().name());
        JsonObject.Builder entry = JsonObject.builder().put("id", batch.batchId() + ":" + item.itemId());
        switch (request) {
            case ApprovalRequest a -> {
                String msg = a.reason().isEmpty()
                        ? "Approval required for tool " + a.toolName()
                        : ProtocolJournalSupport.sanitizeDiagnostic(a.reason());
                entry.put("reason", "approval").put("message", msg).put("toolCallId", a.toolCallId());
                metadata.put("toolName", a.toolName())
                        .put("argumentSummary", ProtocolJournalSupport.sanitizeJsonObject(a.argumentSummary()));
            }
            case InputRequest i -> entry.put("reason", "input")
                    .put("message", ProtocolJournalSupport.sanitizeDiagnostic(
                            i.description().isEmpty() ? i.title() : i.title() + ": " + i.description()))
                    .put("responseSchema", i.schema());
            case ExternalCallRequest e -> {
                entry.put("reason", "external_call")
                        .put("message", "External execution required for tool " + e.toolName())
                        .put("toolCallId", e.toolCallId());
                metadata.put("toolName", e.toolName()).put("executionKey", e.executionKey())
                        .put("arguments", ProtocolJournalSupport.sanitizeJsonObject(e.arguments()));
                if (!e.targetHint().isEmpty()) {
                    metadata.put("targetHint", e.targetHint());
                }
            }
            case ChildWaitRequest c -> {
                entry.put("reason", "child_wait")
                        .put("message", "Waiting for " + c.childRuns().size() + " child run(s)");
                metadata.put("requireAll", c.requireAll());
            }
            default -> entry.put("reason", "interrupt").put("message", "Run suspended");
        }
        return entry.put("metadata", metadata.build()).build();
    }

    private WireFrame customFrame(String name, JsonObject value) {
        return eventFrame("CUSTOM", b -> b.put("name", name).put("value", value));
    }

    private WireFrame eventFrame(String type, Consumer<JsonObject.Builder> fill) {
        JsonObject.Builder builder = JsonObject.builder().put("type", type);
        fill.accept(builder);
        return dataFrame(builder.put("timestamp", clock.millis()).build());
    }

    private String nextMessageId(String prefix) {
        return prefix + "-" + runKey().runId() + "-t" + currentTurnIndex
                + "-d" + draftEpoch + "-" + (++messageSeq);
    }
}
