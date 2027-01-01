/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.aisdk;

import io.github.kongweiguang.ja.agent.delivery.WireCompletionContext;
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
import io.github.kongweiguang.ja.agent.tool.ToolResult;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.AbstractProtocolStreamSession;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Stateful single-connection Vercel AI SDK UI Message Stream v1 session extending
 * {@link AbstractProtocolStreamSession}.
 *
 * <p>Guarantees AI SDK v5+/v6 {@code useChat} compatibility: unnamed SSE JSON parts, turn-scoped
 * reasoning/text IDs, orphan tool-input backfilling, suspension approval/data parts, and a single
 * trailing {@code [DONE]} sentinel.
 *
 * @author kongweiguang
 */
final class AiSdkStreamSession extends AbstractProtocolStreamSession {
    private boolean startEmitted;
    private boolean stepOpen;
    private boolean finishEmitted;
    private int currentTurnIndex;
    private int reasoningSeq;
    private int textSeq;
    private String activeReasoningId;
    private String activeTextId;

    private final Map<Integer, ToolInputState> activeToolInputsByIndex = new LinkedHashMap<>();
    private final Set<String> toolInputStarted = new LinkedHashSet<>();
    private final Set<String> toolInputAvailableEmitted = new LinkedHashSet<>();
    private final Set<String> emittedSuspensionBatches = new LinkedHashSet<>();

    AiSdkStreamSession(WireSessionContext context, ProtocolStreamOptions options, JsonCodec codec) {
        super(context, options, codec);
    }

    @Override
    public List<WireFrame> onGap(RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        if (isTerminated()) {
            return List.of();
        }
        List<WireFrame> frames = new ArrayList<>(2);
        ensureStarted(frames);
        frames.add(partFrame("data-ja-gap", b -> b.put("data", buildGapPayload(expectedCursor, highWatermark, reason))));
        return frames;
    }

    @Override
    protected boolean failOnIncompleteStream() {
        return true;
    }

    @Override
    protected void handleTurnStarted(AgentEvent.TurnStarted event, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        resetTurnState(true);
        currentTurnIndex = event.turnIndex();
        stepOpen = true;
        frames.add(partFrame("start-step", b -> {
            // start-step carries only type.
        }));
    }

    @Override
    protected void handleModelCallStarted(List<WireFrame> frames) {
        resetTurnState(false);
    }

    @Override
    protected void handleReplayedTurnStarted(Map<String, Object> payload, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        resetTurnState(true);
        Long idx = JsonMaps.getLong(payload, "turnIndex");
        if (idx != null) {
            currentTurnIndex = idx.intValue();
        }
        stepOpen = true;
        frames.add(partFrame("start-step", b -> {
            // start-step carries only type.
        }));
    }

    @Override
    protected void handleReplayedTurnEnd(Map<String, Object> payload, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
    }

    @Override
    protected void handleReplayedTurnOrCallStarted(List<WireFrame> frames) {
        resetTurnState(false);
    }

    @Override
    protected void handleAssistantMessageStart(List<WireFrame> frames) {
        resetContentEmittedInTurn();
    }

    @Override
    protected void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        ensureStarted(frames);
        switch (delta) {
            case AssistantMessageEvent.ThinkingDelta td -> handleThinkingDelta(td, frames);
            case AssistantMessageEvent.ThinkingEnd ignored -> closeActiveReasoning(frames);
            case AssistantMessageEvent.TextDelta td -> handleTextDelta(td, frames);
            case AssistantMessageEvent.TextEnd ignored -> closeActiveText(frames);
            case AssistantMessageEvent.ToolCallStart tcs -> handleToolCallStart(tcs, frames);
            case AssistantMessageEvent.ToolCallDelta tcd -> handleToolCallDelta(tcd, frames);
            case AssistantMessageEvent.ToolCallEnd tce -> handleToolCallEnd(tce, frames);
            case AssistantMessageEvent.Done done -> {
                setLatestStopReason(done.reason());
                accumulateTurnMessageUsage(done.message().usage());
                closeActiveReasoning(frames);
                closeActiveText(frames);
            }
            case AssistantMessageEvent.Error err -> {
                setLatestStopReason(err.reason());
                closeActiveReasoning(frames);
                closeActiveText(frames);
            }
            default -> {
                // Start/TextStart/ThinkingStart open lazily on non-empty deltas.
            }
        }
    }

    @Override
    protected void handleDraftReset(List<WireFrame> frames) {
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        closeUnfinishedToolInputs("Draft reset; retrying model turn", frames);
        resetTurnState(true);
    }

    @Override
    protected void handleToolExecutionEnd(AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        emitToolOutput(event.toolCallId(), event.toolName(), event.result().isError(),
                event.result().text(), renderToolOutputValue(event.result()), frames);
    }

    @Override
    protected void handleReplayedToolExecutionEnd(Map<String, Object> payload, List<WireFrame> frames) {
        String toolCallId = JsonMaps.getString(payload, "toolCallId");
        if (isBlank(toolCallId)) {
            return;
        }
        String toolName = JsonMaps.getString(payload, "toolName");
        Map<String, Object> resultObj = JsonMaps.getObject(payload, "result");
        boolean isError = resultObj != null && Boolean.TRUE.equals(JsonMaps.getBoolean(resultObj, "isError"));
        String text = renderReplayedToolText(resultObj, false);
        Object details = resultObj == null ? null : resultObj.get("details");
        Object output = !text.isEmpty()
                ? text
                : (details != null ? ProtocolJournalSupport.sanitizeJsonValue(details) : "");
        emitToolOutput(toolCallId, isBlank(toolName) ? "tool" : toolName, isError, text, output, frames);
    }

    @Override
    protected void handleTurnEnd(AgentEvent.TurnEnd event, List<WireFrame> frames) {
        ensureStarted(frames);
        setLatestStopReason(event.assistantMessage().stopReason());
        closeOpenPartsAndStep(frames);
    }

    @Override
    protected void handleSuspensionOpened(SuspensionBatch batch, List<WireFrame> frames) {
        emitSuspensionBatch(batch, frames);
    }

    @Override
    protected void handleRunSuspended(String batchId, List<WireFrame> frames) {
        SuspensionBatch batch = takeOpenSuspension(batchId);
        ensureStarted(frames);
        if (batch != null) {
            emitSuspensionBatch(batch, frames);
        }
        closeOpenPartsAndStep(frames);
        emitFinish(ProtocolJournalSupport.hasToolSuspension(batch) ? "tool-calls" : "other", frames);
        emitDone(frames);
    }

    @Override
    protected void handleRunPaused(String actor, String reason, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        emitPausedData(actor, reason, frames);
        emitFinish("other", frames);
        emitDone(frames);
    }

    @Override
    protected void prepareCompletedStream(List<WireFrame> frames) {
        ensureStarted(frames);
    }

    @Override
    protected void finishCompletedStream(List<WireFrame> frames) {
        closeOpenPartsAndStep(frames);
        emitFinish(AiSdkProtocolAdapter.mapStopReason(latestStopReason()), frames);
        emitDone(frames);
    }

    @Override
    protected void handleTerminalError(Throwable error, RunState terminalState, List<WireFrame> frames) {
        ensureStarted(frames);
        closeOpenPartsAndStep(frames);
        if (terminalState == RunState.CANCELLED) {
            String raw = error == null ? null : error.getMessage();
            emitAbort(isBlank(raw) ? "cancelled" : ProtocolJournalSupport.sanitizeDiagnostic(raw), frames);
        } else {
            emitErrorAndFinish(ProtocolErrorPayload.from(error).message(), frames);
        }
        emitDone(frames);
    }

    @Override
    protected void handleComplete(WireCompletionContext completionContext, List<WireFrame> frames) {
        Objects.requireNonNull(completionContext, "completionContext");
        ensureStarted(frames);
        if (finishEmitted) {
            closeOpenPartsAndStep(frames);
            emitDone(frames);
            return;
        }
        super.handleComplete(completionContext, frames);
    }

    @Override
    protected void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        ensureStarted(frames);
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (includeReasoning() && !thinking.redacted() && !thinking.thinking().isEmpty()) {
                    closeActiveText(frames);
                    closeActiveReasoning(frames);
                    activeReasoningId = "rsn_" + currentTurnIndex + "_" + (++reasoningSeq);
                    frames.add(partFrame("reasoning-start", b -> b.put("id", activeReasoningId)));
                    frames.add(partFrame("reasoning-delta", b -> b
                            .put("id", activeReasoningId).put("delta", thinking.thinking())));
                    markContentEmitted();
                    closeActiveReasoning(frames);
                }
            } else if (block instanceof TextContent text && !text.text().isEmpty()) {
                emitFallbackText(text.text(), frames);
            } else if (block instanceof ToolCall call) {
                closeActiveReasoning(frames);
                closeActiveText(frames);
                ensureToolInputStarted(call.id(), call.name(), frames);
                ensureToolInputAvailable(call.id(), call.name(), call.arguments(), frames);
            }
        }
    }

    @Override
    protected void emitFallbackText(String text, List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        activeTextId = "txt_" + currentTurnIndex + "_" + (++textSeq);
        frames.add(partFrame("text-start", b -> b.put("id", activeTextId)));
        frames.add(partFrame("text-delta", b -> b.put("id", activeTextId).put("delta", text)));
        markContentEmitted();
        closeActiveText(frames);
    }

    @Override
    protected void ensureStarted(List<WireFrame> frames) {
        if (!startEmitted) {
            startEmitted = true;
            frames.add(partFrame("start", b -> b.put("messageId", "msg_" + runKey().runId())));
        }
    }

    private void handleThinkingDelta(AssistantMessageEvent.ThinkingDelta delta, List<WireFrame> frames) {
        if (!includeReasoning() || delta.delta().isEmpty()) {
            return;
        }
        closeActiveText(frames);
        if (activeReasoningId == null) {
            activeReasoningId = "rsn_" + currentTurnIndex + "_" + (++reasoningSeq);
            frames.add(partFrame("reasoning-start", b -> b.put("id", activeReasoningId)));
        }
        markContentEmitted();
        frames.add(partFrame("reasoning-delta", b -> b
                .put("id", activeReasoningId).put("delta", delta.delta())));
    }

    private void handleTextDelta(AssistantMessageEvent.TextDelta delta, List<WireFrame> frames) {
        if (delta.delta().isEmpty()) {
            return;
        }
        closeActiveReasoning(frames);
        if (activeTextId == null) {
            activeTextId = "txt_" + currentTurnIndex + "_" + (++textSeq);
            frames.add(partFrame("text-start", b -> b.put("id", activeTextId)));
        }
        markContentEmitted();
        frames.add(partFrame("text-delta", b -> b.put("id", activeTextId).put("delta", delta.delta())));
    }

    private void handleToolCallStart(AssistantMessageEvent.ToolCallStart start, List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        if (isBlank(start.toolCallId()) || isBlank(start.toolName())) {
            deferredToolCalls().deferIfAbsent(start.contentIndex());
            return;
        }
        activeToolInputsByIndex.put(
                start.contentIndex(), new ToolInputState(start.toolCallId(), start.toolName()));
        ensureToolInputStarted(start.toolCallId(), start.toolName(), frames);
    }

    private void handleToolCallDelta(AssistantMessageEvent.ToolCallDelta delta, List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        ToolInputState state = activeToolInputsByIndex.get(delta.contentIndex());
        if (state == null) {
            ToolCall resolved = resolveToolCallAt(delta.partial().content(), delta.contentIndex());
            if (resolved == null || isBlank(resolved.id()) || isBlank(resolved.name())) {
                deferredToolCalls().appendDelta(delta.contentIndex(), delta.delta());
                return;
            }
            state = new ToolInputState(resolved.id(), resolved.name());
            activeToolInputsByIndex.put(delta.contentIndex(), state);
            ensureToolInputStarted(state.toolCallId, state.toolName, frames);
        }
        String deferred = deferredToolCalls().consumeArgs(delta.contentIndex());
        if (deferred != null) {
            emitToolInputDelta(state.toolCallId, deferred, frames);
        }
        if (!delta.delta().isEmpty()) {
            emitToolInputDelta(state.toolCallId, delta.delta(), frames);
        }
    }

    private void handleToolCallEnd(AssistantMessageEvent.ToolCallEnd end, List<WireFrame> frames) {
        ToolCall toolCall = end.toolCall();
        String deferred = deferredToolCalls().consumeArgs(end.contentIndex());
        closeActiveReasoning(frames);
        closeActiveText(frames);
        ensureToolInputStarted(toolCall.id(), toolCall.name(), frames);
        if (deferred != null) {
            emitToolInputDelta(toolCall.id(), deferred, frames);
        }
        ensureToolInputAvailable(toolCall.id(), toolCall.name(), toolCall.arguments(), frames);
        activeToolInputsByIndex.remove(end.contentIndex());
    }

    private void emitToolOutput(
            String toolCallId,
            String toolName,
            boolean isError,
            String errorText,
            Object output,
            List<WireFrame> frames) {
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        ensureToolInputStarted(toolCallId, toolName, frames);
        ensureToolInputAvailable(toolCallId, toolName, JsonMaps.empty(), frames);
        if (isError) {
            String safe = errorText.isEmpty()
                    ? "Tool execution failed"
                    : ProtocolJournalSupport.sanitizeDiagnostic(errorText);
            frames.add(partFrame("tool-output-error", b -> b
                    .put("toolCallId", toolCallId).put("errorText", safe)));
        } else {
            frames.add(partFrame("tool-output-available", b -> b
                    .put("toolCallId", toolCallId).put("output", output)));
        }
    }

    private void emitToolInputDelta(String toolCallId, String delta, List<WireFrame> frames) {
        markContentEmitted();
        frames.add(partFrame("tool-input-delta", b -> b
                .put("toolCallId", toolCallId).put("inputTextDelta", delta)));
    }

    private void emitSuspensionBatch(SuspensionBatch batch, List<WireFrame> frames) {
        if (batch == null || !emittedSuspensionBatches.add(batch.batchId())) {
            return;
        }
        ensureStarted(frames);
        closeActiveReasoning(frames);
        closeActiveText(frames);
        for (SuspensionItem item : batch.items()) {
            if (item.request() instanceof ApprovalRequest approval) {
                frames.add(partFrame("tool-approval-request", b -> b
                        .put("approvalId", batch.batchId() + ":" + item.itemId())
                        .put("toolCallId", approval.toolCallId())));
            } else {
                frames.add(partFrame("data-ja-suspension", b -> b
                        .put("data", buildSuspensionData(batch, item, item.request()))));
            }
        }
    }

    private void ensureToolInputStarted(String toolCallId, String toolName, List<WireFrame> frames) {
        if (toolInputStarted.add(toolCallId)) {
            markContentEmitted();
            frames.add(partFrame("tool-input-start", b -> b
                    .put("toolCallId", toolCallId).put("toolName", toolName)));
        }
    }

    private void ensureToolInputAvailable(
            String toolCallId, String toolName, Map<String, Object> input, List<WireFrame> frames) {
        if (toolInputAvailableEmitted.add(toolCallId)) {
            markContentEmitted();
            frames.add(partFrame("tool-input-available", b -> b
                    .put("toolCallId", toolCallId).put("toolName", toolName)
                    .put("input", input == null ? JsonMaps.empty() : input)));
        }
    }

    private void closeActiveReasoning(List<WireFrame> frames) {
        if (activeReasoningId != null) {
            String id = activeReasoningId;
            activeReasoningId = null;
            frames.add(partFrame("reasoning-end", b -> b.put("id", id)));
        }
    }

    private void closeActiveText(List<WireFrame> frames) {
        if (activeTextId != null) {
            String id = activeTextId;
            activeTextId = null;
            frames.add(partFrame("text-end", b -> b.put("id", id)));
        }
    }

    private void closeUnfinishedToolInputs(String errorText, List<WireFrame> frames) {
        for (ToolInputState state : activeToolInputsByIndex.values()) {
            if (!toolInputAvailableEmitted.contains(state.toolCallId)) {
                toolInputStarted.remove(state.toolCallId);
                frames.add(partFrame("tool-input-error", b -> b
                        .put("toolCallId", state.toolCallId).put("toolName", state.toolName)
                        .put("input", JsonMaps.empty()).put("errorText", errorText)));
            }
        }
        activeToolInputsByIndex.clear();
        deferredToolCalls().clear();
    }

    private void closeOpenPartsAndStep(List<WireFrame> frames) {
        closeActiveReasoning(frames);
        closeActiveText(frames);
        closeUnfinishedToolInputs("Tool input did not complete", frames);
        if (stepOpen) {
            stepOpen = false;
            frames.add(partFrame("finish-step", b -> {
                // finish-step carries only type.
            }));
        }
    }

    private void emitPausedData(String actor, String reason, List<WireFrame> frames) {
        JsonMaps.Builder data = JsonMaps.builder().put("runId", runKey().runId())
                .put("reason", isBlank(reason) ? "Run paused" : ProtocolJournalSupport.sanitizeDiagnostic(reason));
        if (!isBlank(actor)) {
            data.put("actor", actor);
        }
        frames.add(partFrame("data-ja-paused", b -> b.put("data", data.build())));
    }

    private void emitFinish(String finishReason, List<WireFrame> frames) {
        finishEmitted = true;
        frames.add(partFrame("finish", b -> {
            b.put("finishReason", finishReason);
            if (includeUsage()) {
                b.put("messageMetadata", JsonMaps.builder()
                        .put("usage", AiSdkProtocolAdapter.usageToJson(resolveFinalUsage())).build());
            }
        }));
    }

    private void emitAbort(String reason, List<WireFrame> frames) {
        finishEmitted = true;
        frames.add(partFrame("abort", b -> b.put("reason", isBlank(reason) ? "cancelled" : reason)));
    }

    private void emitErrorAndFinish(String errorText, List<WireFrame> frames) {
        finishEmitted = true;
        frames.add(partFrame("error", b -> b.put("errorText", isBlank(errorText) ? "Run failed" : errorText)));
        frames.add(partFrame("finish", b -> b.put("finishReason", "error")));
    }

    private void emitDone(List<WireFrame> frames) {
        if (!isTerminated()) {
            markTerminated();
            frames.add(WireFrame.rawData(DONE_SENTINEL));
        }
    }

    private static Map<String, Object> buildSuspensionData(
            SuspensionBatch batch, SuspensionItem item, SuspensionRequest request) {
        JsonMaps.Builder data = JsonMaps.builder()
                .put("id", batch.batchId() + ":" + item.itemId())
                .put("batchId", batch.batchId()).put("itemId", item.itemId())
                .put("revision", batch.revision()).put("kind", item.kind().name());
        switch (request) {
            case InputRequest i -> data.put("title", i.title())
                    .put("description", ProtocolJournalSupport.sanitizeDiagnostic(i.description()))
                    .put("schema", i.schema());
            case ExternalCallRequest e -> {
                data.put("toolCallId", e.toolCallId()).put("toolName", e.toolName())
                        .put("executionKey", e.executionKey())
                        .put("arguments", ProtocolJournalSupport.sanitizeJsonObject(e.arguments()));
                if (!e.targetHint().isEmpty()) {
                    data.put("targetHint", e.targetHint());
                }
            }
            case ChildWaitRequest c -> data.put("childCount", c.childRuns().size()).put("requireAll", c.requireAll());
            default -> {
                // ApprovalRequest is handled via tool-approval-request above.
            }
        }
        return data.build();
    }

    private static Object renderToolOutputValue(ToolResult result) {
        if (!result.text().isEmpty()) {
            return SensitiveDataSanitizer.sanitize(result.text());
        }
        if (result.details() != null) {
            return ProtocolJournalSupport.sanitizeJsonValue(result.details());
        }
        return "";
    }

    private WireFrame partFrame(String type, Consumer<JsonMaps.Builder> fill) {
        JsonMaps.Builder builder = JsonMaps.builder().put("type", type);
        fill.accept(builder);
        return dataFrame(builder.build());
    }

    private record ToolInputState(String toolCallId, String toolName) {
    }
}
