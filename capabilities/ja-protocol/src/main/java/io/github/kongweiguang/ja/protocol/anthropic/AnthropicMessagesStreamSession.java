/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.anthropic;

import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.AbstractProtocolStreamSession;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Stateful single-connection wire translation session emitting strictly paired Anthropic Messages
 * SSE events, extending {@link AbstractProtocolStreamSession}.
 *
 * <p>Preserves interleaved parallel tool-call isolation (buffering concurrent {@code tool_use}
 * blocks until the active block closes) and blank-ID {@code ToolCallStart} deferral via
 * {@link AbstractProtocolStreamSession#deferredToolCalls()}.
 *
 * @author kongweiguang
 */
final class AnthropicMessagesStreamSession extends AbstractProtocolStreamSession {
    private boolean messageStarted;
    private int nextBlockIndex;
    private OpenBlockKind openBlockKind = OpenBlockKind.NONE;
    private int openBlockIndex = -1;
    private int openToolContentIndex = -1;
    private String openToolCallId;
    private boolean openToolHasDelta;
    private boolean turnHasToolUse;

    AnthropicMessagesStreamSession(
            JsonCodec codec, ProtocolStreamOptions options, WireSessionContext context) {
        super(context, options, codec);
    }

    @Override
    public List<WireFrame> onHeartbeat() {
        return isTerminated() ? List.of() : List.of(WireFrame.of("ping", "{\"type\":\"ping\"}"));
    }

    @Override
    protected void onResetTurnState() {
        turnHasToolUse = false;
    }

    @Override
    protected void handleAssistantMessageStart(List<WireFrame> frames) {
        resetTurnState(true);
        ensureMessageStarted(frames);
    }

    @Override
    protected void handleDraftReset(List<WireFrame> frames) {
        closeOpenBlock(frames);
        resetTurnState(true);
    }

    @Override
    protected void afterAssistantMessageEnd(List<WireFrame> frames) {
        closeOpenBlock(frames);
    }

    @Override
    protected void handleToolExecutionEnd(AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        if (!emitToolResultsAsText()) {
            return;
        }
        String text = renderToolResultText(event.result());
        if (text.isEmpty()) {
            return;
        }
        ensureMessageStarted(frames);
        ensureOpenBlock(OpenBlockKind.TEXT, frames);
        emitDelta("text_delta", "text", text, frames);
        closeOpenBlock(frames);
    }

    @Override
    protected void handleReplayedToolExecutionEnd(Map<String, Object> payload, List<WireFrame> frames) {
        if (!emitToolResultsAsText()) {
            return;
        }
        String text = renderReplayedToolText(JsonMaps.getObject(payload, "result"), true);
        if (text.isEmpty()) {
            return;
        }
        ensureMessageStarted(frames);
        ensureOpenBlock(OpenBlockKind.TEXT, frames);
        emitDelta("text_delta", "text", text, frames);
        closeOpenBlock(frames);
    }

    @Override
    protected void handleRunSuspended(String batchId, List<WireFrame> frames) {
        if (hasToolSuspension()) {
            turnHasToolUse = true;
        }
        ensureMessageStarted(frames);
        finishStream(frames, null);
    }

    @Override
    protected void handleRunPaused(String actor, String reason, List<WireFrame> frames) {
        ensureMessageStarted(frames);
        finishStream(frames, "end_turn");
    }

    @Override
    protected void prepareCompletedStream(List<WireFrame> frames) {
        ensureMessageStarted(frames);
    }

    @Override
    protected void finishCompletedStream(List<WireFrame> frames) {
        ensureMessageStarted(frames);
        finishStream(frames, null);
    }

    @Override
    protected void handleTerminalError(Throwable error, RunState terminalState, List<WireFrame> frames) {
        closeOpenBlock(frames);
        frames.add(WireFrame.of(
                "error", encodeWithCodec(c -> AnthropicMessagesProtocolAdapter.encodeError(error, c))));
        markTerminated();
    }

    @Override
    protected void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        switch (delta) {
            case AssistantMessageEvent.Start start -> {
                adoptModelIfDefault(start.partial().model());
                ensureMessageStarted(frames);
            }
            case AssistantMessageEvent.ThinkingStart ignored -> openIfAllowed(OpenBlockKind.THINKING, frames);
            case AssistantMessageEvent.ThinkingDelta td -> {
                if (includeReasoning()) {
                    openIfAllowed(OpenBlockKind.THINKING, frames);
                    if (!td.delta().isEmpty()) {
                        emitDelta("thinking_delta", "thinking", td.delta(), frames);
                    }
                }
            }
            case AssistantMessageEvent.ThinkingEnd te -> {
                if (includeReasoning() && openBlockKind == OpenBlockKind.THINKING) {
                    String signature = extractThinkingSignature(te.partial(), te.contentIndex());
                    if (!isBlank(signature)) {
                        emitDelta("signature_delta", "signature", signature, frames);
                    }
                    closeOpenBlock(frames);
                }
            }
            case AssistantMessageEvent.TextStart ignored -> openIfAllowed(OpenBlockKind.TEXT, frames);
            case AssistantMessageEvent.TextDelta td -> {
                openIfAllowed(OpenBlockKind.TEXT, frames);
                if (!td.delta().isEmpty()) {
                    emitDelta("text_delta", "text", td.delta(), frames);
                }
            }
            case AssistantMessageEvent.TextEnd ignored -> {
                if (openBlockKind == OpenBlockKind.TEXT) {
                    closeOpenBlock(frames);
                }
            }
            case AssistantMessageEvent.ToolCallStart ts -> handleToolCallStart(ts, frames);
            case AssistantMessageEvent.ToolCallDelta td -> handleToolCallDelta(td, frames);
            case AssistantMessageEvent.ToolCallEnd te -> handleToolCallEnd(te, frames);
            case AssistantMessageEvent.Done done -> {
                closeOpenBlock(frames);
                setLatestStopReason(done.reason());
                accumulateTurnMessageUsage(done.message().usage());
                adoptModelIfDefault(done.message().model());
            }
            case AssistantMessageEvent.Error ignored -> closeOpenBlock(frames);
            default -> {
                // Other events have no Anthropic SSE delta representation.
            }
        }
    }

    private void openIfAllowed(OpenBlockKind kind, List<WireFrame> frames) {
        if (kind != OpenBlockKind.THINKING || includeReasoning()) {
            ensureMessageStarted(frames);
            ensureOpenBlock(kind, frames);
        }
    }

    private void handleToolCallStart(AssistantMessageEvent.ToolCallStart toolStart, List<WireFrame> frames) {
        int contentIndex = toolStart.contentIndex();
        String id = toolStart.toolCallId();
        String name = toolStart.toolName();
        if (isBlank(id) || isBlank(name)
                || (openBlockKind == OpenBlockKind.TOOL_USE && openToolContentIndex != contentIndex)) {
            deferredToolCalls().defer(contentIndex);
            return;
        }
        ensureMessageStarted(frames);
        openToolBlock(id, name, frames);
        openToolContentIndex = contentIndex;
    }

    private void handleToolCallDelta(AssistantMessageEvent.ToolCallDelta toolDelta, List<WireFrame> frames) {
        if (toolDelta.delta().isEmpty()) {
            return;
        }
        int contentIndex = toolDelta.contentIndex();
        if (openBlockKind == OpenBlockKind.TOOL_USE && openToolContentIndex == contentIndex) {
            openToolHasDelta = true;
            emitDelta("input_json_delta", "partial_json", toolDelta.delta(), frames);
        } else {
            deferredToolCalls().appendDelta(contentIndex, toolDelta.delta());
        }
    }

    private void handleToolCallEnd(AssistantMessageEvent.ToolCallEnd toolEnd, List<WireFrame> frames) {
        ToolCall call = toolEnd.toolCall();
        int contentIndex = toolEnd.contentIndex();
        String deferred = deferredToolCalls().consumeArgs(contentIndex);
        ensureMessageStarted(frames);
        if (openBlockKind != OpenBlockKind.TOOL_USE || !Objects.equals(openToolCallId, call.id())) {
            openToolBlock(call.id(), call.name(), frames);
            openToolContentIndex = contentIndex;
        }
        if (deferred != null) {
            openToolHasDelta = true;
            emitDelta("input_json_delta", "partial_json", deferred, frames);
        } else if (!openToolHasDelta && call.arguments().size() > 0) {
            emitDelta("input_json_delta", "partial_json", toJson(call.arguments()), frames);
        }
        closeOpenBlock(frames);
    }

    @Override
    protected void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        ensureMessageStarted(frames);
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking && includeReasoning()) {
                if (thinking.redacted()) {
                    emitRedactedThinkingBlock(
                            thinking.thinkingSignature() != null ? thinking.thinkingSignature() : thinking.thinking(),
                            frames);
                } else {
                    ensureOpenBlock(OpenBlockKind.THINKING, frames);
                    if (!thinking.thinking().isEmpty()) {
                        emitDelta("thinking_delta", "thinking", thinking.thinking(), frames);
                    }
                    if (!isBlank(thinking.thinkingSignature())) {
                        emitDelta("signature_delta", "signature", thinking.thinkingSignature(), frames);
                    }
                    closeOpenBlock(frames);
                }
            } else if (block instanceof TextContent text) {
                ensureOpenBlock(OpenBlockKind.TEXT, frames);
                if (!text.text().isEmpty()) {
                    emitDelta("text_delta", "text", text.text(), frames);
                }
                closeOpenBlock(frames);
            } else if (block instanceof ToolCall call) {
                openToolBlock(call.id(), call.name(), frames);
                if (call.arguments().size() > 0) {
                    emitDelta("input_json_delta", "partial_json", toJson(call.arguments()), frames);
                }
                closeOpenBlock(frames);
            }
        }
    }

    @Override
    protected void emitFallbackText(String text, List<WireFrame> frames) {
        ensureOpenBlock(OpenBlockKind.TEXT, frames);
        emitDelta("text_delta", "text", text, frames);
    }

    private void emitRedactedThinkingBlock(String data, List<WireFrame> frames) {
        closeOpenBlock(frames);
        int index = nextBlockIndex++;
        frames.add(namedFrame("content_block_start", JsonMaps.builder()
                .put("type", "content_block_start").put("index", index)
                .put("content_block", JsonMaps.builder()
                        .put("type", "redacted_thinking").put("data", data == null ? "" : data).build())
                .build()));
        frames.add(namedFrame("content_block_stop", JsonMaps.builder()
                .put("type", "content_block_stop").put("index", index).build()));
        markContentEmitted();
    }

    private void ensureMessageStarted(List<WireFrame> frames) {
        if (messageStarted) {
            return;
        }
        messageStarted = true;
        Map<String, Object> message = JsonMaps.builder()
                .put("id", "msg_" + runKey().runId()).put("type", "message").put("role", "assistant")
                .put("content", List.of()).put("model", modelId())
                .put("stop_reason", null).put("stop_sequence", null).put("usage", buildUsageObject(Usage.ZERO))
                .build();
        frames.add(namedFrame("message_start", JsonMaps.builder()
                .put("type", "message_start").put("message", message).build()));
    }

    private void ensureOpenBlock(OpenBlockKind target, List<WireFrame> frames) {
        if (openBlockKind == target) {
            return;
        }
        closeOpenBlock(frames);
        int index = nextBlockIndex++;
        Map<String, Object> contentBlock = target == OpenBlockKind.THINKING
                ? JsonMaps.builder().put("type", "thinking").put("thinking", "").build()
                : JsonMaps.builder().put("type", "text").put("text", "").build();
        frames.add(namedFrame("content_block_start", JsonMaps.builder()
                .put("type", "content_block_start").put("index", index).put("content_block", contentBlock).build()));
        openBlockKind = target;
        openBlockIndex = index;
        markContentEmitted();
    }

    private void openToolBlock(String id, String name, List<WireFrame> frames) {
        closeOpenBlock(frames);
        int index = nextBlockIndex++;
        frames.add(namedFrame("content_block_start", JsonMaps.builder()
                .put("type", "content_block_start").put("index", index)
                .put("content_block", JsonMaps.builder()
                        .put("type", "tool_use").put("id", id).put("name", name).put("input", JsonMaps.empty())
                        .build())
                .build()));
        openBlockKind = OpenBlockKind.TOOL_USE;
        openBlockIndex = index;
        openToolCallId = id;
        openToolHasDelta = false;
        turnHasToolUse = true;
        markContentEmitted();
    }

    private void closeOpenBlock(List<WireFrame> frames) {
        if (openBlockKind == OpenBlockKind.NONE) {
            return;
        }
        frames.add(namedFrame("content_block_stop", JsonMaps.builder()
                .put("type", "content_block_stop").put("index", openBlockIndex).build()));
        openBlockKind = OpenBlockKind.NONE;
        openBlockIndex = -1;
        openToolContentIndex = -1;
        openToolCallId = null;
        openToolHasDelta = false;
    }

    private void emitDelta(String deltaType, String field, String value, List<WireFrame> frames) {
        frames.add(namedFrame("content_block_delta", JsonMaps.builder()
                .put("type", "content_block_delta").put("index", openBlockIndex)
                .put("delta", JsonMaps.builder().put("type", deltaType).put(field, value).build())
                .build()));
    }

    private void finishStream(List<WireFrame> frames, String overrideStopReason) {
        closeOpenBlock(frames);
        String stopReason = overrideStopReason != null
                ? overrideStopReason
                : AnthropicMessagesProtocolAdapter.mapStopReason(latestStopReason(), rawStopReason(), turnHasToolUse);
        Usage usageToEmit = includeUsage() ? resolveFinalUsage() : Usage.ZERO;
        frames.add(namedFrame("message_delta", JsonMaps.builder()
                .put("type", "message_delta")
                .put("delta", JsonMaps.builder().put("stop_reason", stopReason).put("stop_sequence", null).build())
                .put("usage", buildUsageObject(usageToEmit))
                .build()));
        frames.add(WireFrame.of("message_stop", "{\"type\":\"message_stop\"}"));
        markTerminated();
    }

    /** Builds Anthropic's four-field usage object matching both {@code message_start} and {@code message_delta}. */
    static Map<String, Object> buildUsageObject(Usage usage) {
        Usage safe = usage == null ? Usage.ZERO : usage;
        return JsonMaps.builder()
                .put("input_tokens", safe.inputTokens())
                .put("cache_creation_input_tokens", safe.cacheWriteTokens())
                .put("cache_read_input_tokens", safe.cacheReadTokens())
                .put("output_tokens", safe.outputTokens())
                .build();
    }

    private enum OpenBlockKind {
        NONE,
        THINKING,
        TEXT,
        TOOL_USE
    }
}
