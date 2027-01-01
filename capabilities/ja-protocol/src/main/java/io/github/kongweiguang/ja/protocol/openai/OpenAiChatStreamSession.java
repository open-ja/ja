/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.openai;

import io.github.kongweiguang.ja.agent.delivery.WireCompletionContext;
import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunKey;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.AbstractProtocolStreamSession;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Stateful single-connection OpenAI Chat Completions SSE session extending
 * {@link AbstractProtocolStreamSession}.
 *
 * <p>Emits unnamed {@link WireFrame.Kind#DATA} chunks with {@code delta.role = "assistant"}
 * strictly on the first delta chunk, monotonic tool indices, blank-ID deferral via
 * {@link AbstractProtocolStreamSession#deferredToolCalls()}, optional trailing usage chunk, and a
 * single {@code [DONE]} sentinel.
 *
 * @author kongweiguang
 */
final class OpenAiChatStreamSession extends AbstractProtocolStreamSession {
    private final String completionId;
    private final long createdEpochSec;
    private final Map<Integer, Integer> toolIndexByContentIndex = new LinkedHashMap<>();
    private final Set<Integer> toolArgsEmittedByContentIndex = new LinkedHashSet<>();

    private int nextToolIndex;
    private boolean roleEmitted;
    private boolean turnHasToolCalls;
    private boolean finished;

    OpenAiChatStreamSession(
            JsonCodec codec, WireSessionContext context, ProtocolStreamOptions options) {
        super(context, options, codec);
        this.completionId = "chatcmpl-" + context.runKey().runId();
        this.createdEpochSec = Instant.now().getEpochSecond();
    }

    @Override
    public List<WireFrame> onGap(RunKey runKey, long expectedCursor, long highWatermark, String reason) {
        return isTerminated()
                ? List.of()
                : List.of(WireFrame.comment("stream-gap: " + (isBlank(reason) ? "gap" : reason)));
    }

    @Override
    protected void onResetTurnState() {
        toolIndexByContentIndex.clear();
        toolArgsEmittedByContentIndex.clear();
        turnHasToolCalls = false;
    }

    @Override
    protected void handleModelCallEnded(AgentEvent.ModelCallEnded event, List<WireFrame> frames) {
        StopReason parsed = event.stopReason() == null
                ? null
                : ProtocolJournalSupport.tryParseStopReason(event.stopReason());
        if (parsed != null) {
            setLatestStopReason(parsed);
        }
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
        markContentEmitted();
        frames.add(deltaChunk(newDeltaBuilder()
                .put("content", "\n[" + event.toolName() + "] " + text + "\n").build()));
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
        String toolName = JsonMaps.getString(payload, "toolName");
        markContentEmitted();
        frames.add(deltaChunk(newDeltaBuilder()
                .put("content", "\n[" + (isBlank(toolName) ? "tool" : toolName) + "] " + text + "\n").build()));
    }

    @Override
    protected void handleRunSuspended(String batchId, List<WireFrame> frames) {
        emitFinishAndDone((turnHasToolCalls || hasToolSuspension()) ? "tool_calls" : "stop", frames);
    }

    @Override
    protected void handleRunPaused(String actor, String reason, List<WireFrame> frames) {
        emitFinishAndDone("stop", frames);
    }

    @Override
    protected void finishCompletedStream(List<WireFrame> frames) {
        emitFinishAndDone(OpenAiChatProtocolAdapter.mapStopReason(latestStopReason(), turnHasToolCalls), frames);
    }

    @Override
    protected void handleTerminalError(Throwable error, RunState terminalState, List<WireFrame> frames) {
        if (terminalState == RunState.CANCELLED) {
            emitFinishAndDone("stop", frames);
        } else if (error instanceof JaException ja && ja.errorCode() == JaErrorCode.EXECUTION_REJECTED) {
            emitFinishAndDone("content_filter", frames);
        } else {
            emitErrorAndDone(error, frames);
        }
    }

    @Override
    protected void handleComplete(WireCompletionContext completionContext, List<WireFrame> frames) {
        if (finished) {
            markTerminated();
            frames.add(WireFrame.rawData(DONE_SENTINEL));
            return;
        }
        super.handleComplete(completionContext, frames);
    }

    @Override
    protected void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        switch (delta) {
            case AssistantMessageEvent.TextDelta d -> {
                if (!d.delta().isEmpty()) {
                    emitFallbackText(d.delta(), frames);
                }
            }
            case AssistantMessageEvent.ThinkingDelta d -> {
                if (includeReasoning() && !d.delta().isEmpty()) {
                    markContentEmitted();
                    frames.add(deltaChunk(newDeltaBuilder().put("reasoning_content", d.delta()).build()));
                }
            }
            case AssistantMessageEvent.ToolCallStart d -> {
                if (isBlank(d.toolCallId()) || isBlank(d.toolName())) {
                    deferredToolCalls().deferIfAbsent(d.contentIndex());
                    return;
                }
                int openAiIndex = nextToolIndex++;
                toolIndexByContentIndex.put(d.contentIndex(), openAiIndex);
                toolArgsEmittedByContentIndex.remove(d.contentIndex());
                turnHasToolCalls = true;
                markContentEmitted();
                frames.add(deltaChunk(newDeltaBuilder()
                        .put("tool_calls", List.of(toolCallEntry(openAiIndex, d.toolCallId(), d.toolName(), "")))
                        .build()));
            }
            case AssistantMessageEvent.ToolCallDelta d -> {
                if (d.delta().isEmpty()) {
                    return;
                }
                Integer openAiIndex = toolIndexByContentIndex.get(d.contentIndex());
                if (openAiIndex == null) {
                    deferredToolCalls().appendDelta(d.contentIndex(), d.delta());
                    return;
                }
                toolArgsEmittedByContentIndex.add(d.contentIndex());
                markContentEmitted();
                frames.add(deltaChunk(newDeltaBuilder()
                        .put("tool_calls", List.of(toolCallDelta(openAiIndex, d.delta()))).build()));
            }
            case AssistantMessageEvent.ToolCallEnd d -> handleToolCallEnd(d, frames);
            case AssistantMessageEvent.Done d -> {
                setLatestStopReason(d.reason());
                adoptModelIfDefault(d.message().model());
                accumulateTurnMessageUsage(d.message().usage());
            }
            case AssistantMessageEvent.Error d -> setLatestStopReason(d.reason());
            default -> {
                // Other events produce no OpenAI delta chunk.
            }
        }
    }

    private void handleToolCallEnd(AssistantMessageEvent.ToolCallEnd end, List<WireFrame> frames) {
        if (toolArgsEmittedByContentIndex.contains(end.contentIndex())) {
            return;
        }
        ToolCall toolCall = end.toolCall();
        String deferred = deferredToolCalls().consumeArgs(end.contentIndex());
        String encodedArgs = deferred != null ? deferred : encodeToolArguments(toolCall);
        Integer existingIndex = toolIndexByContentIndex.get(end.contentIndex());
        toolArgsEmittedByContentIndex.add(end.contentIndex());
        markContentEmitted();
        if (existingIndex != null) {
            frames.add(deltaChunk(newDeltaBuilder()
                    .put("tool_calls", List.of(toolCallDelta(existingIndex, encodedArgs))).build()));
            return;
        }
        int openAiIndex = nextToolIndex++;
        toolIndexByContentIndex.put(end.contentIndex(), openAiIndex);
        turnHasToolCalls = true;
        frames.add(deltaChunk(newDeltaBuilder().put("tool_calls",
                List.of(toolCallEntry(openAiIndex, toolCall.id(), toolCall.name(), encodedArgs))).build()));
    }

    @Override
    protected void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        for (ContentBlock block : assistant.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (includeReasoning() && !thinking.redacted() && !thinking.thinking().isEmpty()) {
                    markContentEmitted();
                    frames.add(deltaChunk(newDeltaBuilder().put("reasoning_content", thinking.thinking()).build()));
                }
            } else if (block instanceof TextContent text && !text.text().isEmpty()) {
                emitFallbackText(text.text(), frames);
            } else if (block instanceof ToolCall call) {
                int openAiIndex = nextToolIndex++;
                turnHasToolCalls = true;
                markContentEmitted();
                frames.add(deltaChunk(newDeltaBuilder().put("tool_calls",
                        List.of(toolCallEntry(openAiIndex, call.id(), call.name(), encodeToolArguments(call))))
                        .build()));
            }
        }
    }

    @Override
    protected void emitFallbackText(String text, List<WireFrame> frames) {
        markContentEmitted();
        frames.add(deltaChunk(newDeltaBuilder().put("content", text).build()));
    }

    private void emitErrorAndDone(Throwable error, List<WireFrame> frames) {
        if (!isTerminated()) {
            finished = true;
            markTerminated();
            frames.add(WireFrame.data(encodeWithCodec(c -> OpenAiChatProtocolAdapter.encodeErrorJson(c, error))));
            frames.add(WireFrame.rawData(DONE_SENTINEL));
        }
    }

    private void emitFinishAndDone(String finishReason, List<WireFrame> frames) {
        if (isTerminated()) {
            return;
        }
        if (!finished) {
            finished = true;
            frames.add(dataFrame(chunkEnvelope(List.of(JsonMaps.builder()
                    .put("index", 0L).put("delta", JsonMaps.empty()).put("finish_reason", finishReason)
                    .build()), null)));
            if (includeUsage()) {
                frames.add(dataFrame(chunkEnvelope(
                        List.of(), OpenAiChatProtocolAdapter.encodeUsage(resolveFinalUsage()))));
            }
        }
        markTerminated();
        frames.add(WireFrame.rawData(DONE_SENTINEL));
    }

    private String encodeToolArguments(ToolCall toolCall) {
        return toolCall.arguments().isEmpty() ? "{}" : toJson(toolCall.arguments());
    }

    private static Map<String, Object> toolCallEntry(int index, String id, String name, String arguments) {
        return JsonMaps.builder().put("index", index).put("id", id).put("type", "function")
                .put("function", JsonMaps.builder().put("name", name).put("arguments", arguments).build())
                .build();
    }

    private static Map<String, Object> toolCallDelta(int index, String arguments) {
        return JsonMaps.builder().put("index", index)
                .put("function", JsonMaps.builder().put("arguments", arguments).build()).build();
    }

    private JsonMaps.Builder newDeltaBuilder() {
        JsonMaps.Builder delta = JsonMaps.builder();
        if (!roleEmitted) {
            delta.put("role", "assistant");
            roleEmitted = true;
        }
        return delta;
    }

    private WireFrame deltaChunk(Map<String, Object> delta) {
        return dataFrame(chunkEnvelope(List.of(JsonMaps.builder()
                .put("index", 0L).put("delta", delta).put("finish_reason", null).build()), null));
    }

    private Map<String, Object> chunkEnvelope(List<Object> choices, Map<String, Object> usage) {
        JsonMaps.Builder root = JsonMaps.builder()
                .put("id", completionId).put("object", "chat.completion.chunk")
                .put("created", createdEpochSec).put("model", modelId()).put("choices", choices);
        if (usage != null) {
            root.put("usage", usage);
        }
        return root.build();
    }
}
