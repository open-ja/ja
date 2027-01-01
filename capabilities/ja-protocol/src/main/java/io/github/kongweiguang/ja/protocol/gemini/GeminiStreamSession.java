/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.gemini;

import io.github.kongweiguang.ja.agent.delivery.WireFrame;
import io.github.kongweiguang.ja.agent.delivery.WireSessionContext;
import io.github.kongweiguang.ja.agent.event.AgentEvent;
import io.github.kongweiguang.ja.agent.run.RunState;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.stream.AssistantMessageEvent;
import io.github.kongweiguang.ja.protocol.AbstractProtocolStreamSession;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.List;
import java.util.Map;

/**
 * Stateful single-connection Google Gemini {@code streamGenerateContent?alt=sse} session
 * extending {@link AbstractProtocolStreamSession}.
 *
 * <p>Uses unnamed {@link WireFrame.Kind#DATA} JSON frames with no {@code [DONE]} sentinel and
 * emits {@code finishReason} alongside {@code usageMetadata} strictly on the terminal chunk.
 *
 * @author kongweiguang
 */
final class GeminiStreamSession extends AbstractProtocolStreamSession {
    GeminiStreamSession(JsonCodec codec, ProtocolStreamOptions options, WireSessionContext context) {
        super(context, options, codec);
    }

    @Override
    protected void handleToolExecutionEnd(AgentEvent.ToolExecutionEnd event, List<WireFrame> frames) {
        if (!emitToolResultsAsText()) {
            return;
        }
        String text = renderToolResultText(event.result());
        if (!text.isEmpty()) {
            emitDeltaChunk(List.of(textPart(text)), frames);
        }
    }

    @Override
    protected void handleReplayedToolExecutionEnd(Map<String, Object> payload, List<WireFrame> frames) {
        if (!emitToolResultsAsText()) {
            return;
        }
        String text = renderReplayedToolText(JsonMaps.getObject(payload, "result"), true);
        if (!text.isEmpty()) {
            emitDeltaChunk(List.of(textPart(text)), frames);
        }
    }

    @Override
    protected void handleRunSuspended(String batchId, List<WireFrame> frames) {
        emitFinalChunk(frames);
    }

    @Override
    protected void handleRunPaused(String actor, String reason, List<WireFrame> frames) {
        emitFinalChunk(frames);
    }

    @Override
    protected void finishCompletedStream(List<WireFrame> frames) {
        emitFinalChunk(frames);
    }

    @Override
    protected void handleTerminalError(Throwable error, RunState terminalState, List<WireFrame> frames) {
        frames.add(WireFrame.data(encodeWithCodec(c -> GeminiProtocolAdapter.encodeError(error, c))));
        markTerminated();
    }

    @Override
    protected void handleAssistantDelta(AssistantMessageEvent delta, List<WireFrame> frames) {
        switch (delta) {
            case AssistantMessageEvent.Start start -> adoptModelIfDefault(start.partial().model());
            case AssistantMessageEvent.ThinkingDelta td -> {
                if (includeReasoning() && !td.delta().isEmpty()) {
                    emitDeltaChunk(List.of(thoughtPart(td.delta(), null)), frames);
                }
            }
            case AssistantMessageEvent.ThinkingEnd te -> {
                if (includeReasoning()) {
                    String signature = extractThinkingSignature(te.partial(), te.contentIndex());
                    if (!isBlank(signature)) {
                        emitDeltaChunk(List.of(thoughtSignatureOnlyPart(signature)), frames);
                    }
                }
            }
            case AssistantMessageEvent.TextDelta td -> {
                if (!td.delta().isEmpty()) {
                    emitDeltaChunk(List.of(textPart(td.delta())), frames);
                }
            }
            case AssistantMessageEvent.ToolCallEnd te ->
                    emitDeltaChunk(List.of(functionCallPart(te.toolCall())), frames);
            case AssistantMessageEvent.Done done -> {
                setLatestStopReason(done.reason());
                accumulateTurnMessageUsage(done.message().usage());
                adoptModelIfDefault(done.message().model());
            }
            default -> {
                // Other events have no Gemini SSE chunk representation.
            }
        }
    }

    @Override
    protected void emitAssistantMessageBlocks(AssistantMessage assistant, List<WireFrame> frames) {
        List<Object> parts = GeminiProtocolAdapter.encodeAssistantParts(assistant, includeReasoning());
        if (!parts.isEmpty()) {
            emitDeltaChunk(parts, frames);
        }
    }

    @Override
    protected void emitFallbackText(String text, List<WireFrame> frames) {
        emitDeltaChunk(List.of(textPart(text)), frames);
    }

    private void emitDeltaChunk(List<Object> parts, List<WireFrame> frames) {
        Map<String, Object> candidate = JsonMaps.builder()
                .put("content", JsonMaps.builder().put("role", "model").put("parts", parts).build())
                .put("index", 0).build();
        frames.add(dataFrame(JsonMaps.builder()
                .put("responseId", runKey().runId()).put("candidates", List.of(candidate))
                .put("modelVersion", modelId()).build()));
        markContentEmitted();
    }

    private void emitFinalChunk(List<WireFrame> frames) {
        Map<String, Object> candidate = JsonMaps.builder()
                .put("content", JsonMaps.builder().put("role", "model")
                        .put("parts", List.of()).build())
                .put("index", 0).put("finishReason", GeminiProtocolAdapter.mapFinishReason(latestStopReason()))
                .build();
        JsonMaps.Builder chunk = JsonMaps.builder()
                .put("responseId", runKey().runId()).put("candidates", List.of(candidate));
        if (includeUsage()) {
            chunk.put("usageMetadata", GeminiProtocolAdapter.buildUsageMetadata(resolveFinalUsage()));
        }
        frames.add(dataFrame(chunk.put("modelVersion", modelId()).build()));
        markTerminated();
    }

    /** Builds a plain Gemini text part. */
    static Map<String, Object> textPart(String text) {
        return JsonMaps.builder().put("text", text).build();
    }

    /** Builds a Gemini thought part with optional replay signature. */
    static Map<String, Object> thoughtPart(String text, String thoughtSignature) {
        JsonMaps.Builder part = JsonMaps.builder().put("text", text).put("thought", true);
        if (!isBlank(thoughtSignature)) {
            part.put("thoughtSignature", thoughtSignature);
        }
        return part.build();
    }

    private static Map<String, Object> thoughtSignatureOnlyPart(String thoughtSignature) {
        return JsonMaps.builder().put("text", "").put("thought", true)
                .put("thoughtSignature", thoughtSignature).build();
    }

    /** Builds a Gemini {@code functionCall} part preserving call id and optional thought signature. */
    static Map<String, Object> functionCallPart(ToolCall call) {
        JsonMaps.Builder functionCall = JsonMaps.builder().put("name", call.name()).put("args", call.arguments());
        if (!call.id().isBlank()) {
            functionCall.put("id", call.id());
        }
        JsonMaps.Builder part = JsonMaps.builder().put("functionCall", functionCall.build());
        if (!isBlank(call.thoughtSignature())) {
            part.put("thoughtSignature", call.thoughtSignature());
        }
        return part.build();
    }
}
