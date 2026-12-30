/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.aisdk;

import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Vercel AI SDK UI Message Stream v1 {@link ProtocolAdapter}.
 *
 * <p>Emits the mandatory {@code x-vercel-ai-ui-message-stream: v1} header on streaming responses,
 * maps Ja streaming events onto AI SDK v5+/v6 UI message stream parts terminated by
 * {@code [DONE]}, and also supports non-streaming JSON response synthesis for batch callers.
 *
 * @author kongweiguang
 */
public final class AiSdkProtocolAdapter implements ProtocolAdapter {
    /** Stable protocol registry identifier for Vercel AI SDK UI Message Stream v1. */
    public static final String PROTOCOL_ID = "vercel-ai-sdk";

    /** Mandatory response header identifying the Vercel AI SDK UI Message Stream v1 wire format. */
    public static final String STREAM_PROTOCOL_HEADER = "x-vercel-ai-ui-message-stream";

    /** Wire protocol version value paired with {@link #STREAM_PROTOCOL_HEADER}. */
    public static final String STREAM_PROTOCOL_VERSION = "v1";

    private static final String SSE_CONTENT_TYPE = "text/event-stream; charset=utf-8";
    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final Map<String, String> STREAMING_HEADERS = Map.of(
            STREAM_PROTOCOL_HEADER, STREAM_PROTOCOL_VERSION,
            "Cache-Control", "no-cache",
            "X-Accel-Buffering", "no");

    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates an adapter with default Jackson JSON codec and fail-closed media policy. */
    public AiSdkProtocolAdapter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /** Creates an adapter using the supplied JSON codec and default media policy. */
    public AiSdkProtocolAdapter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates an adapter with explicit JSON codec and media policy.
     *
     * @param codec non-null JSON codec
     * @param mediaPolicy non-null inbound media validation policy
     */
    public AiSdkProtocolAdapter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /** Returns {@code "vercel-ai-sdk"}. */
    @Override
    public String protocolId() {
        return PROTOCOL_ID;
    }

    /** Returns SSE content type for streaming responses and JSON content type otherwise. */
    @Override
    public String contentType(boolean streaming) {
        return streaming ? SSE_CONTENT_TYPE : JSON_CONTENT_TYPE;
    }

    /**
     * Returns {@code x-vercel-ai-ui-message-stream: v1} and {@code Cache-Control: no-cache} for
     * streaming responses so AI SDK {@code useChat} clients parse the v1 data stream protocol.
     */
    @Override
    public Map<String, String> responseHeaders(boolean streaming) {
        return streaming ? STREAMING_HEADERS : Map.of();
    }

    /** Returns {@code true}; non-streaming callers receive a synthesized UI message JSON summary. */
    @Override
    public boolean supportsNonStreaming() {
        return true;
    }

    /** Returns an inbound request converter sharing this adapter's codec and media policy. */
    public AiSdkRequestConverter requestConverter() {
        return new AiSdkRequestConverter(codec, mediaPolicy);
    }

    /** Creates a stateful per-connection {@code AiSdkStreamSession} factory. */
    @Override
    public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
        ProtocolStreamOptions effective =
                options == null ? ProtocolStreamOptions.defaults() : options;
        return context -> new AiSdkStreamSession(context, effective, codec);
    }

    /**
     * Encodes a completed {@link AgentResult} into a structured AI SDK UI message summary carrying
     * {@code messageId}, {@code parts}, kebab-case {@code finishReason}, and {@code metadata}.
     */
    @Override
    public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
        ProtocolJournalSupport.requireCompletedResult(result);
        ProtocolResponseOptions effective =
                options == null ? ProtocolResponseOptions.defaults() : options;
        List<JsonValue> parts = new ArrayList<>();
        AssistantMessage message = result.finalMessage();
        if (message != null) {
            for (ContentBlock block : message.content()) {
                switch (block) {
                    case ThinkingContent thinking -> {
                        if (effective.includeReasoning()
                                && !thinking.redacted()
                                && !thinking.thinking().isEmpty()) {
                            parts.add(JsonObject.builder()
                                    .put("type", "reasoning")
                                    .put("text", thinking.thinking())
                                    .build());
                        }
                    }
                    case TextContent text -> parts.add(JsonObject.builder()
                            .put("type", "text")
                            .put("text", text.text())
                            .build());
                    case ToolCall toolCall -> parts.add(JsonObject.builder()
                            .put("type", "tool-invocation")
                            .put("toolCallId", toolCall.id())
                            .put("toolName", toolCall.name())
                            .put("input", toolCall.arguments())
                            .build());
                    default -> {
                        // Other content blocks are omitted from assistant UI parts.
                    }
                }
            }
        } else if (result.value() != null) {
            parts.add(JsonObject.builder()
                    .put("type", "text")
                    .put("text", String.valueOf(result.value()))
                    .build());
        }

        String finishReason = message == null ? "stop" : mapStopReason(message.stopReason());
        JsonObject.Builder metadata = JsonObject.builder();
        String modelId = effective.modelId();
        if ((modelId == null || modelId.isBlank()) && message != null) {
            modelId = message.model();
        }
        if (modelId != null && !modelId.isBlank()) {
            metadata.put("model", modelId);
        }
        if (effective.includeUsage()) {
            metadata.put("usage", usageToJson(result.usage()));
        }

        JsonObject root = JsonObject.builder()
                .put("messageId", "msg_" + result.runId())
                .put("parts", JsonArray.of(parts))
                .put("finishReason", finishReason)
                .put("metadata", metadata.build())
                .build();
        return codec.toJson(root);
    }

    /** Encodes a failure into an AI SDK v1 error frame payload carrying {@code errorText}. */
    @Override
    public String encodeError(Throwable error) {
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        JsonObject root = JsonObject.builder()
                .put("type", "error")
                .put("errorText", payload.message())
                .build();
        return codec.toJson(root);
    }

    /** Maps Ja run state and stop reason onto strict AI SDK kebab-case finishReason strings. */
    static String mapStopReason(StopReason reason) {
        if (reason == null) {
            return "stop";
        }
        return switch (reason) {
            case STOP -> "stop";
            case LENGTH -> "length";
            case TOOL_USE -> "tool-calls";
            case ERROR -> "error";
            case ABORTED -> "other";
            default -> "other";
        };
    }

    /** Encodes Ja token usage into the AI SDK metadata usage shape with overflow-safe totals. */
    static JsonObject usageToJson(Usage usage) {
        Usage effective = usage == null ? Usage.ZERO : usage;
        long total = effective.totalTokens() > 0L
                ? effective.totalTokens()
                : Math.addExact(effective.inputTokens(), effective.outputTokens());
        return JsonObject.builder()
                .put("inputTokens", effective.inputTokens())
                .put("outputTokens", effective.outputTokens())
                .put("totalTokens", total)
                .put("cachedInputTokens", effective.cacheReadTokens())
                .put("reasoningTokens", effective.reasoningTokens())
                .build();
    }
}
