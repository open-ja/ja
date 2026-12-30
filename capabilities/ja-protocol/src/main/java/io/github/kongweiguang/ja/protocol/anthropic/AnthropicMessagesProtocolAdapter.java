/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.anthropic;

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
 * {@link ProtocolAdapter} exposing Ja agent runs through the Anthropic Messages wire protocol
 * ({@code /v1/messages}) for both SSE streaming and non-streaming JSON responses.
 *
 * <p>Streaming output uses strictly paired {@link io.github.kongweiguang.ja.agent.delivery.WireFrame.Kind#NAMED_EVENT}
 * frames without any {@code [DONE]} sentinel, ensuring full interoperability with official
 * Anthropic SDKs and Ja's own {@code AnthropicMessagesProvider}.
 *
 * @author kongweiguang
 */
public final class AnthropicMessagesProtocolAdapter implements ProtocolAdapter {
    /** Stable protocol identifier registered in {@code ProtocolAdapterRegistry}. */
    public static final String PROTOCOL_ID = "anthropic-messages";

    private static final String STREAM_CONTENT_TYPE = "text/event-stream; charset=utf-8";
    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final String DEFAULT_MODEL = "ja-agent";
    private static final Map<String, String> STREAM_HEADERS = Map.of(
            "Cache-Control", "no-cache",
            "X-Accel-Buffering", "no");

    private final JsonCodec codec;
    private final AnthropicMessagesRequestConverter requestConverter;

    /** Creates an adapter with the default Jackson codec and SSRF-safe media policy. */
    public AnthropicMessagesProtocolAdapter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates an adapter with a caller-provided codec and the default SSRF-safe media policy.
     *
     * @param codec JSON codec used for request parsing and wire serialization
     */
    public AnthropicMessagesProtocolAdapter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates an adapter with an explicit codec and media safety policy.
     *
     * @param codec JSON codec used for request parsing and wire serialization
     * @param mediaPolicy policy governing remote media URLs and inline byte limits
     */
    public AnthropicMessagesProtocolAdapter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.requestConverter = new AnthropicMessagesRequestConverter(
                this.codec, Objects.requireNonNull(mediaPolicy, "mediaPolicy"));
    }

    /** Returns {@code "anthropic-messages"}. */
    @Override
    public String protocolId() {
        return PROTOCOL_ID;
    }

    /** Returns {@code text/event-stream; charset=utf-8} for streaming and {@code application/json} otherwise. */
    @Override
    public String contentType(boolean streaming) {
        return streaming ? STREAM_CONTENT_TYPE : JSON_CONTENT_TYPE;
    }

    /** Returns SSE buffering-suppression headers for streaming responses. */
    @Override
    public Map<String, String> responseHeaders(boolean streaming) {
        return streaming ? STREAM_HEADERS : Map.of();
    }

    /** Returns {@code true} because Anthropic Messages supports non-streaming JSON responses. */
    @Override
    public boolean supportsNonStreaming() {
        return true;
    }

    /** Returns the inbound request converter sharing this adapter's codec and media policy. */
    public AnthropicMessagesRequestConverter requestConverter() {
        return requestConverter;
    }

    /** Creates a per-connection {@link WireEventTranslator} producing Anthropic SSE frames. */
    @Override
    public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
        ProtocolStreamOptions effective =
                options == null ? ProtocolStreamOptions.defaults() : options;
        return context -> new AnthropicMessagesStreamSession(codec, effective, context);
    }

    /** Encodes a terminal {@link AgentResult} as a standard Anthropic {@code message} JSON body. */
    @Override
    public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
        ProtocolJournalSupport.requireCompletedResult(result);
        ProtocolResponseOptions effective =
                options == null ? ProtocolResponseOptions.defaults() : options;

        AssistantMessage finalMessage = result.finalMessage();
        List<JsonValue> content = new ArrayList<>();
        boolean hasToolUse = false;
        if (finalMessage != null) {
            for (ContentBlock block : finalMessage.content()) {
                if (block instanceof ThinkingContent thinking) {
                    if (!effective.includeReasoning()) {
                        continue;
                    }
                    if (thinking.redacted()) {
                        content.add(JsonObject.builder()
                                .put("type", "redacted_thinking")
                                .put("data", Objects.toString(
                                        thinking.thinkingSignature(), thinking.thinking()))
                                .build());
                    } else {
                        JsonObject.Builder thinkingBlock = JsonObject.builder()
                                .put("type", "thinking")
                                .put("thinking", thinking.thinking());
                        if (thinking.thinkingSignature() != null
                                && !thinking.thinkingSignature().isBlank()) {
                            thinkingBlock.put("signature", thinking.thinkingSignature());
                        }
                        content.add(thinkingBlock.build());
                    }
                } else if (block instanceof TextContent text) {
                    content.add(JsonObject.builder()
                            .put("type", "text")
                            .put("text", text.text())
                            .build());
                } else if (block instanceof ToolCall call) {
                    hasToolUse = true;
                    content.add(JsonObject.builder()
                            .put("type", "tool_use")
                            .put("id", call.id())
                            .put("name", call.name())
                            .put("input", call.arguments())
                            .build());
                }
            }
        } else if (result.value() != null) {
            content.add(JsonObject.builder()
                    .put("type", "text")
                    .put("text", String.valueOf(result.value()))
                    .build());
        }

        String model = resolveModelId(effective, finalMessage);
        StopReason stopReason = finalMessage == null ? null : finalMessage.stopReason();
        String wireStopReason = mapStopReason(stopReason, null, hasToolUse);
        Usage usage = effective.includeUsage() ? result.usage() : Usage.ZERO;

        JsonObject response = JsonObject.builder()
                .put("id", "msg_" + result.runId())
                .put("type", "message")
                .put("role", "assistant")
                .put("content", new JsonArray(content))
                .put("model", model)
                .put("stop_reason", wireStopReason)
                .putNull("stop_sequence")
                .put("usage", AnthropicMessagesStreamSession.buildUsageObject(usage))
                .build();
        return codec.toJson(response);
    }

    /** Encodes a failure as Anthropic's standard {@code {"type":"error","error":{...}}} envelope. */
    @Override
    public String encodeError(Throwable error) {
        return encodeError(error, codec);
    }

    /** Encodes a failure with the supplied codec for reuse by {@code AnthropicMessagesStreamSession}. */
    static String encodeError(Throwable error, JsonCodec codec) {
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        String anthropicType = mapAnthropicErrorType(payload);
        JsonObject envelope = JsonObject.builder()
                .put("type", "error")
                .put("error", JsonObject.builder()
                        .put("type", anthropicType)
                        .put("message", payload.message())
                        .build())
                .build();
        return codec.toJson(envelope);
    }

    /** Maps Ja {@link StopReason} and optional raw provider reason to Anthropic {@code stop_reason}. */
    static String mapStopReason(StopReason stopReason, String rawStopReason, boolean hasToolUse) {
        if ("stop_sequence".equals(rawStopReason)) {
            return "stop_sequence";
        }
        if (stopReason == StopReason.TOOL_USE) {
            return "tool_use";
        }
        if (stopReason == StopReason.LENGTH) {
            return "max_tokens";
        }
        if (stopReason == StopReason.STOP) {
            return hasToolUse ? "tool_use" : "end_turn";
        }
        return hasToolUse ? "tool_use" : "end_turn";
    }

    /** Resolves response model label from explicit options, assistant metadata, or fallback. */
    private static String resolveModelId(
            ProtocolResponseOptions options, AssistantMessage finalMessage) {
        if (options.modelId() != null && !options.modelId().isBlank()) {
            return options.modelId();
        }
        if (finalMessage != null && !finalMessage.model().isBlank()) {
            return finalMessage.model();
        }
        return DEFAULT_MODEL;
    }

    /** Maps normalized HTTP status and error classification onto Anthropic's official error types. */
    private static String mapAnthropicErrorType(ProtocolErrorPayload payload) {
        int status = payload.httpStatus();
        return switch (status) {
            case 400, 413, 415, 422 -> "invalid_request_error";
            case 401 -> "authentication_error";
            case 403 -> "permission_error";
            case 404 -> "not_found_error";
            case 429 -> "rate_limit_error";
            case 529, 503 -> "overloaded_error";
            default -> "api_error";
        };
    }
}
