/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.openai;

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
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolErrorPayload;
import io.github.kongweiguang.ja.protocol.ProtocolJournalSupport;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * OpenAI Chat Completions {@link ProtocolAdapter} supporting SSE streaming and JSON responses.
 *
 * <p>Produces wire payloads matching the OpenAI Chat Completions specification and verified
 * round-trip against {@code ja-ai}'s {@code OpenAiCompletionsProvider}: unnamed SSE JSON chunks
 * terminated by {@code [DONE]}, first-chunk-only {@code delta.role = "assistant"}, incremental
 * indexed {@code tool_calls}, optional {@code reasoning_content}, and trailing empty-choices usage
 * frames.
 *
 * @author kongweiguang
 */
public final class OpenAiChatProtocolAdapter implements ProtocolAdapter {
    /** Stable protocol identifier registered in {@code ProtocolAdapterRegistry}. */
    public static final String PROTOCOL_ID = "openai-chat";

    private static final String SSE_CONTENT_TYPE = "text/event-stream; charset=utf-8";
    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final String DEFAULT_MODEL = "ja-agent";
    private static final Map<String, String> STREAM_HEADERS = Map.of(
            "Cache-Control", "no-cache",
            "X-Accel-Buffering", "no");

    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates an adapter using a default {@link JacksonJsonCodec} and fail-closed media policy. */
    public OpenAiChatProtocolAdapter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /** Creates an adapter sharing {@code codec} with fail-closed default media policy. */
    public OpenAiChatProtocolAdapter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /** Creates an adapter with explicit JSON codec and inbound media security policy. */
    public OpenAiChatProtocolAdapter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /** Returns an inbound request parser/converter sharing this adapter's codec and media policy. */
    public OpenAiChatRequestConverter requestConverter() {
        return new OpenAiChatRequestConverter(codec, mediaPolicy);
    }

    @Override
    public String protocolId() {
        return PROTOCOL_ID;
    }

    @Override
    public String contentType(boolean streaming) {
        return streaming ? SSE_CONTENT_TYPE : JSON_CONTENT_TYPE;
    }

    /** Returns SSE buffering-suppression headers for streaming responses. */
    @Override
    public Map<String, String> responseHeaders(boolean streaming) {
        return streaming ? STREAM_HEADERS : Map.of();
    }

    @Override
    public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
        ProtocolStreamOptions effective =
                options == null ? ProtocolStreamOptions.defaults() : options;
        return context -> new OpenAiChatStreamSession(codec, context, effective);
    }

    @Override
    public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
        ProtocolJournalSupport.requireCompletedResult(result);
        ProtocolResponseOptions effective =
                options == null ? ProtocolResponseOptions.defaults() : options;
        AssistantMessage finalMessage = result.finalMessage();
        String model = resolveModel(effective.modelId(), finalMessage);
        long created = finalMessage != null
                ? finalMessage.timestamp().getEpochSecond()
                : Instant.now().getEpochSecond();

        JsonObject.Builder messageBuilder = JsonObject.builder().put("role", "assistant");
        String text = resolveText(result, finalMessage);
        boolean hasToolCalls = finalMessage != null && finalMessage.hasToolCalls();
        if (text.isEmpty() && hasToolCalls) {
            messageBuilder.putNull("content");
        } else {
            messageBuilder.put("content", text);
        }
        if (effective.includeReasoning() && finalMessage != null) {
            String visibleThinking = extractVisibleThinking(finalMessage);
            if (!visibleThinking.isEmpty()) {
                messageBuilder.put("reasoning_content", visibleThinking);
            }
        }
        if (hasToolCalls) {
            messageBuilder.put("tool_calls", encodeToolCalls(codec, finalMessage.toolCalls()));
        }

        String finishReason = mapStopReason(
                finalMessage != null ? finalMessage.stopReason() : null, hasToolCalls);
        JsonObject choice = JsonObject.builder()
                .put("index", 0L)
                .put("message", messageBuilder.build())
                .put("finish_reason", finishReason)
                .build();

        JsonObject.Builder root = JsonObject.builder()
                .put("id", "chatcmpl-" + result.runId())
                .put("object", "chat.completion")
                .put("created", created)
                .put("model", model)
                .put("choices", JsonArray.of(choice));
        if (effective.includeUsage()) {
            root.put("usage", encodeUsage(result.usage()));
        }
        return codec.toJson(root.build());
    }

    @Override
    public String encodeError(Throwable error) {
        return encodeErrorJson(codec, error);
    }

    /** Serializes a redacted OpenAI error envelope shared by streaming and non-streaming paths. */
    static String encodeErrorJson(JsonCodec codec, Throwable error) {
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        JsonObject errorBody = JsonObject.builder()
                .put("message", payload.message())
                .put("type", payload.errorType())
                .putNull("param")
                .put("code", payload.errorCode())
                .build();
        return codec.toJson(JsonObject.builder().put("error", errorBody).build());
    }

    /** Serializes OpenAI usage including cached prompt and reasoning completion details. */
    static JsonObject encodeUsage(Usage usage) {
        Usage safe = usage == null ? Usage.ZERO : usage;
        long total = safe.totalTokens() > 0L
                ? safe.totalTokens()
                : Math.addExact(safe.inputTokens(), safe.outputTokens());
        return JsonObject.builder()
                .put("prompt_tokens", safe.inputTokens())
                .put("completion_tokens", safe.outputTokens())
                .put("total_tokens", total)
                .put("prompt_tokens_details", JsonObject.builder()
                        .put("cached_tokens", safe.cacheReadTokens())
                        .build())
                .put("completion_tokens_details", JsonObject.builder()
                        .put("reasoning_tokens", safe.reasoningTokens())
                        .build())
                .build();
    }

    /** Maps Ja's normalized {@link StopReason} to OpenAI's {@code finish_reason} vocabulary. */
    static String mapStopReason(StopReason reason, boolean hasToolCalls) {
        if (reason == null) {
            return hasToolCalls ? "tool_calls" : "stop";
        }
        return switch (reason) {
            case STOP -> hasToolCalls ? "tool_calls" : "stop";
            case TOOL_USE -> "tool_calls";
            case LENGTH -> "length";
            case ERROR, ABORTED -> "stop";
            default -> "stop";
        };
    }

    /** Encodes finalized assistant tool calls into OpenAI's {@code message.tool_calls} array. */
    private static JsonArray encodeToolCalls(JsonCodec codec, List<ToolCall> toolCalls) {
        List<JsonValue> items = new ArrayList<>(toolCalls.size());
        for (ToolCall call : toolCalls) {
            items.add(JsonObject.builder()
                    .put("id", call.id())
                    .put("type", "function")
                    .put("function", JsonObject.builder()
                            .put("name", call.name())
                            .put("arguments", codec.toJson(call.arguments()))
                            .build())
                    .build());
        }
        return JsonArray.of(items);
    }

    /** Concatenates non-redacted thinking blocks so redacted reasoning never leaks to clients. */
    private static String extractVisibleThinking(AssistantMessage message) {
        StringBuilder sb = new StringBuilder();
        for (ContentBlock block : message.content()) {
            if (block instanceof ThinkingContent thinking
                    && !thinking.redacted()
                    && !thinking.thinking().isEmpty()) {
                sb.append(thinking.thinking());
            }
        }
        return sb.toString();
    }

    /** Resolves visible response text from the final assistant message or decoded result value. */
    private static String resolveText(AgentResult<?> result, AssistantMessage finalMessage) {
        if (finalMessage != null) {
            return finalMessage.text();
        }
        Object value = result.value();
        return value == null ? "" : String.valueOf(value);
    }

    /** Resolves the response model identifier preferring explicit options over message metadata. */
    private static String resolveModel(String overrideModel, AssistantMessage finalMessage) {
        if (overrideModel != null) {
            return overrideModel;
        }
        if (finalMessage != null && !finalMessage.model().isBlank()) {
            return finalMessage.model();
        }
        return DEFAULT_MODEL;
    }
}
