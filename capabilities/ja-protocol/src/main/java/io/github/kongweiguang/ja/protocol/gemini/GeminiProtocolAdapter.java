/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.gemini;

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
 * {@link ProtocolAdapter} exposing Ja agent runs through the Google Gemini GenerateContent wire
 * protocol ({@code generateContent} and {@code streamGenerateContent?alt=sse}).
 *
 * <p>Streaming uses unnamed {@link io.github.kongweiguang.ja.agent.delivery.WireFrame.Kind#DATA}
 * JSON chunks without {@code [DONE]} and emits {@code finishReason} exclusively on the terminal
 * chunk alongside {@code usageMetadata}, matching strict Gemini SDK and
 * {@code GoogleGeminiProvider} expectations.
 *
 * @author kongweiguang
 */
public final class GeminiProtocolAdapter implements ProtocolAdapter {
    /** Stable protocol identifier registered in {@code ProtocolAdapterRegistry}. */
    public static final String PROTOCOL_ID = "google-gemini";

    private static final String STREAM_CONTENT_TYPE = "text/event-stream; charset=utf-8";
    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final String DEFAULT_MODEL = "ja-agent";
    private static final Map<String, String> STREAM_HEADERS = Map.of(
            "Cache-Control", "no-cache",
            "X-Accel-Buffering", "no");

    private final JsonCodec codec;
    private final GeminiGenerateRequestConverter requestConverter;

    /** Creates an adapter with the default Jackson codec and fail-closed media policy. */
    public GeminiProtocolAdapter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates an adapter with a caller-provided codec and the default fail-closed media policy.
     *
     * @param codec JSON codec used for request parsing and wire serialization
     */
    public GeminiProtocolAdapter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /**
     * Creates an adapter with an explicit codec and media safety policy.
     *
     * @param codec JSON codec used for request parsing and wire serialization
     * @param mediaPolicy policy governing remote URIs and inline byte limits
     */
    public GeminiProtocolAdapter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.requestConverter = new GeminiGenerateRequestConverter(
                this.codec, Objects.requireNonNull(mediaPolicy, "mediaPolicy"));
    }

    /** Returns {@code "google-gemini"}. */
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

    /** Returns {@code true} because Gemini supports synchronous {@code generateContent} responses. */
    @Override
    public boolean supportsNonStreaming() {
        return true;
    }

    /** Returns the inbound request converter sharing this adapter's codec and media policy. */
    public GeminiGenerateRequestConverter requestConverter() {
        return requestConverter;
    }

    /** Creates a per-connection {@link WireEventTranslator} producing Gemini SSE frames. */
    @Override
    public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
        ProtocolStreamOptions effective =
                options == null ? ProtocolStreamOptions.defaults() : options;
        return context -> new GeminiStreamSession(codec, effective, context);
    }

    /** Encodes a finalized {@link AgentResult} as a standard Gemini {@code GenerateContentResponse}. */
    @Override
    public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
        ProtocolJournalSupport.requireCompletedResult(result);
        ProtocolResponseOptions effective =
                options == null ? ProtocolResponseOptions.defaults() : options;

        AssistantMessage finalMessage = result.finalMessage();
        List<JsonValue> parts = new ArrayList<>();
        if (finalMessage != null) {
            parts.addAll(encodeAssistantParts(finalMessage, effective.includeReasoning()));
        } else if (result.value() != null) {
            parts.add(GeminiStreamSession.textPart(String.valueOf(result.value())));
        }

        StopReason stopReason = finalMessage == null ? StopReason.STOP : finalMessage.stopReason();
        JsonObject candidate = JsonObject.builder()
                .put("content", JsonObject.builder()
                        .put("role", "model")
                        .put("parts", new JsonArray(parts))
                        .build())
                .put("index", 0)
                .put("finishReason", mapFinishReason(stopReason))
                .build();

        JsonObject.Builder response = JsonObject.builder()
                .put("responseId", result.runId())
                .put("candidates", new JsonArray(List.of(candidate)));
        if (effective.includeUsage()) {
            response.put("usageMetadata", buildUsageMetadata(result.usage()));
        }
        response.put("modelVersion", resolveModelVersion(effective, finalMessage));
        return codec.toJson(response.build());
    }

    /** Encodes a failure as Google's standard {@code {"error":{"code":...,"message":...,"status":...}}} body. */
    @Override
    public String encodeError(Throwable error) {
        return encodeError(error, codec);
    }

    /** Encodes a failure with the supplied codec for reuse by {@code GeminiStreamSession}. */
    static String encodeError(Throwable error, JsonCodec codec) {
        ProtocolErrorPayload payload = ProtocolErrorPayload.from(error);
        JsonObject envelope = JsonObject.builder()
                .put("error", JsonObject.builder()
                        .put("code", payload.httpStatus())
                        .put("message", payload.message())
                        .put("status", mapGoogleRpcStatus(payload.httpStatus()))
                        .build())
                .build();
        return codec.toJson(envelope);
    }

    /** Encodes assistant content blocks into ordered Gemini {@code parts} JSON values. */
    static List<JsonValue> encodeAssistantParts(
            AssistantMessage message, boolean includeReasoning) {
        List<JsonValue> parts = new ArrayList<>();
        for (ContentBlock block : message.content()) {
            if (block instanceof ThinkingContent thinking) {
                if (includeReasoning && !thinking.redacted()) {
                    parts.add(GeminiStreamSession.thoughtPart(
                            thinking.thinking(), thinking.thinkingSignature()));
                }
            } else if (block instanceof TextContent text) {
                parts.add(GeminiStreamSession.textPart(text.text()));
            } else if (block instanceof ToolCall call) {
                parts.add(GeminiStreamSession.functionCallPart(call));
            }
        }
        return parts;
    }

    /** Builds Gemini's five-field {@code usageMetadata} object with overflow-safe total computation. */
    static JsonObject buildUsageMetadata(Usage usage) {
        Usage safe = usage == null ? Usage.ZERO : usage;
        long total = safe.totalTokens() > 0L
                ? safe.totalTokens()
                : Math.addExact(safe.inputTokens(), safe.outputTokens());
        return JsonObject.builder()
                .put("promptTokenCount", safe.inputTokens())
                .put("candidatesTokenCount", safe.outputTokens())
                .put("totalTokenCount", total)
                .put("thoughtsTokenCount", safe.reasoningTokens())
                .put("cachedContentTokenCount", safe.cacheReadTokens())
                .build();
    }

    /** Maps Ja {@link StopReason} onto Gemini's official {@code finishReason} enumeration. */
    static String mapFinishReason(StopReason stopReason) {
        if (stopReason == StopReason.LENGTH) {
            return "MAX_TOKENS";
        }
        if (stopReason == StopReason.ERROR) {
            return "OTHER";
        }
        return "STOP";
    }

    /** Resolves model version label from explicit options, assistant metadata, or fallback. */
    private static String resolveModelVersion(
            ProtocolResponseOptions options, AssistantMessage finalMessage) {
        if (options.modelId() != null && !options.modelId().isBlank()) {
            return options.modelId();
        }
        if (finalMessage != null && !finalMessage.model().isBlank()) {
            return finalMessage.model();
        }
        return DEFAULT_MODEL;
    }

    /** Maps normalized HTTP status codes onto canonical Google RPC status names. */
    private static String mapGoogleRpcStatus(int httpStatus) {
        return switch (httpStatus) {
            case 400, 413, 415, 422 -> "INVALID_ARGUMENT";
            case 401 -> "UNAUTHENTICATED";
            case 403 -> "PERMISSION_DENIED";
            case 404 -> "NOT_FOUND";
            case 409, 410 -> "ABORTED";
            case 429 -> "RESOURCE_EXHAUSTED";
            case 502, 503 -> "UNAVAILABLE";
            case 504 -> "DEADLINE_EXCEEDED";
            default -> "INTERNAL";
        };
    }
}
