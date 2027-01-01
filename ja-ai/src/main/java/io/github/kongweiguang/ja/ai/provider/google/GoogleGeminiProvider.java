/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.provider.google;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.CompatibilityProfile;
import io.github.kongweiguang.ja.ai.model.CompletionRequest;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelApi;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.ModelRef;
import io.github.kongweiguang.ja.ai.model.ModelRouteSupport;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolChoice;
import io.github.kongweiguang.ja.ai.model.ToolDefinition;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.ai.spi.CredentialResolver;
import io.github.kongweiguang.ja.ai.spi.HttpRequestSpec;
import io.github.kongweiguang.ja.ai.spi.HttpTransport;
import io.github.kongweiguang.ja.ai.spi.RetryPolicy;
import io.github.kongweiguang.ja.ai.spi.SseEvent;
import io.github.kongweiguang.ja.ai.http.OkHttpTransport;
import io.github.kongweiguang.ja.ai.provider.AbstractStreamingProvider;
import io.github.kongweiguang.ja.ai.provider.AssistantMessageAccumulator;
import io.github.kongweiguang.ja.ai.provider.ProviderRequestSupport;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import okhttp3.OkHttpClient;

/**
 * Native Google Gemini streaming SSE adapter using header-based authentication and pure domain JSON.
 *
 * <p>Credentials are always sent via {@code x-goog-api-key} and never placed in URL query strings,
 * ensuring access logs and exception diagnostics cannot leak API keys. Shared request, validation,
 * extra-body, and strict JSON helpers delegate to {@link ProviderRequestSupport}.
 *
 * @author kongweiguang
 */
public final class GoogleGeminiProvider extends AbstractStreamingProvider {
    private static final String API_KEY_HEADER = "x-goog-api-key";
    private static final String PDF_MIME_TYPE = "application/pdf";
    private static final String SSE_DONE_MARKER = "[DONE]";
    private static final String UNSUPPORTED_URL_IMAGE_MESSAGE =
            "Google Gemini requires inline base64 image data; remote image URLs are not supported";

    private static final Set<String> GEMINI_PROTECTED_FIELDS = Set.of(
            "contents",
            "systemInstruction",
            "toolConfig",
            "generationConfig");

    private static final Set<String> UNSUPPORTED_SCHEMA_KEYS = Set.of(
            "$schema",
            "$id",
            "additionalProperties");

    /** Creates a Gemini provider with the default Jackson codec. */
    public GoogleGeminiProvider(
            HttpTransport transport, CredentialResolver credentials, RetryPolicy retryPolicy) {
        super(transport, credentials, retryPolicy);
    }

    /** Creates a Gemini provider with explicit codec and strategy ports. */
    public GoogleGeminiProvider(
            HttpTransport transport,
            JsonCodec codec,
            CredentialResolver credentials,
            RetryPolicy retryPolicy) {
        super(transport, codec, credentials, retryPolicy);
    }

    /** Creates a Gemini provider around a caller-owned OkHttp client. */
    public GoogleGeminiProvider(
            OkHttpClient client, CredentialResolver credentials, RetryPolicy retryPolicy) {
        this(new OkHttpTransport(client), credentials, retryPolicy);
    }

    /** Returns the Google Gemini native protocol route identifier. */
    @Override
    public String api() {
        return ModelApi.GOOGLE_GEMINI;
    }

    /** Supports only routes targeting the native Google Gemini protocol. */
    @Override
    public boolean supports(ModelRef model) {
        return model != null && ModelApi.GOOGLE_GEMINI.equals(model.api());
    }

    /** Returns the Gemini protocol ceiling intersected with the route's declared model capabilities. */
    @Override
    public ModelCapabilities capabilities(ModelRef model) {
        return ProviderRequestSupport.effectiveCapabilities(model);
    }

    /** Rejects remote URL images, unsupported structured output, and invalid attachments before credentials or HTTP traffic. */
    @Override
    protected void validateRequest(CompletionRequest request) {
        ProviderRequestSupport.validateAnonymousRoute(request);
        // Reject remote URL images before count/size budgets so Gemini always reports UNSUPPORTED_MEDIA.
        rejectUrlImages(request);
        ProviderRequestSupport.validateRequestConstraints(
                request, capabilities(request.model()), "Gemini");
    }

    /** Fails fast on remote image URLs across every message variant because Gemini requires inline base64 data. */
    private static void rejectUrlImages(CompletionRequest request) {
        for (Message message : request.messages()) {
            List<ContentBlock> blocks = switch (message) {
                case SystemMessage ignored -> List.of();
                case UserMessage user -> user.content();
                case AssistantMessage assistant -> assistant.content();
                case ToolResultMessage result -> result.content();
            };
            for (ContentBlock block : blocks) {
                if (block instanceof ImageContent image && image.isUrl()) {
                    throw JaException.unsupportedMedia(UNSUPPORTED_URL_IMAGE_MESSAGE);
                }
            }
        }
    }

    /** Builds a Gemini streamGenerateContent request with header auth and sanitized schemas. */
    @Override
    protected HttpRequestSpec buildRequest(CompletionRequest request, String credential) {
        CompatibilityProfile compatibility = request.model().compatibility();
        List<Object> systemParts = new ArrayList<>();
        addSystemPart(systemParts, request.systemPrompt());
        addSystemPart(systemParts, request.dynamicContextPrompt());

        List<Object> contents = new ArrayList<>();
        for (Message message : request.messages()) {
            if (message instanceof SystemMessage system) {
                addSystemPart(systemParts, ProviderRequestSupport.renderSystem(system));
            } else {
                contents.add(toContent(message));
            }
        }
        if (contents.isEmpty()) {
            throw JaException.invalidArgument("Gemini requires at least one non-system message");
        }

        JsonMaps.Builder body = JsonMaps.builder()
                .put("contents", contents);
        if (!systemParts.isEmpty()) {
            body.put("systemInstruction", JsonMaps.builder()
                    .put("parts", systemParts)
                    .build());
        }
        if (!request.tools().isEmpty()) {
            body.put("tools", encodeTools(request.tools()));
        }
        Map<String, Object> toolConfig = encodeToolConfig(request.toolChoice(), !request.tools().isEmpty());
        if (toolConfig != null) {
            body.put("toolConfig", toolConfig);
        }
        Map<String, Object> generationConfig = encodeGenerationConfig(request);
        if (generationConfig != null) {
            body.put("generationConfig", generationConfig);
        }
        ProviderRequestSupport.applyExtraBody(
                body, compatibility, codec(), GEMINI_PROTECTED_FIELDS);
        Map<String, String> headers =
                ProviderRequestSupport.sseHeaders(request, credential, API_KEY_HEADER, "");
        URI endpoint = ModelRouteSupport.ensureGeminiStreamQuery(request.model().endpoint());
        return HttpRequestSpec.post(
                endpoint, assembleHeaders(request, headers), codec().toJson(body.build()));
    }

    /** Creates fresh SSE parser state for one attempt sharing the logical message accumulator. */
    @Override
    protected StreamParser createParser(
            CompletionRequest request, AssistantMessageAccumulator accumulator) {
        return new GeminiParser(accumulator);
    }

    /** Appends a non-blank text part to {@code systemInstruction.parts}. */
    private static void addSystemPart(List<Object> parts, String text) {
        if (text != null && !text.isBlank()) {
            parts.add(JsonMaps.builder().put("text", text).build());
        }
    }

    /** Converts one non-system domain message to a Gemini {@code Content} object. */
    private Map<String, Object> toContent(Message message) {
        if (message instanceof UserMessage user) {
            return JsonMaps.builder()
                    .put("role", "user")
                    .put("parts", encodeUserParts(user.content()))
                    .build();
        }
        if (message instanceof AssistantMessage assistant) {
            return JsonMaps.builder()
                    .put("role", "model")
                    .put("parts", encodeAssistantParts(assistant.content()))
                    .build();
        }
        if (message instanceof ToolResultMessage result) {
            ProviderRequestSupport.rejectToolResultAttachments(result.content(), "Gemini");
            String text = ProviderRequestSupport.text(result.content());
            String payloadKey = result.isError() ? "error" : "result";
            JsonMaps.Builder responseBuilder = JsonMaps.builder()
                    .put("name", result.toolName())
                    .put("response", JsonMaps.builder()
                            .put(payloadKey, text)
                            .build());
            if (!result.toolCallId().isBlank()) {
                responseBuilder.put("id", result.toolCallId());
            }
            return JsonMaps.builder()
                    .put("role", "user")
                    .put("parts", List.of(JsonMaps.builder()
                            .put("functionResponse", responseBuilder.build())
                            .build()))
                    .build();
        }
        throw JaException.internalError("Unsupported Gemini message type", null);
    }

    /** Maps user text, images, PDFs, and text documents to Gemini content parts. */
    private static List<Object> encodeUserParts(List<ContentBlock> content) {
        List<Object> parts = new ArrayList<>();
        for (ContentBlock block : content) {
            if (block instanceof TextContent text) {
                parts.add(JsonMaps.builder().put("text", text.text()).build());
            } else if (block instanceof ImageContent image) {
                if (image.isUrl()) {
                    throw JaException.unsupportedMedia(UNSUPPORTED_URL_IMAGE_MESSAGE);
                }
                parts.add(inlineDataPart(image.mimeType(), image.base64Data()));
            } else if (block instanceof DocumentContent document) {
                if (PDF_MIME_TYPE.equals(document.mimeType())) {
                    parts.add(inlineDataPart(PDF_MIME_TYPE, document.base64Data()));
                } else {
                    parts.add(JsonMaps.builder()
                            .put("text", ProviderRequestSupport.delimitedDocument(document))
                            .build());
                }
            } else {
                throw JaException.invalidArgument("Unsupported Gemini user content block");
            }
        }
        return parts;
    }

    /** Maps assistant thinking, text, and functionCall blocks to Gemini model parts. */
    private static List<Object> encodeAssistantParts(List<ContentBlock> content) {
        List<Object> parts = new ArrayList<>();
        for (ContentBlock block : content) {
            if (block instanceof ThinkingContent thinking) {
                JsonMaps.Builder part = JsonMaps.builder()
                        .put("thought", true)
                        .put("text", thinking.thinking());
                if (thinking.thinkingSignature() != null && !thinking.thinkingSignature().isBlank()) {
                    part.put("thoughtSignature", thinking.thinkingSignature());
                }
                parts.add(part.build());
            } else if (block instanceof TextContent text) {
                parts.add(JsonMaps.builder().put("text", text.text()).build());
            } else if (block instanceof ToolCall call) {
                if (call.hasArgumentsError()) {
                    throw JaException.invalidArgument(
                            "Cannot replay invalid tool call arguments: " + call.id());
                }
                JsonMaps.Builder functionCall = JsonMaps.builder()
                        .put("name", call.name())
                        .put("args", call.arguments());
                if (!call.id().isBlank()) {
                    functionCall.put("id", call.id());
                }
                JsonMaps.Builder part = JsonMaps.builder()
                        .put("functionCall", functionCall.build());
                if (call.thoughtSignature() != null && !call.thoughtSignature().isBlank()) {
                    part.put("thoughtSignature", call.thoughtSignature());
                }
                parts.add(part.build());
            } else {
                throw JaException.invalidArgument("Unsupported Gemini assistant content block");
            }
        }
        return parts;
    }

    /** Encodes base64 media as a Gemini {@code inlineData} part. */
    private static Map<String, Object> inlineDataPart(String mimeType, String base64Data) {
        return JsonMaps.builder()
                .put("inlineData", JsonMaps.builder()
                        .put("mimeType", mimeType)
                        .put("data", base64Data)
                        .build())
                .build();
    }

    /** Encodes tool definitions into a single Gemini {@code functionDeclarations} wrapper. */
    private static List<Object> encodeTools(List<ToolDefinition> tools) {
        List<Object> declarations = new ArrayList<>(tools.size());
        for (ToolDefinition tool : tools) {
            JsonMaps.Builder declaration = JsonMaps.builder()
                    .put("name", tool.name())
                    .put("description", tool.description());
            if (tool.parameters() != null) {
                declaration.put("parameters", sanitizeSchema(tool.parameters()));
            }
            declarations.add(declaration.build());
        }
        return List.of(JsonMaps.builder()
                .put("functionDeclarations", declarations)
                .build());
    }

    /** Maps neutral tool selection modes to Gemini {@code functionCallingConfig}. */
    private static Map<String, Object> encodeToolConfig(ToolChoice toolChoice, boolean hasTools) {
        if (toolChoice instanceof ToolChoice.Auto) {
            if (!hasTools) {
                return null;
            }
            return functionCallingConfig("AUTO", null);
        }
        if (toolChoice instanceof ToolChoice.None) {
            return functionCallingConfig("NONE", null);
        }
        if (toolChoice instanceof ToolChoice.Required) {
            return functionCallingConfig("ANY", null);
        }
        if (toolChoice instanceof ToolChoice.Named named) {
            return functionCallingConfig("ANY", named.name());
        }
        throw JaException.invalidArgument("Unsupported tool choice: " + toolChoice);
    }

    /** Builds a {@code toolConfig.functionCallingConfig} payload. */
    private static Map<String, Object> functionCallingConfig(String mode, String allowedName) {
        JsonMaps.Builder config = JsonMaps.builder().put("mode", mode);
        if (allowedName != null) {
            config.put("allowedFunctionNames", List.of(allowedName));
        }
        return JsonMaps.builder()
                .put("functionCallingConfig", config.build())
                .build();
    }

    /** Builds {@code generationConfig} only when at least one generation knob is requested. */
    private static Map<String, Object> encodeGenerationConfig(CompletionRequest request) {
        JsonMaps.Builder config = JsonMaps.builder();
        boolean populated = false;
        if (request.temperature() != null) {
            config.put("temperature", request.temperature());
            populated = true;
        }
        if (request.maxTokens() != null) {
            config.put("maxOutputTokens", request.maxTokens());
            populated = true;
        }
        if (request.responseFormat() != null) {
            config.put("responseMimeType", "application/json");
            config.put("responseSchema", sanitizeSchema(request.responseFormat().schema()));
            populated = true;
        }
        if (request.thinkingLevel() != ThinkingLevel.OFF) {
            config.put("thinkingConfig", JsonMaps.builder()
                    .put("thinkingBudget",
                            ProviderRequestSupport.thinkingBudget(request.thinkingLevel()))
                    .build());
            populated = true;
        }
        return populated ? config.build() : null;
    }

    /**
     * Removes JSON Schema meta-keywords rejected by Gemini's OpenAPI-subset schema validator while
     * preserving user-defined keys inside {@code properties}, {@code $defs}, and
     * {@code definitions}, and converting nullable union types ({@code ["T", "null"]}) to Gemini's
     * {@code type: "T", nullable: true} representation.
     */
    private static Object sanitizeSchema(Object value) {
        return sanitizeSchema(value, false);
    }

    private static Object sanitizeSchema(Object value, boolean insideKeyMap) {
        if (value instanceof Map<?, ?> object) {
            JsonMaps.Builder sanitized = JsonMaps.builder();
            object.forEach((key, fieldValue) -> {
                String name = String.valueOf(key);
                if (!insideKeyMap && UNSUPPORTED_SCHEMA_KEYS.contains(name)) {
                    return;
                }
                if (!insideKeyMap && "type".equals(name) && fieldValue instanceof List<?> types) {
                    boolean hasNull = false;
                    List<Object> nonNull = new ArrayList<>(types.size());
                    for (Object t : types) {
                        if ("null".equals(t)) {
                            hasNull = true;
                        } else {
                            nonNull.add(t);
                        }
                    }
                    if (hasNull && nonNull.size() == 1) {
                        sanitized.put("type", nonNull.getFirst());
                        sanitized.put("nullable", true);
                        return;
                    }
                }
                boolean nextKeyMap = !insideKeyMap
                        && ("properties".equals(name)
                                || "$defs".equals(name)
                                || "definitions".equals(name));
                sanitized.put(name, sanitizeSchema(fieldValue, nextKeyMap));
            });
            return sanitized.build();
        }
        if (value instanceof List<?> array) {
            List<Object> items = new ArrayList<>(array.size());
            for (Object item : array) {
                items.add(sanitizeSchema(item, false));
            }
            return items;
        }
        return value;
    }

    /** Active block state used to emit strictly paired start/delta/end stream events. */
    private enum OpenBlockKind {
        NONE,
        TEXT,
        THINKING
    }

    /** Per-attempt SSE parser for Gemini streaming GenerateContent responses. */
    private final class GeminiParser implements StreamParser {
        private final AssistantMessageAccumulator accumulator;
        private OpenBlockKind openKind = OpenBlockKind.NONE;
        private final List<Integer> toolCallIndices = new ArrayList<>();
        private int openIndex = -1;
        private int callIndex;
        private boolean hasToolCalls;
        private boolean terminalReasonReceived;
        private StopReason stopReason = StopReason.STOP;
        private String responseId;
        private long inputTokens;
        private long outputTokens;
        private long cacheReadTokens;
        private long reasoningTokens;
        private long totalTokens;

        /** Creates parser state bound to the request accumulator. */
        private GeminiParser(AssistantMessageAccumulator accumulator) {
            this.accumulator = accumulator;
        }

        /** Parses one Gemini SSE data chunk containing candidate deltas, usage, or errors. */
        @Override
        @SuppressWarnings("unchecked")
        public void onEvent(SseEvent event) {
            String data = event.data();
            if (data == null || data.isBlank() || SSE_DONE_MARKER.equals(data.trim())) {
                return;
            }
            Map<String, Object> root = codec().parseObject(data);
            if (root.get("error") != null) {
                throw streamError(root);
            }
            String chunkResponseId = ProviderRequestSupport.string(root, "responseId");
            if (chunkResponseId != null && !chunkResponseId.isBlank()) {
                responseId = chunkResponseId;
                accumulator.updateResponseId(responseId);
            }
            Map<String, Object> usageMetadata = ProviderRequestSupport.object(root, "usageMetadata");
            if (usageMetadata != null) {
                readUsage(usageMetadata);
            }
            List<Object> candidates = ProviderRequestSupport.array(root, "candidates");
            if (candidates == null || candidates.isEmpty()) {
                checkPromptFeedback(root);
                return;
            }
            Object firstValue = candidates.get(0);
            if (!(firstValue instanceof Map<?, ?> rawCandidate)) {
                throw ProviderRequestSupport.wrongType("candidates[0]", "object");
            }
            Map<String, Object> candidate = (Map<String, Object>) rawCandidate;
            Map<String, Object> content = ProviderRequestSupport.object(candidate, "content");
            if (content != null) {
                List<Object> parts = ProviderRequestSupport.array(content, "parts");
                if (parts != null) {
                    processParts(parts);
                }
            }
            String finishReason = ProviderRequestSupport.string(candidate, "finishReason");
            if (finishReason != null && !finishReason.isBlank()) {
                StopReason mapped = mapFinishReason(finishReason);
                if (mapped != null) {
                    stopReason = mapped;
                    terminalReasonReceived = true;
                }
            }
        }

        /**
         * Closes any open block, requires an explicit terminal finishReason, and finalizes
         * accumulated Gemini usage and stop reason.
         *
         * <p>Treating premature EOF without a finishReason as {@code C0200} prevents truncated
         * responses or tool calls from being committed and executed as complete turns.
         */
        @Override
        public AssistantMessage complete() {
            closeOpenBlock();
            if (!terminalReasonReceived) {
                throw JaException.protocolError("Gemini SSE stream ended without a finishReason");
            }
            Usage usage = ProviderRequestSupport.finalizeUsage(
                    inputTokens, outputTokens, cacheReadTokens, 0L, reasoningTokens, totalTokens);
            return accumulator.complete(
                    ProviderRequestSupport.finalStopReason(stopReason, hasToolCalls),
                    usage,
                    responseId);
        }

        /** Invalidates previously emitted tool calls when the stream ends without a finishReason. */
        @Override
        public void onError(JaException error) {
            if (terminalReasonReceived) {
                return;
            }
            String reason = "Incomplete Gemini response without finishReason (" + error.code() + ")";
            for (int index : toolCallIndices) {
                accumulator.invalidateToolCall(index, reason);
            }
        }

        /** Routes each Gemini content part to thinking, text, or tool-call events. */
        @SuppressWarnings("unchecked")
        private void processParts(List<Object> parts) {
            for (int index = 0; index < parts.size(); index++) {
                Object partValue = parts.get(index);
                if (!(partValue instanceof Map<?, ?> rawPart)) {
                    throw ProviderRequestSupport.wrongType(
                            "candidates[0].content.parts[" + index + "]", "object");
                }
                Map<String, Object> part = (Map<String, Object>) rawPart;
                boolean isThought = ProviderRequestSupport.booleanValue(part, "thought");
                String thoughtSignature = ProviderRequestSupport.string(part, "thoughtSignature");
                String text = ProviderRequestSupport.string(part, "text");
                Map<String, Object> functionCall = ProviderRequestSupport.object(part, "functionCall");

                if (isThought) {
                    ensureOpenBlock(OpenBlockKind.THINKING);
                    if (thoughtSignature != null && !thoughtSignature.isBlank()) {
                        accumulator.updateThinkingSignature(openIndex, thoughtSignature);
                    }
                    if (text != null) {
                        accumulator.appendThinking(openIndex, text);
                    }
                } else if (functionCall != null) {
                    closeOpenBlock();
                    emitFunctionCall(functionCall, thoughtSignature);
                } else if (text != null) {
                    ensureOpenBlock(OpenBlockKind.TEXT);
                    accumulator.appendText(openIndex, text);
                }
            }
        }

        /**
         * Emits one complete tool call, assigning a deterministic synthetic id when omitted and
         * preserving any opaque Gemini {@code thoughtSignature} for subsequent turn replay.
         */
        private void emitFunctionCall(Map<String, Object> functionCall, String thoughtSignature) {
            String name = ProviderRequestSupport.string(functionCall, "name");
            if (name == null || name.isBlank()) {
                throw JaException.protocolError("Gemini functionCall is missing a non-blank name");
            }
            String providedId = ProviderRequestSupport.string(functionCall, "id");
            int currentCallIndex = callIndex++;
            String callId = (providedId != null && !providedId.isBlank())
                    ? providedId
                    : "gemini-call-" + currentCallIndex;
            Map<String, Object> args = ProviderRequestSupport.object(functionCall, "args");
            Map<String, Object> safeArgs = args == null ? Map.of() : args;
            String normalizedSignature = (thoughtSignature != null && !thoughtSignature.isBlank())
                    ? thoughtSignature
                    : null;
            int contentIndex = accumulator.beginToolCall(callId, name);
            toolCallIndices.add(contentIndex);
            if (normalizedSignature != null) {
                accumulator.updateToolCallThoughtSignature(contentIndex, normalizedSignature);
            }
            String serializedArgs = codec().toJson(safeArgs);
            if (!serializedArgs.isEmpty()) {
                accumulator.appendToolCall(contentIndex, serializedArgs);
            }
            ToolCall finalized = ToolCall.of(callId, name, safeArgs);
            if (normalizedSignature != null) {
                finalized = finalized.withThoughtSignature(normalizedSignature);
            }
            accumulator.endToolCall(contentIndex, finalized);
            hasToolCalls = true;
        }

        /** Opens a block of the requested kind, closing any different open block first. */
        private void ensureOpenBlock(OpenBlockKind target) {
            if (openKind == target) {
                return;
            }
            closeOpenBlock();
            if (target == OpenBlockKind.TEXT) {
                openIndex = accumulator.beginText();
                openKind = OpenBlockKind.TEXT;
            } else if (target == OpenBlockKind.THINKING) {
                openIndex = accumulator.beginThinking();
                openKind = OpenBlockKind.THINKING;
            }
        }

        /** Emits the matching terminal event for the currently open text or thinking block. */
        private void closeOpenBlock() {
            if (openKind == OpenBlockKind.TEXT) {
                accumulator.endText(openIndex);
            } else if (openKind == OpenBlockKind.THINKING) {
                accumulator.endThinking(openIndex);
            }
            openKind = OpenBlockKind.NONE;
            openIndex = -1;
        }

        /** Updates cumulative token usage fields reported in {@code usageMetadata}. */
        private void readUsage(Map<String, Object> usage) {
            inputTokens = ProviderRequestSupport.longOrDefault(usage, "promptTokenCount", inputTokens);
            outputTokens = ProviderRequestSupport.longOrDefault(usage, "candidatesTokenCount", outputTokens);
            cacheReadTokens = ProviderRequestSupport.longOrDefault(
                    usage, "cachedContentTokenCount", cacheReadTokens);
            reasoningTokens = ProviderRequestSupport.longOrDefault(
                    usage, "thoughtsTokenCount", reasoningTokens);
            totalTokens = ProviderRequestSupport.longOrDefault(usage, "totalTokenCount", totalTokens);
            accumulator.updateUsage(new Usage(
                    inputTokens,
                    outputTokens,
                    cacheReadTokens,
                    0L,
                    reasoningTokens,
                    totalTokens));
        }

        /** Rejects prompt-level safety blocks when Gemini returns no candidates. */
        private void checkPromptFeedback(Map<String, Object> root) {
            Map<String, Object> feedback = ProviderRequestSupport.object(root, "promptFeedback");
            if (feedback == null) {
                return;
            }
            String blockReason = ProviderRequestSupport.string(feedback, "blockReason");
            if (blockReason != null
                    && !blockReason.isBlank()
                    && !"BLOCK_REASON_UNSPECIFIED".equals(blockReason)) {
                throw JaException.providerError(
                        "Gemini blocked prompt: "
                                + SensitiveDataSanitizer.sanitizeDiagnostic(blockReason, 128),
                        false,
                        null,
                        null);
            }
        }

        /** Maps Gemini finish reasons to normalized stop reasons or structured terminal errors. */
        private StopReason mapFinishReason(String reason) {
            return switch (reason) {
                case "STOP" -> StopReason.STOP;
                case "MAX_TOKENS" -> StopReason.LENGTH;
                case "FINISH_REASON_UNSPECIFIED" -> null;
                case "SAFETY",
                        "RECITATION",
                        "BLOCKLIST",
                        "PROHIBITED_CONTENT",
                        "MALFORMED_FUNCTION_CALL",
                        "SPII",
                        "IMAGE_SAFETY",
                        "LANGUAGE",
                        "OTHER" -> throw JaException.providerError(
                        "Gemini stopped with finishReason="
                                + SensitiveDataSanitizer.sanitizeDiagnostic(reason, 128),
                        false,
                        null,
                        null);
                default -> throw JaException.protocolError(
                        "Unknown Gemini finishReason: "
                                + SensitiveDataSanitizer.sanitizeDiagnostic(reason, 128));
            };
        }

        /** Maps in-band Gemini SSE error payloads while preserving overflow and rate-limit codes. */
        @SuppressWarnings("unchecked")
        private JaException streamError(Map<String, Object> root) {
            Object errorValue = root.get("error");
            Map<String, Object> error = errorValue instanceof Map<?, ?> nested
                    ? (Map<String, Object>) nested
                    : root;
            String code = ProviderRequestSupport.optionalString(error, "code");
            String status = ProviderRequestSupport.optionalString(error, "status");
            String rawMessage = errorValue instanceof String text
                    ? text
                    : Objects.toString(
                            ProviderRequestSupport.optionalString(error, "message"),
                            "Gemini stream error");
            String message = SensitiveDataSanitizer.sanitizeDiagnostic(rawMessage, 1_024);
            String normalizedStatus = status == null ? "" : status.trim().toUpperCase(Locale.ROOT);
            if ("RESOURCE_EXHAUSTED".equals(normalizedStatus)) {
                return JaException.rateLimited(message, 429, null);
            }
            if ("UNAVAILABLE".equals(normalizedStatus)
                    || "DEADLINE_EXCEEDED".equals(normalizedStatus)
                    || "INTERNAL".equals(normalizedStatus)) {
                return JaException.providerError(message, true, null, null);
            }
            return ProviderRequestSupport.classifyOverflowOrProviderError(
                    code, status, rawMessage, message);
        }
    }
}
