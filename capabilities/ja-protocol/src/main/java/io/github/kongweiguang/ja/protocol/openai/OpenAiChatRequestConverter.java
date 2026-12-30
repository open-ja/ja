/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.openai;

import io.github.kongweiguang.ja.agent.run.RunOptions;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.error.SensitiveDataSanitizer;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingLevel;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import io.github.kongweiguang.ja.protocol.ProtocolMediaGuard;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Parses raw OpenAI Chat Completions JSON payloads and converts them into Ja {@link RunRequest}s.
 *
 * <p>Malformed client JSON is surfaced as {@link JaErrorCode#INVALID_ARGUMENT} (HTTP 400) rather
 * than upstream {@link JaErrorCode#PROTOCOL_ERROR} (HTTP 502). Inbound image references are
 * strictly checked against {@link ProtocolMediaPolicy}: {@code file://} URIs are always rejected,
 * remote {@code http(s)://} URLs are rejected unless explicitly opted in, and inline base64 data
 * URIs are bounded before decoding to prevent memory exhaustion.
 *
 * @author kongweiguang
 */
public final class OpenAiChatRequestConverter {
    private final JsonCodec codec;
    private final ProtocolMediaPolicy mediaPolicy;

    /** Creates a converter with default Jackson JSON codec and fail-closed media policy. */
    public OpenAiChatRequestConverter() {
        this(new JacksonJsonCodec(), ProtocolMediaPolicy.defaults());
    }

    /** Creates a converter with fail-closed default media policy. */
    public OpenAiChatRequestConverter(JsonCodec codec) {
        this(codec, ProtocolMediaPolicy.defaults());
    }

    /** Creates a converter with explicit JSON codec and media security policy. */
    public OpenAiChatRequestConverter(JsonCodec codec, ProtocolMediaPolicy mediaPolicy) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.mediaPolicy = Objects.requireNonNull(mediaPolicy, "mediaPolicy");
    }

    /**
     * Parses a raw OpenAI Chat Completions JSON object string into an immutable
     * {@link OpenAiChatRequest}.
     *
     * @param rawJson raw HTTP request JSON body
     * @return parsed and validated request model
     * @throws JaException with {@link JaErrorCode#INVALID_ARGUMENT} when JSON or fields are invalid
     */
    public OpenAiChatRequest parse(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw JaException.invalidArgument("OpenAI chat request body cannot be blank");
        }
        JsonObject root;
        try {
            root = codec.parseObject(rawJson);
        } catch (JaException error) {
            if (error.errorCode() == JaErrorCode.PROTOCOL_ERROR) {
                throw JaException.invalidArgument("Invalid OpenAI chat request JSON: " + error.getMessage());
            }
            throw error;
        }
        String model = root.getString("model");
        List<OpenAiChatRequest.Message> messages = parseMessages(root.getArray("messages"));
        boolean stream = Boolean.TRUE.equals(root.getBoolean("stream"));
        boolean includeUsage = false;
        JsonObject streamOptions = root.getObject("stream_options");
        if (streamOptions != null) {
            includeUsage = Boolean.TRUE.equals(streamOptions.getBoolean("include_usage"));
        }
        Double temperature = parseOptionalDouble(root, "temperature");
        Integer maxTokens = root.getInt("max_completion_tokens");
        if (maxTokens == null) {
            maxTokens = root.getInt("max_tokens");
        }
        List<String> stop = parseStop(root.get("stop"));
        String reasoningEffort = root.getString("reasoning_effort");
        String user = root.getString("user");
        JsonObject responseFormat = root.getObject("response_format");
        return new OpenAiChatRequest(
                model,
                messages,
                stream,
                includeUsage,
                temperature,
                maxTokens,
                stop,
                reasoningEffort,
                user,
                responseFormat);
    }

    /** Parses {@code rawJson} and converts it directly into a Ja {@link RunRequest}. */
    public RunRequest<String> toRunRequest(String rawJson) {
        return toRunRequest(parse(rawJson));
    }

    /**
     * Converts a parsed {@link OpenAiChatRequest} into a Ja {@link RunRequest}.
     *
     * <p>Extracts the latest {@code user} message and its validated multimodal content blocks while
     * mapping compatible sampling and reasoning parameters onto {@link RunOptions}.
     *
     * @param request validated OpenAI chat request
     * @return immutable Ja run request ready for session admission
     */
    public RunRequest<String> toRunRequest(OpenAiChatRequest request) {
        Objects.requireNonNull(request, "request");
        OpenAiChatRequest.Message latestUser = findLatestUserMessage(request.messages());
        List<ContentBlock> blocks = convertUserParts(latestUser.parts());
        RunOptions options = buildRunOptions(request);
        return RunRequest.<String>builder()
                .message(new UserMessage(blocks))
                .options(options)
                .build();
    }

    /**
     * Extracts the last user-role message while rejecting stateless requests ending with a
     * {@code tool} result message so callers never silently re-run an earlier user prompt.
     */
    private static OpenAiChatRequest.Message findLatestUserMessage(
            List<OpenAiChatRequest.Message> messages) {
        OpenAiChatRequest.Message tail = messages.get(messages.size() - 1);
        if ("tool".equals(tail.role())) {
            throw JaException.invalidArgument(
                    "Stateless OpenAI chat request ending with a tool result cannot re-run an "
                            + "earlier user prompt; submit tool outputs to the suspended run or "
                            + "append a follow-up user message");
        }
        for (int index = messages.size() - 1; index >= 0; index--) {
            OpenAiChatRequest.Message candidate = messages.get(index);
            if ("user".equals(candidate.role())) {
                return candidate;
            }
        }
        throw JaException.invalidArgument(
                "OpenAI chat request must contain at least one user message");
    }

    /** Converts OpenAI user content parts into Ja content blocks under {@link #mediaPolicy}. */
    private List<ContentBlock> convertUserParts(List<OpenAiChatRequest.ContentPart> parts) {
        List<ContentBlock> blocks = new ArrayList<>(parts.size());
        for (OpenAiChatRequest.ContentPart part : parts) {
            if ("text".equals(part.type())) {
                blocks.add(TextContent.of(part.text()));
            } else if ("image_url".equals(part.type())) {
                blocks.add(convertImageUrl(part.imageUrl()));
            }
        }
        if (blocks.isEmpty()) {
            throw JaException.invalidArgument(
                    "OpenAI user message contains no supported content");
        }
        return blocks;
    }

    /**
     * Validates an {@code image_url} reference against {@link ProtocolMediaGuard} and
     * {@link ProtocolMediaPolicy}.
     */
    private ContentBlock convertImageUrl(String rawUrl) {
        String trimmed = rawUrl.trim();
        if (ProtocolMediaGuard.isDataUri(trimmed)) {
            ProtocolMediaGuard.ParsedDataUri parsed = ProtocolMediaGuard.parseBase64DataUri(
                    trimmed, null, mediaPolicy, "Inline image");
            if (!parsed.mimeType().startsWith("image/")) {
                throw JaException.unsupportedMedia(
                        "Unsupported inline image MIME type: " + parsed.mimeType());
            }
            return new ImageContent(parsed.compactBase64(), parsed.mimeType());
        }
        URI uri = ProtocolMediaGuard.validateRemoteMediaUrl(trimmed, mediaPolicy);
        return TextContent.of("[image_url: " + SensitiveDataSanitizer.sanitize(uri.toString()) + "]");
    }

    /** Builds narrowing {@link RunOptions} from request sampling, effort, and caller metadata. */
    private static RunOptions buildRunOptions(OpenAiChatRequest request) {
        RunOptions.Builder builder = RunOptions.builder();
        if (request.temperature() != null) {
            builder.temperature(request.temperature());
        }
        if (request.maxTokens() != null) {
            builder.maxTokens(request.maxTokens());
        }
        if (request.reasoningEffort() != null) {
            builder.thinkingLevel(mapReasoningEffort(request.reasoningEffort()));
        }
        Map<String, String> metadata = new LinkedHashMap<>();
        if (request.model() != null) {
            metadata.put("openai.model", request.model());
        }
        if (request.user() != null) {
            metadata.put("openai.user", request.user());
        }
        String systemPrompt = collectSystemPrompt(request.messages());
        if (systemPrompt != null) {
            metadata.put("system_prompt", systemPrompt);
        }
        if (!metadata.isEmpty()) {
            builder.metadata(metadata);
        }
        return builder.build();
    }

    /** Collects non-blank {@code system} and {@code developer} instructions into a single prompt. */
    private static String collectSystemPrompt(List<OpenAiChatRequest.Message> messages) {
        List<String> instructions = new ArrayList<>();
        for (OpenAiChatRequest.Message message : messages) {
            if ("system".equals(message.role()) || "developer".equals(message.role())) {
                String text = message.text();
                if (!text.isBlank()) {
                    instructions.add(text);
                }
            }
        }
        return instructions.isEmpty() ? null : String.join("\n\n", instructions);
    }

    /** Maps OpenAI {@code reasoning_effort} values onto Ja's provider-neutral {@link ThinkingLevel}. */
    private static ThinkingLevel mapReasoningEffort(String effort) {
        return switch (effort.trim().toLowerCase(Locale.ROOT)) {
            case "none", "off" -> ThinkingLevel.OFF;
            case "minimal" -> ThinkingLevel.MINIMAL;
            case "low" -> ThinkingLevel.LOW;
            case "medium" -> ThinkingLevel.MEDIUM;
            case "high" -> ThinkingLevel.HIGH;
            default -> throw JaException.invalidArgument("Unsupported reasoning_effort: " + effort);
        };
    }

    /** Parses the required {@code messages} array into structured message records. */
    private static List<OpenAiChatRequest.Message> parseMessages(JsonArray array) {
        if (array == null || array.size() == 0) {
            throw JaException.invalidArgument("Field 'messages' must be a non-empty array");
        }
        List<OpenAiChatRequest.Message> messages = new ArrayList<>(array.size());
        for (int index = 0; index < array.size(); index++) {
            JsonValue item = array.get(index);
            if (!(item instanceof JsonObject object)) {
                throw JaException.invalidArgument("messages[" + index + "] must be a JSON object");
            }
            String role = object.getString("role");
            List<OpenAiChatRequest.ContentPart> parts = parseContentParts(object.get("content"));
            List<OpenAiChatRequest.ToolCallRef> toolCalls = parseToolCalls(object.getArray("tool_calls"));
            String toolCallId = object.getString("tool_call_id");
            String name = object.getString("name");
            messages.add(new OpenAiChatRequest.Message(role, parts, toolCalls, toolCallId, name));
        }
        return messages;
    }

    /** Parses either string or structured-array message {@code content}. */
    private static List<OpenAiChatRequest.ContentPart> parseContentParts(JsonValue content) {
        if (content == null || content instanceof JsonNull) {
            return List.of();
        }
        if (content instanceof JsonString text) {
            return List.of(OpenAiChatRequest.ContentPart.text(text.value()));
        }
        if (content instanceof JsonArray array) {
            List<OpenAiChatRequest.ContentPart> parts = new ArrayList<>(array.size());
            for (int index = 0; index < array.size(); index++) {
                JsonValue item = array.get(index);
                if (!(item instanceof JsonObject partObj)) {
                    throw JaException.invalidArgument(
                            "Message content part at index " + index + " must be a JSON object");
                }
                String type = partObj.getString("type");
                if ("text".equals(type)) {
                    String text = partObj.getString("text");
                    if (text == null) {
                        throw JaException.invalidArgument("Text content part requires 'text'");
                    }
                    parts.add(OpenAiChatRequest.ContentPart.text(text));
                } else if ("image_url".equals(type)) {
                    parts.add(parseImageUrlPart(partObj.get("image_url")));
                } else {
                    throw JaException.invalidArgument(
                            "Unsupported OpenAI content part type: " + type);
                }
            }
            return parts;
        }
        throw JaException.invalidArgument("Message 'content' must be a string, array, or null");
    }

    /** Parses an {@code image_url} object or string shorthand into a content part. */
    private static OpenAiChatRequest.ContentPart parseImageUrlPart(JsonValue imageValue) {
        if (imageValue instanceof JsonString url) {
            return OpenAiChatRequest.ContentPart.imageUrl(url.value(), null);
        }
        if (imageValue instanceof JsonObject imageObject) {
            String url = imageObject.getString("url");
            String detail = imageObject.getString("detail");
            return OpenAiChatRequest.ContentPart.imageUrl(url, detail);
        }
        throw JaException.invalidArgument("Field 'image_url' must be an object or string");
    }

    /** Parses optional assistant {@code tool_calls} entries. */
    private static List<OpenAiChatRequest.ToolCallRef> parseToolCalls(JsonArray array) {
        if (array == null || array.size() == 0) {
            return List.of();
        }
        List<OpenAiChatRequest.ToolCallRef> calls = new ArrayList<>(array.size());
        for (int index = 0; index < array.size(); index++) {
            JsonValue item = array.get(index);
            if (!(item instanceof JsonObject obj)) {
                throw JaException.invalidArgument("tool_calls[" + index + "] must be a JSON object");
            }
            JsonObject function = obj.getObject("function");
            if (function == null) {
                throw JaException.invalidArgument(
                        "tool_calls[" + index + "] requires a 'function' object");
            }
            calls.add(new OpenAiChatRequest.ToolCallRef(
                    obj.getString("id"),
                    obj.getString("type"),
                    function.getString("name"),
                    function.getString("arguments")));
        }
        return calls;
    }

    /** Parses optional {@code stop} as either a single string or a list of strings. */
    private static List<String> parseStop(JsonValue stopValue) {
        if (stopValue == null || stopValue instanceof JsonNull) {
            return List.of();
        }
        if (stopValue instanceof JsonString single) {
            return List.of(single.value());
        }
        if (stopValue instanceof JsonArray array) {
            List<String> stops = new ArrayList<>(array.size());
            for (int index = 0; index < array.size(); index++) {
                JsonValue element = array.get(index);
                if (!(element instanceof JsonString str)) {
                    throw JaException.invalidArgument("stop[" + index + "] must be a string");
                }
                stops.add(str.value());
            }
            return stops;
        }
        throw JaException.invalidArgument("Field 'stop' must be a string or array of strings");
    }

    /** Parses an optional decimal number field without losing validation on wrong JSON types. */
    private static Double parseOptionalDouble(JsonObject root, String field) {
        JsonValue value = root.get(field);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonNumber number) {
            double result = number.value().doubleValue();
            if (!Double.isFinite(result)) {
                throw JaException.invalidArgument("JSON field '" + field + "' must be finite");
            }
            return result;
        }
        throw JaException.invalidArgument("JSON field '" + field + "' must be number");
    }
}
