/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.anthropic;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonCodec;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Immutable parsed representation of an inbound Anthropic Messages API ({@code /v1/messages})
 * request payload.
 *
 * <p>Uses {@link JsonCodec} and Ja domain JSON values exclusively so Jackson types never leak into
 * the public protocol model. Supports both plain-string and content-block forms for {@code system}
 * and {@code messages[*].content}.
 *
 * @author kongweiguang
 * @param model requested model identifier, nullable when routed by server defaults
 * @param maxTokens optional positive maximum output token limit
 * @param system optional flattened system prompt text
 * @param messages non-empty ordered conversation messages
 * @param stream whether the caller requested SSE streaming
 * @param temperature optional sampling temperature
 * @param topP optional nucleus sampling probability
 * @param stopSequences optional immutable list of custom stop sequences
 * @param thinking optional Anthropic extended thinking configuration
 * @param userId optional end-user identifier from {@code metadata.user_id}
 */
public record AnthropicMessagesRequest(
        String model,
        Integer maxTokens,
        String system,
        List<MessageItem> messages,
        boolean stream,
        Double temperature,
        Double topP,
        List<String> stopSequences,
        ThinkingConfig thinking,
        String userId) {

    /** Validates required message presence, numeric bounds, and freezes list snapshots. */
    public AnthropicMessagesRequest {
        Objects.requireNonNull(messages, "messages");
        if (messages.isEmpty()) {
            throw JaException.invalidArgument("Anthropic messages must not be empty");
        }
        messages = List.copyOf(messages);
        stopSequences = stopSequences == null ? List.of() : List.copyOf(stopSequences);
        if (maxTokens != null && maxTokens <= 0) {
            throw JaException.invalidArgument("Anthropic max_tokens must be positive");
        }
        if (temperature != null && (!Double.isFinite(temperature) || temperature < 0.0)) {
            throw JaException.invalidArgument(
                    "Anthropic temperature must be finite and non-negative");
        }
        if (topP != null && (!Double.isFinite(topP) || topP < 0.0 || topP > 1.0)) {
            throw JaException.invalidArgument("Anthropic top_p must be within [0, 1]");
        }
    }

    /**
     * Parses a raw Anthropic Messages JSON request string using the supplied codec.
     *
     * @param json raw UTF-8 JSON object payload
     * @param codec JSON codec used to parse the payload
     * @return immutable parsed request
     */
    public static AnthropicMessagesRequest parse(String json, JsonCodec codec) {
        Objects.requireNonNull(codec, "codec");
        if (json == null || json.isBlank()) {
            throw JaException.invalidArgument("Request JSON cannot be blank");
        }
        JsonObject root = parseRequestObject(json, codec);
        return fromJson(root);
    }

    /**
     * Converts a parsed JSON object into an {@link AnthropicMessagesRequest}, enforcing strict
     * Anthropic schema field types before any agent execution begins.
     *
     * @param root parsed JSON root object
     * @return immutable parsed request
     */
    public static AnthropicMessagesRequest fromJson(JsonObject root) {
        Objects.requireNonNull(root, "root");
        String model = optionalString(root, "model");
        Integer maxTokens = optionalInt(root, "max_tokens");
        String system = parseSystem(root.get("system"));
        List<MessageItem> messages = parseMessages(root.get("messages"));
        boolean stream = optionalBoolean(root, "stream", false);
        Double temperature = optionalDouble(root, "temperature");
        Double topP = optionalDouble(root, "top_p");
        List<String> stopSequences = parseStopSequences(root.get("stop_sequences"));
        ThinkingConfig thinking = parseThinking(root.get("thinking"));
        String userId = parseUserId(root.get("metadata"));
        return new AnthropicMessagesRequest(
                model,
                maxTokens,
                system,
                messages,
                stream,
                temperature,
                topP,
                stopSequences,
                thinking,
                userId);
    }

    /** Parses raw JSON into an object while normalizing malformed input as HTTP 400 invalid input. */
    private static JsonObject parseRequestObject(String json, JsonCodec codec) {
        try {
            return codec.parseObject(json);
        } catch (JaException error) {
            throw JaException.invalidArgument("Invalid Anthropic request JSON: " + error.getMessage());
        }
    }

    /** Parses {@code system} from either a plain string or an array of text blocks. */
    private static String parseSystem(JsonValue value) {
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonString string) {
            return string.value();
        }
        if (value instanceof JsonArray array) {
            List<String> parts = new ArrayList<>();
            for (int index = 0; index < array.size(); index++) {
                JsonValue element = array.get(index);
                if (!(element instanceof JsonObject block)) {
                    throw JaException.invalidArgument("Anthropic system block must be an object");
                }
                String type = requireString(block, "type");
                if (!"text".equals(type)) {
                    throw JaException.invalidArgument(
                            "Unsupported Anthropic system block type: " + type);
                }
                String text = requireString(block, "text");
                if (!text.isBlank()) {
                    parts.add(text);
                }
            }
            return parts.isEmpty() ? null : String.join("\n\n", parts);
        }
        throw JaException.invalidArgument("Anthropic system must be a string or block array");
    }

    /** Parses the required {@code messages} array of user and assistant turns. */
    private static List<MessageItem> parseMessages(JsonValue value) {
        if (!(value instanceof JsonArray array) || array.size() == 0) {
            throw JaException.invalidArgument("Anthropic messages must be a non-empty array");
        }
        List<MessageItem> items = new ArrayList<>(array.size());
        for (int index = 0; index < array.size(); index++) {
            JsonValue element = array.get(index);
            if (!(element instanceof JsonObject messageObj)) {
                throw JaException.invalidArgument("Anthropic message entry must be an object");
            }
            String role = requireString(messageObj, "role");
            if (!"user".equals(role) && !"assistant".equals(role)) {
                throw JaException.invalidArgument("Unsupported Anthropic message role: " + role);
            }
            List<ContentPart> parts = parseContentParts(messageObj.get("content"));
            items.add(new MessageItem(role, parts));
        }
        return items;
    }

    /** Parses {@code content} as either a plain string or an ordered array of typed blocks. */
    private static List<ContentPart> parseContentParts(JsonValue value) {
        if (value instanceof JsonString string) {
            return List.of(new TextPart(string.value()));
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.invalidArgument(
                    "Anthropic message content must be a string or array of content blocks");
        }
        List<ContentPart> parts = new ArrayList<>(array.size());
        for (int index = 0; index < array.size(); index++) {
            JsonValue element = array.get(index);
            if (!(element instanceof JsonObject block)) {
                throw JaException.invalidArgument("Anthropic content block must be an object");
            }
            parts.add(parseContentBlock(block));
        }
        return parts;
    }

    /** Parses one typed Anthropic content block into its sealed {@link ContentPart} representation. */
    private static ContentPart parseContentBlock(JsonObject block) {
        String type = requireString(block, "type");
        return switch (type) {
            case "text" -> new TextPart(requireString(block, "text"));
            case "image" -> parseImagePart(block);
            case "document" -> parseDocumentPart(block);
            case "tool_use" -> parseToolUsePart(block);
            case "tool_result" -> parseToolResultPart(block);
            case "thinking" -> new ThinkingPart(
                    Objects.toString(optionalString(block, "thinking"), ""),
                    optionalString(block, "signature"),
                    false);
            case "redacted_thinking" -> new ThinkingPart(
                    "",
                    optionalString(block, "data"),
                    true);
            default -> throw JaException.invalidArgument(
                    "Unsupported Anthropic content block type: " + type);
        };
    }

    /** Parses an Anthropic {@code image} content block carrying base64 or URL source metadata. */
    private static ImagePart parseImagePart(JsonObject block) {
        JsonObject source = requireObject(block, "source");
        String sourceType = requireString(source, "type");
        if ("base64".equals(sourceType)) {
            String mediaType = requireString(source, "media_type");
            String data = requireString(source, "data");
            return new ImagePart(sourceType, mediaType, data, null);
        }
        if ("url".equals(sourceType)) {
            String url = requireString(source, "url");
            return new ImagePart(sourceType, optionalString(source, "media_type"), null, url);
        }
        throw JaException.invalidArgument("Unsupported Anthropic image source type: " + sourceType);
    }

    /** Parses an Anthropic {@code document} content block supporting base64, plain text, or URL. */
    private static DocumentPart parseDocumentPart(JsonObject block) {
        JsonObject source = requireObject(block, "source");
        String sourceType = requireString(source, "type");
        String title = optionalString(block, "title");
        if ("base64".equals(sourceType) || "text".equals(sourceType)) {
            String mediaType = requireString(source, "media_type");
            String data = requireString(source, "data");
            return new DocumentPart(sourceType, mediaType, data, null, title);
        }
        if ("url".equals(sourceType)) {
            String url = requireString(source, "url");
            return new DocumentPart(sourceType, optionalString(source, "media_type"), null, url, title);
        }
        throw JaException.invalidArgument(
                "Unsupported Anthropic document source type: " + sourceType);
    }

    /** Parses an assistant {@code tool_use} block. */
    private static ToolUsePart parseToolUsePart(JsonObject block) {
        String id = requireString(block, "id");
        String name = requireString(block, "name");
        JsonValue inputValue = block.get("input");
        JsonObject input;
        if (inputValue == null || inputValue instanceof JsonNull) {
            input = JsonObject.empty();
        } else if (inputValue instanceof JsonObject obj) {
            input = obj;
        } else {
            throw JaException.invalidArgument("Anthropic tool_use input must be a JSON object");
        }
        return new ToolUsePart(id, name, input);
    }

    /** Parses a user {@code tool_result} block whose content may be a string or text block array. */
    private static ToolResultPart parseToolResultPart(JsonObject block) {
        String toolUseId = requireString(block, "tool_use_id");
        boolean isError = optionalBoolean(block, "is_error", false);
        JsonValue contentValue = block.get("content");
        String contentText;
        if (contentValue == null || contentValue instanceof JsonNull) {
            contentText = "";
        } else if (contentValue instanceof JsonString string) {
            contentText = string.value();
        } else if (contentValue instanceof JsonArray array) {
            StringBuilder combined = new StringBuilder();
            for (int index = 0; index < array.size(); index++) {
                JsonValue element = array.get(index);
                if (element instanceof JsonObject inner && "text".equals(optionalString(inner, "type"))) {
                    String text = optionalString(inner, "text");
                    if (text != null) {
                        combined.append(text);
                    }
                }
            }
            contentText = combined.toString();
        } else {
            throw JaException.invalidArgument(
                    "Anthropic tool_result content must be a string or array");
        }
        return new ToolResultPart(toolUseId, contentText, isError);
    }

    /** Parses optional {@code stop_sequences} string array. */
    private static List<String> parseStopSequences(JsonValue value) {
        if (value == null || value instanceof JsonNull) {
            return List.of();
        }
        if (!(value instanceof JsonArray array)) {
            throw JaException.invalidArgument("Anthropic stop_sequences must be an array");
        }
        List<String> sequences = new ArrayList<>(array.size());
        for (int index = 0; index < array.size(); index++) {
            JsonValue element = array.get(index);
            if (!(element instanceof JsonString string)) {
                throw JaException.invalidArgument(
                        "Anthropic stop_sequences elements must be strings");
            }
            sequences.add(string.value());
        }
        return sequences;
    }

    /** Parses optional Anthropic {@code thinking} configuration object. */
    private static ThinkingConfig parseThinking(JsonValue value) {
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (!(value instanceof JsonObject object)) {
            throw JaException.invalidArgument("Anthropic thinking must be an object");
        }
        String type = requireString(object, "type");
        Integer budgetTokens = optionalInt(object, "budget_tokens");
        return new ThinkingConfig(type, budgetTokens);
    }

    /** Extracts optional {@code metadata.user_id} string when present. */
    private static String parseUserId(JsonValue value) {
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (!(value instanceof JsonObject metadata)) {
            throw JaException.invalidArgument("Anthropic metadata must be an object");
        }
        return optionalString(metadata, "user_id");
    }

    /** Reads a required non-blank string field. */
    private static String requireString(JsonObject object, String key) {
        String value = optionalString(object, key);
        if (value == null || value.isBlank()) {
            throw JaException.invalidArgument("Anthropic field '" + key + "' is required");
        }
        return value;
    }

    /** Reads an optional string field, rejecting non-string values. */
    private static String optionalString(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonString string) {
            return string.value();
        }
        throw JaException.invalidArgument("Anthropic field '" + key + "' must be a string");
    }

    /** Reads a required nested object field. */
    private static JsonObject requireObject(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value instanceof JsonObject nested) {
            return nested;
        }
        throw JaException.invalidArgument("Anthropic field '" + key + "' must be an object");
    }

    /** Reads an optional exact integer field. */
    private static Integer optionalInt(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonNumber number) {
            try {
                return number.value().intValueExact();
            } catch (ArithmeticException error) {
                throw JaException.invalidArgument(
                        "Anthropic field '" + key + "' must be an integer");
            }
        }
        throw JaException.invalidArgument("Anthropic field '" + key + "' must be an integer");
    }

    /** Reads an optional finite double field. */
    private static Double optionalDouble(JsonObject object, String key) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonNumber number) {
            return number.value().doubleValue();
        }
        throw JaException.invalidArgument("Anthropic field '" + key + "' must be a number");
    }

    /** Reads an optional boolean field with an explicit default value. */
    private static boolean optionalBoolean(JsonObject object, String key, boolean defaultValue) {
        JsonValue value = object.get(key);
        if (value == null || value instanceof JsonNull) {
            return defaultValue;
        }
        if (value instanceof JsonBoolean bool) {
            return bool.value();
        }
        throw JaException.invalidArgument("Anthropic field '" + key + "' must be a boolean");
    }

    /**
     * Anthropic extended thinking configuration block.
     *
     * @author kongweiguang
     * @param type thinking mode ({@code "enabled"} or {@code "disabled"})
     * @param budgetTokens optional positive thinking token budget
     */
    public record ThinkingConfig(String type, Integer budgetTokens) {
        /** Validates thinking mode and optional positive token budget. */
        public ThinkingConfig {
            if (type == null || type.isBlank()) {
                throw JaException.invalidArgument("Anthropic thinking.type cannot be blank");
            }
            if (budgetTokens != null && budgetTokens < 0) {
                throw JaException.invalidArgument(
                        "Anthropic thinking.budget_tokens cannot be negative");
            }
        }
    }

    /**
     * One message entry in an Anthropic conversation history.
     *
     * @author kongweiguang
     * @param role message role ({@code "user"} or {@code "assistant"})
     * @param content immutable ordered list of content parts
     */
    public record MessageItem(String role, List<ContentPart> content) {
        /** Validates role and freezes content parts defensively. */
        public MessageItem {
            if (role == null || role.isBlank()) {
                throw JaException.invalidArgument("Anthropic message role cannot be blank");
            }
            Objects.requireNonNull(content, "content");
            content = List.copyOf(content);
        }
    }

    /**
     * Sealed union of typed content blocks appearing in Anthropic message payloads.
     *
     * @author kongweiguang
     */
    public sealed interface ContentPart permits
            TextPart,
            ImagePart,
            DocumentPart,
            ToolUsePart,
            ToolResultPart,
            ThinkingPart {
    }

    /**
     * Plain text block.
     *
     * @author kongweiguang
     * @param text visible text body
     */
    public record TextPart(String text) implements ContentPart {
        /** Rejects null text values. */
        public TextPart {
            Objects.requireNonNull(text, "text");
        }
    }

    /**
     * Image block carrying either inline base64 data or a remote URL.
     *
     * @author kongweiguang
     * @param sourceType {@code "base64"} or {@code "url"}
     * @param mediaType optional MIME type (required for base64)
     * @param data base64 payload when {@code sourceType} is {@code "base64"}
     * @param url remote URL when {@code sourceType} is {@code "url"}
     */
    public record ImagePart(String sourceType, String mediaType, String data, String url)
            implements ContentPart {
        /** Rejects missing source type. */
        public ImagePart {
            Objects.requireNonNull(sourceType, "sourceType");
        }
    }

    /**
     * Document block carrying inline base64, plain UTF-8 text, or a remote URL.
     *
     * @author kongweiguang
     * @param sourceType {@code "base64"}, {@code "text"}, or {@code "url"}
     * @param mediaType optional MIME type (required for base64 and text)
     * @param data inline document payload when {@code sourceType} is {@code "base64"} or {@code "text"}
     * @param url remote URL when {@code sourceType} is {@code "url"}
     * @param title optional document display title
     */
    public record DocumentPart(
            String sourceType, String mediaType, String data, String url, String title)
            implements ContentPart {
        /** Rejects missing source type. */
        public DocumentPart {
            Objects.requireNonNull(sourceType, "sourceType");
        }
    }

    /**
     * Assistant tool invocation block.
     *
     * @author kongweiguang
     * @param id tool use identifier
     * @param name invoked tool name
     * @param input JSON object arguments
     */
    public record ToolUsePart(String id, String name, JsonObject input) implements ContentPart {
        /** Rejects null identity fields and defaults null input to an empty JSON object. */
        public ToolUsePart {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(name, "name");
            input = input == null ? JsonObject.empty() : input;
        }
    }

    /**
     * User tool result block returning output for a prior {@code tool_use}.
     *
     * @author kongweiguang
     * @param toolUseId referenced {@code tool_use} identifier
     * @param content flattened textual tool output
     * @param isError whether the tool invocation failed
     */
    public record ToolResultPart(String toolUseId, String content, boolean isError)
            implements ContentPart {
        /** Rejects missing tool identifier and normalizes null content to empty text. */
        public ToolResultPart {
            Objects.requireNonNull(toolUseId, "toolUseId");
            content = content == null ? "" : content;
        }
    }

    /**
     * Extended thinking or redacted thinking block.
     *
     * @author kongweiguang
     * @param thinking visible thinking text (empty when redacted)
     * @param signature optional signature or redacted opaque data
     * @param redacted whether the block is {@code redacted_thinking}
     */
    public record ThinkingPart(String thinking, String signature, boolean redacted)
            implements ContentPart {
        /** Normalizes null thinking text to empty string. */
        public ThinkingPart {
            thinking = thinking == null ? "" : thinking;
        }
    }
}
