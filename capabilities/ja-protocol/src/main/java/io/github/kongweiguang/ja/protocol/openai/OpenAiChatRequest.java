/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol.openai;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable structured representation of an inbound OpenAI Chat Completions JSON request.
 *
 * <p>Captures the standard OpenAI Chat Completions surface ({@code messages}, {@code stream},
 * {@code stream_options.include_usage}, {@code temperature}, {@code max_completion_tokens} /
 * {@code max_tokens}, {@code stop}, {@code reasoning_effort}, {@code user}, and
 * {@code response_format}) without leaking transport or web-framework types.
 *
 * @author kongweiguang
 * @param model optional requested model identifier
 * @param messages ordered non-empty list of conversation messages
 * @param stream whether the caller requested SSE streaming
 * @param includeUsage whether the caller requested trailing stream usage reporting
 * @param temperature optional non-negative sampling temperature
 * @param maxTokens optional positive maximum output token limit
 * @param stop optional stop sequences
 * @param reasoningEffort optional reasoning effort level
 * @param user optional end-user identifier
 * @param responseFormat optional raw {@code response_format} object
 */
public record OpenAiChatRequest(
        String model,
        List<Message> messages,
        boolean stream,
        boolean includeUsage,
        Double temperature,
        Integer maxTokens,
        List<String> stop,
        String reasoningEffort,
        String user,
        Map<String, Object> responseFormat) {

    private static final Set<String> VALID_ROLES =
            Set.of("system", "developer", "user", "assistant", "tool");

    /** Validates required message presence and numeric bounds while freezing collections. */
    public OpenAiChatRequest {
        model = normalizeOptional(model);
        Objects.requireNonNull(messages, "messages");
        messages = List.copyOf(messages);
        if (messages.isEmpty()) {
            throw JaException.invalidArgument("OpenAI chat request requires at least one message");
        }
        if (temperature != null && (!Double.isFinite(temperature) || temperature < 0.0)) {
            throw JaException.invalidArgument("temperature must be finite and non-negative");
        }
        if (maxTokens != null && maxTokens <= 0) {
            throw JaException.invalidArgument("max_tokens must be positive");
        }
        stop = stop == null ? List.of() : List.copyOf(stop);
        reasoningEffort = normalizeOptional(reasoningEffort);
        user = normalizeOptional(user);
        responseFormat = responseFormat == null ? null : JsonMaps.copyObject(responseFormat);
    }

    /** Normalizes blank optional text fields to {@code null}. */
    private static String normalizeOptional(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    /**
     * One message entry in an OpenAI Chat Completions {@code messages} array.
     *
     * @author kongweiguang
     * @param role normalized lowercase role ({@code system}, {@code developer}, {@code user},
     *     {@code assistant}, or {@code tool})
     * @param parts ordered content parts (empty when content was omitted or null)
     * @param toolCalls optional assistant tool calls
     * @param toolCallId optional tool-call correlation id for {@code tool} messages
     * @param name optional participant or tool name
     */
    public record Message(
            String role,
            List<ContentPart> parts,
            List<ToolCallRef> toolCalls,
            String toolCallId,
            String name) {

        /** Validates the OpenAI message role and freezes nested collections. */
        public Message {
            if (role == null || role.isBlank()) {
                throw JaException.invalidArgument("Message role cannot be blank");
            }
            role = role.trim().toLowerCase(Locale.ROOT);
            if (!VALID_ROLES.contains(role)) {
                throw JaException.invalidArgument("Unsupported OpenAI message role: " + role);
            }
            parts = parts == null ? List.of() : List.copyOf(parts);
            toolCalls = toolCalls == null ? List.of() : List.copyOf(toolCalls);
            toolCallId = normalizeOptional(toolCallId);
            name = normalizeOptional(name);
        }

        /** Concatenates all text parts in encounter order. */
        public String text() {
            StringBuilder combined = new StringBuilder();
            for (ContentPart part : parts) {
                if ("text".equals(part.type()) && part.text() != null) {
                    combined.append(part.text());
                }
            }
            return combined.toString();
        }
    }

    /**
     * Structured content part inside an OpenAI message ({@code text} or {@code image_url}).
     *
     * @author kongweiguang
     * @param type part type ({@code "text"} or {@code "image_url"})
     * @param text text payload when {@code type} is {@code "text"}
     * @param imageUrl image URL or data URI when {@code type} is {@code "image_url"}
     * @param imageDetail optional OpenAI image detail hint ({@code auto}, {@code low}, {@code high})
     */
    public record ContentPart(
            String type,
            String text,
            String imageUrl,
            String imageDetail) {

        /** Validates required fields for the selected content part type. */
        public ContentPart {
            if (type == null || type.isBlank()) {
                throw JaException.invalidArgument("Content part type cannot be blank");
            }
            if ("text".equals(type)) {
                Objects.requireNonNull(text, "text");
            } else if ("image_url".equals(type)) {
                if (imageUrl == null || imageUrl.isBlank()) {
                    throw JaException.invalidArgument("image_url.url cannot be blank");
                }
            } else {
                throw JaException.invalidArgument("Unsupported OpenAI content part type: " + type);
            }
            imageDetail = normalizeOptional(imageDetail);
        }

        /** Creates a plain text content part. */
        public static ContentPart text(String text) {
            return new ContentPart("text", text, null, null);
        }

        /** Creates an image URL or data-URI content part. */
        public static ContentPart imageUrl(String url, String detail) {
            return new ContentPart("image_url", null, url, detail);
        }
    }

    /**
     * Tool call reference attached to an assistant message in conversation history.
     *
     * @author kongweiguang
     * @param id provider tool-call identifier
     * @param type tool call type (typically {@code "function"})
     * @param name invoked function name
     * @param arguments raw JSON arguments string
     */
    public record ToolCallRef(String id, String type, String name, String arguments) {
        /** Validates required tool-call identity fields and normalizes null arguments. */
        public ToolCallRef {
            if (id == null || id.isBlank()) {
                throw JaException.invalidArgument("tool_calls[].id cannot be blank");
            }
            type = (type == null || type.isBlank()) ? "function" : type;
            if (name == null || name.isBlank()) {
                throw JaException.invalidArgument("tool_calls[].function.name cannot be blank");
            }
            arguments = arguments == null ? "" : arguments;
        }
    }
}
