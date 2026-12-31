/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.codec;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonArray;
import io.github.kongweiguang.ja.ai.json.JsonBoolean;
import io.github.kongweiguang.ja.ai.json.JsonNull;
import io.github.kongweiguang.ja.ai.json.JsonNumber;
import io.github.kongweiguang.ja.ai.json.JsonObject;
import io.github.kongweiguang.ja.ai.json.JsonString;
import io.github.kongweiguang.ja.ai.json.JsonValue;
import io.github.kongweiguang.ja.ai.model.AssistantMessage;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.StopReason;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ThinkingContent;
import io.github.kongweiguang.ja.ai.model.ToolCall;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Canonical provider-neutral message codec shared by runtime append and durable store replay.
 *
 * @author kongweiguang
 */
public final class MessageCodec {
    /** Prevents instantiation of this codec holder. */
    private MessageCodec() {
    }

    /** Encodes every sealed message and content variant inline without vendor-specific types. */
    public static JsonObject toJson(Message message) {
        return toJson(message, null);
    }

    /**
     * Encodes a message, optionally replacing binary attachment payloads with durable references.
     *
     * <p>When {@code writer} is non-null every {@link AttachmentContent} block is written through
     * {@link AttachmentWriter#write(AttachmentContent)} and encoded as a compact
     * {@code type=attachment} reference; when {@code writer} is null payloads remain inline for
     * backward-compatible persistence.
     *
     * @param message message to encode
     * @param writer optional attachment persistence callback
     * @return canonical JSON object
     */
    public static JsonObject toJson(Message message, AttachmentWriter writer) {
        Objects.requireNonNull(message, "message");
        if (message instanceof UserMessage user) {
            return JsonObject.builder()
                    .put("type", "user")
                    .put("content", contentToJson(user.content(), writer))
                    .put("timestamp", user.timestamp().toString())
                    .build();
        }
        if (message instanceof AssistantMessage assistant) {
            return JsonObject.builder()
                    .put("type", "assistant")
                    .put("content", contentToJson(assistant.content(), writer))
                    .put("api", assistant.api())
                    .put("provider", assistant.provider())
                    .put("model", assistant.model())
                    .put("responseId", nullable(assistant.responseId()))
                    .put("usage", usageToJson(assistant.usage()))
                    .put("stopReason", assistant.stopReason().name())
                    .put("errorMessage", nullable(assistant.errorMessage()))
                    .put("timestamp", assistant.timestamp().toString())
                    .put("duration", assistant.duration().toString())
                    .build();
        }
        if (message instanceof ToolResultMessage result) {
            return JsonObject.builder()
                    .put("type", "tool-result")
                    .put("toolCallId", result.toolCallId())
                    .put("toolName", result.toolName())
                    .put("content", contentToJson(result.content(), writer))
                    .put("isError", result.isError())
                    .put("timestamp", result.timestamp().toString())
                    .put("duration", result.duration().toString())
                    .build();
        }
        if (message instanceof SystemMessage system) {
            JsonObject.Builder sections = JsonObject.builder();
            system.sections().forEach((name, value) -> sections.put(name, nullable(value)));
            return JsonObject.builder()
                    .put("type", "system")
                    .put("content", system.content())
                    .put("sections", sections.build())
                    .put("timestamp", system.timestamp().toString())
                    .build();
        }
        throw JaException.protocolError("Unsupported message type: " + message.getClass().getName());
    }

    /** Decodes a persisted message with inline attachments and translates malformed data into a protocol failure. */
    public static Message fromJson(JsonValue value) {
        return fromJson(value, null, false);
    }

    /**
     * Decodes a persisted message without materializing externalized {@code type=attachment}
     * binary payloads, keeping all text, thinking, inline, and tool-call blocks intact.
     *
     * <p>Intended for planning, context-contributor inspection, and audit paths that need message
     * text without triggering blob-store I/O. External attachment references are still structurally
     * validated before being omitted.
     *
     * @param value persisted message JSON
     * @return decoded message with externalized attachment references omitted
     */
    public static Message fromJsonWithoutAttachments(JsonValue value) {
        return fromJson(value, null, true);
    }

    /**
     * Decodes a persisted message, materializing attachment references through the supplied resolver.
     *
     * <p>Inline {@code image} and {@code document} blocks remain directly decodable for backward
     * compatibility. Encountering an {@code attachment} reference without a resolver fails fast
     * instead of silently dropping payload data.
     *
     * @param value persisted message JSON
     * @param resolver optional attachment resolver for {@code type=attachment} blocks
     * @return decoded message
     */
    public static Message fromJson(JsonValue value, AttachmentResolver resolver) {
        return fromJson(value, resolver, false);
    }

    /** Internal decoder supporting both strict attachment resolution and zero-I/O omission. */
    private static Message fromJson(
            JsonValue value, AttachmentResolver resolver, boolean omitExternalAttachments) {
        try {
            JsonObject object = requireObject(value, "message");
            String type = requiredString(object, "type");
            return switch (type) {
                case "user" -> new UserMessage(
                        contentFromJson(
                                requiredArray(object, "content"),
                                resolver,
                                omitExternalAttachments),
                        Instant.parse(requiredString(object, "timestamp")));
                case "assistant" -> decodeAssistant(object, resolver, omitExternalAttachments);
                case "tool-result" -> new ToolResultMessage(
                        requiredString(object, "toolCallId"),
                        requiredString(object, "toolName"),
                        contentFromJson(
                                requiredArray(object, "content"),
                                resolver,
                                omitExternalAttachments),
                        requiredBoolean(object, "isError"),
                        Instant.parse(requiredString(object, "timestamp")),
                        Duration.parse(requiredString(object, "duration")));
                case "system" -> decodeSystem(object);
                default -> throw JaException.protocolError("Unknown persisted message type: " + type);
            };
        } catch (JaException error) {
            throw error;
        } catch (RuntimeException error) {
            throw JaException.protocolError("Invalid persisted message: " + error.getMessage(), error);
        }
    }

    /** Decodes assistant metadata and usage while retaining nullable provider fields. */
    private static AssistantMessage decodeAssistant(
            JsonObject object, AttachmentResolver resolver, boolean omitExternalAttachments) {
        return new AssistantMessage(
                contentFromJson(
                        requiredArray(object, "content"), resolver, omitExternalAttachments),
                requiredString(object, "api"),
                requiredString(object, "provider"),
                requiredString(object, "model"),
                nullableString(object, "responseId"),
                usageFromJson(requireObject(object.get("usage"), "usage")),
                StopReason.valueOf(requiredString(object, "stopReason")),
                nullableString(object, "errorMessage"),
                Instant.parse(requiredString(object, "timestamp")),
                Duration.parse(requiredString(object, "duration")));
    }

    /** Decodes ordered system sections, preserving explicit null removal markers. */
    private static SystemMessage decodeSystem(JsonObject object) {
        Map<String, String> sections = new LinkedHashMap<>();
        requireObject(object.get("sections"), "sections")
                .fields()
                .forEach((name, value) -> sections.put(name, nullableStringValue(value, "section " + name)));
        return new SystemMessage(
                requiredString(object, "content"),
                sections,
                Instant.parse(requiredString(object, "timestamp")));
    }

    /** Encodes all content blocks in their original order, optionally externalizing attachments. */
    private static JsonArray contentToJson(List<ContentBlock> content, AttachmentWriter writer) {
        List<JsonValue> values = new ArrayList<>(content.size());
        for (ContentBlock block : content) {
            if (writer != null && block instanceof AttachmentContent attachment && attachment.isInline()) {
                AttachmentRef reference = writer.write(attachment);
                if (reference == null) {
                    throw JaException.protocolError("AttachmentWriter returned null reference");
                }
                values.add(attachmentRefToJson(reference));
            } else {
                values.add(contentBlockToJson(block));
            }
        }
        return JsonArray.of(values);
    }

    /**
     * Encodes one inline {@link ContentBlock} using the canonical provider-neutral vocabulary.
     *
     * <p>Shared by {@link MessageCodec}, {@link StoreRecordCodec}, and wire-redaction adapters so
     * every content block variant has a single canonical JSON shape.
     *
     * @param block non-null content block
     * @return canonical JSON object
     */
    public static JsonObject contentBlockToJson(ContentBlock block) {
        Objects.requireNonNull(block, "block");
        if (block instanceof TextContent text) {
            return JsonObject.builder()
                    .put("type", "text")
                    .put("text", text.text())
                    .put("textSignature", nullable(text.textSignature()))
                    .build();
        }
        if (block instanceof ThinkingContent thinking) {
            return JsonObject.builder()
                    .put("type", "thinking")
                    .put("thinking", thinking.thinking())
                    .put("thinkingSignature", nullable(thinking.thinkingSignature()))
                    .put("redacted", thinking.redacted())
                    .build();
        }
        if (block instanceof ImageContent image) {
            if (image.isUrl()) {
                return JsonObject.builder()
                        .put("type", "image")
                        .put("url", image.url())
                        .put("mimeType", nullable(image.mimeType()))
                        .build();
            }
            return JsonObject.builder()
                    .put("type", "image")
                    .put("base64Data", image.base64Data())
                    .put("mimeType", image.mimeType())
                    .build();
        }
        if (block instanceof DocumentContent document) {
            return JsonObject.builder()
                    .put("type", "document")
                    .put("base64Data", document.base64Data())
                    .put("mimeType", document.mimeType())
                    .put("fileName", document.fileName())
                    .build();
        }
        if (block instanceof ToolCall call) {
            JsonObject.Builder callObject = JsonObject.builder()
                    .put("type", "tool-call")
                    .put("id", call.id())
                    .put("name", call.name())
                    .put("arguments", call.arguments())
                    .put("argumentsError", nullable(call.argumentsError()));
            if (call.thoughtSignature() != null) {
                callObject.put("thoughtSignature", call.thoughtSignature());
            }
            return callObject.build();
        }
        throw JaException.protocolError("Unsupported content type: " + block.getClass().getName());
    }

    /**
     * Decodes one inline {@link ContentBlock} without resolving external attachment references.
     *
     * @param value persisted content block JSON
     * @return decoded content block
     */
    public static ContentBlock contentBlockFromJson(JsonValue value) {
        return contentBlockFromJson(requireObject(value, "content block"), null, false);
    }

    /** Decodes content blocks at the persistence trust boundary, resolving or omitting external refs. */
    private static List<ContentBlock> contentFromJson(
            JsonArray array, AttachmentResolver resolver, boolean omitExternalAttachments) {
        List<ContentBlock> content = new ArrayList<>(array.values().size());
        for (JsonValue value : array.values()) {
            ContentBlock decoded = contentBlockFromJson(
                    requireObject(value, "content block"), resolver, omitExternalAttachments);
            if (decoded != null) {
                content.add(decoded);
            }
        }
        return List.copyOf(content);
    }

    /** Decodes one content block object, returning {@code null} only when an external ref is omitted. */
    private static ContentBlock contentBlockFromJson(
            JsonObject object, AttachmentResolver resolver, boolean omitExternalAttachments) {
        String type = requiredString(object, "type");
        return switch (type) {
            case "text" -> new TextContent(
                    requiredString(object, "text"), nullableString(object, "textSignature"));
            case "thinking" -> new ThinkingContent(
                    requiredString(object, "thinking"),
                    nullableString(object, "thinkingSignature"),
                    requiredBoolean(object, "redacted"));
            case "image" -> {
                String url = nullableString(object, "url");
                String base64 = nullableString(object, "base64Data");
                if (url != null && base64 != null) {
                    throw JaException.protocolError(
                            "Image block cannot contain both url and base64Data");
                }
                if (url != null) {
                    yield ImageContent.url(url, nullableString(object, "mimeType"));
                }
                yield new ImageContent(
                        requiredString(object, "base64Data"), requiredString(object, "mimeType"));
            }
            case "document" -> new DocumentContent(
                    requiredString(object, "base64Data"),
                    requiredString(object, "mimeType"),
                    requiredString(object, "fileName"));
            case "attachment" -> {
                AttachmentRef reference = attachmentRefFromJson(object);
                if (omitExternalAttachments) {
                    yield null;
                }
                if (resolver == null) {
                    throw JaException.protocolError(
                            "AttachmentResolver is required to materialize attachment reference: "
                                    + reference.attachmentId());
                }
                AttachmentContent resolved = resolver.resolve(reference);
                if (resolved == null) {
                    throw JaException.protocolError(
                            "AttachmentResolver returned null for attachment reference: "
                                    + reference.attachmentId());
                }
                yield resolved;
            }
            case "tool-call" -> new ToolCall(
                    requiredString(object, "id"),
                    requiredString(object, "name"),
                    requireObject(object.get("arguments"), "arguments"),
                    nullableString(object, "argumentsError"),
                    nullableString(object, "thoughtSignature"));
            default -> throw JaException.protocolError("Unknown persisted content type: " + type);
        };
    }

    /**
     * Extracts attachment metadata references from persisted message JSON without loading payloads.
     *
     * <p>Only {@code type=attachment} blocks contribute references; inline legacy blocks are ignored
     * because they carry no durable attachment identity. Results preserve content-block order.
     *
     * @param messageJson persisted message JSON
     * @return immutable attachment references in encounter order
     */
    public static List<AttachmentRef> extractAttachmentRefs(JsonValue messageJson) {
        if (!(messageJson instanceof JsonObject object)) {
            throw JaException.protocolError("Expected message JSON object");
        }
        JsonValue content = object.get("content");
        if (content == null || content instanceof JsonNull || content instanceof JsonString) {
            return List.of();
        }
        if (!(content instanceof JsonArray array)) {
            throw JaException.protocolError("Expected message content array");
        }
        List<AttachmentRef> references = new ArrayList<>();
        for (JsonValue value : array.values()) {
            JsonObject block = requireObject(value, "content block");
            String type = requiredString(block, "type");
            if ("attachment".equals(type)) {
                references.add(attachmentRefFromJson(block));
            }
        }
        return List.copyOf(references);
    }

    /** Encodes one durable attachment reference into canonical persisted JSON. */
    static JsonObject attachmentRefToJson(AttachmentRef reference) {
        Objects.requireNonNull(reference, "reference");
        return JsonObject.builder()
                .put("type", "attachment")
                .put("attachmentId", reference.attachmentId())
                .put("modality", reference.modality().name())
                .put("mimeType", reference.mimeType())
                .put("fileName", nullable(reference.fileName()))
                .put("sizeBytes", reference.sizeBytes())
                .put("sha256", reference.sha256())
                .build();
    }

    /** Decodes and validates one durable attachment reference without resolving binary content. */
    static AttachmentRef attachmentRefFromJson(JsonObject object) {
        try {
            String modalityName = requiredString(object, "modality");
            MediaModality modality;
            try {
                modality = MediaModality.valueOf(modalityName);
            } catch (IllegalArgumentException error) {
                throw JaException.protocolError("Unknown attachment modality: " + modalityName, error);
            }
            return new AttachmentRef(
                    requiredString(object, "attachmentId"),
                    modality,
                    requiredString(object, "mimeType"),
                    nullableString(object, "fileName"),
                    requiredLong(object, "sizeBytes"),
                    requiredString(object, "sha256"));
        } catch (JaException error) {
            throw error;
        } catch (RuntimeException error) {
            throw JaException.protocolError("Invalid attachment reference: " + error.getMessage(), error);
        }
    }

    /** Encodes all usage components, including subset accounting fields. */
    public static JsonObject usageToJson(Usage usage) {
        Objects.requireNonNull(usage, "usage");
        return JsonObject.builder()
                .put("inputTokens", usage.inputTokens())
                .put("outputTokens", usage.outputTokens())
                .put("cacheReadTokens", usage.cacheReadTokens())
                .put("cacheWriteTokens", usage.cacheWriteTokens())
                .put("reasoningTokens", usage.reasoningTokens())
                .put("totalTokens", usage.totalTokens())
                .build();
    }

    /** Decodes exact non-negative usage values. */
    public static Usage usageFromJson(JsonObject object) {
        Objects.requireNonNull(object, "usage");
        return new Usage(
                requiredLong(object, "inputTokens"),
                requiredLong(object, "outputTokens"),
                requiredLong(object, "cacheReadTokens"),
                requiredLong(object, "cacheWriteTokens"),
                requiredLong(object, "reasoningTokens"),
                requiredLong(object, "totalTokens"));
    }

    /** Converts a nullable Java string to a JSON string or explicit JSON null. */
    static JsonValue nullable(String value) {
        return value == null ? JsonNull.INSTANCE : new JsonString(value);
    }

    /** Reads a required string or throws a persistence-format error. */
    static String requiredString(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonString string)) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return string.value();
    }

    /** Reads a nullable string while rejecting other JSON types. */
    static String nullableString(JsonObject object, String name) {
        return nullableStringValue(object.get(name), name);
    }

    /** Reads a nullable string value while rejecting other JSON types. */
    static String nullableStringValue(JsonValue value, String name) {
        if (value == null || value instanceof JsonNull) {
            return null;
        }
        if (value instanceof JsonString string) {
            return string.value();
        }
        throw JaException.protocolError("Expected nullable string field: " + name);
    }

    /** Reads a required object value. */
    static JsonObject requireObject(JsonValue value, String name) {
        if (!(value instanceof JsonObject object)) {
            throw JaException.protocolError("Expected object field: " + name);
        }
        return object;
    }

    /** Reads a required array value. */
    static JsonArray requiredArray(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonArray array)) {
            throw JaException.protocolError("Expected array field: " + name);
        }
        return array;
    }

    /** Reads a required boolean value. */
    static boolean requiredBoolean(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonBoolean bool)) {
            throw JaException.protocolError("Expected boolean field: " + name);
        }
        return bool.value();
    }

    /** Reads an exact long value without silently truncating decimals. */
    static long requiredLong(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonNumber number)) {
            throw JaException.protocolError("Expected numeric field: " + name);
        }
        try {
            return number.value().longValueExact();
        } catch (ArithmeticException error) {
            throw JaException.protocolError("Numeric field is not an exact long: " + name, error);
        }
    }
}
