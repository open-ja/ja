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
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Canonical provider-neutral message codec delegating record and sealed-type binding to
 * {@link JaDomainJackson}.
 *
 * @author kongweiguang
 */
public final class MessageCodec {
    private MessageCodec() {
    }

    /** Encodes every sealed message and content variant inline without vendor-specific types. */
    public static JsonObject toJson(Message message) {
        return toJson(message, null);
    }

    /**
     * Encodes a message, optionally replacing binary attachment payloads with durable references
     * via {@code writer} passed through Jackson {@code ContextAttributes}.
     */
    public static JsonObject toJson(Message message, AttachmentWriter writer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(message, "message"), writer);
    }

    /** Decodes a persisted message with inline attachments. */
    public static Message fromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, Message.class, null, false);
    }

    /** Decodes a persisted message without materializing externalized {@code type=attachment} blocks. */
    public static Message fromJsonWithoutAttachments(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, Message.class, null, true);
    }

    /** Decodes a persisted message, materializing attachment references through {@code resolver}. */
    public static Message fromJson(JsonValue value, AttachmentResolver resolver) {
        return JaDomainJackson.fromJsonValue(value, Message.class, resolver, false);
    }

    /** Encodes one inline {@link ContentBlock} using the canonical provider-neutral vocabulary. */
    public static JsonObject contentBlockToJson(ContentBlock block) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(block, "block"));
    }

    /** Decodes one inline {@link ContentBlock} without resolving external attachment references. */
    public static ContentBlock contentBlockFromJson(JsonValue value) {
        return JaDomainJackson.fromJsonValue(value, ContentBlock.class, null, false);
    }

    /** Extracts durable {@code type=attachment} metadata references without loading payloads. */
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
            if ("attachment".equals(requiredString(block, "type"))) {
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
        return JaDomainJackson.decodeAttachmentRefNode(JaDomainJackson.valueToNode(object));
    }

    /** Encodes all usage components, including subset accounting fields. */
    public static JsonObject usageToJson(Usage usage) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(usage, "usage"));
    }

    /** Decodes exact non-negative usage values. */
    public static Usage usageFromJson(JsonObject object) {
        return JaDomainJackson.fromJsonValue(Objects.requireNonNull(object, "usage"), Usage.class);
    }

    static JsonValue nullable(String value) {
        return value == null ? JsonNull.INSTANCE : new JsonString(value);
    }

    static String requiredString(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonString string)) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return string.value();
    }

    static JsonObject requireObject(JsonValue value, String name) {
        if (!(value instanceof JsonObject object)) {
            throw JaException.protocolError("Expected object field: " + name);
        }
        return object;
    }

    static boolean requiredBoolean(JsonObject object, String name) {
        if (!(object.get(name) instanceof JsonBoolean bool)) {
            throw JaException.protocolError("Expected boolean field: " + name);
        }
        return bool.value();
    }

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
