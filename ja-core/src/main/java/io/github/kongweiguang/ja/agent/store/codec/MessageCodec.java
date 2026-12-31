/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.store.codec;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.ContentBlock;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.Usage;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
    public static Map<String, Object> toJson(Message message) {
        return toJson(message, null);
    }

    /**
     * Encodes a message, optionally replacing binary attachment payloads with durable references
     * via {@code writer} passed through Jackson {@code ContextAttributes}.
     */
    public static Map<String, Object> toJson(Message message, AttachmentWriter writer) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(message, "message"), writer);
    }

    /** Decodes a persisted message with inline attachments. */
    public static Message fromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, Message.class, null, false);
    }

    /** Decodes a persisted message without materializing externalized {@code type=attachment} blocks. */
    public static Message fromJsonWithoutAttachments(Object value) {
        return JaDomainJackson.fromJsonValue(value, Message.class, null, true);
    }

    /** Decodes a persisted message, materializing attachment references through {@code resolver}. */
    public static Message fromJson(Object value, AttachmentResolver resolver) {
        return JaDomainJackson.fromJsonValue(value, Message.class, resolver, false);
    }

    /** Encodes one inline {@link ContentBlock} using the canonical provider-neutral vocabulary. */
    public static Map<String, Object> contentBlockToJson(ContentBlock block) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(block, "block"));
    }

    /** Decodes one inline {@link ContentBlock} without resolving external attachment references. */
    public static ContentBlock contentBlockFromJson(Object value) {
        return JaDomainJackson.fromJsonValue(value, ContentBlock.class, null, false);
    }

    /** Extracts durable {@code type=attachment} metadata references without loading payloads. */
    public static List<AttachmentRef> extractAttachmentRefs(Object messageJson) {
        if (!(messageJson instanceof Map<?, ?> object)) {
            throw JaException.protocolError("Expected message JSON object");
        }
        Object content = object.get("content");
        if (content == null || content instanceof String) {
            return List.of();
        }
        if (!(content instanceof List<?> list)) {
            throw JaException.protocolError("Expected message content array");
        }
        List<AttachmentRef> references = new ArrayList<>();
        for (Object value : list) {
            Map<String, Object> block = requireObject(value, "content block");
            if ("attachment".equals(requiredString(block, "type"))) {
                references.add(attachmentRefFromJson(block));
            }
        }
        return List.copyOf(references);
    }

    /** Encodes one durable attachment reference into canonical persisted JSON. */
    static Map<String, Object> attachmentRefToJson(AttachmentRef reference) {
        Objects.requireNonNull(reference, "reference");
        return JsonMaps.builder()
                .put("type", "attachment")
                .put("attachmentId", reference.attachmentId())
                .put("modality", reference.modality().name())
                .put("mimeType", reference.mimeType())
                .put("fileName", reference.fileName())
                .put("sizeBytes", reference.sizeBytes())
                .put("sha256", reference.sha256())
                .build();
    }

    /** Decodes and validates one durable attachment reference without resolving binary content. */
    static AttachmentRef attachmentRefFromJson(Map<String, Object> object) {
        return JaDomainJackson.decodeAttachmentRefNode(JaDomainJackson.valueToTree(object));
    }

    /** Encodes all usage components, including subset accounting fields. */
    public static Map<String, Object> usageToJson(Usage usage) {
        return JaDomainJackson.toJsonObject(Objects.requireNonNull(usage, "usage"));
    }

    /** Decodes exact non-negative usage values. */
    public static Usage usageFromJson(Map<String, Object> object) {
        return JaDomainJackson.fromJsonValue(Objects.requireNonNull(object, "usage"), Usage.class);
    }

    static String requiredString(Map<String, Object> object, String name) {
        if (!(object.get(name) instanceof String string)) {
            throw JaException.protocolError("Expected string field: " + name);
        }
        return string;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> requireObject(Object value, String name) {
        if (!(value instanceof Map<?, ?> object)) {
            throw JaException.protocolError("Expected object field: " + name);
        }
        return (Map<String, Object>) object;
    }
}
