/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.session;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentResolver;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentWriter;
import io.github.kongweiguang.ja.agent.store.codec.MessageCodec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.Usage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Verifies inline document compatibility and durable attachment-reference encoding in the message
 * codec, including metadata extraction and missing-resolver fail-fast behavior.
 *
 * @author kongweiguang
 */
class MessageCodecAttachmentTest {
    private static final Instant TIMESTAMP = Instant.parse("2026-01-01T02:03:04.567Z");
    private static final byte[] IMAGE_BYTES = {1, 2, 3, 4, 5};
    private static final byte[] PDF_BYTES = "%PDF-1.4 sample document".getBytes(StandardCharsets.UTF_8);
    private static final String IMAGE_BASE64 = Base64.getEncoder().encodeToString(IMAGE_BYTES);
    private static final String PDF_BASE64 = Base64.getEncoder().encodeToString(PDF_BYTES);

    /** Verifies legacy inline image and new inline document blocks round-trip without a writer. */
    @Test
    void inlineDocumentAndImageRoundTripWithoutExternalization() {
        ImageContent image = new ImageContent(IMAGE_BASE64, "image/png");
        DocumentContent document = new DocumentContent(PDF_BASE64, "application/pdf", "report.pdf");
        UserMessage message = new UserMessage(
                List.of(TextContent.of("hello"), image, document), TIMESTAMP);

        Map<String, Object> json = MessageCodec.toJson(message);

        List<Object> content = JsonMaps.getList(json, "content");
        assertNotNull(content);
        assertEquals(3, content.size());
        assertEquals("image", JsonMaps.getString(objectAt(content, 1), "type"));
        Map<String, Object> documentJson = objectAt(content, 2);
        assertEquals("document", JsonMaps.getString(documentJson, "type"));
        assertEquals(PDF_BASE64, JsonMaps.getString(documentJson, "base64Data"));
        assertEquals("application/pdf", JsonMaps.getString(documentJson, "mimeType"));
        assertEquals("report.pdf", JsonMaps.getString(documentJson, "fileName"));
        assertTrue(MessageCodec.extractAttachmentRefs(json).isEmpty());

        Message decoded = MessageCodec.fromJson(json);
        assertEquals(message, decoded);
        Message decodedWithResolver = MessageCodec.fromJson(json, reference -> {
            throw new AssertionError("inline content must not invoke the resolver");
        });
        assertEquals(message, decodedWithResolver);
    }

    /** Verifies writer references, metadata extraction, resolver materialization, and failure without resolver. */
    @Test
    void attachmentReferencesRoundTripThroughWriterAndResolver() {
        ImageContent image = new ImageContent(IMAGE_BASE64, "image/png");
        DocumentContent document = new DocumentContent(PDF_BASE64, "application/pdf", "report.pdf");
        UserMessage message = new UserMessage(
                List.of(TextContent.of("attached"), image, document), TIMESTAMP);
        RecordingWriter writer = new RecordingWriter();

        Map<String, Object> json = MessageCodec.toJson(message, writer);

        assertFalse(json.toString().contains(IMAGE_BASE64), "externalized JSON must not embed image base64");
        assertFalse(json.toString().contains(PDF_BASE64), "externalized JSON must not embed document base64");
        List<Object> content = JsonMaps.getList(json, "content");
        assertEquals(3, content.size());
        Map<String, Object> imageRefJson = objectAt(content, 1);
        Map<String, Object> documentRefJson = objectAt(content, 2);
        assertEquals("attachment", JsonMaps.getString(imageRefJson, "type"));
        assertEquals("attachment", JsonMaps.getString(documentRefJson, "type"));
        assertEquals("IMAGE", JsonMaps.getString(imageRefJson, "modality"));
        assertTrue(imageRefJson.containsKey("fileName"));
        assertNull(imageRefJson.get("fileName"));
        assertEquals("PDF", JsonMaps.getString(documentRefJson, "modality"));
        assertEquals("report.pdf", JsonMaps.getString(documentRefJson, "fileName"));
        assertEquals(2, writer.refs.size());
        assertEquals(IMAGE_BYTES.length, jsonLong(imageRefJson, "sizeBytes"));
        assertEquals(writer.refs.getFirst().sha256(), JsonMaps.getString(imageRefJson, "sha256"));

        List<AttachmentRef> extracted = MessageCodec.extractAttachmentRefs(json);
        assertEquals(writer.refs, extracted);
        assertEquals(MediaModality.IMAGE, extracted.getFirst().modality());
        assertNull(extracted.getFirst().fileName());
        assertEquals("report.pdf", extracted.get(1).fileName());
        assertEquals(64, extracted.get(1).sha256().length());

        List<AttachmentRef> resolvedReferences = new ArrayList<>();
        AttachmentResolver resolver = reference -> {
            resolvedReferences.add(reference);
            AttachmentContent resolved = writer.attachments.get(reference.attachmentId());
            assertNotNull(resolved, "resolver must be called with the persisted reference");
            return resolved;
        };
        Message decoded = MessageCodec.fromJson(json, resolver);
        assertEquals(message, decoded);
        assertEquals(writer.refs, resolvedReferences);

        JaException missingResolver = assertThrows(JaException.class, () -> MessageCodec.fromJson(json));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, missingResolver.errorCode());
        assertTrue(missingResolver.getMessage().contains("AttachmentResolver is required"));

        JaException nullMaterialized = assertThrows(
                JaException.class, () -> MessageCodec.fromJson(json, reference -> null));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, nullMaterialized.errorCode());
    }

    /** Verifies metadata extraction ignores non-attachment blocks and reports malformed references. */
    @Test
    void extractAttachmentRefsPreservesOrderAndValidatesReferenceFields() {
        ImageContent image = new ImageContent(IMAGE_BASE64, "image/png");
        DocumentContent document = new DocumentContent(PDF_BASE64, "application/pdf", "report.pdf");
        UserMessage message = new UserMessage(List.of(image, document), TIMESTAMP);
        RecordingWriter writer = new RecordingWriter();
        Map<String, Object> json = MessageCodec.toJson(message, writer);

        List<AttachmentRef> refs = MessageCodec.extractAttachmentRefs(json);
        assertEquals(2, refs.size());
        assertEquals(writer.refs, refs);
        assertNull(refs.getFirst().fileName());
        assertEquals("report.pdf", refs.get(1).fileName());
        assertEquals(IMAGE_BYTES.length, refs.getFirst().sizeBytes());

        Map<String, Object> broken = JsonMaps.builder()
                .put("type", "user")
                .put("content", List.of(JsonMaps.builder()
                        .put("type", "attachment")
                        .put("attachmentId", "att-1")
                        .put("modality", "IMAGE")
                        .put("mimeType", "image/png")
                        .put("fileName", null)
                        .put("sizeBytes", 5)
                        .put("sha256", "not-a-digest")
                        .build()))
                .build();
        JaException malformed = assertThrows(
                JaException.class, () -> MessageCodec.extractAttachmentRefs(broken));
        assertEquals(JaErrorCode.PROTOCOL_ERROR, malformed.errorCode());
        assertThrows(JaException.class, () -> MessageCodec.extractAttachmentRefs("not-an-object"));
    }

    /** Verifies the public usage helpers round-trip every accounting component. */
    @Test
    void publicUsageJsonHelpersRoundTrip() {
        Usage usage = new Usage(11, 7, 3, 2, 4, 18);

        Map<String, Object> json = MessageCodec.usageToJson(usage);

        assertEquals(usage, MessageCodec.usageFromJson(json));
        assertEquals(11, jsonLong(json, "inputTokens"));
        assertEquals(18, jsonLong(json, "totalTokens"));
    }

    /** Reads one exact integer JSON field via {@link JsonMaps}. */
    private static long jsonLong(Map<String, Object> object, String field) {
        return JsonMaps.getLong(object, field);
    }

    /** Casts one JSON array element expected to be an object map. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> objectAt(List<Object> array, int index) {
        return (Map<String, Object>) array.get(index);
    }

    /** Test writer computing deterministic references and retaining original content for resolution. */
    private static final class RecordingWriter implements AttachmentWriter {
        private final List<AttachmentRef> refs = new ArrayList<>();
        private final Map<String, AttachmentContent> attachments = new LinkedHashMap<>();

        /** Writes one attachment reference with a real SHA-256 digest of the decoded bytes. */
        @Override
        public AttachmentRef write(AttachmentContent content) {
            byte[] bytes = Base64.getDecoder().decode(content.base64Data());
            String attachmentId = "att-" + (refs.size() + 1);
            String fileName = content instanceof DocumentContent document ? document.fileName() : null;
            AttachmentRef reference = new AttachmentRef(
                    attachmentId,
                    content.modality(),
                    content.mimeType(),
                    fileName,
                    bytes.length,
                    sha256(bytes));
            refs.add(reference);
            attachments.put(attachmentId, content);
            return reference;
        }

        /** Computes the lowercase hexadecimal SHA-256 digest required by AttachmentRef. */
        private static String sha256(byte[] bytes) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
            } catch (NoSuchAlgorithmException error) {
                throw new AssertionError(error);
            }
        }
    }
}
