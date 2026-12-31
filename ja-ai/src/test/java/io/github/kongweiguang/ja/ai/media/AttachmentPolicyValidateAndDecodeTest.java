/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.document;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.image;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.minimalPdf;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.png;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.AttachmentContent;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Verifies single-pass attachment validation returns reusable decoded bytes and SHA-256 digests.
 *
 * @author kongweiguang
 */
class AttachmentPolicyValidateAndDecodeTest {
    /** Verifies valid PNG, PDF, and text attachments return exact bytes and digests by identity. */
    @Test
    void returnsDecodedBytesAndSha256ForValidAttachments() throws Exception {
        byte[] pngBytes = png(2, 2);
        byte[] pdfBytes = minimalPdf();
        byte[] textBytes = "hello validated attachment".getBytes(StandardCharsets.UTF_8);
        ImageContent image = image(pngBytes, "image/png");
        DocumentContent pdf = document(pdfBytes, "application/pdf", "report.pdf");
        DocumentContent text = document(textBytes, "text/plain", "notes.txt");
        List<Message> messages =
                List.of(new UserMessage(List.of(image, pdf, text)));

        Map<AttachmentContent, ValidatedAttachment> validated =
                AttachmentPolicy.withDefaults()
                        .validateAndDecode(
                                messages, ModelCapabilities.anthropicOfficialDefaults());

        assertTrue(validated instanceof IdentityHashMap);
        assertEquals(3, validated.size());
        assertValidated(validated.get(image), image, pngBytes);
        assertValidated(validated.get(pdf), pdf, pdfBytes);
        assertValidated(validated.get(text), text, textBytes);

        ImageContent equalButDistinct =
                new ImageContent(image.base64Data(), image.mimeType());
        assertFalse(validated.containsKey(equalButDistinct));
    }

    /** Verifies invalid base64 and invalid UTF-8 fail before returning partial results. */
    @Test
    void rejectsInvalidAttachmentsBeforeReturning() {
        ImageContent invalidBase64 =
                new ImageContent("not-base64!!!", "image/png");
        List<Message> badBase64Messages = List.of(new UserMessage(List.of(invalidBase64)));

        JaException base64Error =
                assertThrows(
                        JaException.class,
                        () -> AttachmentPolicy.withDefaults()
                                .validateAndDecode(
                                        badBase64Messages,
                                        ModelCapabilities.anthropicOfficialDefaults()));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, base64Error.errorCode());
        assertEquals("A0701", base64Error.code());

        DocumentContent invalidUtf8 =
                document(new byte[] {(byte) 0xC3, 0x28}, "text/plain", "notes.txt");
        List<Message> badUtf8Messages = List.of(new UserMessage(List.of(invalidUtf8)));

        JaException utf8Error =
                assertThrows(
                        JaException.class,
                        () -> AttachmentPolicy.withDefaults()
                                .validateAndDecode(
                                        badUtf8Messages,
                                        ModelCapabilities.anthropicOfficialDefaults()));
        assertEquals(JaErrorCode.INVALID_ATTACHMENT, utf8Error.errorCode());
        assertEquals("A0701", utf8Error.code());
    }

    /** Asserts one result carries the same content, exact bytes, digest, and defensive copies. */
    private static void assertValidated(
            ValidatedAttachment validated,
            AttachmentContent content,
            byte[] expectedBytes)
            throws Exception {
        assertSame(content, validated.content());
        assertArrayEquals(expectedBytes, validated.decodedBytes());
        assertEquals(sha256Hex(expectedBytes), validated.sha256Hex());

        byte[] mutatedCopy = validated.decodedBytes();
        mutatedCopy[0] ^= 0xFF;
        assertArrayEquals(expectedBytes, validated.decodedBytes());
    }

    /** Computes the expected lowercase SHA-256 hex digest independently of the production code. */
    private static String sha256Hex(byte[] bytes) throws Exception {
        return HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
