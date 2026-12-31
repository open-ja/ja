/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.base64;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.capabilities;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.document;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.image;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.limits;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.minimalPdf;
import static io.github.kongweiguang.ja.ai.media.MediaTestFixtures.png;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.DocumentContent;
import io.github.kongweiguang.ja.ai.model.ImageContent;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import io.github.kongweiguang.ja.ai.model.Message;
import io.github.kongweiguang.ja.ai.model.ModelCapabilities;
import io.github.kongweiguang.ja.ai.model.SystemMessage;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.ai.model.ToolResultMessage;
import io.github.kongweiguang.ja.ai.model.UserMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Tests policy validation across messages, capability negotiation, per-message and request limits,
 * strict base64 decoding, and pre-decode oversized payload rejection.
 *
 * @author kongweiguang
 */
class AttachmentPolicyTest {
    /** Verifies attachments across user and tool-result messages are counted and measured. */
    @Test
    void validatesMultiMessageHistoryAndReturnsUsage() {
        byte[] pngBytes = png(2, 2);
        byte[] pdfBytes = minimalPdf();
        byte[] textBytes = "hello policy".getBytes(StandardCharsets.UTF_8);
        ImageContent image = image(pngBytes, "image/png");
        DocumentContent pdf = document(pdfBytes, "application/pdf", "report.pdf");
        DocumentContent text = document(textBytes, "text/plain", "notes.txt");

        List<Message> messages = List.of(
                new UserMessage(List.of(TextContent.of("inspect"), image, pdf)),
                SystemMessage.of("system instructions"),
                new ToolResultMessage(
                        "call-1",
                        "read_file",
                        List.of(TextContent.of("result"), text),
                        false,
                        Instant.now(),
                        Duration.ZERO));

        AttachmentUsage usage = AttachmentPolicy.withDefaults()
                .validate(messages, ModelCapabilities.anthropicOfficialDefaults());

        assertEquals(3, usage.count());
        assertEquals(
                pngBytes.length + pdfBytes.length + textBytes.length,
                usage.decodedBytes());
        assertEquals(
                base64(pngBytes).length() + base64(pdfBytes).length() + base64(textBytes).length(),
                usage.encodedBytes());
    }

    /** Verifies unsupported modality or MIME types fail with A0415 before any request is built. */
    @Test
    void rejectsUnsupportedModalityAndMimeWithUnsupportedMedia() {
        ImageContent pngImage = image(png(1, 1), "image/png");
        DocumentContent pdfDocument =
                document(minimalPdf(), "application/pdf", "report.pdf");
        List<Message> imageMessages =
                List.of(new UserMessage(List.of(TextContent.of("look"), pngImage)));
        List<Message> pdfMessages =
                List.of(new UserMessage(List.of(TextContent.of("read"), pdfDocument)));

        JaException textOnlyError = assertThrows(
                JaException.class,
                () -> AttachmentPolicy.withDefaults()
                        .validate(imageMessages, ModelCapabilities.textOnly()));
        assertErrorCode(textOnlyError, JaErrorCode.UNSUPPORTED_MEDIA);
        assertFalse(textOnlyError.getMessage().contains(pngImage.base64Data()));

        ModelCapabilities textModalityCaps = capabilities(
                Set.of(MediaModality.TEXT),
                Set.of("image/png"),
                AttachmentLimits.defaults());
        assertErrorCode(
                assertThrows(
                        JaException.class,
                        () -> AttachmentPolicy.withDefaults()
                                .validate(imageMessages, textModalityCaps)),
                JaErrorCode.UNSUPPORTED_MEDIA);

        ModelCapabilities imageOnlyCaps = capabilities(
                Set.of(MediaModality.TEXT, MediaModality.PDF, MediaModality.IMAGE),
                Set.of("image/png"),
                AttachmentLimits.defaults());
        JaException mimeError = assertThrows(
                JaException.class,
                () -> AttachmentPolicy.withDefaults().validate(pdfMessages, imageOnlyCaps));
        assertErrorCode(mimeError, JaErrorCode.UNSUPPORTED_MEDIA);
        assertTrue(mimeError.getMessage().contains("application/pdf"));
        assertTrue(mimeError.getMessage().contains("PDF"));
    }

    /** Verifies per-message attachment count budgets fail with A0702 at the exact overflow. */
    @Test
    void enforcesPerMessageAttachmentCount() {
        byte[] pngBytes = png(1, 1);
        ImageContent image = image(pngBytes, "image/png");
        AttachmentLimits policyLimits = limits(1024, 1024, 1, 4, "image/png");
        AttachmentPolicy policy = new AttachmentPolicy(policyLimits);

        AttachmentUsage accepted = policy.validate(
                List.of(new UserMessage(List.of(image))),
                ModelCapabilities.anthropicOfficialDefaults());
        assertEquals(1, accepted.count());

        List<Message> tooMany = List.of(new UserMessage(List.of(image, image)));
        JaException error = assertThrows(
                JaException.class,
                () -> policy.validate(tooMany, ModelCapabilities.anthropicOfficialDefaults()));
        assertErrorCode(error, JaErrorCode.ATTACHMENT_TOO_LARGE);
    }

    /** Verifies request-wide attachment count budgets accumulate across messages. */
    @Test
    void enforcesPerRequestAttachmentCount() {
        ImageContent image = image(png(1, 1), "image/png");
        AttachmentLimits policyLimits = limits(1024, 1024, 2, 2, "image/png");
        AttachmentPolicy policy = new AttachmentPolicy(policyLimits);

        List<Message> twoMessages = List.of(
                new UserMessage(List.of(image)),
                new UserMessage(List.of(image)));
        AttachmentUsage accepted = policy.validate(
                twoMessages, ModelCapabilities.anthropicOfficialDefaults());
        assertEquals(2, accepted.count());

        List<Message> threeMessages = List.of(
                new UserMessage(List.of(image)),
                new UserMessage(List.of(image)),
                new UserMessage(List.of(image)));
        JaException error = assertThrows(
                JaException.class,
                () -> policy.validate(
                        threeMessages, ModelCapabilities.anthropicOfficialDefaults()));
        assertErrorCode(error, JaErrorCode.ATTACHMENT_TOO_LARGE);
    }

    /** Verifies malformed, whitespace-containing, or non-canonical base64 fails with A0701. */
    @Test
    void rejectsMalformedBase64() {
        AttachmentPolicy policy = AttachmentPolicy.withDefaults();
        List<String> malformed = List.of(
                "not-base64!!!",
                "AAAAA",
                "A===",
                "AA=A",
                "AR==",
                "SGVsbG8",
                "SGVs bG8=",
                "SGVs\nbG8=",
                "data:image/png;base64,AAAA",
                "====");
        for (String payload : malformed) {
            ImageContent image = new ImageContent(payload, "image/png");
            JaException error = assertThrows(
                    JaException.class,
                    () -> policy.validate(image));
            assertErrorCode(error, JaErrorCode.INVALID_ATTACHMENT);
            assertFalse(error.getMessage().contains(payload));
        }
        DocumentContent document = new DocumentContent("not-base64!", "text/plain", "notes.txt");
        assertErrorCode(
                assertThrows(JaException.class, () -> policy.validate(document)),
                JaErrorCode.INVALID_ATTACHMENT);
    }

    /** Verifies oversized encoded payloads fail with A0702 before base64 decoding. */
    @Test
    void rejectsOversizedBase64BeforeDecode() {
        AttachmentPolicy policy = new AttachmentPolicy(
                limits(4, 4, 8, 16, "image/png", "text/plain"));

        String huge = "A".repeat(10_000);
        JaException hugeError = assertThrows(
                JaException.class,
                () -> policy.validate(new ImageContent(huge, "image/png")));
        assertErrorCode(hugeError, JaErrorCode.ATTACHMENT_TOO_LARGE);

        String fiveBytesBase64 = "MTIzNDU=";
        assertEquals(8, fiveBytesBase64.length());
        JaException boundaryError = assertThrows(
                JaException.class,
                () -> policy.validate(new ImageContent(fiveBytesBase64, "image/png")));
        assertErrorCode(boundaryError, JaErrorCode.ATTACHMENT_TOO_LARGE);

        DocumentContent threeByteText = new DocumentContent(
                base64("abc".getBytes(StandardCharsets.UTF_8)), "text/plain", "notes.txt");
        policy.validate(threeByteText);
    }

    /** Verifies single-attachment validation enforces allow-list, modality, and structure. */
    @Test
    void validatesSingleAttachmentAgainstLimitsAndStructure() {
        AttachmentLimits pdfOnly = limits(4096, 4096, 8, 16, "application/pdf");
        AttachmentPolicy pdfPolicy = new AttachmentPolicy(pdfOnly);
        assertErrorCode(
                assertThrows(
                        JaException.class,
                        () -> pdfPolicy.validate(image(png(1, 1), "image/png"))),
                JaErrorCode.UNSUPPORTED_MEDIA);

        DocumentContent pdf = document(minimalPdf(), "application/pdf", "report.pdf");
        pdfPolicy.validate(pdf);

        ImageContent mismatched = new ImageContent(base64(minimalPdf()), "application/pdf");
        assertErrorCode(
                assertThrows(
                        JaException.class,
                        () -> new AttachmentPolicy(
                                limits(4096, 4096, 8, 16, "application/pdf"))
                                .validate(mismatched)),
                JaErrorCode.INVALID_ATTACHMENT);

        ImageContent arbitraryImage = new ImageContent(base64(minimalPdf()), "image/png");
        AttachmentPolicy defaults = AttachmentPolicy.withDefaults();
        defaults.validate(arbitraryImage);
    }

    /** Verifies BasicAttachmentValidator enforces strict UTF-8 decoding for text documents. */
    @Test
    void rejectsInvalidUtf8InTextDocuments() {
        AttachmentPolicy defaults = AttachmentPolicy.withDefaults();
        byte[] malformedUtf8 = new byte[] {(byte) 0xC3, 0x28, 0x41};
        byte[] invalidStart = new byte[] {(byte) 0xFF, (byte) 0xFE, 0x41, 0x42};

        for (String mimeType : List.of("text/plain", "text/markdown", "text/csv", "application/json")) {
            DocumentContent doc1 = document(malformedUtf8, mimeType, "bad.txt");
            assertErrorCode(
                    assertThrows(JaException.class, () -> defaults.validate(doc1)),
                    JaErrorCode.INVALID_ATTACHMENT);
            DocumentContent doc2 = document(invalidStart, mimeType, "bad2.txt");
            assertErrorCode(
                    assertThrows(JaException.class, () -> defaults.validate(doc2)),
                    JaErrorCode.INVALID_ATTACHMENT);
        }

        DocumentContent validUtf8 = document(
                "Hello 世界\n".getBytes(StandardCharsets.UTF_8), "text/plain", "ok.txt");
        defaults.validate(validUtf8);
    }

    /** Verifies multi-turn caching still enforces tighter per-file limits on later policies. */
    @Test
    void preservesMultiTurnCachingAndStillEnforcesSmallerLimits() {
        byte[] pngBytes = png(2, 2);
        ImageContent image = image(pngBytes, "image/png");
        List<Message> history = List.of(new UserMessage(List.of(TextContent.of("look"), image)));
        AttachmentPolicy defaults = AttachmentPolicy.withDefaults();

        for (int turn = 0; turn < 5; turn++) {
            AttachmentUsage usage = defaults.validate(
                    history, ModelCapabilities.anthropicOfficialDefaults());
            assertEquals(1, usage.count());
            assertEquals(pngBytes.length, usage.decodedBytes());
        }

        AttachmentPolicy tighter = new AttachmentPolicy(
                limits(pngBytes.length - 1, pngBytes.length - 1, 8, 16, "image/png"));
        assertErrorCode(
                assertThrows(JaException.class, () -> tighter.validate(image)),
                JaErrorCode.ATTACHMENT_TOO_LARGE);
    }

    /** Verifies caller-supplied validators plug into AttachmentPolicy and bypass the default cache. */
    @Test
    void supportsCustomAttachmentValidatorAndBypassesDefaultCache() {
        byte[] allowedBytes = "safe payload".getBytes(StandardCharsets.UTF_8);
        byte[] blockedBytes = "EICAR-TEST".getBytes(StandardCharsets.UTF_8);
        DocumentContent allowed = document(allowedBytes, "text/plain", "safe.txt");
        DocumentContent blocked = document(blockedBytes, "text/plain", "virus.txt");

        AttachmentPolicy.withDefaults().validate(blocked);

        AtomicInteger calls = new AtomicInteger();
        AttachmentPolicy scanningPolicy = AttachmentPolicy.withValidator(candidate -> {
            calls.incrementAndGet();
            BasicAttachmentValidator.INSTANCE.validate(candidate);
            byte[] copy = candidate.decodedBytes();
            if (new String(copy, StandardCharsets.UTF_8).contains("EICAR")) {
                throw JaException.invalidAttachment("blocked by custom scanner");
            }
            copy[0] ^= 0x7F;
        });

        scanningPolicy.validate(allowed);
        scanningPolicy.validate(allowed);
        assertEquals(2, calls.get());

        JaException error = assertThrows(
                JaException.class,
                () -> scanningPolicy.validate(blocked));
        assertErrorCode(error, JaErrorCode.INVALID_ATTACHMENT);
        assertEquals(3, calls.get());
        assertFalse(error.getMessage().contains(blocked.base64Data()));

        List<Message> messages = List.of(new UserMessage(List.of(allowed)));
        var validated = scanningPolicy.validateAndDecode(
                messages, ModelCapabilities.anthropicOfficialDefaults());
        assertEquals(4, calls.get());
        assertEquals(
                "safe payload",
                new String(validated.get(allowed).decodedBytes(), StandardCharsets.UTF_8));
    }

    /** Asserts the exact error category and external code. */
    private static void assertErrorCode(JaException error, JaErrorCode expected) {
        assertEquals(expected, error.errorCode());
        assertEquals(expected.code(), error.code());
    }
}
