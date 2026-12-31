/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;

/**
 * Minimal default {@link AttachmentValidator} enforcing size caps, MIME/modality matching, safe
 * document file names, and strict UTF-8 validity for text documents.
 *
 * <p>Deep container, pixel, bitstream, and PDF structure inspection is intentionally excluded so
 * applications can attach dedicated scanners (such as ClamAV, ImageMagick, or PDFBox) through
 * {@link AttachmentPolicy#withValidator(AttachmentValidator)} or
 * {@link AttachmentReader#withValidator(AttachmentValidator)}.
 *
 * @author kongweiguang
 */
public final class BasicAttachmentValidator implements AttachmentValidator {
    /** Shared stateless default validator instance. */
    public static final BasicAttachmentValidator INSTANCE = new BasicAttachmentValidator();

    private static final int MAX_FILE_NAME_LENGTH = 255;
    private static final Set<String> TEXT_DOCUMENT_MIME_TYPES = Set.of(
            "text/plain",
            "text/markdown",
            "text/csv",
            "application/json");

    /** Stateless utility singleton; callers reuse {@link #INSTANCE}. */
    private BasicAttachmentValidator() {
    }

    /**
     * Validates size, MIME allow-list, modality alignment, document file name, and UTF-8 encoding.
     *
     * @param candidate decoded attachment candidate
     */
    @Override
    public void validate(AttachmentCandidate candidate) {
        if (candidate == null) {
            throw JaException.invalidAttachment("attachment candidate must not be null");
        }
        String mimeType = normalizeMimeType(candidate.mimeType());
        AttachmentLimits limits = candidate.limits();
        MediaModality expectedModality = modalityOf(mimeType);
        if (expectedModality == null) {
            throw JaException.unsupportedMedia(
                    "Unsupported attachment MIME type "
                            + mimeType
                            + " for modality "
                            + candidate.modality());
        }
        if (!limits.allowedMimeTypes().contains(mimeType)) {
            throw JaException.unsupportedMedia(
                    "Attachment MIME type "
                            + mimeType
                            + " for modality "
                            + candidate.modality()
                            + " is not allowed by attachment policy");
        }
        if (candidate.modality() != expectedModality) {
            throw JaException.invalidAttachment(
                    "Attachment modality does not match its MIME type: " + mimeType);
        }
        if (expectedModality != MediaModality.IMAGE && candidate.fileName() != null) {
            validateFileName(candidate.fileName());
        }
        byte[] decodedBytes = candidate.decodedBytes();
        if (decodedBytes.length > limits.maxFileBytes()) {
            throw JaException.attachmentTooLarge(
                    "Attachment exceeds the maximum allowed size of "
                            + limits.maxFileBytes()
                            + " bytes");
        }
        if (expectedModality == MediaModality.TEXT_DOCUMENT) {
            validateUtf8(decodedBytes, mimeType);
        }
    }

    /**
     * Normalizes a declared MIME type by trimming, stripping optional parameters, and lowercasing.
     *
     * @param declaredMimeType raw declared MIME value
     * @return normalized lowercase MIME type
     */
    public static String normalizeMimeType(String declaredMimeType) {
        if (declaredMimeType == null) {
            throw JaException.invalidAttachment("attachment mimeType must not be blank");
        }
        String normalized = declaredMimeType.strip();
        int semicolon = normalized.indexOf(';');
        if (semicolon >= 0) {
            normalized = normalized.substring(0, semicolon).strip();
        }
        normalized = normalized.toLowerCase(Locale.ROOT);
        if (normalized.isEmpty()) {
            throw JaException.invalidAttachment("attachment mimeType must not be blank");
        }
        return normalized;
    }

    /**
     * Returns whether a normalized MIME type is a supported image format.
     *
     * @param normalizedMimeType normalized lowercase MIME type
     * @return true for PNG, JPEG, GIF, or WebP
     */
    public static boolean isImageMimeType(String normalizedMimeType) {
        return modalityOf(normalizedMimeType) == MediaModality.IMAGE;
    }

    /**
     * Returns whether a normalized MIME type is a supported document format.
     *
     * @param normalizedMimeType normalized lowercase MIME type
     * @return true for PDF, plain text, Markdown, CSV, or JSON
     */
    public static boolean isDocumentMimeType(String normalizedMimeType) {
        MediaModality modality = modalityOf(normalizedMimeType);
        return modality == MediaModality.PDF || modality == MediaModality.TEXT_DOCUMENT;
    }

    /**
     * Maps a normalized MIME type to its expected attachment modality.
     *
     * @param normalizedMimeType normalized lowercase MIME type
     * @return expected modality, or {@code null} when unsupported
     */
    public static MediaModality modalityOf(String normalizedMimeType) {
        if (normalizedMimeType == null) {
            return null;
        }
        if (AttachmentLimits.DEFAULT_IMAGE_MIME_TYPES.contains(normalizedMimeType)) {
            return MediaModality.IMAGE;
        }
        if ("application/pdf".equals(normalizedMimeType)) {
            return MediaModality.PDF;
        }
        if (TEXT_DOCUMENT_MIME_TYPES.contains(normalizedMimeType)) {
            return MediaModality.TEXT_DOCUMENT;
        }
        return null;
    }

    /**
     * Validates that a document file name is a safe single path segment without traversal or
     * control characters.
     *
     * @param fileName declared document file name
     */
    public static void validateFileName(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            throw JaException.invalidAttachment("attachment fileName must not be blank");
        }
        if (fileName.length() > MAX_FILE_NAME_LENGTH) {
            throw JaException.invalidAttachment(
                    "attachment fileName must not exceed " + MAX_FILE_NAME_LENGTH + " characters");
        }
        if (".".equals(fileName) || "..".equals(fileName) || fileName.contains("..")) {
            throw JaException.invalidAttachment(
                    "attachment fileName must not contain path traversal");
        }
        for (int index = 0; index < fileName.length(); index++) {
            char character = fileName.charAt(index);
            if (character == '/' || character == '\\' || Character.isISOControl(character)) {
                throw JaException.invalidAttachment(
                        "attachment fileName must not contain path separators or control characters");
            }
        }
    }

    /** Rejects invalid UTF-8 byte sequences in text documents without exposing payload bytes. */
    private static void validateUtf8(byte[] data, String mimeType) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            decoder.decode(ByteBuffer.wrap(data));
        } catch (CharacterCodingException error) {
            throw JaException.invalidAttachment(
                    "Attachment payload is not valid UTF-8 for MIME type " + mimeType);
        }
    }
}
