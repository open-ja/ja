/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

/**
 * Pluggable SPI for validating decoded attachments after bounded reads and capability checks.
 *
 * <p>Ja 1.0 delegates deep media inspection (such as ClamAV antivirus scanning, ImageMagick image
 * decoding, or PDFBox document parsing) to caller-supplied validators rather than shipping
 * hand-rolled binary decoders. Implementations should report rejections using
 * {@link io.github.kongweiguang.ja.ai.error.JaException#invalidAttachment(String)},
 * {@link io.github.kongweiguang.ja.ai.error.JaException#attachmentTooLarge(String)}, or
 * {@link io.github.kongweiguang.ja.ai.error.JaException#unsupportedMedia(String)} without including
 * attachment payloads in messages.
 *
 * @author kongweiguang
 */
@FunctionalInterface
public interface AttachmentValidator {
    /**
     * Validates one decoded attachment candidate against its MIME type, modality, and limits.
     *
     * @param candidate decoded attachment payload and metadata
     */
    void validate(AttachmentCandidate candidate);
}
