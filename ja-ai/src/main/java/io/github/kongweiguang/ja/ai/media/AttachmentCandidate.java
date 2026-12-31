/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.media;

import io.github.kongweiguang.ja.ai.model.AttachmentLimits;
import io.github.kongweiguang.ja.ai.model.MediaModality;
import java.util.Objects;

/**
 * Immutable decoded attachment handed to an {@link AttachmentValidator}.
 *
 * <p>The raw byte array is defensively copied on construction and on {@link #decodedBytes()} so
 * custom validators cannot mutate the payload retained by {@link AttachmentPolicy} or
 * {@link AttachmentReader}. Raw bytes are omitted from {@link #toString()} to avoid leaking
 * attachment bodies into logs or error diagnostics.
 *
 * @author kongweiguang
 * @param mimeType normalized lowercase MIME type
 * @param modality expected modality declared by the attachment or reader entry point
 * @param fileName optional safe display file name for documents, or {@code null} for images
 * @param decodedBytes non-empty decoded attachment bytes
 * @param limits effective limits applying to this attachment
 */
public record AttachmentCandidate(
        String mimeType,
        MediaModality modality,
        String fileName,
        byte[] decodedBytes,
        AttachmentLimits limits) {
    /** Validates invariants and defensively copies the decoded byte array. */
    public AttachmentCandidate {
        Objects.requireNonNull(mimeType, "mimeType");
        Objects.requireNonNull(modality, "modality");
        Objects.requireNonNull(decodedBytes, "decodedBytes");
        Objects.requireNonNull(limits, "limits");
        if (decodedBytes.length == 0) {
            throw new IllegalArgumentException("decodedBytes must not be empty");
        }
        decodedBytes = decodedBytes.clone();
    }

    /** Returns a defensive copy of the decoded attachment bytes. */
    @Override
    public byte[] decodedBytes() {
        return decodedBytes.clone();
    }

    /** Redacts raw attachment bytes while preserving metadata useful for diagnostics. */
    @Override
    public String toString() {
        return "AttachmentCandidate[mimeType=" + mimeType
                + ", modality=" + modality
                + ", fileName=" + fileName
                + ", byteCount=" + decodedBytes.length
                + "]";
    }
}
