/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.model;

/**
 * Common contract for binary attachments carried either as inline strict base64 text or as an
 * external URL reference (for example, {@link ImageContent#url(String)}).
 *
 * <p>Keeping the payload and MIME type behind one sealed interface lets capability checks stay
 * protocol-neutral while preserving the concrete modality for provider request mapping.
 *
 * @author kongweiguang
 */
public sealed interface AttachmentContent extends ContentBlock permits ImageContent, DocumentContent {
    /**
     * Returns the base64 payload without a data-URL prefix, or {@code null} for non-inline URL
     * references.
     *
     * @return strict base64 payload, or {@code null} when {@link #isInline()} is {@code false}
     */
    String base64Data();

    /**
     * Returns the normalized lowercase MIME type of the attachment, or {@code null} when omitted
     * on a non-inline URL reference.
     *
     * @return MIME type such as image/png or application/pdf, or {@code null} for untyped URL refs
     */
    String mimeType();

    /**
     * Returns the modality used for model capability negotiation.
     *
     * @return attachment modality
     */
    MediaModality modality();

    /**
     * Returns whether this attachment embeds inline base64 payload data rather than referencing an
     * external URL.
     *
     * @return {@code true} when {@link #base64Data()} is non-null
     */
    default boolean isInline() {
        return base64Data() != null;
    }
}
