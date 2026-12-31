/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.ai.model;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.media.BasicAttachmentValidator;
import io.github.kongweiguang.ja.ai.media.ImageUrlValidator;
import java.util.Objects;

/**
 * Image attachment carrying either an inline base64 payload or a validated external HTTP/HTTPS URL,
 * independent of any vendor image schema.
 *
 * <p>The record keeps raw payloads and presigned URL query tokens out of {@link #toString()}
 * because diagnostic logs must never expose attachment bodies or secrets.
 *
 * @author kongweiguang
 * @param base64Data base64 payload without a data-URL prefix, or {@code null} for URL images
 * @param mimeType MIME type such as image/png (optional for URL images)
 * @param url validated external HTTP/HTTPS URL, or {@code null} for inline base64 images
 */
public record ImageContent(String base64Data, String mimeType, String url) implements AttachmentContent {
    /**
     * Enforces mutual exclusion between inline base64 data and external URLs while preserving the
     * existing null-rejection contract for inline images.
     */
    public ImageContent {
        if (url == null) {
            Objects.requireNonNull(base64Data, "base64Data");
            Objects.requireNonNull(mimeType, "mimeType");
        } else {
            if (base64Data != null) {
                throw new IllegalArgumentException(
                        "ImageContent cannot specify both base64Data and url");
            }
            url = ImageUrlValidator.validate(url);
            if (mimeType != null) {
                mimeType = BasicAttachmentValidator.normalizeMimeType(mimeType);
                if (!BasicAttachmentValidator.isImageMimeType(mimeType)) {
                    throw JaException.invalidAttachment("Unsupported image MIME type: " + mimeType);
                }
            }
        }
    }

    /**
     * Creates an inline base64 image while keeping backward compatibility with the 2-argument
     * constructor signature and NPE contract.
     */
    public ImageContent(String base64Data, String mimeType) {
        this(
                Objects.requireNonNull(base64Data, "base64Data"),
                Objects.requireNonNull(mimeType, "mimeType"),
                null);
    }

    /**
     * Creates an inline base64 image content block.
     *
     * @param base64Data strict base64 payload without a data-URL prefix
     * @param mimeType image MIME type
     * @return inline image block
     */
    public static ImageContent base64(String base64Data, String mimeType) {
        return new ImageContent(base64Data, mimeType);
    }

    /**
     * Creates an external URL image content block without an explicit MIME hint.
     *
     * @param url remote HTTP/HTTPS image URL
     * @return URL-referenced image block
     */
    public static ImageContent url(String url) {
        return url(url, null);
    }

    /**
     * Creates an external URL image content block with an optional MIME hint.
     *
     * <p>Rejecting {@code null} here prevents entering the inline branch while letting the compact
     * constructor perform {@link ImageUrlValidator#validate(String)} exactly once.
     *
     * @param url remote HTTP/HTTPS image URL
     * @param mimeType optional image MIME type hint
     * @return URL-referenced image block
     */
    public static ImageContent url(String url, String mimeType) {
        if (url == null) {
            throw JaException.invalidAttachment("Image URL must not be blank");
        }
        return new ImageContent(null, mimeType, url);
    }

    /** Images always negotiate through the IMAGE modality regardless of their concrete MIME type. */
    @Override
    public MediaModality modality() {
        return MediaModality.IMAGE;
    }

    /** Returns {@code true} when this image embeds inline base64 bytes. */
    @Override
    public boolean isInline() {
        return base64Data != null;
    }

    /** Returns {@code true} when this image references an external HTTP/HTTPS URL. */
    public boolean isUrl() {
        return url != null;
    }

    /**
     * Redacts base64 payloads and URL query/fragment tokens so errors, logs, and SSE diagnostics
     * cannot leak image bodies or presigned credentials.
     */
    @Override
    public String toString() {
        if (isUrl()) {
            return "ImageContent[url="
                    + ImageUrlValidator.redactForLog(url)
                    + (mimeType != null ? ", mimeType=" + mimeType : "")
                    + "]";
        }
        return "ImageContent[base64Data=<redacted>, mimeType=" + mimeType + "]";
    }
}
