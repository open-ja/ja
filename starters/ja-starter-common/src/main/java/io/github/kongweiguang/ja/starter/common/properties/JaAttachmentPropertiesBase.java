/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.ai.model.AttachmentLimits;

/**
 * Attachment byte, count, and format budget applied before provider mapping.
 *
 * @author kongweiguang
 */
public class JaAttachmentPropertiesBase {
    private long maxFileBytes = AttachmentLimits.DEFAULT_MAX_FILE_BYTES;
    private long maxRequestBytes = AttachmentLimits.DEFAULT_MAX_REQUEST_BYTES;
    private int maxAttachmentsPerMessage = AttachmentLimits.DEFAULT_MAX_ATTACHMENTS_PER_MESSAGE;
    private int maxAttachmentsPerRequest = AttachmentLimits.DEFAULT_MAX_ATTACHMENTS_PER_REQUEST;

    /** Returns the decoded byte cap for one attachment. */
    public long getMaxFileBytes() {
        return maxFileBytes;
    }

    /** Sets the decoded byte cap for one attachment. */
    public void setMaxFileBytes(long maxFileBytes) {
        this.maxFileBytes = maxFileBytes;
    }

    /** Returns the decoded byte cap across one request. */
    public long getMaxRequestBytes() {
        return maxRequestBytes;
    }

    /** Sets the decoded byte cap across one request. */
    public void setMaxRequestBytes(long maxRequestBytes) {
        this.maxRequestBytes = maxRequestBytes;
    }

    /** Returns the attachment count cap for one message. */
    public int getMaxAttachmentsPerMessage() {
        return maxAttachmentsPerMessage;
    }

    /** Sets the attachment count cap for one message. */
    public void setMaxAttachmentsPerMessage(int maxAttachmentsPerMessage) {
        this.maxAttachmentsPerMessage = maxAttachmentsPerMessage;
    }

    /** Returns the attachment count cap across one request. */
    public int getMaxAttachmentsPerRequest() {
        return maxAttachmentsPerRequest;
    }

    /** Sets the attachment count cap across one request. */
    public void setMaxAttachmentsPerRequest(int maxAttachmentsPerRequest) {
        this.maxAttachmentsPerRequest = maxAttachmentsPerRequest;
    }
}
