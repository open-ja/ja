/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import java.time.Instant;
import java.util.Objects;

/**
 * Immutable handle referencing a tool output persisted outside model context.
 *
 * <p>Carries the owning {@link SessionKey} alongside exact UTF-8 byte and line counts so callers
 * can enforce tenant isolation and render bounded previews without reloading the full payload.
 *
 * @author kongweiguang
 * @param outputId opaque unique identifier for the stored output
 * @param sessionKey owning tenant-, user-, and session-scoped identity
 * @param runId run identifier which produced this output
 * @param toolCallId provider-assigned tool-call identifier
 * @param toolName name of the tool which produced this output
 * @param totalBytes exact UTF-8 byte length of the stored output
 * @param totalLines total line count of the stored output (0 if empty)
 * @param createdAt UTC timestamp when the output was persisted
 */
public record StoredToolOutputRef(
        String outputId,
        SessionKey sessionKey,
        String runId,
        String toolCallId,
        String toolName,
        long totalBytes,
        int totalLines,
        Instant createdAt) {
    /** Validates non-blank identifiers, ownership metadata, and non-negative size bounds. */
    public StoredToolOutputRef {
        requireNonBlank(outputId, "outputId");
        Objects.requireNonNull(sessionKey, "sessionKey");
        requireNonBlank(runId, "runId");
        requireNonBlank(toolCallId, "toolCallId");
        requireNonBlank(toolName, "toolName");
        if (totalBytes < 0L) {
            throw new IllegalArgumentException("totalBytes cannot be negative");
        }
        if (totalLines < 0) {
            throw new IllegalArgumentException("totalLines cannot be negative");
        }
        Objects.requireNonNull(createdAt, "createdAt");
    }

    /** Rejects null or whitespace-only correlation identifiers. */
    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
    }
}
