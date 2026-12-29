/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import java.util.Objects;

/**
 * Bounded slice or search view returned from a {@link ToolOutputStore}.
 *
 * <p>Line numbers are 1-indexed and inclusive; {@code endLine} is {@code 0} when no lines match or
 * the requested range is empty. For search slices, {@code matchCount} reports total matching lines
 * found across the full output while {@code truncated} indicates whether results exceeded the
 * caller's match limit.
 *
 * @author kongweiguang
 * @param outputId identifier of the stored output
 * @param content joined slice text or formatted matching lines
 * @param startLine 1-indexed first returned line, or {@code 0} when empty
 * @param endLine 1-indexed inclusive last returned line, or {@code 0} when empty
 * @param totalLines total lines in the full stored output
 * @param totalBytes exact UTF-8 byte length of the full stored output
 * @param truncated whether more lines or matches exist beyond this slice
 * @param matchCount total matching lines for search results, or {@code 0} for paged reads
 */
public record ToolOutputSlice(
        String outputId,
        String content,
        int startLine,
        int endLine,
        int totalLines,
        long totalBytes,
        boolean truncated,
        int matchCount) {
    /** Validates range consistency and non-negative counters. */
    public ToolOutputSlice {
        if (outputId == null || outputId.isBlank()) {
            throw new IllegalArgumentException("outputId cannot be blank");
        }
        Objects.requireNonNull(content, "content");
        if (startLine < 0) {
            throw new IllegalArgumentException("startLine cannot be negative");
        }
        if (endLine < 0) {
            throw new IllegalArgumentException("endLine cannot be negative");
        }
        if (endLine > 0 && endLine < startLine) {
            throw new IllegalArgumentException("endLine cannot be less than startLine");
        }
        if (totalLines < 0) {
            throw new IllegalArgumentException("totalLines cannot be negative");
        }
        if (totalBytes < 0L) {
            throw new IllegalArgumentException("totalBytes cannot be negative");
        }
        if (matchCount < 0) {
            throw new IllegalArgumentException("matchCount cannot be negative");
        }
    }
}
