/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.context;

import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JsonMaps;
import java.util.Map;
import java.util.Objects;

/**
 * Describes the summary and first retained entry at an append-only compaction boundary.
 *
 * @author kongweiguang
 * @param firstKeptEntryId first active-path entry retained after the summary
 * @param summary replacement background text
 * @param tokensBefore estimated tokens before compaction
 * @param tokensAfter estimated tokens after compaction
 * @param details optional versioned compaction metadata, null for legacy boundaries
 */
public record CompactionPayload(
        String firstKeptEntryId,
        String summary,
        long tokensBefore,
        long tokensAfter,
        CompactionDetails details) {
    /** Rejects incomplete boundaries and negative token accounting. */
    public CompactionPayload {
        Objects.requireNonNull(firstKeptEntryId, "firstKeptEntryId");
        Objects.requireNonNull(summary, "summary");
        if (tokensBefore < 0 || tokensAfter < 0) {
            throw new IllegalArgumentException("Token counts cannot be negative");
        }
    }

    /** Encodes this boundary without introducing a storage codec dependency. */
    public Map<String, Object> toJson() {
        JsonMaps.Builder builder = JsonMaps.builder()
                .put("firstKeptEntryId", firstKeptEntryId)
                .put("summary", summary)
                .put("tokensBefore", tokensBefore)
                .put("tokensAfter", tokensAfter);
        if (details != null) {
            builder.put("details", details.toJson());
        }
        return builder.build();
    }

    /** Decodes and validates a persisted compaction boundary, tolerating legacy rows without details. */
    @SuppressWarnings("unchecked")
    public static CompactionPayload fromJson(Object value) {
        if (!(value instanceof Map<?, ?> raw)) {
            throw JaException.protocolError("Compaction payload must be a JSON object");
        }
        Map<String, Object> object = (Map<String, Object>) raw;
        try {
            Object detailsValue = object.get("details");
            CompactionDetails details = detailsValue instanceof Map<?, ?>
                    ? CompactionDetails.fromJson(detailsValue)
                    : null;
            return new CompactionPayload(
                    requiredString(object, "firstKeptEntryId"),
                    requiredString(object, "summary"),
                    requiredLong(object, "tokensBefore"),
                    requiredLong(object, "tokensAfter"),
                    details);
        } catch (IllegalArgumentException | ArithmeticException error) {
            throw JaException.protocolError("Invalid compaction payload: " + error.getMessage(), error);
        }
    }

    /** Reads a required string field at the persistence trust boundary. */
    private static String requiredString(Map<String, Object> object, String name) {
        if (!(object.get(name) instanceof String string)) {
            throw new IllegalArgumentException(name + " must be a string");
        }
        return string;
    }

    /** Reads an exact long field at the persistence trust boundary. */
    private static long requiredLong(Map<String, Object> object, String name) {
        if (!(object.get(name) instanceof Number number)) {
            throw new IllegalArgumentException(name + " must be a number");
        }
        return JsonMaps.toBigDecimal(number).longValueExact();
    }
}
