/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.protocol;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable per-stream configuration controlling how a {@link ProtocolAdapter} renders live frames.
 *
 * <p>Blank {@code modelId} values normalize to {@code null} so adapters can fall back to the
 * model routed by the active turn, and {@code attributes} is defensively copied into an
 * unmodifiable map via {@link Map#copyOf(Map)} (rejecting {@code null} keys or values) so callers
 * cannot mutate shared option snapshots.
 *
 * @author kongweiguang
 * @param modelId optional explicit model identifier stamped onto outbound chunks
 * @param includeReasoning whether model reasoning/thinking deltas are emitted
 * @param includeUsage whether token usage metadata is emitted when supported by the protocol
 * @param emitToolResultsAsText whether internal tool execution results are surfaced as assistant text
 * @param attributes immutable protocol-specific extension attributes (no null keys or values)
 */
public record ProtocolStreamOptions(
        String modelId,
        boolean includeReasoning,
        boolean includeUsage,
        boolean emitToolResultsAsText,
        Map<String, Object> attributes) {

    /** Normalizes blank model identifiers and defensively freezes optional attributes. */
    public ProtocolStreamOptions {
        modelId = modelId == null || modelId.isBlank() ? null : modelId;
        if (attributes == null || attributes.isEmpty()) {
            attributes = Map.of();
        } else {
            validateAttributes(attributes);
            attributes = Map.copyOf(attributes);
        }
    }

    /** Validates that attribute maps contain no null keys or values before freezing. */
    private static void validateAttributes(Map<String, Object> raw) {
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            if (entry.getKey() == null) {
                throw JaException.invalidArgument("attributes cannot contain null keys");
            }
            if (entry.getValue() == null) {
                throw JaException.invalidArgument(
                        "attributes cannot contain null value for key: " + entry.getKey());
            }
        }
    }

    /** Returns default options enabling reasoning and usage while keeping tool results private. */
    public static ProtocolStreamOptions defaults() {
        return new ProtocolStreamOptions(null, true, true, false, Map.of());
    }

    /** Creates a mutable builder initialized with {@link #defaults()}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Creates a mutable builder pre-populated with this option snapshot. */
    public Builder toBuilder() {
        return new Builder()
                .modelId(modelId)
                .includeReasoning(includeReasoning)
                .includeUsage(includeUsage)
                .emitToolResultsAsText(emitToolResultsAsText)
                .attributes(attributes);
    }

    /**
     * Fluent builder for {@link ProtocolStreamOptions}.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private String modelId;
        private boolean includeReasoning = true;
        private boolean includeUsage = true;
        private boolean emitToolResultsAsText;
        private final LinkedHashMap<String, Object> attributes = new LinkedHashMap<>();

        private Builder() {
        }

        /** Sets the optional explicit model identifier stamped on emitted stream frames. */
        public Builder modelId(String modelId) {
            this.modelId = modelId;
            return this;
        }

        /** Sets whether reasoning/thinking deltas are included in outbound frames. */
        public Builder includeReasoning(boolean includeReasoning) {
            this.includeReasoning = includeReasoning;
            return this;
        }

        /** Sets whether usage statistics are included when the target protocol supports them. */
        public Builder includeUsage(boolean includeUsage) {
            this.includeUsage = includeUsage;
            return this;
        }

        /** Sets whether internal tool execution results are echoed as assistant text deltas. */
        public Builder emitToolResultsAsText(boolean emitToolResultsAsText) {
            this.emitToolResultsAsText = emitToolResultsAsText;
            return this;
        }

        /** Replaces all custom attributes with a validated copy of {@code attributes}. */
        public Builder attributes(Map<String, Object> attributes) {
            this.attributes.clear();
            if (attributes != null) {
                for (Map.Entry<String, Object> entry : attributes.entrySet()) {
                    attribute(entry.getKey(), entry.getValue());
                }
            }
            return this;
        }

        /** Adds or replaces one protocol-specific attribute entry, rejecting null keys or values. */
        public Builder attribute(String key, Object value) {
            if (key == null) {
                throw JaException.invalidArgument("attribute key cannot be null");
            }
            if (value == null) {
                throw JaException.invalidArgument("attribute value cannot be null for key: " + key);
            }
            this.attributes.put(key, value);
            return this;
        }

        /** Builds an immutable {@link ProtocolStreamOptions} snapshot. */
        public ProtocolStreamOptions build() {
            return new ProtocolStreamOptions(
                    modelId, includeReasoning, includeUsage, emitToolResultsAsText, attributes);
        }
    }
}
