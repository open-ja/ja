/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.tool;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable execution, discovery, and context-management capabilities declared by a tool.
 *
 * @author kongweiguang
 * @param readOnly whether the tool only reads state
 * @param concurrencySafe whether independent calls may run concurrently
 * @param evictable whether old results may be evicted from context
 * @param prunable whether large output may be truncated for model consumption
 * @param requiresApproval whether an approval guardrail is required
 * @param returnDirect whether a completed batch may return directly to the caller
 * @param replayPolicy automatic replay safety policy
 * @param executionTarget where the tool executes ({@link ToolExecutionTarget#HOST} by default)
 * @param deferred whether the tool stays hidden until loaded on demand via {@code tool_search}
 * @param tags immutable normalized discovery tags (trimmed, lowercase, encounter order preserved)
 */
public record ToolFlags(
        boolean readOnly,
        boolean concurrencySafe,
        boolean evictable,
        boolean prunable,
        boolean requiresApproval,
        boolean returnDirect,
        ReplayPolicy replayPolicy,
        ToolExecutionTarget executionTarget,
        boolean deferred,
        Set<String> tags) {
    /** Rejects an incomplete policy declaration and normalizes discovery tags defensively. */
    public ToolFlags {
        Objects.requireNonNull(replayPolicy, "replayPolicy");
        Objects.requireNonNull(executionTarget, "executionTarget");
        if (tags == null || tags.isEmpty()) {
            tags = Set.of();
        } else {
            LinkedHashSet<String> normalized = new LinkedHashSet<>();
            for (String tag : tags) {
                if (tag != null) {
                    String cleaned = tag.trim().toLowerCase(Locale.ROOT);
                    if (!cleaned.isEmpty()) {
                        normalized.add(cleaned);
                    }
                }
            }
            tags = normalized.isEmpty() ? Set.of() : Collections.unmodifiableSet(normalized);
        }
    }

    /** Returns conservative defaults: parallel-safe, eager, and prunable, without auto-approval. */
    public static ToolFlags defaults() {
        return new ToolFlags(
                false,
                true,
                true,
                true,
                false,
                false,
                ReplayPolicy.NEVER,
                ToolExecutionTarget.HOST,
                false,
                Set.of());
    }

    /** Creates a builder initialized with the default flags. */
    public static Builder builder() {
        return new Builder();
    }

    /** Creates a builder initialized from this immutable value. */
    public Builder toBuilder() {
        return new Builder()
                .readOnly(readOnly)
                .concurrencySafe(concurrencySafe)
                .evictable(evictable)
                .prunable(prunable)
                .requiresApproval(requiresApproval)
                .returnDirect(returnDirect)
                .replayPolicy(replayPolicy)
                .executionTarget(executionTarget)
                .deferred(deferred)
                .tags(tags);
    }

    /**
     * Builder for tool capabilities.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private boolean readOnly;
        private boolean concurrencySafe = true;
        private boolean evictable = true;
        private boolean prunable = true;
        private boolean requiresApproval;
        private boolean returnDirect;
        private ReplayPolicy replayPolicy = ReplayPolicy.NEVER;
        private ToolExecutionTarget executionTarget = ToolExecutionTarget.HOST;
        private boolean deferred;
        private Set<String> tags = Set.of();

        /** Sets whether the tool only reads state. */
        public Builder readOnly(boolean value) {
            readOnly = value;
            return this;
        }

        /** Sets whether independent calls may run concurrently. */
        public Builder concurrencySafe(boolean value) {
            concurrencySafe = value;
            return this;
        }

        /** Sets whether old results may be evicted. */
        public Builder evictable(boolean value) {
            evictable = value;
            return this;
        }

        /** Sets whether large output may be pruned for the model. */
        public Builder prunable(boolean value) {
            prunable = value;
            return this;
        }

        /** Sets whether explicit approval is required. */
        public Builder requiresApproval(boolean value) {
            requiresApproval = value;
            return this;
        }

        /** Sets whether a complete batch may return directly. */
        public Builder returnDirect(boolean value) {
            returnDirect = value;
            return this;
        }

        /** Sets the automatic replay policy. */
        public Builder replayPolicy(ReplayPolicy value) {
            replayPolicy = value;
            return this;
        }

        /** Sets where the tool executes ({@link ToolExecutionTarget#HOST} or {@link ToolExecutionTarget#EXTERNAL}). */
        public Builder executionTarget(ToolExecutionTarget value) {
            executionTarget = value;
            return this;
        }

        /** Sets whether the tool starts deferred and requires discovery before invocation. */
        public Builder deferred(boolean value) {
            deferred = value;
            return this;
        }

        /** Replaces discovery tags; values are trimmed, lowercased, and blank-filtered on build. */
        public Builder tags(Set<String> value) {
            if (value == null || value.isEmpty()) {
                tags = Set.of();
            } else {
                LinkedHashSet<String> copy = new LinkedHashSet<>();
                for (String tag : value) {
                    if (tag != null) {
                        copy.add(tag);
                    }
                }
                tags = copy;
            }
            return this;
        }

        /** Replaces discovery tags from varargs; values are normalized on build. */
        public Builder tags(String... values) {
            if (values == null || values.length == 0) {
                tags = Set.of();
            } else {
                LinkedHashSet<String> copy = new LinkedHashSet<>();
                for (String tag : values) {
                    if (tag != null) {
                        copy.add(tag);
                    }
                }
                tags = copy;
            }
            return this;
        }

        /** Builds an immutable flags snapshot. */
        public ToolFlags build() {
            return new ToolFlags(
                    readOnly,
                    concurrencySafe,
                    evictable,
                    prunable,
                    requiresApproval,
                    returnDirect,
                    replayPolicy,
                    executionTarget,
                    deferred,
                    tags);
        }
    }
}
