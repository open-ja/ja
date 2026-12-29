/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.spring.properties;

import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * Tool output projection and offloading settings bound under {@code ja.agent.tool-output.*}.
 *
 * @author kongweiguang
 */
public class ToolOutputProperties {
    @NestedConfigurationProperty
    private final OffloadProperties offload = new OffloadProperties();

    /** Returns oversized tool-output offloading and preview settings. */
    public OffloadProperties getOffload() {
        return offload;
    }

    /**
     * Settings for offloading oversized tool outputs to a {@code ToolOutputStore} with bounded
     * head/tail previews and {@code read_tool_output} retrieval.
     *
     * @author kongweiguang
     */
    public static class OffloadProperties {
        private boolean enabled;
        private int maxBytes = OffloadingToolOutputProjector.DEFAULT_MAX_BYTES;
        private int maxLines = OffloadingToolOutputProjector.DEFAULT_MAX_LINES;
        private int previewLines = OffloadingToolOutputProjector.DEFAULT_PREVIEW_HEAD_LINES;
        private int previewBytes = OffloadingToolOutputProjector.DEFAULT_PREVIEW_HEAD_BYTES;
        private int maxEntries = InMemoryToolOutputStore.DEFAULT_MAX_ENTRIES;
        private long maxTotalBytes = InMemoryToolOutputStore.DEFAULT_MAX_TOTAL_BYTES;

        /** Returns whether automatic tool-output offloading is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether automatic tool-output offloading is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the UTF-8 byte threshold above which tool output is offloaded. */
        public int getMaxBytes() {
            return maxBytes;
        }

        /** Sets the UTF-8 byte threshold above which tool output is offloaded. */
        public void setMaxBytes(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        /** Returns the line-count threshold above which tool output is offloaded. */
        public int getMaxLines() {
            return maxLines;
        }

        /** Sets the line-count threshold above which tool output is offloaded. */
        public void setMaxLines(int maxLines) {
            this.maxLines = maxLines;
        }

        /** Returns the number of head and tail preview lines retained alongside the offload pointer. */
        public int getPreviewLines() {
            return previewLines;
        }

        /** Sets the number of head and tail preview lines retained alongside the offload pointer. */
        public void setPreviewLines(int previewLines) {
            this.previewLines = previewLines;
        }

        /** Returns the UTF-8 byte cap applied to each head and tail preview section. */
        public int getPreviewBytes() {
            return previewBytes;
        }

        /** Sets the UTF-8 byte cap applied to each head and tail preview section. */
        public void setPreviewBytes(int previewBytes) {
            this.previewBytes = previewBytes;
        }

        /** Returns the maximum number of entries held by the default {@link InMemoryToolOutputStore}. */
        public int getMaxEntries() {
            return maxEntries;
        }

        /** Sets the maximum number of entries held by the default {@link InMemoryToolOutputStore}. */
        public void setMaxEntries(int maxEntries) {
            this.maxEntries = maxEntries;
        }

        /** Returns the maximum cumulative UTF-8 bytes held by the default {@link InMemoryToolOutputStore}. */
        public long getMaxTotalBytes() {
            return maxTotalBytes;
        }

        /** Sets the maximum cumulative UTF-8 bytes held by the default {@link InMemoryToolOutputStore}. */
        public void setMaxTotalBytes(long maxTotalBytes) {
            this.maxTotalBytes = maxTotalBytes;
        }
    }
}
