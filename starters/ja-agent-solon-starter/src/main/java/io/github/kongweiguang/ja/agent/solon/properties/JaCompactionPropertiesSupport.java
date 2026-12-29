/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.solon.properties;

/**
 * Compaction sub-property bases extracted from {@link JaAgentProperties} so every properties file
 * remains concise while keeping {@code JaAgentProperties.CompactionProperties.*} nested names.
 *
 * @author kongweiguang
 */
public final class JaCompactionPropertiesSupport {
    private JaCompactionPropertiesSupport() {
    }

    /**
     * Settings for pruning stale large tool observations before summarization.
     *
     * @author kongweiguang
     */
    public static class PruningBase {
        private boolean enabled = true;
        private int protectRecentTokens = 8_192;
        private int maxPreviewChars = 1_200;

        /** Returns whether stale tool observation pruning is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether stale tool observation pruning is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the token budget protecting recent tool observations from pruning. */
        public int getProtectRecentTokens() {
            return protectRecentTokens;
        }

        /** Sets the token budget protecting recent tool observations from pruning. */
        public void setProtectRecentTokens(int protectRecentTokens) {
            this.protectRecentTokens = protectRecentTokens;
        }

        /** Returns the maximum preview characters retained when pruning a tool observation. */
        public int getMaxPreviewChars() {
            return maxPreviewChars;
        }

        /** Sets the maximum preview characters retained when pruning a tool observation. */
        public void setMaxPreviewChars(int maxPreviewChars) {
            this.maxPreviewChars = maxPreviewChars;
        }
    }

    /**
     * Settings for reactive compaction triggered by provider context-length overflow.
     *
     * @author kongweiguang
     */
    public static class OverflowRecoveryBase {
        private boolean enabled = true;
        private int maxAttempts = 1;

        /** Returns whether reactive overflow recovery compaction is enabled. */
        public boolean isEnabled() {
            return enabled;
        }

        /** Sets whether reactive overflow recovery compaction is enabled. */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /** Returns the maximum reactive overflow recovery attempts per request. */
        public int getMaxAttempts() {
            return maxAttempts;
        }

        /** Sets the maximum reactive overflow recovery attempts per request. */
        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }
    }
}
