/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.context.ContextBudget;
import io.github.kongweiguang.ja.agent.context.ContextPolicy;

/**
 * Context-window and automatic compaction policy base shared across Ja starters.
 *
 * <p>Framework subclasses supply their starter-specific default {@code outputReserveTokens}
 * ({@code 8_192} on Spring Boot, {@code 4_096} on Solon) and own the three nested bean fields so
 * Spring metadata processing and existing SpotBugs rules remain unchanged.
 *
 * @author kongweiguang
 */
public abstract class JaCompactionPropertiesBase {
    private boolean enabled = true;
    private int contextWindowTokens = 128_000;
    private int outputReserveTokens;
    private double autoCompactThreshold = 0.80;
    private int keepRecentTurns = 4;
    private int keepRecentTokens = 16_384;
    private double targetUtilization = 0.55;
    private int safetyMarginTokens = 2_048;

    /** Creates compaction properties initialized with the starter's default output reserve. */
    protected JaCompactionPropertiesBase(int defaultOutputReserveTokens) {
        this.outputReserveTokens = defaultOutputReserveTokens;
    }

    /** Builds the immutable {@link ContextBudget} from bound window settings. */
    public ContextBudget toContextBudget() {
        return new ContextBudget(
                contextWindowTokens,
                outputReserveTokens,
                autoCompactThreshold,
                keepRecentTurns);
    }

    /** Builds the unified {@link ContextPolicy} while clamping reserves for small test windows. */
    public ContextPolicy toContextPolicy() {
        return toContextPolicy(toContextBudget());
    }

    /**
     * Builds the immutable {@link ContextPolicy} while clamping reserves so small test windows
     * satisfy compaction invariants without failing startup.
     */
    public ContextPolicy toContextPolicy(ContextBudget budget) {
        PruningProperties pruning = getPruning();
        SummaryProperties summary = getSummary();
        OverflowRecoveryProperties overflowRecovery = getOverflowRecovery();
        int usable = budget.usableInputTokens();
        int safetyMargin = safetyMarginTokens < 0
                ? safetyMarginTokens
                : Math.min(safetyMarginTokens, usable / 10);
        int keepRecent = keepRecentTokens <= 0
                ? keepRecentTokens
                : Math.min(keepRecentTokens, Math.max(1, usable / 2));
        double targetUtil = Double.isFinite(targetUtilization)
                && targetUtilization > 0.0
                && targetUtilization <= 1.0
                ? Math.min(targetUtilization, budget.autoCompactThreshold())
                : targetUtilization;
        int rawProtected = pruning.getProtectRecentTokens();
        int protectedTools = rawProtected < 0
                ? rawProtected
                : Math.min(rawProtected, usable / 4);
        int rawMaxSummary = summary.getMaxTokens();
        int maxSummaryCap = Math.max(1, Math.max(budget.outputReserveTokens(), usable / 4));
        int maxSummary = rawMaxSummary <= 0
                ? rawMaxSummary
                : Math.max(1, Math.min(rawMaxSummary, maxSummaryCap));
        return new ContextPolicy(
                budget,
                enabled,
                safetyMargin,
                keepRecent,
                targetUtil,
                protectedTools,
                maxSummary,
                summary.getMaxCalls(),
                pruning.isEnabled(),
                overflowRecovery.isEnabled(),
                overflowRecovery.getMaxAttempts());
    }

    /** Returns whether automatic threshold compaction is enabled. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether automatic threshold compaction is enabled. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns the total context window in tokens. */
    public int getContextWindowTokens() {
        return contextWindowTokens;
    }

    /** Sets the total context window in tokens. */
    public void setContextWindowTokens(int contextWindowTokens) {
        this.contextWindowTokens = contextWindowTokens;
    }

    /** Returns the tokens reserved for assistant output. */
    public int getOutputReserveTokens() {
        return outputReserveTokens;
    }

    /** Sets the tokens reserved for assistant output. */
    public void setOutputReserveTokens(int outputReserveTokens) {
        this.outputReserveTokens = outputReserveTokens;
    }

    /** Returns the automatic compaction threshold. */
    public double getAutoCompactThreshold() {
        return autoCompactThreshold;
    }

    /** Sets the automatic compaction threshold. */
    public void setAutoCompactThreshold(double autoCompactThreshold) {
        this.autoCompactThreshold = autoCompactThreshold;
    }

    /** Returns the number of recent turns retained during compaction. */
    public int getKeepRecentTurns() {
        return keepRecentTurns;
    }

    /** Sets the number of recent turns retained during compaction. */
    public void setKeepRecentTurns(int keepRecentTurns) {
        this.keepRecentTurns = keepRecentTurns;
    }

    /** Returns the target token budget of recent history retained verbatim. */
    public int getKeepRecentTokens() {
        return keepRecentTokens;
    }

    /** Sets the target token budget of recent history retained verbatim. */
    public void setKeepRecentTokens(int keepRecentTokens) {
        this.keepRecentTokens = keepRecentTokens;
    }

    /** Returns the fraction of effective input limit targeted after compaction. */
    public double getTargetUtilization() {
        return targetUtilization;
    }

    /** Sets the fraction of effective input limit targeted after compaction. */
    public void setTargetUtilization(double targetUtilization) {
        this.targetUtilization = targetUtilization;
    }

    /** Returns the safety margin subtracted from usable input to absorb estimator drift. */
    public int getSafetyMarginTokens() {
        return safetyMarginTokens;
    }

    /** Sets the safety margin subtracted from usable input to absorb estimator drift. */
    public void setSafetyMarginTokens(int safetyMarginTokens) {
        this.safetyMarginTokens = safetyMarginTokens;
    }

    /** Returns stale tool observation pruning settings. */
    public abstract PruningProperties getPruning();

    /** Returns compaction summary generation settings. */
    public abstract SummaryProperties getSummary();

    /** Returns reactive provider overflow recovery settings. */
    public abstract OverflowRecoveryProperties getOverflowRecovery();

    /** Summarization mode used when building the default summary generator. */
    public enum SummaryMode {
        /** Always use the offline deterministic summary generator. */
        DETERMINISTIC,
        /** Always call the resolved model provider for rolling summaries with deterministic fallback. */
        MODEL,
        /** Use model summarization on non-mock routes and deterministic summarization on mock routes. */
        AUTO
    }

    /**
     * Settings for pruning stale large tool observations before summarization.
     *
     * @author kongweiguang
     */
    public static class PruningProperties {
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
     * Summary generation mode, bounds, and optional dedicated model route override.
     *
     * @author kongweiguang
     */
    public static class SummaryProperties {
        private SummaryMode mode = SummaryMode.DETERMINISTIC;
        private int maxTokens = 3_072;
        private int maxCalls = 4;
        private String modelProvider;
        private String modelName;
        private String modelApi;
        private String modelBaseUrl;
        private String modelCredentialId;
        private boolean modelAnonymous;

        /** Returns the summarization mode. */
        public SummaryMode getMode() {
            return mode;
        }

        /** Sets the summarization mode. */
        public void setMode(SummaryMode mode) {
            this.mode = mode;
        }

        /** Returns the maximum output tokens requested for each summarization call. */
        public int getMaxTokens() {
            return maxTokens;
        }

        /** Sets the maximum output tokens requested for each summarization call. */
        public void setMaxTokens(int maxTokens) {
            this.maxTokens = maxTokens;
        }

        /** Returns the maximum sequential summarization calls allowed per compaction. */
        public int getMaxCalls() {
            return maxCalls;
        }

        /** Sets the maximum sequential summarization calls allowed per compaction. */
        public void setMaxCalls(int maxCalls) {
            this.maxCalls = maxCalls;
        }

        /** Returns the optional dedicated summary provider identifier. */
        public String getModelProvider() {
            return modelProvider;
        }

        /** Sets the optional dedicated summary provider identifier. */
        public void setModelProvider(String modelProvider) {
            this.modelProvider = modelProvider;
        }

        /** Returns the optional dedicated summary model name. */
        public String getModelName() {
            return modelName;
        }

        /** Sets the optional dedicated summary model name. */
        public void setModelName(String modelName) {
            this.modelName = modelName;
        }

        /** Returns the optional dedicated summary protocol identifier. */
        public String getModelApi() {
            return modelApi;
        }

        /** Sets the optional dedicated summary protocol identifier. */
        public void setModelApi(String modelApi) {
            this.modelApi = modelApi;
        }

        /** Returns the optional dedicated summary protocol base URL. */
        public String getModelBaseUrl() {
            return modelBaseUrl;
        }

        /** Sets the optional dedicated summary protocol base URL. */
        public void setModelBaseUrl(String modelBaseUrl) {
            this.modelBaseUrl = modelBaseUrl;
        }

        /** Returns the optional dedicated summary credential lookup id. */
        public String getModelCredentialId() {
            return modelCredentialId;
        }

        /** Sets the optional dedicated summary credential lookup id. */
        public void setModelCredentialId(String modelCredentialId) {
            this.modelCredentialId = modelCredentialId;
        }

        /** Returns whether the dedicated summary route intentionally sends no credential. */
        public boolean isModelAnonymous() {
            return modelAnonymous;
        }

        /** Sets whether the dedicated summary route intentionally sends no credential. */
        public void setModelAnonymous(boolean modelAnonymous) {
            this.modelAnonymous = modelAnonymous;
        }
    }

    /**
     * Settings for reactive compaction triggered by provider context-length overflow.
     *
     * @author kongweiguang
     */
    public static class OverflowRecoveryProperties {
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
