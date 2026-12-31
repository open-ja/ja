/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import java.util.Set;

/**
 * Optional observability auto-configuration and low-cardinality allowlists.
 *
 * @author kongweiguang
 */
public class JaObservabilityPropertiesBase {
    private boolean enabled = true;
    private boolean metricsEnabled = true;
    private boolean tracingEnabled;
    private boolean histogramEnabled;
    private Set<String> allowedProviders = Set.of("openai", "anthropic", "google", "mock");
    private Set<String> allowedModels = Set.of();
    private Set<String> allowedToolNames = Set.of();

    /** Returns whether the observability auto-configuration is active. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Sets whether the observability auto-configuration is active. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Returns whether Micrometer metrics are enabled. */
    public boolean isMetricsEnabled() {
        return metricsEnabled;
    }

    /** Sets whether Micrometer metrics are enabled. */
    public void setMetricsEnabled(boolean metricsEnabled) {
        this.metricsEnabled = metricsEnabled;
    }

    /** Returns whether Micrometer Observation tracing is enabled. */
    public boolean isTracingEnabled() {
        return tracingEnabled;
    }

    /** Sets whether Micrometer Observation tracing is enabled. */
    public void setTracingEnabled(boolean tracingEnabled) {
        this.tracingEnabled = tracingEnabled;
    }

    /** Returns whether exported timers publish percentile histograms. */
    public boolean isHistogramEnabled() {
        return histogramEnabled;
    }

    /** Sets whether exported timers publish percentile histograms. */
    public void setHistogramEnabled(boolean histogramEnabled) {
        this.histogramEnabled = histogramEnabled;
    }

    /** Returns an immutable snapshot of allowed provider tag values; everything else maps to other. */
    public Set<String> getAllowedProviders() {
        return Set.copyOf(allowedProviders);
    }

    /** Sets allowed provider tag values. */
    public void setAllowedProviders(Set<String> allowedProviders) {
        this.allowedProviders = allowedProviders == null ? Set.of() : Set.copyOf(allowedProviders);
    }

    /** Returns an immutable snapshot of allowed model identifiers; everything else maps to other. */
    public Set<String> getAllowedModels() {
        return Set.copyOf(allowedModels);
    }

    /** Sets allowed model identifiers. */
    public void setAllowedModels(Set<String> allowedModels) {
        this.allowedModels = allowedModels == null ? Set.of() : Set.copyOf(allowedModels);
    }

    /** Returns an immutable snapshot of allowed tool names; everything else maps to other. */
    public Set<String> getAllowedToolNames() {
        return Set.copyOf(allowedToolNames);
    }

    /** Sets allowed tool names. */
    public void setAllowedToolNames(Set<String> allowedToolNames) {
        this.allowedToolNames = allowedToolNames == null ? Set.of() : Set.copyOf(allowedToolNames);
    }
}
