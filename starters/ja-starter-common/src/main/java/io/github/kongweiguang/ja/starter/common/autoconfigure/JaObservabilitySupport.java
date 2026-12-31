/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.autoconfigure;

import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import io.github.kongweiguang.ja.starter.common.properties.JaObservabilityPropertiesBase;

/**
 * Shared builder translating {@link JaObservabilityPropertiesBase} into {@link JaObservabilityOptions}.
 *
 * <p>Isolated in its own helper class so starters omitting optional {@code ja-observability} never
 * link against observability types during core runtime wiring.
 *
 * @author kongweiguang
 */
public final class JaObservabilitySupport {
    private JaObservabilitySupport() {
    }

    /** Converts bound observability properties into immutable {@link JaObservabilityOptions}. */
    public static JaObservabilityOptions buildOptions(JaObservabilityPropertiesBase observability) {
        return JaObservabilityOptions.builder()
                .metricsEnabled(observability.isMetricsEnabled())
                .tracingEnabled(observability.isTracingEnabled())
                .histogramEnabled(observability.isHistogramEnabled())
                .allowedProviders(observability.getAllowedProviders())
                .allowedModels(observability.getAllowedModels())
                .allowedToolNames(observability.getAllowedToolNames())
                .build();
    }
}
