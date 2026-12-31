/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.observability.otel.OtelExecutionTraceBridge;
import io.github.kongweiguang.ja.starter.common.properties.JaObservabilityProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.agent.trace.ExecutionTraceBridge;
import org.noear.solon.core.AppContext;

/**
 * Optional Solon auto-configuration registering {@link OtelExecutionTraceBridge} when OpenTelemetry
 * API is loadable and tracing is explicitly enabled.
 *
 * <p>Isolated in its own class so the JVM never loads OpenTelemetry types unless
 * {@link JaAutoConfiguration} confirms they are present on the container classloader.
 *
 * @author kongweiguang
 */
public final class JaTracingAutoConfiguration {
    private JaTracingAutoConfiguration() {
    }

    /**
     * Registers {@link OtelExecutionTraceBridge} when observability and tracing are enabled and the
     * host has not registered its own {@link ExecutionTraceBridge} bean.
     *
     * @param context Solon application context
     * @param properties bound Ja agent properties
     */
    public static void registerIfApplicable(AppContext context, JaProperties properties) {
        JaObservabilityProperties observability = properties.getObservability();
        if (!observability.isEnabled()
                || !observability.isTracingEnabled()
                || context.hasWrap(ExecutionTraceBridge.class)) {
            return;
        }
        ExecutionTraceBridge bridge = OtelExecutionTraceBridge.create();
        context.wrapAndPut(ExecutionTraceBridge.class, bridge);
    }
}
