/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.observability.JaObservability;
import io.github.kongweiguang.ja.observability.JaObservabilityOptions;
import io.github.kongweiguang.ja.observability.ObservabilityMiddleware;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.agent.trace.OperationalMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies optional Micrometer observability auto-configuration in Solon.
 *
 * @author kongweiguang
 */
class JaObservabilityAutoConfigurationTest {

    /** Wires ObservabilityMiddleware into AgentRuntime when MeterRegistry is present. */
    @Test
    void wiresObservabilityMiddlewareWhenMeterRegistryIsPresent() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(MeterRegistry.class, new SimpleMeterRegistry());
        ctx.wrapAndPut(ObservationRegistry.class, ObservationRegistry.create());
        ctx.start();
        try {
            ObservabilityMiddleware middleware = ctx.getBean(ObservabilityMiddleware.class);
            assertThat(middleware).isNotNull();
            assertThat(ctx.getBean(OperationalMetrics.class)).isSameAs(middleware.metrics());
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.middlewares())
                    .anyMatch(ObservabilityMiddleware.class::isInstance);
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Degrades cleanly to metrics-only when ObservationRegistry is absent. */
    @Test
    void degradesWithoutObservationRegistry() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(MeterRegistry.class, new SimpleMeterRegistry());
        ctx.start();
        try {
            assertThat(ctx.getBean(ObservabilityMiddleware.class)).isNotNull();
            assertThat(ctx.getBean(AgentRuntime.class).middlewares())
                    .anyMatch(ObservabilityMiddleware.class::isInstance);
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Backs off when observability is disabled or MeterRegistry is absent. */
    @Test
    void backsOffWhenDisabledOrRegistryMissing() {
        Props disabled = new Props();
        disabled.setProperty("ja.storage.mode", "ephemeral");
        disabled.setProperty("ja.agent.observability.enabled", "false");
        AppContext disabledCtx = new AppContext(disabled);
        JaSolonPlugin disabledPlugin = new JaSolonPlugin();
        disabledPlugin.start(disabledCtx);
        disabledCtx.wrapAndPut(MeterRegistry.class, new SimpleMeterRegistry());
        disabledCtx.start();
        try {
            assertThat(disabledCtx.hasWrap(ObservabilityMiddleware.class)).isFalse();
            assertThat(disabledCtx.hasWrap(OperationalMetrics.class)).isFalse();
            assertThat(disabledCtx.getBean(AgentRuntime.class).middlewares()).isEmpty();
        } finally {
            disabledCtx.stop();
            disabledPlugin.stop();
        }

        Props noRegistryProps = new Props();
        noRegistryProps.setProperty("ja.storage.mode", "ephemeral");
        AppContext noRegistryCtx = new AppContext(noRegistryProps);
        JaSolonPlugin noRegistryPlugin = new JaSolonPlugin();
        noRegistryPlugin.start(noRegistryCtx);
        noRegistryCtx.start();
        try {
            assertThat(noRegistryCtx.hasWrap(ObservabilityMiddleware.class)).isFalse();
            assertThat(noRegistryCtx.getBean(AgentRuntime.class).middlewares()).isEmpty();
        } finally {
            noRegistryCtx.stop();
            noRegistryPlugin.stop();
        }
    }

    /** Host-provided ObservabilityMiddleware wins over starter auto-configuration. */
    @Test
    void customObservabilityMiddlewareTakesPrecedence() {
        MeterRegistry registry = new SimpleMeterRegistry();
        ObservabilityMiddleware custom = JaObservability.create(
                registry, ObservationRegistry.NOOP, JaObservabilityOptions.builder().build());

        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(MeterRegistry.class, registry);
        ctx.wrapAndPut(ObservabilityMiddleware.class, custom);
        ctx.start();
        try {
            assertThat(ctx.getBean(ObservabilityMiddleware.class)).isSameAs(custom);
            assertThat(ctx.getBean(OperationalMetrics.class)).isSameAs(custom.metrics());
            assertThat(ctx.getBean(AgentRuntime.class).middlewares())
                    .filteredOn(ObservabilityMiddleware.class::isInstance)
                    .containsExactly(custom);
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }
}
