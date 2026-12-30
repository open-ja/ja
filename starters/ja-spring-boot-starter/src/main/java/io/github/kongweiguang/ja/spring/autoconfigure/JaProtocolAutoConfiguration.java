/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.spring.properties.JaProtocolProperties;
import io.github.kongweiguang.ja.spring.web.AgentSseBridge;
import io.github.kongweiguang.ja.spring.web.JaWebAutoConfiguration;
import io.github.kongweiguang.ja.spring.web.ProtocolSseBridge;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AllNestedConditions;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Optional Spring Boot auto-configuration wiring {@code ja-protocol} policies, registries, and
 * Spring MVC {@link ProtocolSseBridge} helpers without registering any opinionated HTTP routes.
 *
 * <p>Loads only when {@code ja-protocol} is on the classpath and neither {@code ja.agent.enabled}
 * nor {@code ja.agent.protocol.enabled} is set to {@code false}. Non-web applications without
 * {@link SseEmitter} still receive the framework-neutral policy and registry beans while the SSE
 * bridge configuration backs off cleanly.
 *
 * @author kongweiguang
 */
@AutoConfiguration(after = {JaAutoConfiguration.class, JaWebAutoConfiguration.class})
@ConditionalOnClass(ProtocolAdapter.class)
@EnableConfigurationProperties(JaProtocolProperties.class)
@Conditional(JaProtocolAutoConfiguration.ProtocolEnabledCondition.class)
public class JaProtocolAutoConfiguration {
    /**
     * Registers the fail-closed media URL and inline base64 size policy from
     * {@code ja.agent.protocol.*}.
     */
    @Bean
    @ConditionalOnMissingBean(ProtocolMediaPolicy.class)
    public ProtocolMediaPolicy protocolMediaPolicy(JaProtocolProperties properties) {
        return new ProtocolMediaPolicy(
                properties.isAllowRemoteMediaUrls(),
                properties.getMaxInlineBytes());
    }

    /** Registers default per-stream protocol rendering options from {@code ja.agent.protocol.*}. */
    @Bean
    @ConditionalOnMissingBean(ProtocolStreamOptions.class)
    public ProtocolStreamOptions protocolStreamOptions(JaProtocolProperties properties) {
        return ProtocolStreamOptions.builder()
                .includeReasoning(properties.isIncludeReasoning())
                .includeUsage(properties.isIncludeUsage())
                .emitToolResultsAsText(properties.isEmitToolResultsAsText())
                .build();
    }

    /** Registers default non-streaming response options from {@code ja.agent.protocol.*}. */
    @Bean
    @ConditionalOnMissingBean(ProtocolResponseOptions.class)
    public ProtocolResponseOptions protocolResponseOptions(JaProtocolProperties properties) {
        return ProtocolResponseOptions.builder()
                .includeReasoning(properties.isIncludeReasoning())
                .includeUsage(properties.isIncludeUsage())
                .build();
    }

    /**
     * Registers the immutable {@link ProtocolAdapterRegistry} seeded with all five built-in
     * adapters configured with {@code mediaPolicy} and overlaid with any host-provided
     * {@link ProtocolAdapter} beans in Spring order.
     */
    @Bean
    @ConditionalOnMissingBean(ProtocolAdapterRegistry.class)
    public ProtocolAdapterRegistry protocolAdapterRegistry(
            ProtocolMediaPolicy mediaPolicy,
            ObjectProvider<ProtocolAdapter> customAdapters) {
        ProtocolAdapterRegistry.Builder builder =
                ProtocolAdapters.defaults(new JacksonJsonCodec(), mediaPolicy).toBuilder();
        customAdapters.orderedStream().forEach(builder::register);
        return builder.build();
    }

    /**
     * Optional Spring MVC bridge registration isolated behind {@link SseEmitter} so non-web
     * applications never link against servlet classes.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(SseEmitter.class)
    @ConditionalOnBean(AgentSseBridge.class)
    static class ProtocolSseBridgeConfiguration {
        /** Creates a thin {@link ProtocolSseBridge} sharing the runtime's {@link AgentSseBridge}. */
        @Bean
        @ConditionalOnMissingBean(ProtocolSseBridge.class)
        ProtocolSseBridge protocolSseBridge(
                AgentSseBridge sseBridge,
                ProtocolAdapterRegistry registry,
                ProtocolStreamOptions defaultStreamOptions) {
            return new ProtocolSseBridge(sseBridge, registry, defaultStreamOptions);
        }
    }

    /**
     * Requires both the global agent switch and the protocol adapter switch to remain enabled.
     *
     * @author kongweiguang
     */
    static final class ProtocolEnabledCondition extends AllNestedConditions {
        ProtocolEnabledCondition() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnProperty(
                prefix = "ja.agent",
                name = "enabled",
                havingValue = "true",
                matchIfMissing = true)
        static class AgentEnabled {
        }

        @ConditionalOnProperty(
                prefix = "ja.agent.protocol",
                name = "enabled",
                havingValue = "true",
                matchIfMissing = true)
        static class ProtocolEnabled {
        }
    }
}
