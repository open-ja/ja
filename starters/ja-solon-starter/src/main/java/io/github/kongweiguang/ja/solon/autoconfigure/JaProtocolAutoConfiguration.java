/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolAdapters;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.solon.properties.JaProtocolProperties;
import io.github.kongweiguang.ja.solon.web.AgentSseBridge;
import io.github.kongweiguang.ja.solon.web.ProtocolSseBridge;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.util.ClassUtil;

/**
 * Optional Solon auto-configuration wiring {@code ja-protocol} policies, registries, and Solon
 * {@link ProtocolSseBridge} helpers without registering any opinionated HTTP routes.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-protocol} never trigger
 * missing-class linkage errors. Non-web applications omitting {@code solon-web-sse} still receive
 * the framework-neutral policy and registry beans while {@link ProtocolSseBridge} registration
 * backs off cleanly behind a nested registrar class.
 *
 * @author kongweiguang
 */
public final class JaProtocolAutoConfiguration {
    private static final String SSE_EMITTER_CLASS = "org.noear.solon.web.sse.SseEmitter";

    private JaProtocolAutoConfiguration() {
    }

    /**
     * Registers protocol policy, option, registry, and optional SSE bridge beans into
     * {@code context} when {@code ja.agent.protocol.enabled} is {@code true} without overriding
     * host-defined beans.
     *
     * @param context Solon application context
     */
    public static void registerIfApplicable(AppContext context) {
        JaProtocolProperties properties = context.getBean(JaProtocolProperties.class);
        if (properties == null) {
            properties = JaProtocolProperties.bind(context.cfg());
            if (!properties.isEnabled()) {
                return;
            }
            context.wrapAndPut(JaProtocolProperties.class, properties);
        } else if (!properties.isEnabled()) {
            return;
        }

        ProtocolMediaPolicy mediaPolicy = context.getBean(ProtocolMediaPolicy.class);
        if (mediaPolicy == null) {
            mediaPolicy = new ProtocolMediaPolicy(
                    properties.isAllowRemoteMediaUrls(),
                    properties.getMaxInlineBytes());
            context.wrapAndPut(ProtocolMediaPolicy.class, mediaPolicy);
        }

        ProtocolStreamOptions streamOptions = context.getBean(ProtocolStreamOptions.class);
        if (streamOptions == null) {
            streamOptions = ProtocolStreamOptions.builder()
                    .includeReasoning(properties.isIncludeReasoning())
                    .includeUsage(properties.isIncludeUsage())
                    .emitToolResultsAsText(properties.isEmitToolResultsAsText())
                    .build();
            context.wrapAndPut(ProtocolStreamOptions.class, streamOptions);
        }

        if (!context.hasWrap(ProtocolResponseOptions.class)) {
            ProtocolResponseOptions responseOptions = ProtocolResponseOptions.builder()
                    .includeReasoning(properties.isIncludeReasoning())
                    .includeUsage(properties.isIncludeUsage())
                    .build();
            context.wrapAndPut(ProtocolResponseOptions.class, responseOptions);
        }

        ProtocolAdapterRegistry registry = context.getBean(ProtocolAdapterRegistry.class);
        if (registry == null) {
            ProtocolAdapterRegistry.Builder builder =
                    ProtocolAdapters.defaults(new JacksonJsonCodec(), mediaPolicy).toBuilder();
            JaAutoConfiguration.orderedBeansOfType(context, ProtocolAdapter.class)
                    .forEach(builder::register);
            registry = builder.build();
            context.wrapAndPut(ProtocolAdapterRegistry.class, registry);
        }

        if (ClassUtil.loadClass(context.getClassLoader(), SSE_EMITTER_CLASS) != null) {
            ProtocolSseBridgeRegistrar.registerIfApplicable(context, registry, streamOptions);
        }
    }

    /**
     * Isolates {@link AgentSseBridge} and {@link ProtocolSseBridge} references so non-web
     * applications omitting {@code solon-web-sse} never load SSE classes.
     *
     * @author kongweiguang
     */
    private static final class ProtocolSseBridgeRegistrar {
        private ProtocolSseBridgeRegistrar() {
        }

        /** Registers {@link ProtocolSseBridge} when an {@link AgentSseBridge} bean is available. */
        private static void registerIfApplicable(
                AppContext context,
                ProtocolAdapterRegistry registry,
                ProtocolStreamOptions defaultStreamOptions) {
            if (context.hasWrap(ProtocolSseBridge.class)) {
                return;
            }
            AgentSseBridge sseBridge = context.getBean(AgentSseBridge.class);
            if (sseBridge == null) {
                return;
            }
            ProtocolSseBridge protocolBridge =
                    new ProtocolSseBridge(sseBridge, registry, defaultStreamOptions);
            context.wrapAndPut(ProtocolSseBridge.class, protocolBridge);
        }
    }
}
