/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.delivery.DefaultWireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.EventDelivery;
import io.github.kongweiguang.ja.agent.delivery.EventDeliveryOptions;
import io.github.kongweiguang.ja.agent.delivery.InMemoryLiveEventChannel;
import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.delivery.wire.AgentEventWireCodec;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.protocol.openai.OpenAiChatProtocolAdapter;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.starter.common.properties.JaProtocolProperties;
import io.github.kongweiguang.ja.solon.web.AgentSseBridge;
import io.github.kongweiguang.ja.solon.web.ProtocolSseBridge;
import java.util.Base64;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies optional Solon auto-configuration for {@code ja-protocol} beans, property binding,
 * custom adapter overrides, and non-web / missing-dependency isolation.
 *
 * @author kongweiguang
 */
class JaProtocolAutoConfigurationTest {

    /** Registers all five built-in adapters, fail-closed policies, and ProtocolSseBridge by default. */
    @Test
    void registersDefaultProtocolBeansAndBridge() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");

        withContext(props, ctx -> {
        }, ctx -> {
            ProtocolMediaPolicy mediaPolicy = ctx.getBean(ProtocolMediaPolicy.class);
            assertThat(mediaPolicy).isNotNull();
            assertThat(mediaPolicy.allowRemoteMediaUrls()).isFalse();
            assertThat(mediaPolicy.maxInlineBytes())
                    .isEqualTo(ProtocolMediaPolicy.DEFAULT_MAX_INLINE_BYTES);

            ProtocolStreamOptions streamOptions = ctx.getBean(ProtocolStreamOptions.class);
            assertThat(streamOptions).isNotNull();
            assertThat(streamOptions.includeReasoning()).isTrue();
            assertThat(streamOptions.includeUsage()).isTrue();
            assertThat(streamOptions.emitToolResultsAsText()).isFalse();

            ProtocolResponseOptions responseOptions = ctx.getBean(ProtocolResponseOptions.class);
            assertThat(responseOptions).isNotNull();
            assertThat(responseOptions.includeReasoning()).isTrue();
            assertThat(responseOptions.includeUsage()).isTrue();

            ProtocolAdapterRegistry registry = ctx.getBean(ProtocolAdapterRegistry.class);
            assertThat(registry).isNotNull();
            assertThat(registry.protocolIds()).containsExactly(
                    "openai-chat",
                    "anthropic-messages",
                    "google-gemini",
                    "ag-ui",
                    "vercel-ai-sdk");

            ProtocolSseBridge protocolBridge = ctx.getBean(ProtocolSseBridge.class);
            assertThat(protocolBridge).isNotNull();
            assertThat(protocolBridge.registry()).isSameAs(registry);
            assertThat(protocolBridge.defaultStreamOptions()).isSameAs(streamOptions);
        });
    }

    /** Binds kebab-case and camelCase {@code ja.agent.protocol.*} keys into policies and options. */
    @Test
    void bindsProtocolPropertiesIntoPoliciesAndOptions() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.protocol.include-reasoning", "false");
        props.setProperty("ja.agent.protocol.includeUsage", "false");
        props.setProperty("ja.agent.protocol.emit-tool-results-as-text", "true");
        props.setProperty("ja.agent.protocol.allow-remote-media-urls", "true");
        props.setProperty("ja.agent.protocol.maxInlineBytes", "1048576");

        withContext(props, ctx -> {
        }, ctx -> {
            ProtocolMediaPolicy mediaPolicy = ctx.getBean(ProtocolMediaPolicy.class);
            assertThat(mediaPolicy.allowRemoteMediaUrls()).isTrue();
            assertThat(mediaPolicy.maxInlineBytes()).isEqualTo(1_048_576L);

            ProtocolStreamOptions streamOptions = ctx.getBean(ProtocolStreamOptions.class);
            assertThat(streamOptions.includeReasoning()).isFalse();
            assertThat(streamOptions.includeUsage()).isFalse();
            assertThat(streamOptions.emitToolResultsAsText()).isTrue();

            ProtocolResponseOptions responseOptions = ctx.getBean(ProtocolResponseOptions.class);
            assertThat(responseOptions.includeReasoning()).isFalse();
            assertThat(responseOptions.includeUsage()).isFalse();
        });
    }

    /** Wires configured {@link ProtocolMediaPolicy} into built-in adapters registered in the registry. */
    @Test
    void wiresConfiguredMediaPolicyIntoRegisteredBuiltInAdapters() {
        String remoteImageJson = """
                {
                  "model": "gpt-4o",
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {"type": "image_url", "image_url": {"url": "https://example.com/cat.png"}}
                      ]
                    }
                  ]
                }
                """;
        String smallInlineBase64 = Base64.getEncoder().encodeToString(new byte[] {1, 2, 3});
        String oversizedInlineBase64 = Base64.getEncoder().encodeToString(new byte[8]);
        String smallInlineJson = """
                {
                  "model": "gpt-4o",
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {"type": "image_url", "image_url": {"url": "data:image/png;base64,%s"}}
                      ]
                    }
                  ]
                }
                """.formatted(smallInlineBase64);
        String oversizedInlineJson = """
                {
                  "model": "gpt-4o",
                  "messages": [
                    {
                      "role": "user",
                      "content": [
                        {"type": "image_url", "image_url": {"url": "data:image/png;base64,%s"}}
                      ]
                    }
                  ]
                }
                """.formatted(oversizedInlineBase64);

        Props defaultProps = new Props();
        defaultProps.setProperty("ja.storage.mode", "ephemeral");
        withContext(defaultProps, ctx -> {
        }, ctx -> {
            ProtocolAdapterRegistry registry = ctx.getBean(ProtocolAdapterRegistry.class);
            OpenAiChatProtocolAdapter openAi =
                    (OpenAiChatProtocolAdapter) registry.require("openai-chat");
            assertThatThrownBy(() -> openAi.requestConverter().toRunRequest(remoteImageJson))
                    .isInstanceOf(JaException.class)
                    .hasMessageContaining("Remote media URLs are disabled");
        });

        Props customProps = new Props();
        customProps.setProperty("ja.storage.mode", "ephemeral");
        customProps.setProperty("ja.agent.protocol.allow-remote-media-urls", "true");
        customProps.setProperty("ja.agent.protocol.max-inline-bytes", "4");
        withContext(customProps, ctx -> {
        }, ctx -> {
            ProtocolAdapterRegistry registry = ctx.getBean(ProtocolAdapterRegistry.class);
            OpenAiChatProtocolAdapter openAi =
                    (OpenAiChatProtocolAdapter) registry.require("openai-chat");

            RunRequest<String> remoteRequest =
                    openAi.requestConverter().toRunRequest(remoteImageJson);
            assertThat(remoteRequest.message().content())
                    .containsExactly(TextContent.of("[image_url: https://example.com/cat.png]"));

            RunRequest<String> smallInlineRequest =
                    openAi.requestConverter().toRunRequest(smallInlineJson);
            assertThat(smallInlineRequest.message().content()).hasSize(1);

            assertThatThrownBy(() -> openAi.requestConverter().toRunRequest(oversizedInlineJson))
                    .isInstanceOf(JaException.class)
                    .satisfies(error -> assertThat(((JaException) error).errorCode())
                            .isEqualTo(JaErrorCode.ATTACHMENT_TOO_LARGE))
                    .hasMessageContaining("maxInlineBytes (4)");
        });
    }

    /** Setting {@code ja.agent.protocol.enabled=false} suppresses all protocol auto-config beans. */
    @Test
    void disabledPropertySuppressesAllProtocolBeans() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.protocol.enabled", "false");

        withContext(props, ctx -> {
        }, ctx -> {
            assertThat(ctx.getBean(AgentRuntime.class)).isNotNull();
            assertThat(ctx.getBean(AgentSseBridge.class)).isNotNull();
            assertThat(ctx.getBean(JaProtocolProperties.class)).isNull();
            assertThat(ctx.getBean(ProtocolMediaPolicy.class)).isNull();
            assertThat(ctx.getBean(ProtocolStreamOptions.class)).isNull();
            assertThat(ctx.getBean(ProtocolResponseOptions.class)).isNull();
            assertThat(ctx.getBean(ProtocolAdapterRegistry.class)).isNull();
            assertThat(ctx.getBean(ProtocolSseBridge.class)).isNull();
        });
    }

    /** Setting {@code ja.agent.enabled=false} suppresses all runtime and protocol beans. */
    @Test
    void agentDisabledPropertySuppressesAllProtocolBeans() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.enabled", "false");

        withContext(props, ctx -> {
        }, ctx -> {
            assertThat(ctx.getBean(AgentRuntime.class)).isNull();
            assertThat(ctx.getBean(AgentSseBridge.class)).isNull();
            assertThat(ctx.getBean(JaProtocolProperties.class)).isNull();
            assertThat(ctx.getBean(ProtocolMediaPolicy.class)).isNull();
            assertThat(ctx.getBean(ProtocolStreamOptions.class)).isNull();
            assertThat(ctx.getBean(ProtocolResponseOptions.class)).isNull();
            assertThat(ctx.getBean(ProtocolAdapterRegistry.class)).isNull();
            assertThat(ctx.getBean(ProtocolSseBridge.class)).isNull();
        });
    }

    /** Host-registered ProtocolAdapterRegistry and ProtocolSseBridge beans take precedence. */
    @Test
    void customRegistryAndBridgeTakePrecedence() {
        ProtocolAdapterRegistry customRegistry = ProtocolAdapterRegistry.builder()
                .register(stubAdapter("custom-wire"))
                .build();
        InMemoryAgentStore store = new InMemoryAgentStore();
        EventDelivery delivery = new EventDelivery(
                store,
                store,
                new InMemoryLiveEventChannel(),
                new DefaultWireEventTranslator(new AgentEventWireCodec(new JacksonJsonCodec())),
                EventDeliveryOptions.defaults(),
                1L);
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");

        try (AgentSseBridge customSseBridge = new AgentSseBridge(delivery)) {
            ProtocolSseBridge customProtocolBridge =
                    new ProtocolSseBridge(customSseBridge, customRegistry);
            withContext(props, ctx -> {
                ctx.wrapAndPut(ProtocolAdapterRegistry.class, customRegistry);
                ctx.wrapAndPut(ProtocolSseBridge.class, customProtocolBridge);
            }, ctx -> {
                assertThat(ctx.getBean(ProtocolAdapterRegistry.class)).isSameAs(customRegistry);
                assertThat(ctx.getBean(ProtocolAdapterRegistry.class).protocolIds())
                        .containsExactly("custom-wire");
                assertThat(ctx.getBean(ProtocolSseBridge.class)).isSameAs(customProtocolBridge);
            });
        }
    }

    /** Custom ProtocolAdapter beans extend or override built-ins inside the auto-configured registry. */
    @Test
    void customProtocolAdaptersExtendAndOverrideBuiltIns() {
        ProtocolAdapter customAdapter = stubAdapter("custom-wire");
        ProtocolAdapter overrideOpenAi = stubAdapter("openai-chat");
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");

        withContext(props, ctx -> {
            ctx.wrapAndPut("customAdapter", customAdapter);
            ctx.wrapAndPut("overrideOpenAi", overrideOpenAi);
        }, ctx -> {
            ProtocolAdapterRegistry registry = ctx.getBean(ProtocolAdapterRegistry.class);
            assertThat(registry.find("custom-wire")).containsSame(customAdapter);
            assertThat(registry.find("openai-chat")).containsSame(overrideOpenAi);
            assertThat(registry.find("anthropic-messages")).isPresent();
        });
    }

    /** Non-web apps without solon-web-sse still get policies and registry while skipping SSE bridges. */
    @Test
    void nonWebClasspathRegistersProtocolBeansWithoutSseBridge() {
        ClassLoader filtered = new FilteringClassLoader(
                getClass().getClassLoader(), List.of("org.noear.solon.web.sse."));
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        AppContext ctx = new AppContext(filtered, props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.start();
        try {
            assertThat(ctx.getBean(ProtocolMediaPolicy.class)).isNotNull();
            assertThat(ctx.getBean(ProtocolStreamOptions.class)).isNotNull();
            assertThat(ctx.getBean(ProtocolResponseOptions.class)).isNotNull();
            assertThat(ctx.getBean(ProtocolAdapterRegistry.class)).isNotNull();
            ctx.beanForeach((name, wrap) -> assertThat(wrap.clz().getName())
                    .doesNotContain("AgentSseBridge")
                    .doesNotContain("ProtocolSseBridge"));
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Applications omitting ja-protocol start cleanly with zero linkage errors. */
    @Test
    void missingProtocolModuleBacksOffCleanly() {
        ClassLoader filtered = new FilteringClassLoader(
                getClass().getClassLoader(), List.of("io.github.kongweiguang.ja.protocol."));
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        AppContext ctx = new AppContext(filtered, props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.start();
        try {
            assertThat(ctx.getBean(AgentRuntime.class)).isNotNull();
            assertThat(ctx.getBean(AgentSseBridge.class)).isNotNull();
            ctx.beanForeach((name, wrap) -> assertThat(wrap.clz().getName())
                    .doesNotContain("ProtocolAdapterRegistry")
                    .doesNotContain("ProtocolSseBridge")
                    .doesNotContain("ProtocolMediaPolicy"));
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    private static ProtocolAdapter stubAdapter(String id) {
        return new ProtocolAdapter() {
            @Override
            public String protocolId() {
                return id;
            }

            @Override
            public String contentType(boolean streaming) {
                return streaming ? "text/event-stream; charset=utf-8" : "application/json";
            }

            @Override
            public WireEventTranslator streamTranslator(ProtocolStreamOptions options) {
                throw new UnsupportedOperationException("not needed in registry test");
            }

            @Override
            public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
                return "{}";
            }

            @Override
            public String encodeError(Throwable error) {
                return "{\"error\":\"stub\"}";
            }
        };
    }

    private static void withContext(
            Props props, Consumer<AppContext> customizer, Consumer<AppContext> assertion) {
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        customizer.accept(ctx);
        ctx.start();
        try {
            assertion.accept(ctx);
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    private static final class FilteringClassLoader extends ClassLoader {
        private final List<String> hiddenPrefixes;

        FilteringClassLoader(ClassLoader parent, List<String> hiddenPrefixes) {
            super(parent);
            this.hiddenPrefixes = hiddenPrefixes;
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            for (String prefix : hiddenPrefixes) {
                if (name.startsWith(prefix)) {
                    throw new ClassNotFoundException(name);
                }
            }
            return super.loadClass(name, resolve);
        }
    }
}
