/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.delivery.WireEventTranslator;
import io.github.kongweiguang.ja.agent.run.AgentResult;
import io.github.kongweiguang.ja.agent.run.RunRequest;
import io.github.kongweiguang.ja.ai.error.JaErrorCode;
import io.github.kongweiguang.ja.ai.error.JaException;
import io.github.kongweiguang.ja.ai.model.TextContent;
import io.github.kongweiguang.ja.protocol.ProtocolAdapter;
import io.github.kongweiguang.ja.protocol.ProtocolAdapterRegistry;
import io.github.kongweiguang.ja.protocol.ProtocolMediaPolicy;
import io.github.kongweiguang.ja.protocol.ProtocolResponseOptions;
import io.github.kongweiguang.ja.protocol.ProtocolStreamOptions;
import io.github.kongweiguang.ja.protocol.openai.OpenAiChatProtocolAdapter;
import io.github.kongweiguang.ja.starter.common.properties.JaProtocolProperties;
import io.github.kongweiguang.ja.spring.web.AgentSseBridge;
import io.github.kongweiguang.ja.spring.web.JaWebAutoConfiguration;
import io.github.kongweiguang.ja.spring.web.ProtocolSseBridge;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Controller;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Verifies {@link JaProtocolAutoConfiguration} defaults, property overrides, custom adapter
 * registration, optional classpath back-off, and non-web isolation.
 *
 * @author kongweiguang
 */
class JaProtocolAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaAutoConfiguration.class,
                    JaWebAutoConfiguration.class,
                    JaProtocolAutoConfiguration.class));

    /** Registers default protocol policy, options, five built-in adapters, and bridge without HTTP controllers. */
    @Test
    void registersDefaultProtocolBeansWithoutForcingControllers() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(JaProtocolProperties.class);
            assertThat(context).hasSingleBean(ProtocolMediaPolicy.class);
            assertThat(context).hasSingleBean(ProtocolStreamOptions.class);
            assertThat(context).hasSingleBean(ProtocolResponseOptions.class);
            assertThat(context).hasSingleBean(ProtocolAdapterRegistry.class);
            assertThat(context).hasSingleBean(ProtocolSseBridge.class);

            ProtocolMediaPolicy mediaPolicy = context.getBean(ProtocolMediaPolicy.class);
            assertThat(mediaPolicy.allowRemoteMediaUrls()).isFalse();
            assertThat(mediaPolicy.maxInlineBytes()).isEqualTo(20_971_520L);

            ProtocolStreamOptions streamOptions = context.getBean(ProtocolStreamOptions.class);
            assertThat(streamOptions.includeReasoning()).isTrue();
            assertThat(streamOptions.includeUsage()).isTrue();
            assertThat(streamOptions.emitToolResultsAsText()).isFalse();

            ProtocolResponseOptions responseOptions = context.getBean(ProtocolResponseOptions.class);
            assertThat(responseOptions.includeReasoning()).isTrue();
            assertThat(responseOptions.includeUsage()).isTrue();

            ProtocolAdapterRegistry registry = context.getBean(ProtocolAdapterRegistry.class);
            assertThat(registry.protocolIds()).containsExactlyInAnyOrder(
                    "openai-chat",
                    "anthropic-messages",
                    "google-gemini",
                    "ag-ui",
                    "vercel-ai-sdk");

            // Never registers forced HTTP controllers; host controls routing.
            assertThat(context.getBeansWithAnnotation(Controller.class)).isEmpty();
        });
    }

    /** Binds {@code ja.agent.protocol.*} overrides onto policy, stream, response, and bridge beans. */
    @Test
    void bindsProtocolPropertiesOntoAutoConfiguredBeans() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.protocol.include-reasoning=false",
                        "ja.agent.protocol.include-usage=false",
                        "ja.agent.protocol.emit-tool-results-as-text=true",
                        "ja.agent.protocol.allow-remote-media-urls=true",
                        "ja.agent.protocol.max-inline-bytes=1048576")
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    ProtocolMediaPolicy mediaPolicy = context.getBean(ProtocolMediaPolicy.class);
                    assertThat(mediaPolicy.allowRemoteMediaUrls()).isTrue();
                    assertThat(mediaPolicy.maxInlineBytes()).isEqualTo(1_048_576L);

                    ProtocolStreamOptions streamOptions = context.getBean(ProtocolStreamOptions.class);
                    assertThat(streamOptions.includeReasoning()).isFalse();
                    assertThat(streamOptions.includeUsage()).isFalse();
                    assertThat(streamOptions.emitToolResultsAsText()).isTrue();

                    ProtocolResponseOptions responseOptions = context.getBean(ProtocolResponseOptions.class);
                    assertThat(responseOptions.includeReasoning()).isFalse();
                    assertThat(responseOptions.includeUsage()).isFalse();

                    ProtocolSseBridge bridge = context.getBean(ProtocolSseBridge.class);
                    assertThat(bridge.defaultStreamOptions()).isEqualTo(streamOptions);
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

        // Default fail-closed configuration rejects remote URLs on built-in adapters.
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            ProtocolAdapterRegistry registry = context.getBean(ProtocolAdapterRegistry.class);
            OpenAiChatProtocolAdapter openAi =
                    (OpenAiChatProtocolAdapter) registry.require("openai-chat");
            assertThatThrownBy(() -> openAi.requestConverter().toRunRequest(remoteImageJson))
                    .isInstanceOf(JaException.class)
                    .hasMessageContaining("Remote media URLs are disabled");
        });

        // Custom allow-remote-media-urls and max-inline-bytes take effect on registered adapters.
        contextRunner
                .withPropertyValues(
                        "ja.agent.protocol.allow-remote-media-urls=true",
                        "ja.agent.protocol.max-inline-bytes=4")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    ProtocolAdapterRegistry registry = context.getBean(ProtocolAdapterRegistry.class);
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

    /** Backs off completely when either {@code ja.agent.protocol.enabled} or {@code ja.agent.enabled} is false. */
    @Test
    void backsOffWhenProtocolOrAgentIsDisabled() {
        contextRunner.withPropertyValues("ja.agent.protocol.enabled=false").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(ProtocolMediaPolicy.class);
            assertThat(context).doesNotHaveBean(ProtocolStreamOptions.class);
            assertThat(context).doesNotHaveBean(ProtocolResponseOptions.class);
            assertThat(context).doesNotHaveBean(ProtocolAdapterRegistry.class);
            assertThat(context).doesNotHaveBean(ProtocolSseBridge.class);
        });

        contextRunner.withPropertyValues("ja.agent.enabled=false").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(ProtocolAdapterRegistry.class);
            assertThat(context).doesNotHaveBean(ProtocolSseBridge.class);
        });
    }

    /** Appends host-provided {@link ProtocolAdapter} beans onto the default registry cleanly. */
    @Test
    void registersCustomProtocolAdapterBeanIntoRegistry() {
        contextRunner.withUserConfiguration(CustomAdapterConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            ProtocolAdapterRegistry registry = context.getBean(ProtocolAdapterRegistry.class);
            assertThat(registry.find("custom-wire")).isPresent();
            assertThat(registry.find("openai-chat")).isPresent();
        });
    }

    /** Allows hosts to replace {@link ProtocolAdapterRegistry} or {@link ProtocolSseBridge} directly. */
    @Test
    void customRegistryAndBridgeTakePrecedence() {
        contextRunner.withUserConfiguration(CustomBridgeAndRegistryConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(ProtocolAdapterRegistry.class);
            assertThat(context).hasSingleBean(ProtocolSseBridge.class);
            assertThat(context.getBean(ProtocolAdapterRegistry.class).protocolIds())
                    .containsExactly("custom-wire");
        });
    }

    /** Backs off cleanly when {@code ja-protocol} is absent from the classpath. */
    @Test
    void backsOffWhenProtocolAdapterClassIsAbsent() {
        contextRunner
                .withClassLoader(new FilteredClassLoader("io.github.kongweiguang.ja.protocol."))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.containsBean("protocolAdapterRegistry")).isFalse();
                    assertThat(context.containsBean("protocolSseBridge")).isFalse();
                });
    }

    /** Keeps protocol registry/policies active in non-web apps while skipping {@link ProtocolSseBridge}. */
    @Test
    void registersCoreProtocolBeansWithoutSseBridgeWhenMvcIsAbsent() {
        contextRunner
                .withClassLoader(new FilteredClassLoader(SseEmitter.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ProtocolMediaPolicy.class);
                    assertThat(context).hasSingleBean(ProtocolStreamOptions.class);
                    assertThat(context).hasSingleBean(ProtocolResponseOptions.class);
                    assertThat(context).hasSingleBean(ProtocolAdapterRegistry.class);
                    assertThat(context.containsBean("protocolSseBridge")).isFalse();
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomAdapterConfiguration {
        @Bean
        ProtocolAdapter customWireAdapter() {
            return stubAdapter("custom-wire");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomBridgeAndRegistryConfiguration {
        @Bean
        ProtocolAdapterRegistry customRegistry() {
            return ProtocolAdapterRegistry.builder()
                    .register(stubAdapter("custom-wire"))
                    .build();
        }

        @Bean
        ProtocolSseBridge customProtocolBridge(
                AgentSseBridge sseBridge, ProtocolAdapterRegistry registry) {
            return new ProtocolSseBridge(sseBridge, registry);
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
                throw new UnsupportedOperationException();
            }

            @Override
            public String encodeResponse(AgentResult<?> result, ProtocolResponseOptions options) {
                return "{}";
            }

            @Override
            public String encodeError(Throwable error) {
                return "{\"error\":\"failed\"}";
            }
        };
    }
}
