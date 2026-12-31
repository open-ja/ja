/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.tool.search.Bm25ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchMatch;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchTool;
import io.github.kongweiguang.ja.starter.common.properties.JaContextProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaToolSearchProperties;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Verifies {@link JaToolSearchAutoConfiguration}, {@link JaToolSearchProperties}, and
 * {@link JaContextProperties} wiring into {@link AgentRuntime}.
 *
 * @author kongweiguang
 */
class JaToolSearchAndContextAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaToolSearchAutoConfiguration.class,
                    JaAutoConfiguration.class));

    /** Keeps deferred tool search disabled and contributor timeout unset by default. */
    @Test
    void exposesDisabledToolSearchAndDefaultContextProperties() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            JaToolSearchProperties toolSearchProps = context.getBean(JaToolSearchProperties.class);
            assertThat(toolSearchProps.isEnabled()).isFalse();
            assertThat(toolSearchProps.getDefaultLimit()).isEqualTo(8);
            assertThat(toolSearchProps.getMaxLimit()).isEqualTo(20);

            JaContextProperties contextProps = context.getBean(JaContextProperties.class);
            assertThat(contextProps.getContributorTimeout()).isNull();

            AgentRuntime runtime = context.getBean(AgentRuntime.class);
            assertThat(runtime.toolSearchOptions().enabled()).isFalse();
            assertThat(runtime.toolSearchOptions().defaultLimit()).isEqualTo(8);
            assertThat(runtime.toolSearchOptions().maxLimit()).isEqualTo(20);
            assertThat(runtime.toolSearchOptions().strategy())
                    .isInstanceOf(Bm25ToolSearchStrategy.class);
            assertThat(runtime.tools().find(ToolSearchTool.TOOL_NAME)).isEmpty();
            assertThat(runtime.settings().contributorTimeout()).isNull();
            assertThat(runtime.contributorTimeout()).isNull();
        });
    }

    /** Binds {@code ja.agent.tool-search.*} and {@code ja.agent.context.contributor-timeout} into runtime. */
    @Test
    void wiresEnabledToolSearchAndContributorTimeoutIntoAgentRuntime() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.tool-search.enabled=true",
                        "ja.agent.tool-search.default-limit=5",
                        "ja.agent.tool-search.max-limit=12",
                        "ja.agent.context.contributor-timeout=9s")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);

                    ToolSearchOptions options = runtime.toolSearchOptions();
                    assertThat(options.enabled()).isTrue();
                    assertThat(options.defaultLimit()).isEqualTo(5);
                    assertThat(options.maxLimit()).isEqualTo(12);
                    assertThat(runtime.tools().find(ToolSearchTool.TOOL_NAME)).isPresent();

                    assertThat(runtime.settings().contributorTimeout())
                            .isEqualTo(Duration.ofSeconds(9L));
                    assertThat(runtime.contributorTimeout())
                            .isEqualTo(Duration.ofSeconds(9L));
                });
    }

    /** Wires a host-provided {@link ToolSearchStrategy} bean into auto-configured {@link ToolSearchOptions}. */
    @Test
    void customToolSearchStrategyBeanTakesPrecedence() {
        contextRunner
                .withPropertyValues("ja.agent.tool-search.enabled=true")
                .withUserConfiguration(CustomStrategyConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    ToolSearchStrategy custom = context.getBean(ToolSearchStrategy.class);
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolSearchOptions().strategy()).isSameAs(custom);
                });
    }

    /** Lets a host-provided {@link ToolSearchOptions} bean and {@link AgentRuntimeCustomizer} override defaults. */
    @Test
    void customToolSearchOptionsAndRuntimeCustomizerTakePrecedence() {
        contextRunner
                .withPropertyValues(
                        "ja.agent.tool-search.enabled=false",
                        "ja.agent.context.contributor-timeout=3s")
                .withUserConfiguration(CustomOptionsAndCustomizerConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AgentRuntime runtime = context.getBean(AgentRuntime.class);
                    assertThat(runtime.toolSearchOptions().enabled()).isTrue();
                    assertThat(runtime.toolSearchOptions().defaultLimit()).isEqualTo(3);
                    assertThat(runtime.toolSearchOptions().maxLimit()).isEqualTo(6);
                    assertThat(runtime.contributorTimeout()).isEqualTo(Duration.ofSeconds(11L));
                });
    }

    /** Backs off cleanly when {@code ja.agent.enabled=false}. */
    @Test
    void backsOffWhenAgentIsDisabled() {
        contextRunner.withPropertyValues("ja.agent.enabled=false").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(ToolSearchStrategy.class);
            assertThat(context).doesNotHaveBean(ToolSearchOptions.class);
            assertThat(context).doesNotHaveBean(AgentRuntime.class);
        });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomStrategyConfiguration {
        @Bean
        ToolSearchStrategy customStrategy() {
            return (query, candidates) -> List.of(new ToolSearchMatch("custom_tool", 1.0, "matched"));
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomOptionsAndCustomizerConfiguration {
        @Bean
        ToolSearchOptions customOptions() {
            return ToolSearchOptions.builder()
                    .enabled(true)
                    .defaultLimit(3)
                    .maxLimit(6)
                    .build();
        }

        @Bean
        AgentRuntimeCustomizer contributorTimeoutCustomizer() {
            return builder -> builder.contributorTimeout(Duration.ofSeconds(11L));
        }
    }
}
