/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.tool.search.Bm25ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchMatch;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchStrategy;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.starter.common.properties.JaContextProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaToolSearchProperties;
import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies Solon auto-configuration for {@code ja.agent.tool-search.*} and
 * {@code ja.agent.context.contributor-timeout} with 1:1 Spring Boot parity.
 *
 * @author kongweiguang
 */
class JaToolSearchAndContextAutoConfigurationTest {

    /** Defaults keep tool search disabled and retain core contributor-timeout default. */
    @Test
    void defaultsDisableToolSearchAndKeepNullContributorTimeout() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");

        withContext(props, ctx -> {
        }, ctx -> {
            JaToolSearchProperties toolSearchProps = ctx.getBean(JaToolSearchProperties.class);
            assertThat(toolSearchProps).isNotNull();
            assertThat(toolSearchProps.isEnabled()).isFalse();
            assertThat(toolSearchProps.getDefaultLimit()).isEqualTo(8);
            assertThat(toolSearchProps.getMaxLimit()).isEqualTo(20);

            assertThat(ctx.getBean(ToolSearchStrategy.class))
                    .isInstanceOf(Bm25ToolSearchStrategy.class);

            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolSearchOptions().enabled()).isFalse();
            assertThat(runtime.toolSearchOptions().defaultLimit()).isEqualTo(8);
            assertThat(runtime.toolSearchOptions().maxLimit()).isEqualTo(20);

            JaContextProperties contextProps = ctx.getBean(JaContextProperties.class);
            assertThat(contextProps).isNotNull();
            assertThat(contextProps.getContributorTimeout()).isNull();
        });
    }

    /** Binds kebab-case tool-search and context properties directly into AgentRuntime. */
    @Test
    void bindsKebabCaseToolSearchAndContributorTimeoutIntoRuntime() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.tool-search.enabled", "true");
        props.setProperty("ja.agent.tool-search.default-limit", "5");
        props.setProperty("ja.agent.tool-search.max-limit", "12");
        props.setProperty("ja.agent.context.contributor-timeout", "2500ms");

        withContext(props, ctx -> {
        }, ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            ToolSearchOptions options = runtime.toolSearchOptions();
            assertThat(options.enabled()).isTrue();
            assertThat(options.defaultLimit()).isEqualTo(5);
            assertThat(options.maxLimit()).isEqualTo(12);
            assertThat(runtime.contributorTimeout()).isEqualTo(Duration.ofMillis(2_500L));
        });
    }

    /** Binds camelCase keys equivalently for Solon properties compatibility. */
    @Test
    void bindsCamelCaseKeysEquivalently() {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.toolSearch.enabled", "true");
        props.setProperty("ja.agent.toolSearch.defaultLimit", "6");
        props.setProperty("ja.agent.toolSearch.maxLimit", "15");
        props.setProperty("ja.agent.context.contributorTimeout", "3s");

        withContext(props, ctx -> {
        }, ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolSearchOptions().enabled()).isTrue();
            assertThat(runtime.toolSearchOptions().defaultLimit()).isEqualTo(6);
            assertThat(runtime.toolSearchOptions().maxLimit()).isEqualTo(15);
            assertThat(runtime.contributorTimeout()).isEqualTo(Duration.ofSeconds(3L));
        });
    }

    /** Host-defined ToolSearchStrategy and ToolSearchOptions beans take precedence over defaults. */
    @Test
    void customStrategyAndOptionsTakePrecedence() {
        ToolSearchStrategy customStrategy = (query, candidates) ->
                List.of(new ToolSearchMatch("custom_tool", 1.0, "custom"));
        Props props = new Props();
        props.setProperty("ja.storage.mode", "ephemeral");
        props.setProperty("ja.agent.tool-search.enabled", "true");

        withContext(props, ctx -> ctx.wrapAndPut(ToolSearchStrategy.class, customStrategy), ctx -> {
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolSearchOptions().enabled()).isTrue();
            assertThat(runtime.toolSearchOptions().strategy()).isSameAs(customStrategy);
        });

        ToolSearchOptions customOptions = ToolSearchOptions.builder()
                .enabled(true)
                .defaultLimit(3)
                .maxLimit(7)
                .strategy(customStrategy)
                .build();
        Props disabledProps = new Props();
        disabledProps.setProperty("ja.storage.mode", "ephemeral");

        withContext(
                disabledProps,
                ctx -> ctx.wrapAndPut(ToolSearchOptions.class, customOptions),
                ctx -> assertThat(ctx.getBean(AgentRuntime.class).toolSearchOptions())
                        .isSameAs(customOptions));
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
}
