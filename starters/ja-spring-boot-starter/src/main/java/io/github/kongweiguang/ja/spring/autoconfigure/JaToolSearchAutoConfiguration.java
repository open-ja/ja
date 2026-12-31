/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.tool.search.Bm25ToolSearchStrategy;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchOptions;
import io.github.kongweiguang.ja.agent.tool.search.ToolSearchStrategy;
import io.github.kongweiguang.ja.starter.common.properties.JaToolSearchProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot auto-configuration binding {@code ja.agent.tool-search.*} into immutable
 * {@link ToolSearchOptions} and a default {@link ToolSearchStrategy} before {@link AgentRuntime}
 * assembly.
 *
 * <p>Deferred tool discovery remains disabled by default unless {@code ja.agent.tool-search.enabled}
 * is set to {@code true} or a host supplies its own {@link ToolSearchOptions} bean.
 *
 * @author kongweiguang
 */
@AutoConfiguration(before = JaAutoConfiguration.class)
@ConditionalOnClass({AgentRuntime.class, ToolSearchOptions.class})
@EnableConfigurationProperties
@ConditionalOnProperty(
        prefix = "ja.agent",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true)
public class JaToolSearchAutoConfiguration {
    /** Registers and binds {@code ja.agent.tool-search.*} directly onto the shared properties type. */
    @Bean
    @ConditionalOnMissingBean(JaToolSearchProperties.class)
    @ConfigurationProperties(prefix = "ja.agent.tool-search")
    public JaToolSearchProperties jaToolSearchProperties() {
        return new JaToolSearchProperties();
    }
    /** Registers the pure-Java BM25 ranking strategy unless the host provides a custom one. */
    @Bean
    @ConditionalOnMissingBean(ToolSearchStrategy.class)
    public ToolSearchStrategy jaToolSearchStrategy() {
        return Bm25ToolSearchStrategy.defaults();
    }

    /**
     * Builds immutable {@link ToolSearchOptions} from bound properties and the active
     * {@link ToolSearchStrategy} bean for wiring into {@link AgentRuntime.Builder#toolSearch}.
     */
    @Bean
    @ConditionalOnMissingBean(ToolSearchOptions.class)
    public ToolSearchOptions jaToolSearchOptions(
            JaToolSearchProperties properties,
            ObjectProvider<ToolSearchStrategy> strategyProvider) {
        return properties.toToolSearchOptions(
                strategyProvider.getIfAvailable(Bm25ToolSearchStrategy::defaults));
    }
}
