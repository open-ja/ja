/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.starter.common.properties.JaContextProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Shared {@code @Bean @ConfigurationProperties} registrations binding framework-neutral
 * {@code ja-starter-common} property roots directly without Spring wrapper subclasses.
 *
 * <p>Each nested configuration carries an empty {@link EnableConfigurationProperties} so
 * {@code ConfigurationPropertiesBindingPostProcessor} is registered even in minimal slice tests,
 * while keeping each root deduplicated when multiple auto-configurations activate together and
 * ensuring full back-off when {@code ja.agent.enabled=false}.
 *
 * @author kongweiguang
 */
final class JaPropertiesBindings {
    private JaPropertiesBindings() {
    }

    /**
     * Registers and binds the {@code ja.agent.*} root properties bean.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties
    static class Agent {
        @Bean
        @ConditionalOnMissingBean(JaProperties.class)
        @ConfigurationProperties(prefix = "ja.agent")
        JaProperties jaProperties() {
            return new JaProperties();
        }
    }

    /**
     * Registers and binds the {@code ja.storage.*} root properties bean.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties
    static class Storage {
        @Bean
        @ConditionalOnMissingBean(JaStorageProperties.class)
        @ConfigurationProperties(prefix = "ja.storage")
        JaStorageProperties jaStorageProperties() {
            return new JaStorageProperties();
        }
    }

    /**
     * Registers and binds the {@code ja.agent.context.*} root properties bean.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties
    static class Context {
        @Bean
        @ConditionalOnMissingBean(JaContextProperties.class)
        @ConfigurationProperties(prefix = "ja.agent.context")
        JaContextProperties jaContextProperties() {
            return new JaContextProperties();
        }
    }
}
