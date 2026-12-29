/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.actuator;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.spring.autoconfigure.JaAutoConfiguration;
import io.github.kongweiguang.ja.spring.autoconfigure.JaJdbcStoreAutoConfiguration;
import io.github.kongweiguang.ja.spring.autoconfigure.JaLocalStoreAutoConfiguration;
import io.github.kongweiguang.ja.spring.properties.JaProperties;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Optional Spring Boot Actuator auto-configuration exposing {@link JaHealthIndicator}.
 *
 * <p>Isolated behind {@link ConditionalOnClass} so non-Actuator applications carry zero Actuator
 * linkage overhead.
 *
 * @author kongweiguang
 */
@AutoConfiguration(after = {
    JaAutoConfiguration.class,
    JaJdbcStoreAutoConfiguration.class,
    JaLocalStoreAutoConfiguration.class
})
@ConditionalOnClass(name = "org.springframework.boot.actuate.health.HealthIndicator")
@ConditionalOnBean(AgentRuntime.class)
@ConditionalOnProperty(prefix = "ja.agent", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JaActuatorAutoConfiguration {
    private static final String JDBC_STORE_CLASS_NAME =
            "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore";
    private static final String JSONL_STORE_CLASS_NAME =
            "io.github.kongweiguang.ja.store.local.JsonlAgentStore";

    /**
     * Registers {@link JaHealthIndicator} reporting local runtime state and optional JDBC
     * store/schema status without making remote LLM calls.
     */
    @Bean
    @ConditionalOnMissingBean(JaHealthIndicator.class)
    public JaHealthIndicator jaHealthIndicator(
            AgentRuntime runtime,
            ObjectProvider<JaProperties> propertiesProvider,
            ObjectProvider<DataSource> dataSourceProvider) {
        JaProperties properties = propertiesProvider.getIfAvailable();
        String actualClassName = runtime.store().getClass().getName();
        boolean isJdbcStore = JDBC_STORE_CLASS_NAME.equals(actualClassName);
        String storeType;
        if (isJdbcStore) {
            storeType = JaProperties.StoreType.JDBC.name();
        } else if (properties != null && properties.getStore().getType() != null) {
            storeType = properties.getStore().getType().name();
        } else if (JSONL_STORE_CLASS_NAME.equals(actualClassName)) {
            storeType = JaProperties.StoreType.LOCAL.name();
        } else if (actualClassName.endsWith(".InMemoryAgentStore")) {
            storeType = JaProperties.StoreType.MEMORY.name();
        } else {
            storeType = runtime.store().getClass().getSimpleName();
        }
        DataSource dataSource = isJdbcStore ? dataSourceProvider.getIfAvailable() : null;
        return new JaHealthIndicator(runtime, storeType, runtime.autoRecovery(), dataSource);
    }
}
