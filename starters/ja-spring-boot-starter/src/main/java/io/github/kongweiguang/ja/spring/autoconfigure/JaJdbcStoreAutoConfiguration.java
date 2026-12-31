/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.store.jdbc.JdbcToolOutputStore;
import java.time.Clock;
import java.util.Locale;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.context.annotation.Import;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.core.type.MethodMetadata;

/**
 * Optional Spring Boot auto-configuration wiring {@link JdbcAgentStore} and
 * {@link JdbcToolOutputStore} when {@code ja.storage.mode=jdbc} or {@code ja.storage.mode=auto}
 * with both {@code ja-store-jdbc} and a {@link DataSource} bean.
 *
 * <p>Isolated behind {@link ConditionalOnClass} so applications omitting {@code ja-store-jdbc}
 * carry zero JDBC linkage overhead. Explicit JDBC requests with missing {@link DataSource} beans
 * or uninitialized schemas (when {@code ja.storage.jdbc.auto-install-schema=false}) fail fast with
 * actionable diagnostics. Attachments default to inline JDBC storage ({@code payload_bytes})
 * unless a custom persistent {@link AttachmentBlobStore} bean is supplied.
 *
 * @author kongweiguang
 */
@AutoConfiguration(
        before = {JaLocalStoreAutoConfiguration.class, JaAutoConfiguration.class},
        afterName = "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration")
@ConditionalOnClass(name = {
    "javax.sql.DataSource",
    "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore",
    "io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema",
    "io.github.kongweiguang.ja.store.jdbc.JdbcToolOutputStore"
})
@Import({JaPropertiesBindings.Agent.class, JaPropertiesBindings.Storage.class})
@Conditional(JaJdbcStoreAutoConfiguration.JdbcStoreEnabledCondition.class)
public class JaJdbcStoreAutoConfiguration {

    /**
     * Installs or verifies the Ja schema and creates the durable {@link JdbcAgentStore} unless
     * the host already declared a custom {@link AgentStore} bean.
     *
     * <p>Uses inline {@code ja_session_attachment.payload_bytes} storage by default for ACID
     * durability without creating local blob directories; honors a custom non-in-memory
     * {@link AttachmentBlobStore} bean when explicitly supplied.
     */
    @Bean
    @ConditionalOnMissingBean(AgentStore.class)
    public AgentStore jdbcAgentStore(
            ObjectProvider<DataSource> dataSourceProvider,
            JaStorageProperties storageProperties,
            ObjectProvider<Clock> clockProvider,
            ObjectProvider<AttachmentBlobStore> blobStoreProvider) {
        DataSource dataSource = dataSourceProvider.getIfAvailable();
        if (dataSource == null) {
            throw new IllegalStateException(
                    "ja.storage.mode=jdbc requires a javax.sql.DataSource bean");
        }
        if (storageProperties.getJdbc().isAutoInstallSchema()) {
            JdbcAgentSchema.install(dataSource);
        } else {
            JdbcAgentSchema.verify(dataSource);
        }
        Clock customClock = clockProvider.getIfAvailable();
        AttachmentBlobStore customBlobStore = blobStoreProvider.getIfAvailable();
        if (customBlobStore != null && !(customBlobStore instanceof InMemoryAttachmentBlobStore)) {
            return customClock != null
                    ? new JdbcAgentStore(dataSource, new JacksonJsonCodec(), customClock, customBlobStore)
                    : new JdbcAgentStore(dataSource, customBlobStore);
        }
        return customClock != null
                ? new JdbcAgentStore(dataSource, new JacksonJsonCodec(), customClock)
                : new JdbcAgentStore(dataSource);
    }

    /**
     * Registers {@link JdbcToolOutputStore} backed by the same {@link DataSource} when
     * {@code ja.agent.tool-output.offload.enabled=true} and no custom {@link ToolOutputStore} bean
     * is supplied.
     *
     * <p>Resolves {@code agentStoreProvider} first so {@link JdbcAgentSchema#install} or
     * {@link JdbcAgentSchema#verify} finishes before any caller queries {@code ja_tool_output};
     * {@code jdbcAgentStore} does not depend on {@link ToolOutputStore}, so no cycle exists.
     */
    @Bean
    @ConditionalOnMissingBean(ToolOutputStore.class)
    @ConditionalOnProperty(
            prefix = "ja.agent.tool-output.offload",
            name = "enabled",
            havingValue = "true")
    @Conditional(JdbcToolOutputCondition.class)
    public ToolOutputStore jdbcToolOutputStore(
            ObjectProvider<DataSource> dataSourceProvider,
            ObjectProvider<AgentStore> agentStoreProvider,
            ObjectProvider<Clock> clockProvider) {
        agentStoreProvider.getIfAvailable();
        DataSource dataSource = dataSourceProvider.getIfAvailable();
        if (dataSource == null) {
            throw new IllegalStateException(
                    "ja.storage.mode=jdbc requires a javax.sql.DataSource bean");
        }
        Clock effectiveClock = clockProvider.getIfAvailable(Clock::systemUTC);
        return new JdbcToolOutputStore(dataSource, effectiveClock);
    }

    /**
     * Verifies that the {@code jdbcAgentStore} bean definition belongs to this auto-configuration
     * so a host bean colliding on the same name never tricks companion bean registration.
     */
    static boolean isAutoConfiguredJdbcAgentStore(ConfigurableListableBeanFactory beanFactory) {
        if (beanFactory == null || !beanFactory.containsBeanDefinition("jdbcAgentStore")) {
            return false;
        }
        BeanDefinition definition = beanFactory.getBeanDefinition("jdbcAgentStore");
        String declaringClass = JaJdbcStoreAutoConfiguration.class.getName();
        if (declaringClass.equals(definition.getFactoryBeanName())) {
            return true;
        }
        return definition.getSource() instanceof MethodMetadata method
                && declaringClass.equals(method.getDeclaringClassName());
    }

    /**
     * Avoids registering {@link JdbcToolOutputStore} unless a {@link DataSource} bean is present
     * and the sole {@link AgentStore} bean is the auto-configured {@code jdbcAgentStore}.
     *
     * @author kongweiguang
     */
    static final class JdbcToolOutputCondition implements ConfigurationCondition {
        @Override
        public ConfigurationPhase getConfigurationPhase() {
            return ConfigurationPhase.REGISTER_BEAN;
        }

        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            ConfigurableListableBeanFactory beanFactory = context.getBeanFactory();
            if (beanFactory == null) {
                return false;
            }
            boolean hasDataSource = beanFactory
                    .getBeanNamesForType(DataSource.class, true, false).length > 0;
            if (!hasDataSource) {
                return false;
            }
            String[] storeBeans = beanFactory
                    .getBeanNamesForType(AgentStore.class, true, false);
            return storeBeans.length == 1
                    && "jdbcAgentStore".equals(storeBeans[0])
                    && isAutoConfiguredJdbcAgentStore(beanFactory);
        }
    }

    /**
     * Activates when {@code ja.agent.enabled=true} and either JDBC is explicitly requested or
     * {@code ja.storage.mode=auto} detects a {@link DataSource} bean in the context.
     *
     * @author kongweiguang
     */
    static final class JdbcStoreEnabledCondition implements ConfigurationCondition {
        @Override
        public ConfigurationPhase getConfigurationPhase() {
            return ConfigurationPhase.REGISTER_BEAN;
        }

        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            if (!Boolean.parseBoolean(context.getEnvironment().getProperty("ja.agent.enabled", "true"))) {
                return false;
            }
            String mode = normalize(context.getEnvironment().getProperty("ja.storage.mode"));
            if ("jdbc".equals(mode)) {
                return true;
            }
            if (mode == null || "auto".equals(mode)) {
                return hasDataSourceBean(context);
            }
            return false;
        }

        private static boolean hasDataSourceBean(ConditionContext context) {
            ConfigurableListableBeanFactory beanFactory = context.getBeanFactory();
            if (beanFactory == null) {
                return false;
            }
            return beanFactory.getBeanNamesForType(DataSource.class, true, false).length > 0;
        }

        private static String normalize(String value) {
            if (value == null || value.isBlank()) {
                return null;
            }
            return value.trim().toLowerCase(Locale.ROOT);
        }
    }
}
