/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.spring.properties.JaProperties;
import io.github.kongweiguang.ja.spring.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Locale;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * Optional Spring Boot auto-configuration wiring {@link JdbcAgentStore} when
 * {@code ja.storage.mode=jdbc}, legacy {@code ja.agent.store.type=jdbc}, or
 * {@code ja.storage.mode=auto} with both {@code ja-store-jdbc} and a {@link DataSource} bean.
 *
 * <p>Isolated behind {@link ConditionalOnClass} so applications omitting {@code ja-store-jdbc}
 * carry zero JDBC linkage overhead. Explicit JDBC requests with missing {@link DataSource} beans
 * or uninitialized schemas (when {@code auto-install-schema=false}) fail fast with actionable
 * diagnostics.
 *
 * @author kongweiguang
 */
@AutoConfiguration(
        before = {JaLocalStoreAutoConfiguration.class, JaAutoConfiguration.class},
        after = JaS3BlobAutoConfiguration.class,
        afterName = "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration")
@ConditionalOnClass(name = {
    "javax.sql.DataSource",
    "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore",
    "io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema"
})
@EnableConfigurationProperties({JaProperties.class, JaStorageProperties.class})
@Conditional(JaJdbcStoreAutoConfiguration.JdbcStoreEnabledCondition.class)
public class JaJdbcStoreAutoConfiguration {
    private static final Logger LOGGER = LoggerFactory.getLogger(JaJdbcStoreAutoConfiguration.class);

    /**
     * Installs or verifies the Ja schema and creates the durable {@link JdbcAgentStore} unless
     * the host already declared a custom {@link AgentStore} bean.
     */
    @Bean
    @ConditionalOnMissingBean(AgentStore.class)
    public AgentStore jdbcAgentStore(
            ObjectProvider<DataSource> dataSourceProvider,
            JaProperties properties,
            ObjectProvider<Clock> clockProvider,
            ObjectProvider<AttachmentBlobStore> blobStoreProvider) {
        DataSource dataSource = dataSourceProvider.getIfAvailable();
        if (dataSource == null) {
            throw new IllegalStateException(
                    "ja.storage.mode=jdbc / ja.agent.store.type=jdbc requires a javax.sql.DataSource bean");
        }
        if (properties.getStore().isAutoInstallSchema()) {
            JdbcAgentSchema.install(dataSource);
        } else {
            JdbcAgentSchema.verify(dataSource);
        }
        Clock effectiveClock = clockProvider.getIfAvailable(Clock::systemUTC);
        AttachmentBlobStore blobStore = blobStoreProvider.getIfAvailable();
        if (blobStore == null) {
            LOGGER.warn("Ja is using ephemeral InMemoryAttachmentBlobStore; attachment binaries will "
                    + "NOT survive restart. Add ja-store-local or enable ja-blob-s3 for persistence.");
            blobStore = new InMemoryAttachmentBlobStore();
        }
        return new JdbcAgentStore(dataSource, new JacksonJsonCodec(), effectiveClock, blobStore);
    }

    /**
     * Opens a standalone {@code LocalFileAttachmentBlobStore} under {@code {localDir}/blobs} when
     * JDBC mode activates without S3 or a custom blob store and {@code ja-store-local} is on the
     * classpath.
     *
     * @author kongweiguang
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore")
    @Conditional(JdbcLocalBlobCondition.class)
    static class JdbcLocalBlobConfiguration {
        /** Registers the standalone local blob store closed automatically on shutdown. */
        @Bean(destroyMethod = "close")
        @ConditionalOnMissingBean(AttachmentBlobStore.class)
        AttachmentBlobStore localAttachmentBlobStore(
                JaStorageProperties storageProperties, JaProperties jaProperties) {
            Path blobsDir = Path.of(
                    JaLocalStoreAutoConfiguration.resolveLocalDir(storageProperties, jaProperties))
                    .resolve("blobs");
            return JaLocalStoreAutoConfiguration.openLocalBlobStore(blobsDir);
        }
    }

    /**
     * Avoids creating local blob directories when JDBC startup will fail fast (no {@link DataSource})
     * or when a host already declared a custom {@link AgentStore} bean.
     *
     * @author kongweiguang
     */
    static final class JdbcLocalBlobCondition implements ConfigurationCondition {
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
            for (String beanName : storeBeans) {
                if (!"jdbcAgentStore".equals(beanName)) {
                    return false;
                }
            }
            return true;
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
            String legacyType = normalize(context.getEnvironment().getProperty("ja.agent.store.type"));
            if (legacyType != null) {
                return "jdbc".equals(legacyType);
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
