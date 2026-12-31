/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.spring.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.local.JsonlAgentStore;
import io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore;
import io.github.kongweiguang.ja.store.local.LocalStorageBundle;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Locale;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.util.ClassUtils;

/**
 * Optional Spring Boot auto-configuration opening a single-node {@link LocalStorageBundle}
 * ({@code sessions/}, {@code blobs/}, {@code tool-outputs/}) when {@code ja.storage.mode=local}
 * or {@code ja.storage.mode=auto} with {@code ja-store-local} on the classpath and no JDBC store
 * activated.
 *
 * <p>Child store beans intentionally clear {@code destroyMethod} so Spring closes only the owning
 * {@link LocalStorageBundle} once during shutdown.
 *
 * @author kongweiguang
 */
@AutoConfiguration(
        after = JaJdbcStoreAutoConfiguration.class,
        before = JaAutoConfiguration.class)
@ConditionalOnClass(name = "io.github.kongweiguang.ja.store.local.LocalStorageBundle")
@EnableConfigurationProperties(JaStorageProperties.class)
@Conditional(JaLocalStoreAutoConfiguration.LocalStoreEnabledCondition.class)
public class JaLocalStoreAutoConfiguration {
    private static final String JDBC_STORE_CLASS =
            "io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore";
    private static final String DATA_SOURCE_CLASS = "javax.sql.DataSource";

    /** Opens the unified local storage bundle under {@code ja.storage.local.dir} (default {@code ./ja-data}). */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(LocalStorageBundle.class)
    public LocalStorageBundle localStorageBundle(
            JaStorageProperties storageProperties,
            ObjectProvider<Clock> clockProvider) {
        String configuredDir = resolveLocalDir(storageProperties);
        JsonlAgentStore.DurabilityMode durabilityMode = resolveDurabilityMode(storageProperties);
        Clock effectiveClock = clockProvider.getIfAvailable(Clock::systemUTC);
        return LocalStorageBundle.open(Path.of(configuredDir), effectiveClock, durabilityMode);
    }

    /** Exposes the bundle's durable JSONL {@link AgentStore}; closed via {@link LocalStorageBundle}. */
    @Bean(destroyMethod = "")
    @ConditionalOnMissingBean(AgentStore.class)
    public AgentStore localAgentStore(LocalStorageBundle bundle) {
        return bundle.agentStore();
    }

    /** Exposes the bundle's filesystem {@link AttachmentBlobStore}; closed via {@link LocalStorageBundle}. */
    @Bean(destroyMethod = "")
    @ConditionalOnMissingBean(AttachmentBlobStore.class)
    public AttachmentBlobStore localAttachmentBlobStore(LocalStorageBundle bundle) {
        return bundle.attachmentBlobStore();
    }

    /** Exposes the bundle's filesystem {@link ToolOutputStore}; closed via {@link LocalStorageBundle}. */
    @Bean(destroyMethod = "")
    @ConditionalOnMissingBean(ToolOutputStore.class)
    public ToolOutputStore localToolOutputStore(LocalStorageBundle bundle) {
        return bundle.toolOutputStore();
    }

    /** Opens a standalone {@link LocalFileAttachmentBlobStore} rooted at {@code blobsDir}. */
    static AttachmentBlobStore openLocalBlobStore(Path blobsDir) {
        return new LocalFileAttachmentBlobStore(blobsDir);
    }

    /** Resolves local bundle root directory, defaulting to {@link JaStorageProperties#DEFAULT_LOCAL_DIR}. */
    static String resolveLocalDir(JaStorageProperties storageProperties) {
        String localDir = storageProperties.getLocal().getDir();
        return localDir == null || localDir.isBlank()
                ? JaStorageProperties.DEFAULT_LOCAL_DIR
                : localDir;
    }

    /**
     * Parses {@code ja.storage.local.durability-mode} case-insensitively, defaulting blank or null
     * values to {@link JsonlAgentStore.DurabilityMode#STRICT_FSYNC}.
     */
    static JsonlAgentStore.DurabilityMode resolveDurabilityMode(JaStorageProperties storageProperties) {
        String raw = storageProperties.getLocal().getDurabilityMode();
        if (raw == null || raw.isBlank()) {
            return JsonlAgentStore.DurabilityMode.STRICT_FSYNC;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "STRICT_FSYNC" -> JsonlAgentStore.DurabilityMode.STRICT_FSYNC;
            case "BUFFERED_FLUSH" -> JsonlAgentStore.DurabilityMode.BUFFERED_FLUSH;
            default -> throw new IllegalArgumentException(
                    "Invalid ja.storage.local.durability-mode '" + raw
                            + "'; expected STRICT_FSYNC or BUFFERED_FLUSH");
        };
    }

    /**
     * Activates only when {@code ja.agent.enabled=true}, no {@link AgentStore} bean already exists
     * (including user beans or {@code JdbcAgentStore}), and resolved mode selects {@code LOCAL}.
     *
     * @author kongweiguang
     */
    static final class LocalStoreEnabledCondition implements ConfigurationCondition {
        @Override
        public ConfigurationPhase getConfigurationPhase() {
            return ConfigurationPhase.REGISTER_BEAN;
        }

        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            if (!Boolean.parseBoolean(context.getEnvironment().getProperty("ja.agent.enabled", "true"))) {
                return false;
            }
            if (hasExistingAgentStoreBean(context)) {
                return false;
            }
            String mode = normalize(context.getEnvironment().getProperty("ja.storage.mode"));
            if (mode == null || "auto".equals(mode)) {
                return !willAutoJdbcActivate(context);
            }
            return "local".equals(mode);
        }

        private static boolean hasExistingAgentStoreBean(ConditionContext context) {
            ConfigurableListableBeanFactory beanFactory = context.getBeanFactory();
            if (beanFactory == null) {
                return false;
            }
            String[] existing = beanFactory
                    .getBeanNamesForType(AgentStore.class, true, false);
            return existing.length > 0;
        }

        private static boolean willAutoJdbcActivate(ConditionContext context) {
            ConfigurableListableBeanFactory beanFactory = context.getBeanFactory();
            ClassLoader loader = context.getClassLoader();
            if (!ClassUtils.isPresent(JDBC_STORE_CLASS, loader)
                    || !ClassUtils.isPresent(DATA_SOURCE_CLASS, loader)
                    || beanFactory == null) {
                return false;
            }
            try {
                Class<?> dsType = ClassUtils.forName(DATA_SOURCE_CLASS, loader);
                return beanFactory.getBeanNamesForType(dsType, true, false).length > 0;
            } catch (ClassNotFoundException | LinkageError ignored) {
                return false;
            }
        }

        private static String normalize(String value) {
            if (value == null || value.isBlank()) {
                return null;
            }
            return value.trim().toLowerCase(Locale.ROOT);
        }
    }
}
