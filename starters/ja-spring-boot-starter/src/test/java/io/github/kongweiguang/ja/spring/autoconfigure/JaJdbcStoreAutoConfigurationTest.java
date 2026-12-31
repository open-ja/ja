/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.spring.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.store.jdbc.JdbcToolOutputStore;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Verifies optional JDBC store auto-configuration, {@link JdbcToolOutputStore} registration,
 * inline attachment defaults, tri-state {@code autoRecovery}, fail-fast missing
 * {@link DataSource} handling, and custom bean precedence ({@code OPS-03, OPS-05}).
 *
 * @author kongweiguang
 */
class JaJdbcStoreAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JaJdbcStoreAutoConfiguration.class,
                    JaAutoConfiguration.class));

    /** Fails fast when {@code ja.storage.mode=jdbc} is requested without a {@link DataSource} bean. */
    @Test
    void failsFastWhenDataSourceMissing() {
        contextRunner
                .withPropertyValues("ja.storage.mode=jdbc")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("javax.sql.DataSource");
                });
    }

    /** Installs schema when opted in, registers JdbcAgentStore + JdbcToolOutputStore without local blobs or in-memory fallback. */
    @Test
    void installsSchemaCreatesJdbcStoreAndDefaultsAutoRecoveryTrue(@TempDir Path tempDir) {
        contextRunner
                .withUserConfiguration(H2DataSourceConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=jdbc",
                        "ja.storage.jdbc.auto-install-schema=true",
                        "ja.storage.local.dir=" + tempDir.resolve("data"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AgentStore.class);
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(JdbcAgentStore.class);
                    assertThat(context).hasSingleBean(ToolOutputStore.class);
                    assertThat(context.getBean(ToolOutputStore.class))
                            .isInstanceOf(JdbcToolOutputStore.class);
                    assertThat(context).doesNotHaveBean(AttachmentBlobStore.class);
                    assertThat(tempDir.resolve("data").resolve("blobs")).doesNotExist();
                    JaProperties props = context.getBean(JaProperties.class);
                    assertThat(props.getAutoRecovery()).isNull();
                    assertThat(context.getBean(AgentRuntime.class).autoRecovery()).isTrue();
                });
    }

    /** Explicit {@code auto-recovery=false} overrides the JDBC default of {@code true}. */
    @Test
    void explicitAutoRecoveryFalseWinsOverJdbcDefault(@TempDir Path tempDir) {
        contextRunner
                .withUserConfiguration(H2DataSourceConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=jdbc",
                        "ja.storage.jdbc.auto-install-schema=true",
                        "ja.agent.auto-recovery=false",
                        "ja.storage.local.dir=" + tempDir.resolve("data"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(AgentRuntime.class).autoRecovery()).isFalse();
                });
    }

    /** Fails fast when {@code auto-install-schema=false} (default) points at an empty database. */
    @Test
    void verifiesSchemaAndFailsFastOnEmptyDatabaseByDefault(@TempDir Path tempDir) {
        contextRunner
                .withUserConfiguration(H2DataSourceConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=jdbc",
                        "ja.storage.local.dir=" + tempDir.resolve("data"))
                .run(context -> assertThat(context).hasFailed());
    }

    /** Host-defined AgentStore bean wins even when {@code ja.storage.mode=jdbc} without DataSource. */
    @Test
    void customAgentStoreWinsPrecedence() {
        contextRunner
                .withUserConfiguration(CustomAgentStoreConfiguration.class)
                .withPropertyValues("ja.storage.mode=jdbc")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AgentStore.class);
                    assertThat(context.getBean(AgentStore.class))
                            .isSameAs(context.getBean("customAgentStore"));
                    assertThat(context).doesNotHaveBean(ToolOutputStore.class);
                });
    }

    /** Host-defined ToolOutputStore overrides JdbcToolOutputStore and custom AttachmentBlobStore is accepted. */
    @Test
    void customToolOutputStoreAndBlobStoreTakePrecedence(@TempDir Path tempDir) {
        contextRunner
                .withUserConfiguration(
                        H2DataSourceConfiguration.class,
                        CustomJdbcCompanionBeansConfiguration.class)
                .withPropertyValues(
                        "ja.storage.mode=jdbc",
                        "ja.storage.jdbc.auto-install-schema=true",
                        "ja.storage.local.dir=" + tempDir.resolve("data"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(AgentStore.class)).isInstanceOf(JdbcAgentStore.class);
                    assertThat(context).hasSingleBean(ToolOutputStore.class);
                    assertThat(context.getBean(ToolOutputStore.class))
                            .isSameAs(context.getBean("customToolOutputStore"));
                    assertThat(context).hasSingleBean(AttachmentBlobStore.class);
                    assertThat(context.getBean(AttachmentBlobStore.class))
                            .isSameAs(context.getBean("customBlobStore"));
                    assertThat(tempDir.resolve("data").resolve("blobs")).doesNotExist();
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class H2DataSourceConfiguration {
        @Bean
        DataSource dataSource() {
            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL("jdbc:h2:mem:ja_spring_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            ds.setUser("sa");
            ds.setPassword("");
            return ds;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomAgentStoreConfiguration {
        @Bean
        AgentStore customAgentStore() {
            return new InMemoryAgentStore();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomJdbcCompanionBeansConfiguration {
        @Bean
        ToolOutputStore customToolOutputStore() {
            return new InMemoryToolOutputStore(8, 1024L);
        }

        @Bean
        AttachmentBlobStore customBlobStore() {
            return new StubPersistentBlobStore();
        }
    }

    private static final class StubPersistentBlobStore implements AttachmentBlobStore {
        private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();

        @Override
        public String put(SessionKey sessionKey, AttachmentRef ref, byte[] content) {
            String key = sessionKey.sessionId() + "/" + ref.attachmentId();
            blobs.put(key, content.clone());
            return key;
        }

        @Override
        public Optional<byte[]> get(SessionKey sessionKey, String storageKey) {
            byte[] found = blobs.get(storageKey);
            return found == null ? Optional.empty() : Optional.of(found.clone());
        }

        @Override
        public Optional<String> resolveStorageKey(SessionKey sessionKey, String objectId) {
            if (objectId == null || objectId.isBlank()) {
                return Optional.empty();
            }
            return Optional.of(sessionKey.sessionId() + "/" + objectId);
        }

        @Override
        public void delete(SessionKey sessionKey, String storageKey) {
            blobs.remove(storageKey);
        }

        @Override
        public void deleteByPrefix(SessionKey sessionKey, String objectIdPrefix) {
            blobs.keySet().removeIf(key -> key.startsWith(sessionKey.sessionId() + "/" + objectIdPrefix));
        }

        @Override
        public void deleteSession(SessionKey sessionKey) {
            blobs.keySet().removeIf(key -> key.startsWith(sessionKey.sessionId() + "/"));
        }
    }
}
