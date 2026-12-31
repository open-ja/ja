/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.InMemoryAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.ai.json.JacksonJsonCodec;
import io.github.kongweiguang.ja.starter.common.properties.JaStorageProperties;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentSchema;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import java.time.Clock;
import javax.sql.DataSource;
import org.noear.solon.core.AppContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Optional Solon auto-configuration creating {@link JdbcAgentStore} when
 * {@code ja.storage.mode=jdbc} or {@code ja.storage.mode=auto} with both {@code ja-store-jdbc}
 * and a {@link DataSource} bean.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-store-jdbc} never trigger
 * missing-class linkage errors. Missing {@link DataSource} beans and uninitialized schemas (when
 * {@code ja.storage.jdbc.auto-install-schema=false}) fail fast immediately.
 *
 * @author kongweiguang
 */
public final class JaJdbcStoreAutoConfiguration {
    private static final Logger LOGGER = LoggerFactory.getLogger(JaJdbcStoreAutoConfiguration.class);

    private JaJdbcStoreAutoConfiguration() {
    }

    /**
     * Resolves the container {@link DataSource}, installs or verifies the Ja schema according
     * to {@code ja.storage.jdbc.auto-install-schema}, and returns a new {@link JdbcAgentStore}.
     */
    public static AgentStore create(
            AppContext context, JaStorageProperties storageProperties, Clock clock) {
        AttachmentBlobStore blobStore = context.getBean(AttachmentBlobStore.class);
        return create(context, storageProperties, clock, blobStore);
    }

    /**
     * Resolves the container {@link DataSource}, installs or verifies the Ja schema according to
     * {@code ja.storage.jdbc.auto-install-schema}, and returns a new {@link JdbcAgentStore} wired
     * with a non-null {@code blobStore} (falling back to ephemeral
     * {@link InMemoryAttachmentBlobStore} with a warning if none was resolved).
     */
    public static AgentStore create(
            AppContext context,
            JaStorageProperties storageProperties,
            Clock clock,
            AttachmentBlobStore blobStore) {
        DataSource dataSource = context.getBean(DataSource.class);
        if (dataSource == null) {
            throw new IllegalStateException(
                    "ja.storage.mode=jdbc requires a javax.sql.DataSource bean");
        }
        if (storageProperties.getJdbc().isAutoInstallSchema()) {
            JdbcAgentSchema.install(dataSource);
        } else {
            JdbcAgentSchema.verify(dataSource);
        }
        AttachmentBlobStore resolvedBlobStore = blobStore;
        if (resolvedBlobStore == null) {
            LOGGER.warn("Ja is using ephemeral InMemoryAttachmentBlobStore; attachment binaries will "
                    + "NOT survive restart. Add ja-store-local or enable ja-blob-s3 for persistence.");
            resolvedBlobStore = new InMemoryAttachmentBlobStore();
        }
        return new JdbcAgentStore(dataSource, new JacksonJsonCodec(), clock, resolvedBlobStore);
    }
}
