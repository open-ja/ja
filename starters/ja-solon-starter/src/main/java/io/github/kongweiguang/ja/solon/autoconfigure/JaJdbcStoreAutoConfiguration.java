/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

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
import javax.sql.DataSource;
import org.noear.solon.core.AppContext;

/**
 * Optional Solon auto-configuration creating {@link JdbcAgentStore} and
 * {@link JdbcToolOutputStore} when {@code ja.storage.mode=jdbc} or {@code ja.storage.mode=auto}
 * with both {@code ja-store-jdbc} and a {@link DataSource} bean.
 *
 * <p>Isolated in its own class so applications omitting {@code ja-store-jdbc} never trigger
 * missing-class linkage errors. Missing {@link DataSource} beans and uninitialized schemas (when
 * {@code ja.storage.jdbc.auto-install-schema=false}) fail fast immediately. Attachments default to
 * inline JDBC storage ({@code payload_bytes}) unless a custom persistent
 * {@link AttachmentBlobStore} bean is supplied.
 *
 * @author kongweiguang
 */
public final class JaJdbcStoreAutoConfiguration {

    private JaJdbcStoreAutoConfiguration() {
    }

    /**
     * Resolves the container {@link DataSource}, installs or verifies the Ja schema according to
     * {@code ja.storage.jdbc.auto-install-schema}, and returns a new {@link JdbcAgentStore}
     * without registering {@link JdbcToolOutputStore} by default.
     */
    public static AgentStore create(
            AppContext context, JaStorageProperties storageProperties, Clock clock) {
        AttachmentBlobStore blobStore = context.getBean(AttachmentBlobStore.class);
        return create(context, storageProperties, clock, blobStore, false);
    }

    /**
     * Resolves the container {@link DataSource}, installs or verifies the Ja schema according to
     * {@code ja.storage.jdbc.auto-install-schema}, and returns a new {@link JdbcAgentStore}
     * without registering {@link JdbcToolOutputStore} by default.
     *
     * <p>Uses inline {@code ja_session_attachment.payload_bytes} storage when {@code blobStore} is
     * {@code null} or ephemeral {@link InMemoryAttachmentBlobStore}, keeping attachment persistence
     * ACID without creating local blob directories.
     */
    public static AgentStore create(
            AppContext context,
            JaStorageProperties storageProperties,
            Clock clock,
            AttachmentBlobStore blobStore) {
        return create(context, storageProperties, clock, blobStore, false);
    }

    /**
     * Resolves the container {@link DataSource}, installs or verifies the Ja schema according to
     * {@code ja.storage.jdbc.auto-install-schema}, registers {@link JdbcToolOutputStore} only when
     * {@code registerToolOutputStore} is {@code true} and no {@link ToolOutputStore} bean exists,
     * and returns a new {@link JdbcAgentStore}.
     */
    public static AgentStore create(
            AppContext context,
            JaStorageProperties storageProperties,
            Clock clock,
            AttachmentBlobStore blobStore,
            boolean registerToolOutputStore) {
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
        if (registerToolOutputStore && context.getBean(ToolOutputStore.class) == null) {
            context.wrapAndPut(
                    ToolOutputStore.class,
                    new JdbcToolOutputStore(dataSource, clock != null ? clock : Clock.systemUTC()));
        }
        if (blobStore != null && !(blobStore instanceof InMemoryAttachmentBlobStore)) {
            return clock != null
                    ? new JdbcAgentStore(dataSource, new JacksonJsonCodec(), clock, blobStore)
                    : new JdbcAgentStore(dataSource, blobStore);
        }
        return clock != null
                ? new JdbcAgentStore(dataSource, new JacksonJsonCodec(), clock)
                : new JdbcAgentStore(dataSource);
    }
}
