/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentRef;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import io.github.kongweiguang.ja.agent.tool.InMemoryToolOutputStore;
import io.github.kongweiguang.ja.agent.tool.OffloadingToolOutputProjector;
import io.github.kongweiguang.ja.agent.tool.ReadToolOutputTool;
import io.github.kongweiguang.ja.agent.tool.ToolOutputStore;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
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
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies optional JDBC store auto-configuration, {@link JdbcToolOutputStore} registration,
 * inline attachment defaults, tri-state {@code autoRecovery}, fail-fast missing
 * {@link DataSource} handling, and custom bean precedence in Solon ({@code OPS-03, OPS-05}).
 *
 * @author kongweiguang
 */
class JaJdbcStoreAutoConfigurationTest {
    /** Fails fast when {@code ja.storage.mode=jdbc} is requested without a {@link DataSource} bean. */
    @Test
    void failsFastWhenDataSourceMissing(@TempDir Path tempDir) {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.local.dir", tempDir.resolve("data").toString());
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        try {
            assertThatThrownBy(ctx::start)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("javax.sql.DataSource");
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Installs schema when opted in and leaves ToolOutputStore unregistered while offload is disabled. */
    @Test
    void installsSchemaCreatesJdbcStoreAndDefaultsAutoRecoveryTrue(@TempDir Path tempDir) {
        Path localDir = tempDir.resolve("data");
        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.jdbc.auto-install-schema", "true");
        props.setProperty("ja.storage.local.dir", localDir.toString());
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(DataSource.class, newH2DataSource());
        ctx.start();
        try {
            assertThat(ctx.getBean(AgentStore.class)).isInstanceOf(JdbcAgentStore.class);
            assertThat(ctx.getBean(ToolOutputStore.class)).isNull();
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolOutputStore()).isNull();
            assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isEmpty();
            assertThat(ctx.getBean(AttachmentBlobStore.class)).isNull();
            assertThat(localDir.resolve("blobs")).doesNotExist();
            JaProperties bound = ctx.getBean(JaProperties.class);
            assertThat(bound.getAutoRecovery()).isNull();
            assertThat(runtime.autoRecovery()).isTrue();
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Registers JdbcToolOutputStore, OffloadingToolOutputProjector, and read_tool_output when opted in. */
    @Test
    void offloadEnabledRegistersJdbcToolOutputStoreAndReadTool(@TempDir Path tempDir) {
        Path localDir = tempDir.resolve("data");
        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.jdbc.auto-install-schema", "true");
        props.setProperty("ja.agent.tool-output.offload.enabled", "true");
        props.setProperty("ja.storage.local.dir", localDir.toString());
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(DataSource.class, newH2DataSource());
        ctx.start();
        try {
            assertThat(ctx.getBean(ToolOutputStore.class)).isInstanceOf(JdbcToolOutputStore.class);
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolOutputStore()).isInstanceOf(JdbcToolOutputStore.class);
            assertThat(runtime.toolOutputProjector())
                    .isInstanceOf(OffloadingToolOutputProjector.class);
            assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isPresent();
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Explicit {@code auto-recovery=false} overrides the JDBC default of {@code true}. */
    @Test
    void explicitAutoRecoveryFalseWinsOverJdbcDefault(@TempDir Path tempDir) {
        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.jdbc.auto-install-schema", "true");
        props.setProperty("ja.agent.auto-recovery", "false");
        props.setProperty("ja.storage.local.dir", tempDir.resolve("data").toString());
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(DataSource.class, newH2DataSource());
        ctx.start();
        try {
            assertThat(ctx.getBean(AgentRuntime.class).autoRecovery()).isFalse();
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Host-defined AgentStore bean wins even when {@code ja.storage.mode=jdbc} without DataSource. */
    @Test
    void customAgentStoreWinsPrecedence(@TempDir Path tempDir) {
        AgentStore custom = new InMemoryAgentStore();
        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.local.dir", tempDir.resolve("data").toString());
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(AgentStore.class, custom);
        ctx.start();
        try {
            assertThat(ctx.getBean(AgentStore.class)).isSameAs(custom);
            assertThat(ctx.getBean(ToolOutputStore.class)).isNull();
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    /** Host-defined ToolOutputStore overrides JdbcToolOutputStore and custom AttachmentBlobStore is honored. */
    @Test
    void customToolOutputStoreAndBlobStoreTakePrecedence(@TempDir Path tempDir) {
        Path localDir = tempDir.resolve("data");
        ToolOutputStore customToolOutput = new InMemoryToolOutputStore(8, 1024L);
        AttachmentBlobStore customBlobStore = new StubPersistentBlobStore();
        Props props = new Props();
        props.setProperty("ja.storage.mode", "jdbc");
        props.setProperty("ja.storage.jdbc.auto-install-schema", "true");
        props.setProperty("ja.storage.local.dir", localDir.toString());
        AppContext ctx = new AppContext(props);
        JaSolonPlugin plugin = new JaSolonPlugin();
        plugin.start(ctx);
        ctx.wrapAndPut(DataSource.class, newH2DataSource());
        ctx.wrapAndPut(ToolOutputStore.class, customToolOutput);
        ctx.wrapAndPut(AttachmentBlobStore.class, customBlobStore);
        ctx.start();
        try {
            assertThat(ctx.getBean(AgentStore.class)).isInstanceOf(JdbcAgentStore.class);
            assertThat(ctx.getBean(ToolOutputStore.class)).isSameAs(customToolOutput);
            AgentRuntime runtime = ctx.getBean(AgentRuntime.class);
            assertThat(runtime.toolOutputStore()).isSameAs(customToolOutput);
            assertThat(runtime.tools().find(ReadToolOutputTool.TOOL_NAME)).isPresent();
            assertThat(ctx.getBean(AttachmentBlobStore.class)).isSameAs(customBlobStore);
            assertThat(localDir.resolve("blobs")).doesNotExist();
        } finally {
            ctx.stop();
            plugin.stop();
        }
    }

    private static DataSource newH2DataSource() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:ja_solon_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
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
