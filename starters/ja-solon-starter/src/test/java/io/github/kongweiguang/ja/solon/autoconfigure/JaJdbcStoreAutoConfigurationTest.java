/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.solon.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.ja.agent.AgentRuntime;
import io.github.kongweiguang.ja.agent.session.attachment.AttachmentBlobStore;
import io.github.kongweiguang.ja.solon.JaSolonPlugin;
import io.github.kongweiguang.ja.starter.common.properties.JaProperties;
import io.github.kongweiguang.ja.agent.store.AgentStore;
import io.github.kongweiguang.ja.store.jdbc.JdbcAgentStore;
import io.github.kongweiguang.ja.store.local.LocalFileAttachmentBlobStore;
import io.github.kongweiguang.ja.agent.store.memory.InMemoryAgentStore;
import java.nio.file.Path;
import java.util.UUID;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;

/**
 * Verifies optional JDBC store auto-configuration, tri-state {@code autoRecovery}, fail-fast
 * missing {@link DataSource} handling, and custom bean precedence in Solon ({@code OPS-03, OPS-05}).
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

    /** Installs schema when opted in, creates JdbcAgentStore, and defaults autoRecovery to true. */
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
            assertThat(ctx.getBean(AttachmentBlobStore.class))
                    .isInstanceOf(LocalFileAttachmentBlobStore.class);
            assertThat(localDir.resolve("blobs")).isDirectory();
            JaProperties bound = ctx.getBean(JaProperties.class);
            assertThat(bound.getAutoRecovery()).isNull();
            assertThat(ctx.getBean(AgentRuntime.class).autoRecovery()).isTrue();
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
}
